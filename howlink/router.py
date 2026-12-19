"""Core router and runtime orchestrator for HOWLINK.

Wires Store, ArtifactStore, EventBus, AdapterRegistry, RadioManager,
ForwardPlanner, and RelayEngine, and translates EventBus events into
SSE-ready payloads.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from .bus import BusEvent, EventBus
from .config import HowlinkConfig, LinkConfig, PresetConfig, RigConfig
from .models import (
    AdapterCapabilities,
    Artifact,
    Contact,
    Direction,
    Envelope,
    EnvelopeKind,
    EnvelopeStatus,
    PeerInfo,
    RelayRule,
    RigProfile,
    RigState,
    SendRequest,
    SendResult,
    compute_thread_key,
    new_id,
    normalize_address,
)
from .plugins import AdapterContext, AdapterRegistry, LinkAdapter
from .radio import AdapterOwnership, ParkStrategy, RadioManager
from .relay import ForwardPlan, ForwardPlanner, RelayEngine
from .rigctl import create_rig_control
from .store import ArtifactStore, Store

logger = logging.getLogger(__name__)

_KNOWN_SCHEMES = frozenset(
    {"crowcall", "aprs", "aprs_is", "fldigi", "js8call", "meshtastic", "lxmf", "sstv", "pipe"}
)

_DEFAULT_RIG_PASSBAND = {
    "FM": 12500,
    "PKTFM": 12500,
    "WFM": 150000,
    "AM": 6000,
    "USB": 2400,
    "LSB": 2400,
    "PKTUSB": 2400,
    "PKTLSB": 2400,
    "DIGU": 2400,
    "DIGL": 2400,
    "CW": 500,
    "CWR": 500,
}


def bus_event_to_sse(event: BusEvent) -> tuple[str, dict[str, Any]] | None:
    """Translate a BusEvent into an ``(sse_event_name, payload_dict)`` pair."""
    topic = event.topic
    payload = dict(event.payload) if isinstance(event.payload, dict) else {}

    if topic in ("envelope.rx", "envelope.tx", "envelope.new", "envelope"):
        env = payload.get("envelope")
        if isinstance(env, Envelope):
            return "envelope", env.to_dict()
        if isinstance(env, dict):
            return "envelope", dict(env)
        return "envelope", payload

    if topic == "envelope.status":
        return "envelope_status", {
            "envelope_id": payload.get("envelope_id", ""),
            "status": payload.get("status", ""),
            "detail": payload.get("detail", ""),
            "link_id": payload.get("link_id", event.source),
            "rf_meta": dict(payload.get("rf_meta") or {}),
            "raw_meta": dict(payload.get("raw_meta") or {}),
        }

    if topic in ("peer.updated", "peer"):
        peer = payload.get("peer")
        if isinstance(peer, PeerInfo):
            return "peer", peer.to_dict()
        if isinstance(peer, dict):
            return "peer", dict(peer)
        return "peer", payload

    if topic in ("rig.state", "rig_state", "radio.lease"):
        rs = payload.get("rig_state")
        if isinstance(rs, RigState):
            return "rig_state", rs.to_dict()
        if isinstance(rs, dict):
            return "rig_state", dict(rs)
        return "rig_state", payload

    if topic in ("sstv.scanline", "sstv_scanline"):
        return "sstv_scanline", payload

    if topic in ("audio.spectrum", "audio_spectrum"):
        return "audio_spectrum", payload

    if topic in ("link.state", "link.status", "link_status"):
        return "link_status", payload

    if topic in ("relay.forwarded", "relay.blocked", "relay_event"):
        out = dict(payload)
        if "action" not in out:
            if topic == "relay.forwarded":
                out["action"] = "forwarded"
            elif topic == "relay.blocked":
                out["action"] = "blocked"
        return "relay_event", out

    if topic == "system.resync_required":
        return "resync_required", payload

    if topic.startswith("adapter."):
        out = dict(payload)
        out.setdefault("event_type", topic[len("adapter.") :])
        return "adapter_event", out

    return None


def _merge_peer(prev: PeerInfo | None, incoming: PeerInfo) -> PeerInfo:
    if prev is None:
        return incoming
    merged_meta = dict(prev.meta)
    merged_meta.update(incoming.meta)
    return PeerInfo(
        link_id=incoming.link_id or prev.link_id,
        link_kind=incoming.link_kind or prev.link_kind,
        address=incoming.address or prev.address,
        display_name=incoming.display_name or prev.display_name,
        snr_db=incoming.snr_db if incoming.snr_db is not None else prev.snr_db,
        rssi_dbm=incoming.rssi_dbm if incoming.rssi_dbm is not None else prev.rssi_dbm,
        hops=incoming.hops if incoming.hops is not None else prev.hops,
        battery_pct=(
            incoming.battery_pct if incoming.battery_pct is not None else prev.battery_pct
        ),
        lat=incoming.lat if incoming.lat is not None else prev.lat,
        lon=incoming.lon if incoming.lon is not None else prev.lon,
        alt_m=incoming.alt_m if incoming.alt_m is not None else prev.alt_m,
        last_seen=max(incoming.last_seen, prev.last_seen),
        meta=merged_meta,
    )


def _split_uri(raw: str) -> tuple[str | None, str]:
    text = (raw or "").strip()
    if ":" not in text:
        return None, text
    prefix, rest = text.split(":", 1)
    scheme = prefix.strip().lower()
    if scheme in _KNOWN_SCHEMES:
        return scheme, rest.strip()
    return None, text


class HowlinkCore:
    """Central runtime wiring storage, event bus, adapters, radio manager, and relay."""

    def __init__(
        self,
        *,
        store: Store | None = None,
        artifact_store: ArtifactStore | None = None,
        bus: EventBus | None = None,
        registry: AdapterRegistry | None = None,
        radio_manager: RadioManager | None = None,
        config: HowlinkConfig | None = None,
        data_dir: str | Path | None = None,
        db_path: str | Path | None = None,
        station_callsign: str | None = None,
        max_artifact_bytes: int = 16 * 1024 * 1024,
    ) -> None:
        self.config = config
        base_dir = Path(
            data_dir
            if data_dir is not None
            else (config.data_dir if config is not None else "./data")
        )
        resolved_db = (
            str(db_path)
            if db_path is not None
            else (config.db_path if config is not None else str(base_dir / "howlink.db"))
        )

        if artifact_store is None:
            artifact_store = ArtifactStore(
                base_dir / "artifacts",
                max_artifact_bytes=max_artifact_bytes,
            )
        if store is None:
            store = Store(resolved_db, artifact_store)
        if bus is None:
            bus = EventBus()
        if registry is None:
            registry = AdapterRegistry()
        if radio_manager is None:
            radio_manager = RadioManager()

        self.artifact_store = artifact_store
        self.store = store
        self.bus = bus
        self.registry = registry
        self.radio_manager = radio_manager
        self.station_callsign = (
            (station_callsign or (config.station.callsign if config else "N0CALL"))
            .strip()
            .upper()
            or "N0CALL"
        )

        self._lock = threading.RLock()
        self._adapters: dict[str, LinkAdapter] = {}
        self._adapter_order: list[str] = []
        self._peers: dict[tuple[str, str], PeerInfo] = {}
        self._link_states: dict[str, dict[str, Any]] = {}
        self._profiles: dict[str, RigProfile] = {}
        self._profile_order: list[str] = []
        self._cleanup_hooks: list[Callable[[], Any]] = []
        self._started = False
        self._stopped = False

        # Attached by howlink.sandbox.create_sandbox() when running in sandbox mode.
        self.sandbox: Any = None

        self.planner = ForwardPlanner(self.store, self.get_adapter)
        self.relay = RelayEngine(self.store, self.bus, self.planner, self._relay_send)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    @property
    def is_running(self) -> bool:
        with self._lock:
            return self._started and not self._stopped

    def add_cleanup_hook(self, fn: Callable[[], Any]) -> None:
        """Register a teardown callback executed in LIFO order during ``stop()``."""
        with self._lock:
            self._cleanup_hooks.append(fn)

    def start(self) -> None:
        """Start the relay engine and all registered adapters."""
        with self._lock:
            if self._started and not self._stopped:
                return
            if self._stopped:
                raise RuntimeError("HowlinkCore cannot be restarted after stop()")
            self._started = True
            adapter_ids = list(self._adapter_order)

        self.relay.start()

        for link_id in adapter_ids:
            adapter = self.get_adapter(link_id)
            if adapter is None:
                continue
            try:
                adapter.start()
            except Exception as exc:
                logger.exception("Failed to start adapter %s (%s)", link_id, adapter.kind)
                self._record_link_state(
                    link_id,
                    adapter.kind,
                    "error",
                    detail=f"start failed: {exc}",
                    capabilities=self._safe_caps(adapter),
                )

        # Wire AudioHub spectrum taps for any registered rig missing a callback.
        for rg in sorted(self.radio_manager.status()["rigs"]):
            grp = self.radio_manager.get_rig(rg)
            self._wire_audio_spectrum(rg, getattr(grp, "audio_hub", None))

        # Publish initial rig states to the bus.
        for rs in self.get_rig_states():
            self.bus.publish("rig.state", rs.to_dict(), source=rs.rig_group)

    def stop(self) -> None:
        """Stop relay engine, adapters, radio manager, event bus, store, and cleanup hooks."""
        with self._lock:
            if self._stopped:
                return
            self._stopped = True
            self._started = False
            adapter_ids = list(reversed(self._adapter_order))
            hooks = list(reversed(self._cleanup_hooks))
            self._cleanup_hooks.clear()

        try:
            self.relay.stop()
        except Exception:
            logger.exception("Failed stopping RelayEngine")

        for link_id in adapter_ids:
            adapter = self.get_adapter(link_id)
            if adapter is None:
                continue
            try:
                adapter.stop()
            except Exception:
                logger.exception("Failed stopping adapter %s", link_id)

        try:
            self.radio_manager.close()
        except Exception:
            logger.exception("Failed closing RadioManager")

        try:
            self.bus.close()
        except Exception:
            logger.exception("Failed closing EventBus")

        try:
            self.store.close()
        except Exception:
            logger.exception("Failed closing Store")

        for hook in hooks:
            try:
                hook()
            except Exception:
                logger.exception("Cleanup hook failed during HowlinkCore.stop()")

    # ------------------------------------------------------------------
    # Adapter registration & AdapterContext callbacks
    # ------------------------------------------------------------------
    def _safe_caps(self, adapter: LinkAdapter) -> dict[str, Any]:
        try:
            return adapter.capabilities().to_dict()
        except Exception:
            return {}

    def _safe_health(self, adapter: LinkAdapter) -> dict[str, Any]:
        try:
            res = adapter.health()
            return dict(res) if isinstance(res, dict) else {"ok": bool(res)}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def _record_link_state(
        self,
        link_id: str,
        link_kind: str,
        status: str,
        *,
        mode: str = "",
        detail: str = "",
        capabilities: AdapterCapabilities | dict[str, Any] | None = None,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            prev = self._link_states.get(link_id) or {}
            merged_meta = dict(prev.get("meta") or {})
            if meta:
                merged_meta.update(meta)
            if mode:
                merged_meta["mode"] = mode
            eff_mode = mode or str(merged_meta.get("mode") or "")
            if capabilities is None:
                caps_dict = dict(prev.get("capabilities") or {})
            elif isinstance(capabilities, AdapterCapabilities):
                caps_dict = capabilities.to_dict()
            else:
                caps_dict = dict(capabilities)
            entry = {
                "link_id": link_id,
                "link_kind": link_kind,
                "status": status,
                "detail": detail,
                "mode": eff_mode,
                "capabilities": caps_dict,
                "meta": merged_meta,
                "updated_ts": now,
            }
            self._link_states[link_id] = entry
            stopped = self._stopped

        if not stopped:
            try:
                self.store.upsert_link_state(
                    link_id,
                    link_kind,
                    status,
                    detail=detail,
                    capabilities=caps_dict,
                    meta=merged_meta,
                    updated_ts=now,
                )
            except Exception:
                logger.debug("Skipping link_state DB write for %s during shutdown", link_id)
            try:
                self.bus.publish("link.state", entry, source=link_id)
            except RuntimeError:
                pass
        return entry

    def make_adapter_context(self, link_id: str, link_kind: str) -> AdapterContext:
        """Create an AdapterContext bound to ``link_id`` and ``link_kind``."""

        def emit_rx(envelope: Envelope) -> Envelope:
            with self._lock:
                if self._stopped:
                    return envelope
            eff_link_id = envelope.link_id or link_id
            eff_kind = (envelope.link_kind or link_kind).strip().lower()

            # Adapters such as PipeAdapter may populate a synthetic contact_id
            # that does not exist in the contacts table (which has an FK).
            resolved_cid: str | None = None
            if envelope.contact_id and self.store.get_contact(envelope.contact_id) is not None:
                resolved_cid = envelope.contact_id
            else:
                contact = self.store.resolve_contact_for_address(
                    eff_kind, envelope.sender, link_id=eff_link_id
                )
                if contact is not None:
                    resolved_cid = contact.id

            thread_key = compute_thread_key(
                envelope.direction,
                resolved_cid,
                envelope.sender,
                envelope.recipient,
                eff_link_id,
                eff_kind,
            )
            eff_raw_meta = dict(envelope.raw_meta)
            src_adapter = self.get_adapter(eff_link_id) or self.get_adapter(link_id)
            if src_adapter is not None:
                try:
                    if src_adapter.capabilities().encryption_active:
                        eff_raw_meta["encryption_active"] = True
                except Exception:
                    pass

            normalized = Envelope(
                id=envelope.id or new_id(),
                ts=envelope.ts or time.time(),
                direction=envelope.direction,
                contact_id=resolved_cid,
                sender=envelope.sender,
                recipient=envelope.recipient,
                link_id=eff_link_id,
                link_kind=eff_kind,
                mode=envelope.mode,
                kind=envelope.kind,
                text=envelope.text,
                artifact_id=envelope.artifact_id,
                status=envelope.status,
                rf_meta=dict(envelope.rf_meta),
                thread_key=thread_key,
                loop_tag=envelope.loop_tag,
                raw_meta=eff_raw_meta,
            )
            saved = self.store.save_envelope(normalized)
            try:
                self.bus.publish(
                    "envelope.rx",
                    {"envelope": saved.to_dict()},
                    source=eff_link_id,
                )
            except RuntimeError:
                pass
            return saved

        def update_status(
            envelope_id: str,
            status: EnvelopeStatus | str,
            *,
            detail: str = "",
            rf_meta: dict[str, Any] | None = None,
            raw_meta: dict[str, Any] | None = None,
        ) -> bool:
            with self._lock:
                if self._stopped:
                    return False
            status_enum = (
                status if isinstance(status, EnvelopeStatus) else EnvelopeStatus(status)
            )
            merged_raw = dict(raw_meta or {})
            if detail:
                merged_raw.setdefault("last_status_detail", detail)
            updated = self.store.update_envelope_status(
                envelope_id,
                status_enum,
                rf_meta=rf_meta,
                raw_meta=merged_raw if merged_raw else None,
            )
            try:
                self.bus.publish(
                    "envelope.status",
                    {
                        "envelope_id": envelope_id,
                        "status": status_enum.value,
                        "detail": detail,
                        "link_id": link_id,
                        "rf_meta": dict(rf_meta or {}),
                        "raw_meta": dict(raw_meta or {}),
                    },
                    source=link_id,
                )
            except RuntimeError:
                pass
            return updated

        def store_artifact(
            data: bytes,
            kind: EnvelopeKind | str = EnvelopeKind.FILE,
            mime_type: str = "",
            orig_filename: str = "",
            *,
            meta: dict[str, Any] | None = None,
            pinned: bool = False,
        ) -> Artifact:
            return self.store.save_artifact(
                data,
                orig_filename=orig_filename,
                mime_type=mime_type,
                kind=kind,
                meta=meta,
                pinned=pinned,
            )

        def emit_peer(peer: PeerInfo) -> PeerInfo:
            eff_link_id = peer.link_id or link_id
            eff_kind = (peer.link_kind or link_kind).strip().lower()
            norm_addr = normalize_address(eff_kind, peer.address) or peer.address
            incoming = PeerInfo(
                link_id=eff_link_id,
                link_kind=eff_kind,
                address=norm_addr,
                display_name=peer.display_name,
                snr_db=peer.snr_db,
                rssi_dbm=peer.rssi_dbm,
                hops=peer.hops,
                battery_pct=peer.battery_pct,
                lat=peer.lat,
                lon=peer.lon,
                alt_m=peer.alt_m,
                last_seen=peer.last_seen or time.time(),
                meta=dict(peer.meta),
            )
            key = (eff_link_id, norm_addr)
            with self._lock:
                if self._stopped:
                    return incoming
                merged = _merge_peer(self._peers.get(key), incoming)
                self._peers[key] = merged
            try:
                self.bus.publish("peer.updated", merged.to_dict(), source=eff_link_id)
            except RuntimeError:
                pass
            return merged

        def emit_link_state(
            status: str,
            *,
            mode: str = "",
            detail: str = "",
            metrics: dict[str, Any] | None = None,
            **extra: Any,
        ) -> dict[str, Any]:
            adapter = self.get_adapter(link_id)
            caps = self._safe_caps(adapter) if adapter is not None else None
            meta = dict(extra)
            if metrics:
                meta["metrics"] = dict(metrics)
            return self._record_link_state(
                link_id,
                adapter.kind if adapter is not None else link_kind,
                status,
                mode=mode,
                detail=detail,
                capabilities=caps,
                meta=meta if meta else None,
            )

        def emit_event(event_type: str, payload: dict[str, Any] | None = None) -> None:
            with self._lock:
                if self._stopped:
                    return
            data = dict(payload or {})
            data.setdefault("link_id", link_id)
            if event_type == "sstv_scanline":
                topic = "sstv.scanline"
            else:
                topic = f"adapter.{event_type}"
                data.setdefault("event_type", event_type)
            try:
                self.bus.publish(topic, data, source=link_id)
            except RuntimeError:
                pass

        return AdapterContext(
            emit_rx=emit_rx,
            update_status=update_status,
            store_artifact=store_artifact,
            emit_peer=emit_peer,
            emit_link_state=emit_link_state,
            emit_event=emit_event,
            radio_manager=self.radio_manager,
        )

    def register_adapter(
        self,
        link_id: str,
        adapter_or_kind: LinkAdapter | str,
        config: dict[str, Any] | None = None,
        *,
        ownership: AdapterOwnership | str = AdapterOwnership.INDEPENDENT,
        park_strategy: ParkStrategy | str = ParkStrategy.IN_PROCESS_CLOSE,
        activate: Callable[..., Any] | None = None,
        park: Callable[..., Any] | None = None,
        rig_groups: Sequence[str] | None = None,
    ) -> LinkAdapter:
        """Register an adapter instance or instantiate one from ``AdapterRegistry``."""
        if isinstance(adapter_or_kind, LinkAdapter):
            adapter = adapter_or_kind
            if adapter.link_id != link_id:
                raise ValueError(
                    f"adapter.link_id {adapter.link_id!r} does not match {link_id!r}"
                )
        else:
            kind = str(adapter_or_kind).strip().lower()
            ctx = self.make_adapter_context(link_id, kind)
            adapter = self.registry.create(kind, link_id, dict(config or {}), ctx)

        with self._lock:
            self._adapters[link_id] = adapter
            if link_id not in self._adapter_order:
                self._adapter_order.append(link_id)

        def _default_activate(_rig_group: str = "", params: dict[str, Any] | None = None) -> Any:
            if params and params.get("mode"):
                try:
                    adapter.set_mode(str(params["mode"]))
                except (NotImplementedError, ValueError):
                    pass
            return adapter.activate(params or {})

        def _default_park(_rig_group: str = "") -> Any:
            return adapter.park()

        self.radio_manager.register_adapter(
            link_id,
            adapter=adapter,
            ownership=AdapterOwnership(ownership),
            park_strategy=ParkStrategy(park_strategy),
            activate=activate if activate is not None else _default_activate,
            park=park if park is not None else _default_park,
            is_busy=adapter.is_busy,
            rig_groups=rig_groups,
        )
        self._record_link_state(
            link_id,
            adapter.kind,
            "registered",
            capabilities=self._safe_caps(adapter),
        )
        return adapter

    def _wire_audio_spectrum(self, rig_group: str, audio_hub: Any) -> None:
        if audio_hub is None:
            return
        if getattr(audio_hub, "on_spectrum", None) is not None:
            return

        def _on_spectrum(spec: dict[str, Any]) -> None:
            with self._lock:
                if self._stopped:
                    return
            payload = dict(spec)
            payload["rig_group"] = rig_group
            try:
                self.bus.publish("audio.spectrum", payload, source=rig_group)
            except RuntimeError:
                pass

        audio_hub.on_spectrum = _on_spectrum

    def get_adapter(self, link_id: str) -> LinkAdapter | None:
        with self._lock:
            return self._adapters.get(link_id)

    def list_links(self) -> list[dict[str, Any]]:
        """Return merged runtime status, health, and capabilities for all links."""
        with self._lock:
            ids = list(self._adapter_order)
            states = {k: dict(v) for k, v in self._link_states.items()}
        out: list[dict[str, Any]] = []
        for link_id in ids:
            adapter = self.get_adapter(link_id)
            if adapter is None:
                continue
            st = states.get(link_id) or {}
            health = self._safe_health(adapter)
            caps = self._safe_caps(adapter)
            mode = str(health.get("mode") or st.get("mode") or "")
            out.append(
                {
                    "link_id": link_id,
                    "link_kind": adapter.kind,
                    "display_name": adapter.display_name or adapter.kind,
                    "status": st.get("status", "unknown"),
                    "detail": st.get("detail", ""),
                    "mode": mode,
                    "busy": bool(health.get("busy", adapter.is_busy())),
                    "capabilities": caps,
                    "health": health,
                    "meta": dict(st.get("meta") or {}),
                    "updated_ts": st.get("updated_ts", 0.0),
                }
            )
        return out

    def list_peers(self) -> list[dict[str, Any]]:
        with self._lock:
            peers = list(self._peers.values())
        peers.sort(key=lambda p: (-(p.last_seen or 0.0), p.link_id, p.address))
        return [p.to_dict() for p in peers]

    # ------------------------------------------------------------------
    # Contact resolution & messaging
    # ------------------------------------------------------------------
    def _first_link_for_kind(self, scheme: str) -> str | None:
        scheme_l = scheme.strip().lower()
        with self._lock:
            for link_id in self._adapter_order:
                ad = self._adapters.get(link_id)
                if ad is not None and ad.kind.lower() == scheme_l:
                    return link_id
        return None

    def _sender_for_adapter(self, adapter: LinkAdapter) -> str:
        for attr in ("callsign", "node_id", "address", "_callsign"):
            val = getattr(adapter, attr, None)
            if val:
                return str(val)
        return self.station_callsign

    def resolve_recipient(
        self,
        *,
        link_id: str | None = None,
        contact_id: str | None = None,
        recipient: str = "",
    ) -> tuple[LinkAdapter, Contact | None, str]:
        """Resolve ``(adapter, contact, normalized_recipient)``."""
        contact: Contact | None = None
        scheme, raw_addr = _split_uri(recipient)

        if contact_id:
            contact = self.store.get_contact(contact_id)
            if contact is None:
                raise KeyError(f"contact {contact_id!r} not found")

        resolved_link_id = (link_id or "").strip() or None
        resolved_addr = raw_addr

        if resolved_link_id is None and scheme is not None:
            resolved_link_id = self._first_link_for_kind(scheme)

        if contact is not None:
            if resolved_link_id is not None:
                adapter = self.get_adapter(resolved_link_id)
                if adapter is None:
                    raise KeyError(f"link {resolved_link_id!r} not found")
                if not resolved_addr:
                    # Prefer endpoint bound to this exact link_id, else matching scheme.
                    ep = next(
                        (e for e in contact.endpoints if e.link_id == resolved_link_id),
                        None,
                    )
                    if ep is None:
                        ep = next(
                            (e for e in contact.endpoints if e.scheme == adapter.kind.lower()),
                            None,
                        )
                    if ep is not None:
                        resolved_addr = ep.address
                    elif contact.callsign:
                        resolved_addr = contact.callsign
            else:
                ep = None
                if contact.preferred_link_id:
                    ep = next(
                        (
                            e
                            for e in contact.endpoints
                            if e.link_id == contact.preferred_link_id
                            and self.get_adapter(e.link_id) is not None
                        ),
                        None,
                    )
                if ep is None:
                    for cand in contact.endpoints:
                        if cand.link_id and self.get_adapter(cand.link_id) is not None:
                            ep = cand
                            break
                        if self._first_link_for_kind(cand.scheme) is not None:
                            ep = cand
                            break
                if ep is None:
                    raise ValueError(
                        f"contact {contact.display_name!r} has no reachable endpoint"
                    )
                resolved_link_id = ep.link_id or self._first_link_for_kind(ep.scheme)
                if not resolved_addr:
                    resolved_addr = ep.address

        if resolved_link_id is None:
            raise ValueError("link_id or resolvable contact/URI recipient is required")

        adapter = self.get_adapter(resolved_link_id)
        if adapter is None:
            raise KeyError(f"link {resolved_link_id!r} not found")

        norm_recip = normalize_address(adapter.kind, resolved_addr) if resolved_addr else ""
        if contact is None and norm_recip:
            contact = self.store.resolve_contact_for_address(
                adapter.kind, norm_recip, link_id=adapter.link_id
            )

        return adapter, contact, norm_recip

    def send_message(
        self,
        *,
        link_id: str | None = None,
        contact_id: str | None = None,
        recipient: str = "",
        kind: EnvelopeKind | str = EnvelopeKind.TEXT,
        text: str = "",
        payload: bytes = b"",
        filename: str = "",
        mime_type: str = "",
        mode: str = "",
        lat: float | None = None,
        lon: float | None = None,
        alt_m: float | None = None,
        channel: int | str | None = None,
        meta: dict[str, Any] | None = None,
        loop_tag: str = "",
        raw_meta: dict[str, Any] | None = None,
        artifact_id: str | None = None,
        save_artifact: bool = True,
    ) -> Envelope:
        """Persist and transmit an outbound message via the resolved link adapter."""
        env_kind = kind if isinstance(kind, EnvelopeKind) else EnvelopeKind(str(kind).strip().lower())
        adapter, contact, norm_recip = self.resolve_recipient(
            link_id=link_id,
            contact_id=contact_id,
            recipient=recipient,
        )

        tx_payload = bytes(payload) if payload else b""
        tx_filename = filename
        tx_mime = mime_type
        eff_artifact_id = artifact_id

        if tx_payload and eff_artifact_id is None and save_artifact:
            art = self.store.save_artifact(
                tx_payload,
                orig_filename=tx_filename or f"{env_kind.value}.bin",
                mime_type=tx_mime,
                kind=env_kind,
            )
            eff_artifact_id = art.id
            tx_filename = tx_filename or art.orig_filename
            tx_mime = tx_mime or art.mime_type
        elif eff_artifact_id is not None and not tx_payload:
            art = self.store.get_artifact(eff_artifact_id)
            if art is None:
                raise KeyError(f"artifact {eff_artifact_id!r} not found")
            loaded = self.store.read_artifact_bytes(eff_artifact_id)
            if loaded is None:
                raise FileNotFoundError(f"artifact {eff_artifact_id!r} bytes missing")
            tx_payload = loaded
            tx_filename = tx_filename or art.orig_filename
            tx_mime = tx_mime or art.mime_type

        sender = self._sender_for_adapter(adapter)
        env_id = new_id()
        now = time.time()
        eff_raw_meta = dict(raw_meta or {})
        try:
            if adapter.capabilities().encryption_active:
                eff_raw_meta["encryption_active"] = True
        except Exception:
            pass
        if lat is not None:
            eff_raw_meta.setdefault("lat", lat)
        if lon is not None:
            eff_raw_meta.setdefault("lon", lon)
        if alt_m is not None:
            eff_raw_meta.setdefault("alt_m", alt_m)
        if channel is not None:
            eff_raw_meta.setdefault("channel", channel)

        thread_key = compute_thread_key(
            Direction.TX,
            contact.id if contact is not None else None,
            sender,
            norm_recip,
            adapter.link_id,
            adapter.kind,
        )
        envelope = Envelope(
            id=env_id,
            ts=now,
            direction=Direction.TX,
            contact_id=contact.id if contact is not None else None,
            sender=sender,
            recipient=norm_recip,
            link_id=adapter.link_id,
            link_kind=adapter.kind,
            mode=mode,
            kind=env_kind,
            text=text,
            artifact_id=eff_artifact_id,
            status=EnvelopeStatus.QUEUED,
            rf_meta={},
            thread_key=thread_key,
            loop_tag=loop_tag,
            raw_meta=eff_raw_meta,
        )
        saved = self.store.save_envelope(envelope)
        self.bus.publish("envelope.tx", {"envelope": saved.to_dict()}, source=adapter.link_id)

        req = SendRequest(
            envelope_id=saved.id,
            recipient=norm_recip,
            kind=env_kind,
            text=text,
            payload=tx_payload,
            filename=tx_filename,
            mime_type=tx_mime,
            mode=mode,
            lat=lat,
            lon=lon,
            alt_m=alt_m,
            channel=channel,
            meta=dict(meta or {}),
        )
        try:
            result = adapter.send(req)
        except Exception as exc:
            logger.exception("adapter.send raised on link=%s env=%s", adapter.link_id, saved.id)
            result = SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        result_status = result.status
        if not result.ok and result_status in (EnvelopeStatus.QUEUED, EnvelopeStatus.SENT, EnvelopeStatus.ACKED):
            result_status = EnvelopeStatus.FAILED

        update_raw = dict(result.raw_meta or {})
        if result.transport_id:
            update_raw.setdefault("transport_id", result.transport_id)
        if result.error:
            update_raw.setdefault("error", result.error)
        update_rf = dict(result.rf_meta or {})

        self.store.update_envelope_status(
            saved.id,
            result_status,
            rf_meta=update_rf if update_rf else None,
            raw_meta=update_raw if update_raw else None,
        )
        self.bus.publish(
            "envelope.status",
            {
                "envelope_id": saved.id,
                "status": result_status.value,
                "detail": result.error or result.transport_id,
                "link_id": adapter.link_id,
                "rf_meta": update_rf,
                "raw_meta": update_raw,
            },
            source=adapter.link_id,
        )
        final = self.store.get_envelope(saved.id)
        return final if final is not None else saved

    def send_macro(
        self,
        link_id: str,
        macro_id: str,
        *,
        contact_id: str | None = None,
        recipient: str = "",
        note: str = "",
    ) -> tuple[Envelope, str, bool]:
        """Format and send a tactical emcomm macro; escalates emergency priority."""
        from .emcomm import TACTICAL_MACROS, format_macro

        key = str(macro_id or "").strip().lower()
        if key not in TACTICAL_MACROS:
            supported = ", ".join(sorted(TACTICAL_MACROS))
            raise ValueError(f"unknown macro_id {macro_id!r}; expected one of: {supported}")

        adapter, contact, norm_recip = self.resolve_recipient(
            link_id=link_id,
            contact_id=contact_id,
            recipient=recipient,
        )
        station = self.config.station if self.config is not None else None
        try:
            max_bytes = adapter.capabilities().max_text_bytes
        except Exception:
            max_bytes = None
        text, is_emergency = format_macro(
            key,
            callsign=self.station_callsign,
            grid=station.grid if station is not None else "",
            lat=station.latitude if station is not None else None,
            lon=station.longitude if station is not None else None,
            note=note,
            max_bytes=max_bytes,
        )
        meta: dict[str, Any] = {"macro_id": key}
        raw_meta: dict[str, Any] = {"macro_id": key, "is_emergency": is_emergency}
        if is_emergency:
            meta["priority"] = "emergency"
            raw_meta["priority"] = "emergency"

        env = self.send_message(
            link_id=adapter.link_id,
            contact_id=contact.id if contact is not None else None,
            recipient=norm_recip,
            kind=EnvelopeKind.TEXT,
            text=text,
            meta=meta,
            raw_meta=raw_meta,
        )
        return env, text, is_emergency

    def send_ics213(
        self,
        link_id: str,
        fields: dict[str, Any],
        *,
        contact_id: str | None = None,
        recipient: str = "",
    ) -> tuple[Envelope, str]:
        """Encode and send an ICS-213 form (FLMSG on fldigi, compact elsewhere)."""
        from .emcomm import Ics213Message, encode_ics213_compact, encode_ics213_flmsg

        if not isinstance(fields, dict):
            raise ValueError("ICS-213 fields must be a dict")
        adapter, contact, norm_recip = self.resolve_recipient(
            link_id=link_id,
            contact_id=contact_id,
            recipient=recipient,
        )
        date_str = str(fields.get("date_str") or fields.get("date") or "")
        time_str = str(fields.get("time_str") or fields.get("time") or "")
        msg = Ics213Message(
            incident_name=str(fields.get("incident_name") or ""),
            to_name=str(fields.get("to_name") or ""),
            to_position=str(fields.get("to_position") or ""),
            from_name=str(fields.get("from_name") or ""),
            from_position=str(fields.get("from_position") or ""),
            subject=str(fields.get("subject") or ""),
            date_str=date_str,
            time_str=time_str,
            message=str(fields.get("message") or ""),
            approved_by=str(fields.get("approved_by") or ""),
            reply=str(fields.get("reply") or ""),
        )
        if adapter.kind.lower() == "fldigi":
            fmt = "flmsg"
            text = encode_ics213_flmsg(msg)
        else:
            fmt = "compact"
            try:
                max_bytes = adapter.capabilities().max_text_bytes
            except Exception:
                max_bytes = None
            text = encode_ics213_compact(msg, max_bytes=max_bytes)

        meta: dict[str, Any] = {"form": "ics213", "format": fmt}
        raw_meta: dict[str, Any] = {
            "form": "ics213",
            "format": fmt,
            "incident_name": msg.incident_name,
            "subject": msg.subject,
        }
        env = self.send_message(
            link_id=adapter.link_id,
            contact_id=contact.id if contact is not None else None,
            recipient=norm_recip,
            kind=EnvelopeKind.TEXT,
            text=text,
            meta=meta,
            raw_meta=raw_meta,
        )
        return env, fmt

    def export_adif(self, *, limit: int = 1000, link_id: str | None = None) -> str:
        """Export stored envelopes as an ADIF logbook string."""
        from .export import export_adif as _export_adif

        envs = self.store.list_envelopes(
            link_id=link_id, limit=max(1, min(int(limit), 1000))
        )
        station_grid = self.config.station.grid if self.config is not None else ""
        return _export_adif(
            envs,
            station_call=self.station_callsign,
            station_grid=station_grid,
        )

    def export_json(self, *, limit: int = 1000, link_id: str | None = None) -> str:
        """Export stored envelopes as a JSON logbook string."""
        from .export import export_json as _export_json

        envs = self.store.list_envelopes(
            link_id=link_id, limit=max(1, min(int(limit), 1000))
        )
        contacts = self.store.list_contacts()
        station = {
            "callsign": self.station_callsign,
            "ssid": self.config.station.ssid if self.config else 0,
            "grid": self.config.station.grid if self.config else "",
            "latitude": self.config.station.latitude if self.config else None,
            "longitude": self.config.station.longitude if self.config else None,
            "licensed": bool(self.config.station.licensed) if self.config else False,
        }
        return _export_json(envs, contacts=contacts, station=station)

    def forward_envelope(
        self,
        envelope_id: str,
        dst_link_id: str,
        *,
        recipient: str = "",
        mode: str = "",
        truncate_text: bool = False,
        confirm_declassify_to_amateur: bool = False,
        max_hops: int = 1,
        dry_run: bool = False,
    ) -> tuple[ForwardPlan, Envelope | None]:
        """Plan and optionally execute forwarding an existing envelope to ``dst_link_id``."""
        src = self.store.get_envelope(envelope_id)
        if src is None:
            raise KeyError(f"envelope {envelope_id!r} not found")

        plan = self.planner.plan(
            src,
            dst_link_id,
            recipient=recipient,
            mode=mode,
            truncate_text=truncate_text,
            confirm_declassify_to_amateur=confirm_declassify_to_amateur,
            max_hops=max_hops,
        )
        if dry_run or not plan.ok:
            return plan, None

        sent = self.send_message(
            link_id=plan.dst_link_id,
            recipient=plan.recipient,
            kind=plan.kind,
            text=plan.text,
            artifact_id=plan.artifact_id,
            mode=plan.mode,
            loop_tag=plan.loop_tag,
            raw_meta={
                "forwarded_from_id": src.id,
                "hop_count": plan.hop_count,
                "truncated": plan.truncated,
                "degraded_from_kind": plan.degraded_from_kind,
                "declassified_to_amateur": bool(confirm_declassify_to_amateur),
            },
        )
        return plan, sent

    def _relay_send(
        self, plan: ForwardPlan, src_envelope: Envelope, rule: RelayRule
    ) -> Envelope:
        return self.send_message(
            link_id=plan.dst_link_id,
            recipient=plan.recipient,
            kind=plan.kind,
            text=plan.text,
            artifact_id=plan.artifact_id,
            mode=plan.mode,
            loop_tag=plan.loop_tag,
            raw_meta={
                "relayed_by_rule_id": rule.id,
                "forwarded_from_id": src_envelope.id,
                "hop_count": plan.hop_count,
                "truncated": plan.truncated,
                "declassified_to_amateur": bool(rule.allow_encrypted_to_amateur),
            },
        )

    # ------------------------------------------------------------------
    # Rig & link controls
    # ------------------------------------------------------------------
    def register_profile(self, profile: RigProfile) -> None:
        with self._lock:
            self._profiles[profile.id] = profile
            if profile.id not in self._profile_order:
                self._profile_order.append(profile.id)
        self.radio_manager.register_profile(profile)

    def list_profiles(self) -> list[RigProfile]:
        with self._lock:
            return [self._profiles[pid] for pid in self._profile_order]

    def get_rig_states(self, *, refresh: bool = False) -> list[RigState]:
        status = self.radio_manager.status(refresh=refresh)
        states: list[RigState] = []
        for rg in sorted(status["rigs"]):
            grp = self.radio_manager.get_rig(rg)
            states.append(grp.rig_state(refresh=refresh))
        return states

    def get_rig_status(self, *, refresh: bool = False) -> dict[str, Any]:
        return self.radio_manager.status(refresh=refresh)

    def switch_rig_profile(
        self,
        profile_id: str,
        *,
        force: bool = False,
        rollback: bool = True,
    ) -> dict[str, Any]:
        with self._lock:
            if profile_id not in self._profiles:
                raise KeyError(f"rig profile {profile_id!r} not found")
        group = self.radio_manager.apply_preset(
            profile_id, force=force, rollback=rollback
        )
        rs = group.rig_state()
        self.bus.publish("rig.state", rs.to_dict(), source=group.rig_group)
        return group.status()

    def set_rig_freq(
        self,
        freq_hz: int,
        mode: str | None = None,
        *,
        passband_hz: int | None = None,
        rig_group: str = "rig0",
    ) -> dict[str, Any]:
        group = self.radio_manager.get_rig(rig_group)
        freq = int(freq_hz)
        if freq <= 0:
            raise ValueError(f"freq_hz must be positive, got {freq_hz!r}")
        if group.arbiter.active_lease is not None:
            raise RuntimeError(
                f"cannot retune {rig_group} while TX lease is active "
                f"({group.arbiter.active_lease.owner_id})"
            )
        group.rig_control.set_ptt(False)
        group.rig_control.set_freq(freq)
        if mode is not None and str(mode).strip():
            norm_mode = str(mode).strip().upper()
            pb = (
                int(passband_hz)
                if passband_hz is not None
                else _DEFAULT_RIG_PASSBAND.get(norm_mode, 0)
            )
            group.rig_control.set_mode(norm_mode, pb)
        rs = group.rig_state()
        self.bus.publish("rig.state", rs.to_dict(), source=group.rig_group)
        return rs.to_dict()

    def set_link_mode(self, link_id: str, mode: str) -> dict[str, Any]:
        adapter = self.get_adapter(link_id)
        if adapter is None:
            raise KeyError(f"link {link_id!r} not found")
        res = adapter.set_mode(str(mode))
        result = dict(res) if isinstance(res, dict) else {"mode": str(mode)}
        eff_mode = str(result.get("mode") or mode)
        with self._lock:
            cur_status = (self._link_states.get(link_id) or {}).get("status", "connected")
        self._record_link_state(
            link_id,
            adapter.kind,
            cur_status,
            mode=eff_mode,
            capabilities=self._safe_caps(adapter),
        )
        return result

    def announce_link(self, link_id: str) -> dict[str, Any]:
        adapter = self.get_adapter(link_id)
        if adapter is None:
            raise KeyError(f"link {link_id!r} not found")
        res = adapter.announce()
        if res is None:
            return {"ok": False, "supported": False, "error": f"{adapter.kind} has no announce"}
        self.bus.publish(
            "adapter.announce",
            {
                "link_id": link_id,
                "link_kind": adapter.kind,
                "ok": res.ok,
                "transport_id": res.transport_id,
                "error": res.error,
            },
            source=link_id,
        )
        return {"ok": res.ok, "supported": True, "result": res.to_dict()}

    def abort_link_tx(self, link_id: str) -> bool:
        adapter = self.get_adapter(link_id)
        if adapter is None:
            raise KeyError(f"link {link_id!r} not found")
        return bool(adapter.abort_tx())

    # ------------------------------------------------------------------
    # State snapshot
    # ------------------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-serializable state snapshot for initial UI hydration."""
        rigs = [rs.to_dict() for rs in self.get_rig_states()]
        profiles = [p.to_dict() for p in self.list_profiles()]
        contacts = [c.to_dict() for c in self.store.list_contacts()]
        rules = [r.to_dict() for r in self.store.list_relay_rules()]
        audit = self.store.list_relay_audit(limit=25)
        return {
            "station": {
                "callsign": self.station_callsign,
                "ssid": self.config.station.ssid if self.config else 0,
                "grid": self.config.station.grid if self.config else "",
                "latitude": self.config.station.latitude if self.config else None,
                "longitude": self.config.station.longitude if self.config else None,
                "licensed": bool(self.config.station.licensed) if self.config else False,
            },
            "links": self.list_links(),
            "rigs": rigs,
            "profiles": profiles,
            "contacts": contacts,
            "peers": self.list_peers(),
            "relay_rules": rules,
            "relay_audit": audit,
            "latest_seq": self.bus.latest_seq,
        }

    # ------------------------------------------------------------------
    # Config builder
    # ------------------------------------------------------------------
    @classmethod
    def from_config(
        cls,
        config: HowlinkConfig,
        *,
        plugin_modules: Sequence[str] = (),
    ) -> HowlinkCore:
        """Build a ``HowlinkCore`` from a validated ``HowlinkConfig``."""
        registry = AdapterRegistry()
        for spec in plugin_modules:
            registry.register_module(spec)

        core = cls(config=config, registry=registry)

        for rig_id, rig_cfg in config.rigs.items():
            if not rig_cfg.enabled:
                continue
            rig_ctrl = _build_rig_control(rig_cfg)
            grp = core.radio_manager.register_rig(rig_id, rig_ctrl)
            core._wire_audio_spectrum(rig_id, getattr(grp, "audio_hub", None))

        for preset_id, preset_cfg in config.presets.items():
            core.register_profile(_build_rig_profile(preset_id, preset_cfg, config.links))

        for link_id, link_cfg in config.links.items():
            if not link_cfg.enabled:
                continue
            adapter_cfg = _build_adapter_config(link_cfg, config)
            ownership = (
                AdapterOwnership.AUDIO_HUB
                if link_cfg.rig
                else AdapterOwnership.INDEPENDENT
            )
            rig_groups = (link_cfg.rig,) if link_cfg.rig else None
            core.register_adapter(
                link_id,
                link_cfg.adapter,
                adapter_cfg,
                ownership=ownership,
                rig_groups=rig_groups,
            )

        # Seed configured relay rules only when no rule with the same name exists.
        existing_names = {r.name for r in core.store.list_relay_rules()}
        for rc in config.relay.rules:
            if rc.name in existing_names:
                continue
            core.store.upsert_relay_rule(
                RelayRule(
                    id=new_id(),
                    name=rc.name,
                    enabled=bool(config.relay.enabled and rc.enabled),
                    src_link_id=rc.source,
                    dst_link_id=rc.target,
                    allow_encrypted_to_amateur=bool(
                        config.relay.allow_encrypted_to_amateur and rc.strip_encryption
                    ),
                )
            )
        return core


def _build_rig_control(rig_cfg: RigConfig):
    backend = rig_cfg.cat_backend
    if backend == "rigctld":
        return create_rig_control(
            {
                "backend": "rigctld",
                "rig_group": rig_cfg.id,
                "host": rig_cfg.rigctld_host,
                "port": rig_cfg.rigctld_port,
            }
        )
    if backend == "serial":
        pin = "dtr" if rig_cfg.ptt_mode == "serial_dtr" else "rts"
        return create_rig_control(
            {
                "backend": f"serial_{pin}",
                "rig_group": rig_cfg.id,
                "serial_port": rig_cfg.serial_port,
                "baudrate": rig_cfg.baud_rate,
            }
        )
    return create_rig_control({"backend": "mock", "rig_group": rig_cfg.id})


def _build_rig_profile(
    preset_id: str, preset_cfg: PresetConfig, links: dict[str, LinkConfig]
) -> RigProfile:
    adapter_id = ""
    for lid, lc in links.items():
        if lc.enabled and (lc.preset == preset_id or lc.adapter == preset_cfg.adapter):
            adapter_id = lid
            break
    mode = preset_cfg.mode or "FM"
    passband = (
        preset_cfg.bandwidth_hz
        if preset_cfg.bandwidth_hz is not None
        else _DEFAULT_RIG_PASSBAND.get(mode.upper(), 12500)
    )
    return RigProfile(
        id=preset_id,
        label=preset_cfg.name or preset_id,
        rig_group=preset_cfg.rig or "rig0",
        freq_hz=preset_cfg.frequency_hz or 145_050_000,
        mode=mode,
        passband_hz=passband,
        adapter_id=adapter_id,
        adapter_params=dict(preset_cfg.settings),
    )


def _build_adapter_config(link_cfg: LinkConfig, config: HowlinkConfig) -> dict[str, Any]:
    cfg = dict(link_cfg.settings)
    cfg.setdefault("callsign", config.station.callsign)
    if config.station.grid:
        cfg.setdefault("grid", config.station.grid)
    if link_cfg.rig:
        cfg.setdefault("radio_group", link_cfg.rig)
    if link_cfg.mode:
        cfg.setdefault("mode", link_cfg.mode)
    if link_cfg.daemon_url:
        cfg["url"] = link_cfg.daemon_url
    if link_cfg.daemon_host:
        cfg["host"] = link_cfg.daemon_host
    if link_cfg.daemon_port is not None:
        cfg["port"] = link_cfg.daemon_port
    if link_cfg.daemon_command:
        cfg["command"] = list(link_cfg.daemon_command)
    return cfg


__all__ = ["HowlinkCore", "bus_event_to_sse"]
