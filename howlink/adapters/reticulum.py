"""Reticulum / LXMF adapter for HowLink.

Backends:
  - ``live``: lazily imports ``RNS`` and ``LXMF``, initializes a singleton
    ``RNS.Reticulum`` instance and an ``LXMRouter``, supports ``OPPORTUNISTIC``,
    ``DIRECT``, and ``PROPAGATED`` delivery, announces, ``FIELD_IMAGE``,
    ``FIELD_AUDIO``, ``FIELD_FILE_ATTACHMENTS``, and delivery/failed callbacks.
  - ``sim``: uses an in-process ``SimReticulumBus`` with deterministic 32-hex
    destination hashes, announces, attachments, and ``SENT`` -> ``ACKED`` or
    ``FAILED`` receipts.
"""

from __future__ import annotations

import hashlib
import mimetypes
import os
import re
import threading
import time
import uuid
from typing import Any, ClassVar

from howlink.models import (
    AdapterCapabilities,
    Direction,
    Envelope,
    EnvelopeKind,
    EnvelopeStatus,
    PeerInfo,
    RegulatoryDomain,
    SendRequest,
    SendResult,
)
from howlink.plugins import AdapterContext, LinkAdapter

_HEX32_RE = re.compile(r"^[0-9a-f]{32}$")
_RNS_LOCK = threading.Lock()
_RNS_INSTANCE: Any = None

_SIM_BUSES_LOCK = threading.Lock()
_SIM_BUSES: dict[str, "SimReticulumBus"] = {}

_AUDIO_EXT_MAP = {
    0x01: "c2",
    0x02: "c2",
    0x03: "c2",
    0x04: "c2",
    0x05: "c2",
    0x06: "c2",
    0x07: "c2",
    0x08: "c2",
    0x09: "c2",
    0x10: "opus",
    0x11: "opus",
    0x12: "opus",
    0x13: "opus",
    0x14: "opus",
    0x15: "opus",
    0x16: "opus",
    0x17: "opus",
    0x18: "opus",
    0x19: "opus",
    0x1A: "opus",
    0x1B: "opus",
}


def deterministic_lxmf_hash(label: str) -> str:
    """Return a deterministic 32-char lowercase hex Reticulum-style hash."""
    return hashlib.sha256(str(label).encode("utf-8")).hexdigest()[:32]


def normalize_lxmf_hash(value: str) -> str:
    """Normalize a 32-hex destination hash (strips angle brackets / 0x / spaces)."""
    cleaned = str(value or "").strip().lower()
    if cleaned.startswith("<") and cleaned.endswith(">"):
        cleaned = cleaned[1:-1].strip()
    if cleaned.startswith("0x"):
        cleaned = cleaned[2:]
    cleaned = cleaned.replace(" ", "").replace(":", "")
    if not _HEX32_RE.match(cleaned):
        raise ValueError(f"invalid LXMF destination hash: {value!r}")
    return cleaned


def _get_sim_bus(name: str = "default") -> "SimReticulumBus":
    with _SIM_BUSES_LOCK:
        bus = _SIM_BUSES.get(name)
        if bus is None:
            bus = SimReticulumBus(name=name)
            _SIM_BUSES[name] = bus
        return bus


def _parse_regulatory_domain(raw: Any) -> RegulatoryDomain:
    if isinstance(raw, RegulatoryDomain):
        return raw
    if isinstance(raw, str):
        try:
            return RegulatoryDomain(raw.strip().lower())
        except ValueError:
            pass
    return RegulatoryDomain.UNKNOWN


def _ext_from_filename(filename: str, fallback: str) -> str:
    ext = os.path.splitext(filename or "")[1].lstrip(".").lower()
    return ext or fallback


def _mime_for_image_ext(ext: str) -> str:
    clean = ext.lstrip(".").lower()
    if clean == "jpg":
        clean = "jpeg"
    return f"image/{clean}" if clean else "image/png"


def _mime_for_audio_spec(spec: Any) -> tuple[str, str]:
    if isinstance(spec, int):
        ext = _AUDIO_EXT_MAP.get(spec, "bin")
    else:
        ext = str(spec or "wav").lstrip(".").lower()
    if ext == "opus":
        return "audio/ogg", "opus"
    if ext == "wav":
        return "audio/wav", "wav"
    if ext == "mp3":
        return "audio/mpeg", "mp3"
    if ext == "c2":
        return "application/octet-stream", "c2"
    return mimetypes.guess_type(f"a.{ext}")[0] or "audio/octet-stream", ext or "bin"


class SimReticulumBus:
    """In-process Reticulum/LXMF bus for deterministic testing without RNS."""

    def __init__(self, name: str = "default") -> None:
        self.name = name
        self._lock = threading.RLock()
        self._nodes: dict[str, "ReticulumAdapter"] = {}
        self._fail_hashes: set[str] = set()
        self._hops: dict[tuple[str, str], int] = {}

    def register(self, dest_hash: str, adapter: "ReticulumAdapter") -> None:
        h = normalize_lxmf_hash(dest_hash)
        with self._lock:
            self._nodes[h] = adapter

    def unregister(self, dest_hash: str) -> None:
        with self._lock:
            self._nodes.pop(dest_hash, None)

    def set_fail(self, dest_hash: str, fail: bool = True) -> None:
        h = normalize_lxmf_hash(dest_hash)
        with self._lock:
            if fail:
                self._fail_hashes.add(h)
            else:
                self._fail_hashes.discard(h)

    def set_hops(self, src_hash: str, dst_hash: str, hops: int) -> None:
        with self._lock:
            self._hops[(normalize_lxmf_hash(src_hash), normalize_lxmf_hash(dst_hash))] = int(hops)

    def list_peers(self) -> list[str]:
        with self._lock:
            return sorted(self._nodes.keys())

    def announce(self, sender_hash: str, display_name: str, hops: int = 1) -> None:
        src = normalize_lxmf_hash(sender_hash)
        with self._lock:
            targets = [(h, ad) for h, ad in self._nodes.items() if h != src]
            hop_map = dict(self._hops)
        for dst_h, target in targets:
            target._on_announce_peer(
                src,
                display_name,
                hops=hop_map.get((src, dst_h), hops),
            )

    def send(
        self,
        sender: "ReticulumAdapter",
        src_hash: str,
        dst_hash: str,
        *,
        envelope_id: str,
        msg_id: str,
        text: str,
        title: str = "",
        fields: dict[str, Any] | None = None,
        delivery_mode: str = "direct",
        delay_s: float = 0.02,
        fail_unknown: bool = True,
        async_dispatch: bool = True,
    ) -> None:
        src = normalize_lxmf_hash(src_hash)
        dst = normalize_lxmf_hash(dst_hash)
        fld = dict(fields or {})
        with self._lock:
            forced_fail = dst in self._fail_hashes

        def _deliver() -> None:
            if delay_s > 0:
                time.sleep(delay_s)
            with self._lock:
                target = self._nodes.get(dst)
                hops = self._hops.get((src, dst), 1)
            if forced_fail or (target is None and fail_unknown):
                reason = "forced failure" if forced_fail else f"unknown destination {dst}"
                sender._on_delivery_failed(msg_id, envelope_id, reason)
                return
            if target is not None:
                target._ingest_normalized_message(
                    src_hash=src,
                    dst_hash=dst,
                    msg_id=msg_id,
                    title=title,
                    text=text,
                    fields=fld,
                    delivery_mode=delivery_mode,
                    hops=hops,
                )
            sender._on_delivery_acked(msg_id, envelope_id, delivery_mode)

        if async_dispatch:
            threading.Thread(
                target=_deliver, name=f"lxmf-sim-{msg_id[:8]}", daemon=True
            ).start()
        else:
            _deliver()


class ReticulumAdapter(LinkAdapter):
    """LinkAdapter for Reticulum LXMF (live RNS/LXMF or in-process sim)."""

    kind: ClassVar[str] = "lxmf"
    display_name: ClassVar[str] = "Reticulum / LXMF"

    def __init__(self, link_id: str, config: dict, ctx: AdapterContext) -> None:
        super().__init__(link_id, config, ctx)
        self.backend = str(config.get("backend") or config.get("mode") or "live").strip().lower()
        if self.backend not in ("live", "sim"):
            raise ValueError(f"unsupported reticulum backend: {self.backend!r}")

        self.node_display_name = str(config.get("display_name") or link_id)
        self.delivery_mode = str(config.get("delivery_mode") or "direct").strip().lower()
        if self.delivery_mode not in ("opportunistic", "direct", "propagated"):
            self.delivery_mode = "direct"

        self.storage_path = os.path.expanduser(
            str(config.get("storage_path") or f"~/.howlink/reticulum/{link_id}")
        )
        self.identity_path = os.path.expanduser(
            str(config.get("identity_path") or os.path.join(self.storage_path, "identity"))
        )
        self.config_dir = (
            os.path.expanduser(str(config["config_dir"])) if config.get("config_dir") else None
        )
        self.propagation_node = config.get("propagation_node")
        self.stamp_cost = config.get("stamp_cost")
        self.path_timeout_s = float(config.get("path_timeout_s", 5.0))
        self.regulatory_domain = _parse_regulatory_domain(config.get("regulatory_domain"))
        self.radio_group = str(config.get("radio_group") or "independent")
        self.half_duplex_rf = bool(config.get("half_duplex_rf", False))

        # Sim settings
        self._sim_bus: SimReticulumBus | None = config.get("sim_bus")
        self._sim_bus_name = str(config.get("sim_bus_name") or "default")
        self._sim_delay_s = float(config.get("sim_delay_s", 0.02))
        self._sim_fail_unknown = bool(config.get("sim_fail_unknown", True))
        self._sim_async = bool(config.get("sim_async", True))
        self._sim_auto_announce = bool(config.get("sim_auto_announce", True))
        explicit_addr = config.get("address")
        self.address = (
            normalize_lxmf_hash(str(explicit_addr))
            if explicit_addr
            else deterministic_lxmf_hash(f"{link_id}:{self.node_display_name}")
        )

        # Runtime state
        self._lock = threading.RLock()
        self._running = False
        self._last_error = ""
        self._msg_to_env: dict[str, str] = {}
        self._tx_count = 0
        self._rx_count = 0

        # Live RNS/LXMF handles
        self._rns: Any = None
        self._lxmf: Any = None
        self._identity: Any = None
        self._router: Any = None
        self._dest: Any = None
        self._announce_handler: Any = None

    # -- lifecycle -------------------------------------------------------

    def start(self) -> None:
        with self._lock:
            if self._running:
                return
            self._last_error = ""

        try:
            if self.backend == "sim":
                self._start_sim()
            else:
                self._start_live()
        except Exception as exc:
            with self._lock:
                self._running = False
                self._last_error = str(exc)
            self.ctx.emit_link_state("error", mode=self.delivery_mode, detail=str(exc))
            raise

    def stop(self) -> None:
        with self._lock:
            self._running = False
            sim_bus = self._sim_bus if self.backend == "sim" else None
            rns = self._rns
            handler = self._announce_handler
            self._announce_handler = None
            router = self._router
            self._router = None
            self._dest = None

        if sim_bus is not None:
            sim_bus.unregister(self.address)
        if rns is not None and handler is not None:
            try:
                rns.Transport.deregister_announce_handler(handler)
            except Exception:
                pass
        if router is not None and hasattr(router, "exit_handler"):
            try:
                router.exit_handler()
            except Exception:
                pass
        self.ctx.emit_link_state("stopped", mode=self.delivery_mode, detail=self.backend)

    def _start_sim(self) -> None:
        if self._sim_bus is None:
            self._sim_bus = _get_sim_bus(self._sim_bus_name)
        self._sim_bus.register(self.address, self)
        with self._lock:
            self._running = True
        self.ctx.emit_link_state(
            "connected",
            mode=self.delivery_mode,
            detail=f"sim {self.address}",
            metrics={"address": self.address},
        )
        if self._sim_auto_announce:
            self.announce()

    def _start_live(self) -> None:
        global _RNS_INSTANCE
        try:
            import LXMF  # type: ignore
            import RNS  # type: ignore
        except ImportError as exc:
            raise RuntimeError(
                "RNS and LXMF packages are required for reticulum live backend"
            ) from exc

        os.makedirs(self.storage_path, exist_ok=True)
        with _RNS_LOCK:
            existing = None
            if hasattr(RNS.Reticulum, "get_instance"):
                existing = RNS.Reticulum.get_instance()
            if existing is not None:
                _RNS_INSTANCE = existing
            elif _RNS_INSTANCE is None:
                _RNS_INSTANCE = RNS.Reticulum(configdir=self.config_dir)

        if os.path.isfile(self.identity_path):
            identity = RNS.Identity.from_file(self.identity_path)
            if identity is None:
                raise RuntimeError(f"failed to load RNS identity from {self.identity_path}")
        else:
            identity = RNS.Identity()
            os.makedirs(os.path.dirname(self.identity_path), exist_ok=True)
            identity.to_file(self.identity_path)

        router = LXMF.LXMRouter(identity=identity, storagepath=self.storage_path)
        if self.propagation_node:
            prop_hex = normalize_lxmf_hash(str(self.propagation_node))
            router.set_outbound_propagation_node(bytes.fromhex(prop_hex))

        reg_kwargs: dict[str, Any] = {"display_name": self.node_display_name}
        if self.stamp_cost is not None:
            reg_kwargs["stamp_cost"] = int(self.stamp_cost)
        dest = router.register_delivery_identity(identity, **reg_kwargs)
        router.register_delivery_callback(self._on_live_lxmf_message)

        adapter = self

        class _AnnounceHandler:
            aspect_filter = "lxmf.delivery"

            def received_announce(
                self,
                destination_hash: bytes,
                announced_identity: Any,
                app_data: bytes | None,
            ) -> None:
                try:
                    hex_hash = destination_hash.hex()
                    name = ""
                    if app_data:
                        if hasattr(LXMF, "display_name_from_app_data"):
                            name = str(LXMF.display_name_from_app_data(app_data) or "")
                        else:
                            name = app_data.decode("utf-8", errors="ignore").strip()
                    hops = None
                    try:
                        raw_hops = RNS.Transport.hops_to(destination_hash)
                        if raw_hops is not None and raw_hops < 128:
                            hops = int(raw_hops)
                    except Exception:
                        pass
                    adapter._on_announce_peer(hex_hash, name or hex_hash[:8], hops=hops)
                except Exception as exc:
                    with adapter._lock:
                        adapter._last_error = f"announce handler error: {exc}"

        handler = _AnnounceHandler()
        RNS.Transport.register_announce_handler(handler)

        with self._lock:
            self._rns = RNS
            self._lxmf = LXMF
            self._identity = identity
            self._router = router
            self._dest = dest
            self._announce_handler = handler
            self.address = dest.hash.hex()
            self._running = True

        self.ctx.emit_link_state(
            "connected",
            mode=self.delivery_mode,
            detail=f"live {self.address}",
            metrics={"address": self.address},
        )

    # -- LinkAdapter interface -------------------------------------------

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            kinds=frozenset(
                {
                    EnvelopeKind.TEXT,
                    EnvelopeKind.VOICE,
                    EnvelopeKind.FILE,
                    EnvelopeKind.IMAGE,
                    EnvelopeKind.POSITION,
                }
            ),
            max_text_bytes=None,
            max_file_bytes=None,
            max_audio_s=None,
            supports_ack=True,
            supports_store_forward=True,
            supports_broadcast=False,
            supports_direct=True,
            supports_encryption=True,
            encryption_active=True,
            regulatory_domain=self.regulatory_domain,
            half_duplex_rf=self.half_duplex_rf,
            radio_group=self.radio_group,
            modes=("direct", "opportunistic", "propagated"),
        )

    def send(self, req: SendRequest) -> SendResult:
        with self._lock:
            if not self._running:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="reticulum adapter not running"
                )

        try:
            dst_hash = normalize_lxmf_hash(req.recipient)
        except ValueError as exc:
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        desired_mode = str(req.mode or self.delivery_mode).strip().lower()
        if desired_mode not in ("opportunistic", "direct", "propagated"):
            desired_mode = self.delivery_mode

        title = str((req.meta or {}).get("title") or "")
        text = req.text
        if req.kind == EnvelopeKind.POSITION and not text:
            if req.lat is None or req.lon is None:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="position requires lat and lon"
                )
            alt = f", alt {req.alt_m:.1f}m" if req.alt_m is not None else ""
            text = f"{req.lat:.6f}, {req.lon:.6f}{alt}"

        if req.kind not in (
            EnvelopeKind.TEXT,
            EnvelopeKind.VOICE,
            EnvelopeKind.FILE,
            EnvelopeKind.IMAGE,
            EnvelopeKind.POSITION,
        ):
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error=f"lxmf does not support kind {req.kind}",
            )

        if self.backend == "sim":
            return self._send_sim(req, dst_hash, desired_mode, title, text)
        return self._send_live(req, dst_hash, desired_mode, title, text)

    def _send_sim(
        self,
        req: SendRequest,
        dst_hash: str,
        desired_mode: str,
        title: str,
        text: str,
    ) -> SendResult:
        assert self._sim_bus is not None
        fields: dict[str, Any] = {}
        if req.kind == EnvelopeKind.IMAGE:
            if not req.payload:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="empty image payload"
                )
            ext = _ext_from_filename(req.filename, "png")
            fields["image"] = [ext, req.payload]
        elif req.kind == EnvelopeKind.VOICE:
            if not req.payload:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="empty voice payload"
                )
            ext = _ext_from_filename(req.filename, "wav")
            fields["audio"] = [ext, req.payload]
        elif req.kind == EnvelopeKind.FILE:
            if not req.payload:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="empty file payload"
                )
            fname = os.path.basename(req.filename or "payload.bin")
            fields["file_attachments"] = [[fname, req.payload]]
        elif req.kind == EnvelopeKind.POSITION:
            fields["position"] = {
                "lat": req.lat,
                "lon": req.lon,
                "alt_m": req.alt_m,
            }

        msg_id = hashlib.sha256(
            f"{self.address}:{dst_hash}:{req.envelope_id}:{time.time_ns()}".encode("utf-8")
        ).hexdigest()[:32]
        with self._lock:
            self._msg_to_env[msg_id] = req.envelope_id
            self._tx_count += 1

        self._sim_bus.send(
            self,
            self.address,
            dst_hash,
            envelope_id=req.envelope_id,
            msg_id=msg_id,
            text=text,
            title=title,
            fields=fields,
            delivery_mode=desired_mode,
            delay_s=self._sim_delay_s,
            fail_unknown=self._sim_fail_unknown,
            async_dispatch=self._sim_async,
        )
        return SendResult(
            ok=True,
            transport_id=msg_id,
            status=EnvelopeStatus.SENT,
            rf_meta={"msg_id": msg_id, "delivery_mode": desired_mode, "dst": dst_hash},
        )

    def _send_live(
        self,
        req: SendRequest,
        dst_hash: str,
        desired_mode: str,
        title: str,
        text: str,
    ) -> SendResult:
        RNS = self._rns
        LXMF = self._lxmf
        router = self._router
        src_dest = self._dest
        if RNS is None or LXMF is None or router is None or src_dest is None:
            return SendResult(
                ok=False, status=EnvelopeStatus.FAILED, error="live LXMF stack not initialized"
            )

        dst_bytes = bytes.fromhex(dst_hash)
        recip_identity = RNS.Identity.recall(dst_bytes)
        if recip_identity is None:
            if not RNS.Transport.has_path(dst_bytes):
                RNS.Transport.request_path(dst_bytes)
            deadline = time.monotonic() + self.path_timeout_s
            while recip_identity is None and time.monotonic() < deadline:
                time.sleep(0.1)
                recip_identity = RNS.Identity.recall(dst_bytes)
        if recip_identity is None:
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error=f"no known identity/path for {dst_hash}",
            )

        mode_const = {
            "opportunistic": LXMF.LXMessage.OPPORTUNISTIC,
            "direct": LXMF.LXMessage.DIRECT,
            "propagated": LXMF.LXMessage.PROPAGATED,
        }[desired_mode]

        fields: dict[Any, Any] = {}
        if req.kind == EnvelopeKind.IMAGE:
            if not req.payload:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="empty image payload"
                )
            ext = _ext_from_filename(req.filename, "png")
            fields[LXMF.FIELD_IMAGE] = [ext, req.payload]
        elif req.kind == EnvelopeKind.VOICE:
            if not req.payload:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="empty voice payload"
                )
            ext = _ext_from_filename(req.filename, "wav")
            fields[LXMF.FIELD_AUDIO] = [ext, req.payload]
        elif req.kind == EnvelopeKind.FILE:
            if not req.payload:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="empty file payload"
                )
            fname = os.path.basename(req.filename or "payload.bin")
            fields[LXMF.FIELD_FILE_ATTACHMENTS] = [[fname, req.payload]]

        try:
            dst_dest = RNS.Destination(
                recip_identity,
                RNS.Destination.OUT,
                RNS.Destination.SINGLE,
                "lxmf",
                "delivery",
            )
            lxm = LXMF.LXMessage(
                dst_dest,
                src_dest,
                text,
                title=title,
                fields=fields or None,
                desired_method=mode_const,
            )
            lxm.pack()
            msg_id = lxm.hash.hex() if getattr(lxm, "hash", None) else uuid.uuid4().hex
            with self._lock:
                self._msg_to_env[msg_id] = req.envelope_id
                self._tx_count += 1

            def _delivered(msg: Any) -> None:
                mid = msg.hash.hex() if getattr(msg, "hash", None) else msg_id
                self._on_delivery_acked(mid, req.envelope_id, desired_mode)

            def _failed(msg: Any) -> None:
                mid = msg.hash.hex() if getattr(msg, "hash", None) else msg_id
                self._on_delivery_failed(mid, req.envelope_id, "lxmf delivery failed")

            lxm.register_delivery_callback(_delivered)
            lxm.register_failed_callback(_failed)
            router.handle_outbound(lxm)
            return SendResult(
                ok=True,
                transport_id=msg_id,
                status=EnvelopeStatus.SENT,
                rf_meta={"msg_id": msg_id, "delivery_mode": desired_mode, "dst": dst_hash},
            )
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

    def announce(self) -> SendResult:
        if self.backend == "sim":
            if self._sim_bus is None:
                return SendResult(
                    ok=False,
                    status=EnvelopeStatus.FAILED,
                    error="sim bus not initialized",
                )
            self._sim_bus.announce(self.address, self.node_display_name)
            return SendResult(
                ok=True,
                status=EnvelopeStatus.SENT,
                rf_meta={"backend": "sim", "address": self.address},
            )
        router = self._router
        dest = self._dest
        if router is not None and dest is not None:
            if hasattr(router, "announce"):
                router.announce(dest.hash)
                return SendResult(
                    ok=True,
                    status=EnvelopeStatus.SENT,
                    rf_meta={"backend": "live", "address": self.address},
                )
            if hasattr(dest, "announce"):
                dest.announce()
                return SendResult(
                    ok=True,
                    status=EnvelopeStatus.SENT,
                    rf_meta={"backend": "live", "address": self.address},
                )
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error="live LXMF router does not support announce",
            )
        return SendResult(
            ok=False,
            status=EnvelopeStatus.FAILED,
            error="reticulum adapter not running",
        )

    def set_mode(self, mode: str) -> str:
        clean = str(mode).strip().lower()
        if clean not in ("opportunistic", "direct", "propagated"):
            raise ValueError(f"unsupported LXMF delivery mode: {mode!r}")
        self.delivery_mode = clean
        return self.delivery_mode

    def health(self) -> dict:
        with self._lock:
            return {
                "ok": self._running,
                "backend": self.backend,
                "address": self.address,
                "delivery_mode": self.delivery_mode,
                "running": self._running,
                "tx_count": self._tx_count,
                "rx_count": self._rx_count,
                "last_error": self._last_error,
            }

    # -- callbacks & inbound decoding ------------------------------------

    def _on_announce_peer(
        self, src_hash: str, display_name: str, hops: int | None = None
    ) -> None:
        peer = PeerInfo(
            link_id=self.link_id,
            link_kind=self.kind,
            address=src_hash,
            display_name=display_name or src_hash[:8],
            hops=hops,
            last_seen=time.time(),
            meta={},
        )
        self.ctx.emit_peer(peer)

    def _on_delivery_acked(self, msg_id: str, env_id: str, delivery_mode: str) -> None:
        with self._lock:
            mapped = self._msg_to_env.pop(msg_id, env_id)
        self.ctx.update_status(
            mapped,
            EnvelopeStatus.ACKED,
            detail=f"delivered ({delivery_mode})",
            rf_meta={"msg_id": msg_id, "delivery_mode": delivery_mode},
        )

    def _on_delivery_failed(self, msg_id: str, env_id: str, reason: str) -> None:
        with self._lock:
            mapped = self._msg_to_env.pop(msg_id, env_id)
            self._last_error = reason
        self.ctx.update_status(
            mapped,
            EnvelopeStatus.FAILED,
            detail=reason,
            rf_meta={"msg_id": msg_id},
        )

    def _on_live_lxmf_message(self, message: Any) -> None:
        LXMF = self._lxmf
        RNS = self._rns
        try:
            src_bytes = getattr(message, "source_hash", None)
            if src_bytes is None and getattr(message, "source", None) is not None:
                src_bytes = message.source.hash
            src_hash = src_bytes.hex() if isinstance(src_bytes, (bytes, bytearray)) else ""
            dst_bytes = getattr(message, "destination_hash", None) or b""
            dst_hash = dst_bytes.hex() if isinstance(dst_bytes, (bytes, bytearray)) else self.address
            msg_hash = getattr(message, "hash", None)
            msg_id = msg_hash.hex() if isinstance(msg_hash, (bytes, bytearray)) else uuid.uuid4().hex
            title = (
                message.title_as_string()
                if hasattr(message, "title_as_string")
                else ""
            )
            text = (
                message.content_as_string()
                if hasattr(message, "content_as_string")
                else ""
            )
            raw_fields = getattr(message, "fields", None) or {}
            norm_fields: dict[str, Any] = {}
            if LXMF is not None and isinstance(raw_fields, dict):
                if LXMF.FIELD_IMAGE in raw_fields:
                    norm_fields["image"] = raw_fields[LXMF.FIELD_IMAGE]
                if LXMF.FIELD_AUDIO in raw_fields:
                    norm_fields["audio"] = raw_fields[LXMF.FIELD_AUDIO]
                if LXMF.FIELD_FILE_ATTACHMENTS in raw_fields:
                    norm_fields["file_attachments"] = raw_fields[LXMF.FIELD_FILE_ATTACHMENTS]

            hops = None
            if RNS is not None and isinstance(src_bytes, (bytes, bytearray)):
                try:
                    raw_hops = RNS.Transport.hops_to(src_bytes)
                    if raw_hops is not None and raw_hops < 128:
                        hops = int(raw_hops)
                except Exception:
                    pass

            method_name = self.delivery_mode
            if LXMF is not None:
                m_val = getattr(message, "method", None)
                method_name = {
                    LXMF.LXMessage.OPPORTUNISTIC: "opportunistic",
                    LXMF.LXMessage.DIRECT: "direct",
                    LXMF.LXMessage.PROPAGATED: "propagated",
                }.get(m_val, self.delivery_mode)

            self._ingest_normalized_message(
                src_hash=src_hash or deterministic_lxmf_hash("unknown"),
                dst_hash=dst_hash,
                msg_id=msg_id,
                title=title or "",
                text=text or "",
                fields=norm_fields,
                delivery_mode=method_name,
                hops=hops,
            )
        except Exception as exc:
            with self._lock:
                self._last_error = f"rx lxmf error: {exc}"

    def _ingest_normalized_message(
        self,
        *,
        src_hash: str,
        dst_hash: str,
        msg_id: str,
        title: str,
        text: str,
        fields: dict[str, Any],
        delivery_mode: str,
        hops: int | None,
    ) -> None:
        with self._lock:
            self._rx_count += 1
        rf_meta: dict[str, Any] = {"msg_id": msg_id, "delivery_mode": delivery_mode}
        if hops is not None:
            rf_meta["hops"] = hops
        raw_meta: dict[str, Any] = {"title": title} if title else {}

        emitted = False

        if "image" in fields and isinstance(fields["image"], (list, tuple)) and len(fields["image"]) >= 2:
            ext, data = fields["image"][0], fields["image"][1]
            if isinstance(data, (bytes, bytearray)):
                ext_str = str(ext or "png").lstrip(".").lower()
                art = self.ctx.store_artifact(
                    bytes(data),
                    "image",
                    _mime_for_image_ext(ext_str),
                    f"lxmf-{msg_id[:8]}.{ext_str}",
                    meta={"msg_id": msg_id, "sender": src_hash},
                )
                self._emit_rx_envelope(
                    src_hash=src_hash,
                    dst_hash=dst_hash,
                    mode=delivery_mode,
                    kind=EnvelopeKind.IMAGE,
                    text=text,
                    artifact_id=art.id,
                    rf_meta=rf_meta,
                    raw_meta=raw_meta,
                )
                emitted = True

        if "audio" in fields and isinstance(fields["audio"], (list, tuple)) and len(fields["audio"]) >= 2:
            spec, data = fields["audio"][0], fields["audio"][1]
            if isinstance(data, (bytes, bytearray)):
                mime, ext_str = _mime_for_audio_spec(spec)
                art = self.ctx.store_artifact(
                    bytes(data),
                    "voice",
                    mime,
                    f"lxmf-{msg_id[:8]}.{ext_str}",
                    meta={"msg_id": msg_id, "sender": src_hash, "audio_spec": spec},
                )
                self._emit_rx_envelope(
                    src_hash=src_hash,
                    dst_hash=dst_hash,
                    mode=delivery_mode,
                    kind=EnvelopeKind.VOICE,
                    text="" if emitted else text,
                    artifact_id=art.id,
                    rf_meta=rf_meta,
                    raw_meta=raw_meta,
                )
                emitted = True

        if "file_attachments" in fields and isinstance(fields["file_attachments"], (list, tuple)):
            for item in fields["file_attachments"]:
                if not isinstance(item, (list, tuple)) or len(item) < 2:
                    continue
                fname = os.path.basename(str(item[0] or f"lxmf-{msg_id[:8]}.bin"))
                data = item[1]
                if not isinstance(data, (bytes, bytearray)):
                    continue
                mime = mimetypes.guess_type(fname)[0] or "application/octet-stream"
                art = self.ctx.store_artifact(
                    bytes(data),
                    "file",
                    mime,
                    fname,
                    meta={"msg_id": msg_id, "sender": src_hash},
                )
                self._emit_rx_envelope(
                    src_hash=src_hash,
                    dst_hash=dst_hash,
                    mode=delivery_mode,
                    kind=EnvelopeKind.FILE,
                    text=fname if emitted else (text or fname),
                    artifact_id=art.id,
                    rf_meta=rf_meta,
                    raw_meta=raw_meta,
                )
                emitted = True

        if not emitted and "position" in fields and isinstance(fields["position"], dict):
            pos = fields["position"]
            self._emit_rx_envelope(
                src_hash=src_hash,
                dst_hash=dst_hash,
                mode=delivery_mode,
                kind=EnvelopeKind.POSITION,
                text=text,
                artifact_id=None,
                rf_meta={**rf_meta, **pos},
                raw_meta=raw_meta,
            )
            emitted = True

        if not emitted:
            self._emit_rx_envelope(
                src_hash=src_hash,
                dst_hash=dst_hash,
                mode=delivery_mode,
                kind=EnvelopeKind.TEXT,
                text=text,
                artifact_id=None,
                rf_meta=rf_meta,
                raw_meta=raw_meta,
            )

    def _emit_rx_envelope(
        self,
        *,
        src_hash: str,
        dst_hash: str,
        mode: str,
        kind: EnvelopeKind,
        text: str,
        artifact_id: str | None,
        rf_meta: dict[str, Any],
        raw_meta: dict[str, Any],
    ) -> None:
        env = Envelope(
            id=uuid.uuid4().hex,
            ts=time.time(),
            direction=Direction.RX,
            contact_id=f"{self.link_id}:{src_hash}",
            sender=src_hash,
            recipient=dst_hash,
            link_id=self.link_id,
            link_kind=self.kind,
            mode=mode,
            kind=kind,
            text=text,
            artifact_id=artifact_id,
            status=EnvelopeStatus.RX,
            rf_meta=rf_meta,
            thread_key=f"{self.link_id}:{src_hash}",
            raw_meta=raw_meta,
        )
        self.ctx.emit_rx(env)


LxmfAdapter = ReticulumAdapter
