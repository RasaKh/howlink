"""Meshtastic LoRa mesh adapter for HowLink.

Backends:
  - ``serial``: connects via lazy ``meshtastic.serial_interface`` + ``pubsub``.
  - ``tcp``: connects via lazy ``meshtastic.tcp_interface`` + ``pubsub``.
  - ``sim``: uses an in-process ``SimMeshtasticBus`` enforcing channel
    isolation, the 200-byte UTF-8 budget, ``POSITION_APP``, telemetry, and
    ``ROUTING_APP`` ACK/NAK packets.
"""

from __future__ import annotations

import hashlib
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

MESHTASTIC_MAX_UTF8_BYTES = 200
_MAX_EARLY_ROUTING = 256

_HEX8_RE = re.compile(r"^[0-9a-f]{8}$")
_SIM_BUSES_LOCK = threading.Lock()
_SIM_BUSES: dict[str, "SimMeshtasticBus"] = {}


def normalize_node_id(raw: str | int | None) -> str:
    """Normalize a Meshtastic node identifier to ``!a1b2c3d4`` or ``^all``."""
    if raw is None:
        return "^all"
    if isinstance(raw, bool):
        raise ValueError(f"invalid meshtastic node id: {raw!r}")
    if isinstance(raw, int):
        val = raw & 0xFFFFFFFF
        if val == 0xFFFFFFFF:
            return "^all"
        return f"!{val:08x}"
    s = str(raw).strip().lower()
    if not s or s in ("^all", "all", "broadcast", "ffffffff", "!ffffffff", "0xffffffff"):
        return "^all"
    if s.startswith("!"):
        hex_part = s[1:]
    elif s.startswith("0x"):
        hex_part = s[2:]
    else:
        hex_part = s
    if not _HEX8_RE.match(hex_part):
        raise ValueError(f"invalid meshtastic node id: {raw!r}")
    if hex_part == "ffffffff":
        return "^all"
    return f"!{hex_part}"


def deterministic_node_id(label: str) -> str:
    """Return a deterministic ``!xxxxxxxx`` node ID derived from ``label``."""
    digest = hashlib.sha256(str(label).encode("utf-8")).hexdigest()[:8]
    if digest == "ffffffff":
        digest = "fffffffe"
    return f"!{digest}"


def normalize_channel(raw: Any, default: int = 0) -> int:
    """Validate and return a Meshtastic channel index in ``0..7``."""
    val = default if raw is None else raw
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"meshtastic channel must be an integer 0..7, got {val!r}")
    if not (0 <= val <= 7):
        raise ValueError(f"meshtastic channel out of range (0..7): {val}")
    return val


def _slice_by_utf8_bytes(text: str, max_bytes: int) -> tuple[str, str]:
    """Split off the longest leading prefix of ``text`` fitting in ``max_bytes`` UTF-8 bytes."""
    if max_bytes <= 0:
        raise ValueError(f"max_bytes must be positive, got {max_bytes}")
    used = 0
    idx = 0
    for ch in text:
        cb = len(ch.encode("utf-8"))
        if used + cb > max_bytes:
            break
        used += cb
        idx += 1
    if idx == 0 and text:
        raise ValueError("single UTF-8 character exceeds remaining chunk byte budget")
    return text[:idx], text[idx:]


def split_utf8_chunks(
    text: str,
    max_bytes: int = MESHTASTIC_MAX_UTF8_BYTES,
) -> list[str]:
    """Split ``text`` into UTF-8-boundary-safe chunks prefixed with ``[i/N] ``.

    If ``text`` already fits within ``max_bytes`` UTF-8 bytes, returns ``[text]``.
    """
    raw_len = len(text.encode("utf-8"))
    if raw_len <= max_bytes:
        return [text]

    # Estimate total chunks, then refine until actual count matches N.
    est_n = max(2, (raw_len // max(1, max_bytes - 6)) + 1)
    for _ in range(32):
        remaining = text
        bodies: list[str] = []
        i = 1
        while remaining:
            prefix = f"[{i}/{est_n}] "
            budget = max_bytes - len(prefix.encode("utf-8"))
            if budget < 4:
                raise ValueError(
                    f"max_bytes ({max_bytes}) too small for prefix {prefix!r}"
                )
            head, remaining = _slice_by_utf8_bytes(remaining, budget)
            bodies.append(head)
            i += 1
        actual_n = len(bodies)
        if actual_n == est_n:
            return [f"[{idx}/{actual_n}] {body}" for idx, body in enumerate(bodies, start=1)]
        if actual_n < est_n:
            # Verify whether shrinking est_n to actual_n stays within budget; otherwise keep actual_n.
            candidate = [
                f"[{idx}/{actual_n}] {body}" for idx, body in enumerate(bodies, start=1)
            ]
            if all(len(c.encode("utf-8")) <= max_bytes for c in candidate):
                return candidate
        est_n = actual_n

    raise ValueError("unable to converge on chunk count for UTF-8 split")


def _get_sim_bus(name: str = "default") -> "SimMeshtasticBus":
    with _SIM_BUSES_LOCK:
        bus = _SIM_BUSES.get(name)
        if bus is None:
            bus = SimMeshtasticBus(name=name)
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
    return RegulatoryDomain.ISM_UNLICENSED


def _compute_hops(packet: dict[str, Any]) -> int | None:
    hs = packet.get("hopStart")
    hl = packet.get("hopLimit")
    if isinstance(hs, int) and isinstance(hl, int) and hs >= hl:
        return hs - hl
    return None


class SimMeshtasticBus:
    """In-process Meshtastic RF bus enforcing channel isolation and 200 B UTF-8 budget."""

    def __init__(self, name: str = "default") -> None:
        self.name = name
        self._lock = threading.RLock()
        self._nodes: dict[str, "MeshtasticAdapter"] = {}
        self._next_pkt_id = 100
        self._nak_targets: dict[str, str] = {}

    def register(self, node_id: str, adapter: "MeshtasticAdapter") -> None:
        nid = normalize_node_id(node_id)
        if nid == "^all":
            raise ValueError("node cannot register as broadcast ^all")
        with self._lock:
            self._nodes[nid] = adapter

    def unregister(self, node_id: str) -> None:
        with self._lock:
            self._nodes.pop(node_id, None)

    def set_nak(self, node_id: str, error_reason: str | None) -> None:
        nid = normalize_node_id(node_id)
        with self._lock:
            if error_reason is None:
                self._nak_targets.pop(nid, None)
            else:
                self._nak_targets[nid] = str(error_reason)

    def alloc_packet_id(self) -> int:
        with self._lock:
            pid = self._next_pkt_id
            self._next_pkt_id += 1
            return pid

    def _targets_for(
        self, src_id: str, dst_id: str, channel: int
    ) -> list["MeshtasticAdapter"]:
        with self._lock:
            if dst_id == "^all":
                return [
                    ad
                    for nid, ad in self._nodes.items()
                    if nid != src_id and channel in ad.channels
                ]
            target = self._nodes.get(dst_id)
            if target is not None and channel in target.channels:
                return [target]
            return []

    def send_text(
        self,
        sender: "MeshtasticAdapter",
        *,
        src_id: str,
        dst_id: str,
        channel: int,
        text: str,
        want_ack: bool,
        delay_s: float = 0.01,
        fail_unknown: bool = True,
        async_dispatch: bool = True,
    ) -> int:
        ch = normalize_channel(channel)
        src = normalize_node_id(src_id)
        dst = normalize_node_id(dst_id)
        encoded = text.encode("utf-8")
        if len(encoded) > MESHTASTIC_MAX_UTF8_BYTES:
            raise ValueError(
                f"Meshtastic payload exceeds {MESHTASTIC_MAX_UTF8_BYTES} UTF-8 bytes "
                f"({len(encoded)} bytes)"
            )
        pkt_id = self.alloc_packet_id()
        with self._lock:
            nak_reason = self._nak_targets.get(dst)

        def _deliver() -> None:
            if delay_s > 0:
                time.sleep(delay_s)
            targets = self._targets_for(src, dst, ch)
            if dst != "^all" and nak_reason:
                if want_ack:
                    self._emit_routing(sender, dst, src, ch, pkt_id, nak_reason)
                return
            if dst != "^all" and not targets:
                if want_ack and fail_unknown:
                    self._emit_routing(sender, dst, src, ch, pkt_id, "NO_ROUTE")
                return

            packet = {
                "id": self.alloc_packet_id(),
                "fromId": src,
                "toId": dst,
                "channel": ch,
                "rxSnr": 6.5,
                "rxRssi": -92,
                "hopStart": 3,
                "hopLimit": 2,
                "decoded": {"portnum": "TEXT_APP", "text": text},
            }
            for target in targets:
                target._on_text_packet(packet)
            if want_ack and dst != "^all":
                self._emit_routing(sender, dst, src, ch, pkt_id, "NONE")

        if async_dispatch:
            threading.Thread(
                target=_deliver, name=f"mesh-sim-txt-{pkt_id}", daemon=True
            ).start()
        else:
            _deliver()
        return pkt_id

    def send_position(
        self,
        sender: "MeshtasticAdapter",
        *,
        src_id: str,
        dst_id: str,
        channel: int,
        lat: float,
        lon: float,
        alt_m: float | None = None,
        want_ack: bool = False,
        delay_s: float = 0.01,
        fail_unknown: bool = True,
        async_dispatch: bool = True,
    ) -> int:
        ch = normalize_channel(channel)
        src = normalize_node_id(src_id)
        dst = normalize_node_id(dst_id)
        pkt_id = self.alloc_packet_id()
        with self._lock:
            nak_reason = self._nak_targets.get(dst)

        def _deliver() -> None:
            if delay_s > 0:
                time.sleep(delay_s)
            targets = self._targets_for(src, dst, ch)
            if dst != "^all" and nak_reason:
                if want_ack:
                    self._emit_routing(sender, dst, src, ch, pkt_id, nak_reason)
                return
            if dst != "^all" and not targets:
                if want_ack and fail_unknown:
                    self._emit_routing(sender, dst, src, ch, pkt_id, "NO_ROUTE")
                return
            pos: dict[str, Any] = {
                "latitude": float(lat),
                "longitude": float(lon),
                "latitudeI": int(round(float(lat) * 1e7)),
                "longitudeI": int(round(float(lon) * 1e7)),
            }
            if alt_m is not None:
                pos["altitude"] = int(round(float(alt_m)))
            packet = {
                "id": self.alloc_packet_id(),
                "fromId": src,
                "toId": dst,
                "channel": ch,
                "rxSnr": 7.0,
                "rxRssi": -90,
                "hopStart": 3,
                "hopLimit": 3,
                "decoded": {"portnum": "POSITION_APP", "position": pos},
            }
            for target in targets:
                target._on_position_packet(packet)
            if want_ack and dst != "^all":
                self._emit_routing(sender, dst, src, ch, pkt_id, "NONE")

        if async_dispatch:
            threading.Thread(
                target=_deliver, name=f"mesh-sim-pos-{pkt_id}", daemon=True
            ).start()
        else:
            _deliver()
        return pkt_id

    def inject_telemetry(
        self,
        *,
        src_id: str,
        channel: int,
        telemetry: dict[str, Any],
        dst_id: str = "^all",
    ) -> None:
        ch = normalize_channel(channel)
        src = normalize_node_id(src_id)
        dst = normalize_node_id(dst_id)
        packet = {
            "id": self.alloc_packet_id(),
            "fromId": src,
            "toId": dst,
            "channel": ch,
            "rxSnr": 5.2,
            "rxRssi": -96,
            "hopStart": 3,
            "hopLimit": 2,
            "decoded": {"portnum": "TELEMETRY_APP", "telemetry": dict(telemetry)},
        }
        for target in self._targets_for(src, dst, ch):
            target._on_telemetry_packet(packet)

    def inject_user(
        self,
        *,
        src_id: str,
        long_name: str,
        short_name: str = "",
        hw_model: str = "SIM",
        channel: int = 0,
    ) -> None:
        ch = normalize_channel(channel)
        src = normalize_node_id(src_id)
        packet = {
            "id": self.alloc_packet_id(),
            "fromId": src,
            "toId": "^all",
            "channel": ch,
            "rxSnr": 8.0,
            "rxRssi": -88,
            "hopStart": 3,
            "hopLimit": 3,
            "decoded": {
                "portnum": "NODEINFO_APP",
                "user": {
                    "id": src,
                    "longName": long_name,
                    "shortName": short_name,
                    "hwModel": hw_model,
                },
            },
        }
        for target in self._targets_for(src, "^all", ch):
            target._on_user_packet(packet)

    def _emit_routing(
        self,
        target: "MeshtasticAdapter",
        from_id: str,
        to_id: str,
        channel: int,
        request_id: int,
        error_reason: str,
    ) -> None:
        packet = {
            "id": self.alloc_packet_id(),
            "fromId": from_id,
            "toId": to_id,
            "channel": channel,
            "decoded": {
                "portnum": "ROUTING_APP",
                "requestId": request_id,
                "routing": {"errorReason": error_reason},
            },
        }
        target._on_routing_packet(packet)


class MeshtasticAdapter(LinkAdapter):
    """LinkAdapter for Meshtastic radios (serial, tcp, or sim)."""

    kind: ClassVar[str] = "meshtastic"
    display_name: ClassVar[str] = "Meshtastic"

    def __init__(self, link_id: str, config: dict, ctx: AdapterContext) -> None:
        super().__init__(link_id, config, ctx)
        default_backend = "tcp" if config.get("host") and not config.get("port") else "serial"
        self.backend = str(config.get("backend") or config.get("mode") or default_backend).strip().lower()
        if self.backend not in ("serial", "tcp", "sim"):
            raise ValueError(f"unsupported meshtastic backend: {self.backend!r}")

        self.channel = normalize_channel(config.get("channel", 0))
        raw_channels = config.get("channels")
        if raw_channels is not None:
            self.channels: set[int] = {normalize_channel(c) for c in raw_channels}
            self.channels.add(self.channel)
        else:
            self.channels = {self.channel}

        self.overflow_policy = str(config.get("overflow_policy") or "error").strip().lower()
        if self.overflow_policy not in ("error", "split"):
            raise ValueError(
                f"unsupported overflow_policy: {self.overflow_policy!r} (use 'error' or 'split')"
            )

        self.want_ack = bool(config.get("want_ack", True))
        self.dev_path: str | None = config.get("dev_path") or config.get("serial_port")
        self.host = str(config.get("host") or "127.0.0.1")
        self.tcp_port = int(config.get("tcp_port") or config.get("port") or 4403)
        self.channel_filter = bool(config.get("channel_filter", True))
        self.regulatory_domain = _parse_regulatory_domain(config.get("regulatory_domain"))
        self.radio_group = str(config.get("radio_group") or "independent")
        self.encryption_active = bool(config.get("encryption_active", True))

        # Node identity
        if config.get("node_id"):
            self.node_id = normalize_node_id(config["node_id"])
            if self.node_id == "^all":
                raise ValueError("adapter node_id cannot be ^all")
        else:
            self.node_id = deterministic_node_id(link_id)

        # Sim settings
        self._sim_bus: SimMeshtasticBus | None = config.get("sim_bus")
        self._sim_bus_name = str(config.get("sim_bus_name") or "default")
        self._sim_delay_s = float(config.get("sim_delay_s", 0.01))
        self._sim_fail_unknown = bool(config.get("sim_fail_unknown", True))
        self._sim_async = bool(config.get("sim_async", True))

        # Runtime state
        self._lock = threading.RLock()
        self._running = False
        self._last_error = ""
        self._tx_count = 0
        self._rx_count = 0
        # pkt_id -> env_id, per-envelope expected/pending/acked sets, and early routing replies.
        self._pkt_to_env: dict[int, str] = {}
        self._env_expected: dict[str, int] = {}
        self._env_pending: dict[str, set[int]] = {}
        self._env_acked: dict[str, set[int]] = {}
        self._env_failed: set[str] = set()
        self._early_routing: dict[int, tuple[str, dict[str, Any]]] = {}

        # Live handles
        self._iface: Any = None
        self._pub: Any = None
        self._subscriptions: list[tuple[Any, str]] = []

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
            self.ctx.emit_link_state("error", mode=f"ch{self.channel}", detail=str(exc))
            raise

    def stop(self) -> None:
        with self._lock:
            self._running = False
            sim_bus = self._sim_bus if self.backend == "sim" else None
            pub = self._pub
            subs = list(self._subscriptions)
            self._subscriptions.clear()
            iface = self._iface
            self._iface = None

        if sim_bus is not None:
            sim_bus.unregister(self.node_id)
        if pub is not None:
            for fn, topic in subs:
                try:
                    pub.unsubscribe(fn, topic)
                except Exception:
                    pass
        if iface is not None:
            try:
                iface.close()
            except Exception:
                pass
        self.ctx.emit_link_state("stopped", mode=f"ch{self.channel}", detail=self.backend)

    def _start_sim(self) -> None:
        if self._sim_bus is None:
            self._sim_bus = _get_sim_bus(self._sim_bus_name)
        self._sim_bus.register(self.node_id, self)
        with self._lock:
            self._running = True
        self.ctx.emit_link_state(
            "connected",
            mode=f"ch{self.channel}",
            detail=f"sim {self.node_id}",
            metrics={"node_id": self.node_id, "channel": self.channel},
        )

    def _start_live(self) -> None:
        try:
            from pubsub import pub  # type: ignore
        except ImportError as exc:
            raise RuntimeError(
                "pypubsub package is required for meshtastic live backends"
            ) from exc

        try:
            if self.backend == "serial":
                import meshtastic.serial_interface as serial_mod  # type: ignore

                kwargs: dict[str, Any] = {}
                if self.dev_path:
                    kwargs["devPath"] = self.dev_path
                iface = serial_mod.SerialInterface(**kwargs)
            else:
                import meshtastic.tcp_interface as tcp_mod  # type: ignore

                iface = tcp_mod.TCPInterface(hostname=self.host, portNumber=self.tcp_port)
        except ImportError as exc:
            raise RuntimeError(
                "meshtastic package is required for meshtastic live backends"
            ) from exc

        subs: list[tuple[Any, str]] = [
            (self._on_text_topic, "meshtastic.receive.text"),
            (self._on_position_topic, "meshtastic.receive.position"),
            (self._on_telemetry_topic, "meshtastic.receive.telemetry"),
            (self._on_user_topic, "meshtastic.receive.user"),
            (self._on_routing_topic, "meshtastic.receive.routing"),
            (self._on_connected_topic, "meshtastic.connection.established"),
            (self._on_lost_topic, "meshtastic.connection.lost"),
        ]
        for fn, topic in subs:
            pub.subscribe(fn, topic)

        try:
            my_info = iface.getMyNodeInfo() if hasattr(iface, "getMyNodeInfo") else None
            if isinstance(my_info, dict):
                user = my_info.get("user") or {}
                if user.get("id"):
                    self.node_id = normalize_node_id(user["id"])
        except Exception:
            pass

        with self._lock:
            self._pub = pub
            self._iface = iface
            self._subscriptions = subs
            self._running = True

        self.ctx.emit_link_state(
            "connected",
            mode=f"ch{self.channel}",
            detail=f"{self.backend} {self.node_id}",
            metrics={"node_id": self.node_id, "channel": self.channel},
        )

    # -- LinkAdapter interface -------------------------------------------

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            kinds=frozenset(
                {EnvelopeKind.TEXT, EnvelopeKind.POSITION, EnvelopeKind.TELEMETRY}
            ),
            max_text_bytes=MESHTASTIC_MAX_UTF8_BYTES,
            max_file_bytes=0,
            max_audio_s=None,
            supports_ack=True,
            supports_store_forward=False,
            supports_broadcast=True,
            supports_direct=True,
            supports_encryption=True,
            encryption_active=self.encryption_active,
            regulatory_domain=self.regulatory_domain,
            half_duplex_rf=True,
            radio_group=self.radio_group,
            modes=tuple(str(i) for i in range(8)),
        )

    def send(self, req: SendRequest) -> SendResult:
        with self._lock:
            if not self._running:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="meshtastic adapter not running"
                )

        try:
            dst = normalize_node_id(req.recipient)
            ch = normalize_channel(req.channel, default=self.channel)
        except ValueError as exc:
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        if req.kind == EnvelopeKind.TEXT:
            text = req.text if req.text else req.payload.decode("utf-8", errors="replace")
            if not text:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="empty text payload"
                )
            return self._send_text(req, dst, ch, text)

        if req.kind == EnvelopeKind.POSITION:
            if req.lat is None or req.lon is None:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="position requires lat and lon"
                )
            return self._send_position(req, dst, ch)

        return SendResult(
            ok=False,
            status=EnvelopeStatus.FAILED,
            error=f"meshtastic does not support kind {req.kind}",
        )

    def _send_text(self, req: SendRequest, dst: str, ch: int, text: str) -> SendResult:
        raw_len = len(text.encode("utf-8"))
        if raw_len > MESHTASTIC_MAX_UTF8_BYTES:
            if self.overflow_policy == "error":
                return SendResult(
                    ok=False,
                    status=EnvelopeStatus.FAILED,
                    error=(
                        f"text exceeds {MESHTASTIC_MAX_UTF8_BYTES} UTF-8 bytes "
                        f"({raw_len} bytes)"
                    ),
                )
            try:
                chunks = split_utf8_chunks(text, MESHTASTIC_MAX_UTF8_BYTES)
            except ValueError as exc:
                return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))
        else:
            chunks = [text]

        want_ack = (dst != "^all") and self.want_ack
        pkt_ids: list[int] = []
        if want_ack:
            self._begin_ack_tracking(req.envelope_id, len(chunks))
        try:
            for chunk in chunks:
                if self.backend == "sim":
                    assert self._sim_bus is not None
                    pid = self._sim_bus.send_text(
                        self,
                        src_id=self.node_id,
                        dst_id=dst,
                        channel=ch,
                        text=chunk,
                        want_ack=want_ack,
                        delay_s=self._sim_delay_s,
                        fail_unknown=self._sim_fail_unknown,
                        async_dispatch=self._sim_async,
                    )
                else:
                    sent = self._iface.sendText(
                        chunk,
                        destinationId=dst,
                        channelIndex=ch,
                        wantAck=want_ack,
                    )
                    pid = int(getattr(sent, "id", 0) or (sent.get("id", 0) if isinstance(sent, dict) else 0))
                pkt_ids.append(pid)
                if want_ack:
                    if pid:
                        self._track_ack(pid, req.envelope_id)
                    else:
                        self._skip_untracked_chunk(req.envelope_id)
        except Exception as exc:
            if want_ack:
                self._clear_ack_tracking(req.envelope_id)
            with self._lock:
                self._last_error = str(exc)
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        with self._lock:
            self._tx_count += 1
        return SendResult(
            ok=True,
            transport_id=",".join(str(p) for p in pkt_ids),
            status=EnvelopeStatus.SENT,
            rf_meta={
                "packet_ids": pkt_ids,
                "chunks": len(chunks),
                "channel": ch,
                "dst": dst,
                "want_ack": want_ack,
            },
        )

    def _send_position(self, req: SendRequest, dst: str, ch: int) -> SendResult:
        want_ack = (dst != "^all") and self.want_ack
        if want_ack:
            self._begin_ack_tracking(req.envelope_id, 1)
        try:
            if self.backend == "sim":
                assert self._sim_bus is not None
                pid = self._sim_bus.send_position(
                    self,
                    src_id=self.node_id,
                    dst_id=dst,
                    channel=ch,
                    lat=float(req.lat),
                    lon=float(req.lon),
                    alt_m=req.alt_m,
                    want_ack=want_ack,
                    delay_s=self._sim_delay_s,
                    fail_unknown=self._sim_fail_unknown,
                    async_dispatch=self._sim_async,
                )
            else:
                sent = self._iface.sendPosition(
                    latitude=float(req.lat),
                    longitude=float(req.lon),
                    altitude=int(round(float(req.alt_m or 0.0))),
                    destinationId=dst,
                    channelIndex=ch,
                    wantAck=want_ack,
                )
                pid = int(getattr(sent, "id", 0) or (sent.get("id", 0) if isinstance(sent, dict) else 0))
            if want_ack:
                if pid:
                    self._track_ack(pid, req.envelope_id)
                else:
                    self._clear_ack_tracking(req.envelope_id)
        except Exception as exc:
            if want_ack:
                self._clear_ack_tracking(req.envelope_id)
            with self._lock:
                self._last_error = str(exc)
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        with self._lock:
            self._tx_count += 1
        return SendResult(
            ok=True,
            transport_id=str(pid),
            status=EnvelopeStatus.SENT,
            rf_meta={"packet_ids": [pid], "channel": ch, "dst": dst, "want_ack": want_ack},
        )

    def set_mode(self, mode: str) -> str:
        ch = normalize_channel(int(str(mode).strip().lstrip("chCH")))
        self.channel = ch
        self.channels.add(ch)
        return str(ch)

    def health(self) -> dict:
        with self._lock:
            return {
                "ok": self._running,
                "backend": self.backend,
                "node_id": self.node_id,
                "channel": self.channel,
                "channels": sorted(self.channels),
                "overflow_policy": self.overflow_policy,
                "running": self._running,
                "tx_count": self._tx_count,
                "rx_count": self._rx_count,
                "last_error": self._last_error,
            }

    # -- ACK tracking ----------------------------------------------------

    def _begin_ack_tracking(self, env_id: str, expected_chunks: int) -> None:
        with self._lock:
            self._env_expected[env_id] = max(0, int(expected_chunks))
            self._env_pending[env_id] = set()
            self._env_acked[env_id] = set()
            self._env_failed.discard(env_id)

    def _clear_ack_tracking(self, env_id: str) -> None:
        with self._lock:
            self._env_expected.pop(env_id, None)
            self._env_pending.pop(env_id, None)
            self._env_acked.pop(env_id, None)
            self._env_failed.discard(env_id)
            for p, e in list(self._pkt_to_env.items()):
                if e == env_id:
                    self._pkt_to_env.pop(p, None)

    def _skip_untracked_chunk(self, env_id: str) -> None:
        update: tuple[str, EnvelopeStatus, str, dict[str, Any], dict[str, Any]] | None = None
        with self._lock:
            if env_id in self._env_failed or env_id not in self._env_expected:
                return
            remaining = max(0, self._env_expected[env_id] - 1)
            self._env_expected[env_id] = remaining
            pending = self._env_pending.get(env_id)
            acked = self._env_acked.get(env_id) or set()
            if remaining == 0:
                self._env_expected.pop(env_id, None)
                self._env_pending.pop(env_id, None)
                self._env_acked.pop(env_id, None)
            elif len(acked) >= remaining and not pending:
                self._env_expected.pop(env_id, None)
                self._env_pending.pop(env_id, None)
                self._env_acked.pop(env_id, None)
                update = (env_id, EnvelopeStatus.ACKED, "routing ACK", {}, {})
        if update is not None:
            self._emit_routing_update(update)

    def _track_ack(self, pkt_id: int, env_id: str) -> None:
        update: tuple[str, EnvelopeStatus, str, dict[str, Any], dict[str, Any]] | None = None
        with self._lock:
            early = self._early_routing.pop(pkt_id, None)
            if env_id in self._env_failed:
                return
            self._pkt_to_env[pkt_id] = env_id
            self._env_pending.setdefault(env_id, set()).add(pkt_id)
            if early is not None:
                reason, raw_packet = early
                update = self._apply_routing_locked(pkt_id, env_id, reason, raw_packet)
        if update is not None:
            self._emit_routing_update(update)

    def _apply_routing_locked(
        self,
        pkt_id: int,
        env_id: str,
        reason: str,
        packet: dict[str, Any],
    ) -> tuple[str, EnvelopeStatus, str, dict[str, Any], dict[str, Any]] | None:
        self._pkt_to_env.pop(pkt_id, None)
        pending = self._env_pending.get(env_id)
        if pending is not None:
            pending.discard(pkt_id)
        if reason != "NONE":
            self._env_failed.add(env_id)
            self._env_pending.pop(env_id, None)
            self._env_expected.pop(env_id, None)
            self._env_acked.pop(env_id, None)
            for p, e in list(self._pkt_to_env.items()):
                if e == env_id:
                    self._pkt_to_env.pop(p, None)
            self._last_error = f"routing NAK: {reason}"
            return (
                env_id,
                EnvelopeStatus.FAILED,
                f"routing NAK: {reason}",
                {"request_id": pkt_id, "error_reason": reason},
                dict(packet),
            )
        if env_id in self._env_failed:
            return None
        acked = self._env_acked.setdefault(env_id, set())
        acked.add(pkt_id)
        expected = self._env_expected.get(env_id, 0)
        if expected > 0 and len(acked) >= expected and not pending:
            self._env_pending.pop(env_id, None)
            self._env_expected.pop(env_id, None)
            self._env_acked.pop(env_id, None)
            return (
                env_id,
                EnvelopeStatus.ACKED,
                "routing ACK",
                {"request_id": pkt_id, "error_reason": reason},
                dict(packet),
            )
        return None

    def _emit_routing_update(
        self, update: tuple[str, EnvelopeStatus, str, dict[str, Any], dict[str, Any]]
    ) -> None:
        env_id, status, detail, rf_meta, raw_meta = update
        self.ctx.update_status(
            env_id,
            status,
            detail=detail,
            rf_meta=rf_meta,
            raw_meta=raw_meta,
        )

    # -- pubsub wrappers -------------------------------------------------

    def _on_text_topic(self, packet: dict[str, Any], interface: Any = None) -> None:
        self._on_text_packet(packet)

    def _on_position_topic(self, packet: dict[str, Any], interface: Any = None) -> None:
        self._on_position_packet(packet)

    def _on_telemetry_topic(self, packet: dict[str, Any], interface: Any = None) -> None:
        self._on_telemetry_packet(packet)

    def _on_user_topic(self, packet: dict[str, Any], interface: Any = None) -> None:
        self._on_user_packet(packet)

    def _on_routing_topic(self, packet: dict[str, Any], interface: Any = None) -> None:
        self._on_routing_packet(packet)

    def _on_connected_topic(self, interface: Any = None, topic: Any = None) -> None:
        self.ctx.emit_link_state("connected", mode=f"ch{self.channel}", detail=self.backend)

    def _on_lost_topic(self, interface: Any = None, topic: Any = None) -> None:
        self.ctx.emit_link_state("disconnected", mode=f"ch{self.channel}", detail=self.backend)

    # -- packet handlers -------------------------------------------------

    def _accept_channel(self, packet: dict[str, Any]) -> int | None:
        ch = int(packet.get("channel") or 0)
        if self.channel_filter and ch not in self.channels:
            return None
        return ch

    def _safe_sender(self, packet: dict[str, Any]) -> str:
        raw = packet.get("fromId")
        if raw is None:
            raw = packet.get("from")
        try:
            return normalize_node_id(raw)
        except ValueError:
            return str(raw or "unknown")

    def _safe_recipient(self, packet: dict[str, Any]) -> str:
        raw = packet.get("toId")
        if raw is None:
            raw = packet.get("to")
        try:
            return normalize_node_id(raw)
        except ValueError:
            return "^all"

    def _on_text_packet(self, packet: dict[str, Any]) -> None:
        try:
            ch = self._accept_channel(packet)
            if ch is None:
                return
            decoded = packet.get("decoded") or {}
            text = decoded.get("text")
            if text is None:
                payload = decoded.get("payload")
                text = payload.decode("utf-8", errors="replace") if isinstance(payload, (bytes, bytearray)) else ""
            sender = self._safe_sender(packet)
            dst = self._safe_recipient(packet)
            rf_meta = {
                "packet_id": packet.get("id"),
                "channel": ch,
                "snr_db": packet.get("rxSnr"),
                "rssi_dbm": packet.get("rxRssi"),
                "hops": _compute_hops(packet),
            }
            thread_key = (
                f"{self.link_id}:ch{ch}" if dst == "^all" else f"{self.link_id}:{sender}"
            )
            env = Envelope(
                id=uuid.uuid4().hex,
                ts=time.time(),
                direction=Direction.RX,
                contact_id=f"{self.link_id}:{sender}",
                sender=sender,
                recipient=dst,
                link_id=self.link_id,
                link_kind=self.kind,
                mode=f"ch{ch}",
                kind=EnvelopeKind.TEXT,
                text=str(text),
                status=EnvelopeStatus.RX,
                rf_meta={k: v for k, v in rf_meta.items() if v is not None},
                thread_key=thread_key,
                raw_meta=dict(packet),
            )
            with self._lock:
                self._rx_count += 1
            self.ctx.emit_rx(env)
        except Exception as exc:
            with self._lock:
                self._last_error = f"rx text error: {exc}"

    def _on_position_packet(self, packet: dict[str, Any]) -> None:
        try:
            ch = self._accept_channel(packet)
            if ch is None:
                return
            decoded = packet.get("decoded") or {}
            pos = decoded.get("position") or {}
            lat = pos.get("latitude")
            if lat is None and pos.get("latitudeI") is not None:
                lat = float(pos["latitudeI"]) / 1e7
            lon = pos.get("longitude")
            if lon is None and pos.get("longitudeI") is not None:
                lon = float(pos["longitudeI"]) / 1e7
            alt_m = pos.get("altitude")
            sender = self._safe_sender(packet)
            dst = self._safe_recipient(packet)
            hops = _compute_hops(packet)

            self.ctx.emit_peer(
                PeerInfo(
                    link_id=self.link_id,
                    link_kind=self.kind,
                    address=sender,
                    snr_db=packet.get("rxSnr"),
                    rssi_dbm=packet.get("rxRssi"),
                    hops=hops,
                    lat=float(lat) if lat is not None else None,
                    lon=float(lon) if lon is not None else None,
                    alt_m=float(alt_m) if alt_m is not None else None,
                    last_seen=time.time(),
                    meta={"channel": ch},
                )
            )
            text = (
                f"{float(lat):.6f}, {float(lon):.6f}"
                if lat is not None and lon is not None
                else "position update"
            )
            if alt_m is not None:
                text += f", alt {float(alt_m):.0f}m"
            rf_meta = {
                "packet_id": packet.get("id"),
                "channel": ch,
                "lat": float(lat) if lat is not None else None,
                "lon": float(lon) if lon is not None else None,
                "alt_m": float(alt_m) if alt_m is not None else None,
                "snr_db": packet.get("rxSnr"),
                "rssi_dbm": packet.get("rxRssi"),
                "hops": hops,
            }
            env = Envelope(
                id=uuid.uuid4().hex,
                ts=time.time(),
                direction=Direction.RX,
                contact_id=f"{self.link_id}:{sender}",
                sender=sender,
                recipient=dst,
                link_id=self.link_id,
                link_kind=self.kind,
                mode=f"ch{ch}",
                kind=EnvelopeKind.POSITION,
                text=text,
                status=EnvelopeStatus.RX,
                rf_meta={k: v for k, v in rf_meta.items() if v is not None},
                thread_key=f"{self.link_id}:{sender}",
                raw_meta=dict(packet),
            )
            with self._lock:
                self._rx_count += 1
            self.ctx.emit_rx(env)
        except Exception as exc:
            with self._lock:
                self._last_error = f"rx position error: {exc}"

    def _on_telemetry_packet(self, packet: dict[str, Any]) -> None:
        try:
            ch = self._accept_channel(packet)
            if ch is None:
                return
            decoded = packet.get("decoded") or {}
            telem = decoded.get("telemetry") or {}
            dev = telem.get("deviceMetrics") or {}
            env_m = telem.get("environmentMetrics") or {}
            sender = self._safe_sender(packet)
            dst = self._safe_recipient(packet)
            hops = _compute_hops(packet)
            batt = dev.get("batteryLevel")

            self.ctx.emit_peer(
                PeerInfo(
                    link_id=self.link_id,
                    link_kind=self.kind,
                    address=sender,
                    snr_db=packet.get("rxSnr"),
                    rssi_dbm=packet.get("rxRssi"),
                    hops=hops,
                    battery_pct=float(batt) if batt is not None else None,
                    last_seen=time.time(),
                    meta={"channel": ch, "telemetry": telem},
                )
            )
            parts: list[str] = []
            if batt is not None:
                parts.append(f"bat {batt}%")
            if dev.get("voltage") is not None:
                parts.append(f"{dev['voltage']}V")
            if env_m.get("temperature") is not None:
                parts.append(f"{env_m['temperature']}C")
            if env_m.get("relativeHumidity") is not None:
                parts.append(f"RH {env_m['relativeHumidity']}%")
            text = ", ".join(parts) or "telemetry update"

            rf_meta = {
                "packet_id": packet.get("id"),
                "channel": ch,
                "snr_db": packet.get("rxSnr"),
                "rssi_dbm": packet.get("rxRssi"),
                "hops": hops,
                "telemetry": telem,
            }
            env = Envelope(
                id=uuid.uuid4().hex,
                ts=time.time(),
                direction=Direction.RX,
                contact_id=f"{self.link_id}:{sender}",
                sender=sender,
                recipient=dst,
                link_id=self.link_id,
                link_kind=self.kind,
                mode=f"ch{ch}",
                kind=EnvelopeKind.TELEMETRY,
                text=text,
                status=EnvelopeStatus.RX,
                rf_meta={k: v for k, v in rf_meta.items() if v is not None},
                thread_key=f"{self.link_id}:{sender}",
                raw_meta=dict(packet),
            )
            with self._lock:
                self._rx_count += 1
            self.ctx.emit_rx(env)
        except Exception as exc:
            with self._lock:
                self._last_error = f"rx telemetry error: {exc}"

    def _on_user_packet(self, packet: dict[str, Any]) -> None:
        try:
            decoded = packet.get("decoded") or {}
            user = decoded.get("user") or {}
            sender = self._safe_sender(packet)
            display = str(user.get("longName") or user.get("shortName") or sender)
            self.ctx.emit_peer(
                PeerInfo(
                    link_id=self.link_id,
                    link_kind=self.kind,
                    address=sender,
                    display_name=display,
                    snr_db=packet.get("rxSnr"),
                    rssi_dbm=packet.get("rxRssi"),
                    hops=_compute_hops(packet),
                    last_seen=time.time(),
                    meta={
                        "short_name": user.get("shortName"),
                        "hw_model": user.get("hwModel"),
                    },
                )
            )
        except Exception as exc:
            with self._lock:
                self._last_error = f"rx user error: {exc}"

    def _on_routing_packet(self, packet: dict[str, Any]) -> None:
        try:
            decoded = packet.get("decoded") or {}
            req_id = decoded.get("requestId")
            if req_id is None:
                return
            routing = decoded.get("routing") or {}
            reason = str(routing.get("errorReason") or "NONE").upper()
            pkt_id = int(req_id)

            update: tuple[str, EnvelopeStatus, str, dict[str, Any], dict[str, Any]] | None = None
            with self._lock:
                env_id = self._pkt_to_env.get(pkt_id)
                if env_id is None:
                    if len(self._early_routing) >= _MAX_EARLY_ROUTING:
                        oldest = next(iter(self._early_routing))
                        self._early_routing.pop(oldest, None)
                    self._early_routing[pkt_id] = (reason, dict(packet))
                    return
                update = self._apply_routing_locked(pkt_id, env_id, reason, packet)

            if update is not None:
                self._emit_routing_update(update)
        except Exception as exc:
            with self._lock:
                self._last_error = f"rx routing error: {exc}"
