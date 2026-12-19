"""APRS-IS TCP client adapter, WX telemetry parser, and loopback MockAprsIsServer."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import logging
import re
import socket
import socketserver
import threading
import time
from typing import Any, ClassVar, Optional

from ..models import (
    AdapterCapabilities,
    Direction,
    Envelope,
    EnvelopeKind,
    EnvelopeStatus,
    PeerInfo,
    RegulatoryDomain,
    SendRequest,
    SendResult,
    compute_thread_key,
    new_id,
    normalize_address,
)
from ..plugins import AdapterContext, LinkAdapter
from .aprs import (
    encode_aprs_ack,
    encode_aprs_message,
    encode_aprs_position,
    parse_aprs_message,
    parse_aprs_position,
    sanitize_aprs_text,
)

logger = logging.getLogger(__name__)

DEFAULT_APRS_IS_HOST = "rotate.aprs2.net"
DEFAULT_APRS_IS_PORT = 14580

_TNC2_RE = re.compile(r"^([^>:]+)>([^:,]+)(?:,([^:]*))?:(.*)$", re.DOTALL)
_POSLESS_WX_RE = re.compile(r"^_(\d{8})(.*)$", re.DOTALL)
_WIND_CS_RE = re.compile(r"^(\d{3}|\.{3}| {3})/(\d{3}|\.{3}| {3})")
_WX_TOKEN_RE = re.compile(
    r"([csgrtPp])(-\d{2}|\d{3}|\.{3}| {3})|h(\d{2}|\.{2}| {2})|b(\d{5}|\.{5}| {5})"
)
_LOGIN_RE = re.compile(r"^user\s+(\S+)\s+pass\s+(-?\d+)(?:\s|$)", re.IGNORECASE)


def aprs_passcode(callsign: str) -> int:
    """Compute the standard APRS-IS 0x73e2 XOR passcode (0..32767) for a base callsign."""
    base = (callsign or "").strip().upper().split("-", 1)[0]
    code = 0x73E2
    i = 0
    while i < len(base):
        code ^= ord(base[i]) << 8
        if i + 1 < len(base):
            code ^= ord(base[i + 1])
        i += 2
    return code & 0x7FFF


def parse_tnc2_frame(line: str) -> Optional[dict[str, Any]]:
    """Parse a TNC2 line ``SRC>DST[,PATH]:INFO`` into its components."""
    raw = (line or "").rstrip("\r\n")
    if not raw or raw.startswith("#"):
        return None
    m = _TNC2_RE.match(raw)
    if not m:
        return None
    src_raw, dst_raw, path_raw, info = m.groups()
    src = normalize_address("aprs", src_raw)
    dst = normalize_address("aprs", dst_raw)
    if not src or not dst:
        return None
    path = (
        tuple(p.strip().upper() for p in path_raw.split(",") if p.strip())
        if path_raw
        else ()
    )
    return {
        "src": src,
        "dst": dst,
        "path": path,
        "info": info,
        "raw": raw,
    }


def _parse_wx_fields(wx_text: str) -> tuple[dict[str, Any], int]:
    """Parse APRS WX key/value fields from ``wx_text``, returning ``(fields, numeric_hits)``."""
    out: dict[str, Any] = {}
    numeric_hits = 0
    pos = 0

    cs_match = _WIND_CS_RE.match(wx_text)
    if cs_match:
        d_raw, s_raw = cs_match.groups()
        if d_raw.isdigit():
            out["wind_dir_deg"] = int(d_raw)
            numeric_hits += 1
        if s_raw.isdigit():
            out["wind_speed_mph"] = int(s_raw)
            numeric_hits += 1
        pos = cs_match.end()

    # Scan contiguous WX tokens; allow trailing equipment/comment after tokens end.
    while pos < len(wx_text):
        m = _WX_TOKEN_RE.match(wx_text, pos)
        if not m:
            break
        key_main, val_main, hum_val, baro_val = m.groups()
        if key_main is not None:
            if val_main.isdigit() or (key_main == "t" and val_main.startswith("-") and val_main[1:].isdigit()):
                iv = int(val_main)
                if key_main == "c":
                    out["wind_dir_deg"] = iv
                elif key_main == "s":
                    out["wind_speed_mph"] = iv
                elif key_main == "g":
                    out["wind_gust_mph"] = iv
                elif key_main == "t":
                    out["temp_f"] = iv
                    out["temp_c"] = round((iv - 32.0) * 5.0 / 9.0, 1)
                elif key_main == "r":
                    out["rain_1h_in"] = round(iv / 100.0, 2)
                elif key_main == "p":
                    out["rain_24h_in"] = round(iv / 100.0, 2)
                elif key_main == "P":
                    out["rain_midnight_in"] = round(iv / 100.0, 2)
                numeric_hits += 1
        elif hum_val is not None:
            if hum_val.isdigit():
                hv = int(hum_val)
                out["humidity_pct"] = 100 if hv == 0 else hv
                numeric_hits += 1
        elif baro_val is not None:
            if baro_val.isdigit():
                out["pressure_hpa"] = round(int(baro_val) / 10.0, 1)
                numeric_hits += 1
        pos = m.end()

    return out, numeric_hits


def parse_aprs_wx(info: str) -> Optional[dict[str, Any]]:
    """Parse APRS weather telemetry from position+WX, positionless ``_MMDDhhmm``, or raw WX."""
    if not info:
        return None

    wx: dict[str, Any] = {}
    if info[0] in ("!", "=", "/", "@"):
        pos = parse_aprs_position(info)
        if pos is None or pos.get("symbol_code") != "_":
            return None
        parsed, hits = _parse_wx_fields(pos["comment"])
        if hits == 0:
            return None
        wx["lat"] = pos["lat"]
        wx["lon"] = pos["lon"]
        if pos["alt_m"] is not None:
            wx["alt_m"] = pos["alt_m"]
        if pos["timestamp"]:
            wx["timestamp"] = pos["timestamp"]
        wx.update(parsed)
        return wx

    posless = _POSLESS_WX_RE.match(info)
    if posless:
        ts_str, rest = posless.groups()
        parsed, hits = _parse_wx_fields(rest)
        if hits == 0:
            return None
        wx["timestamp"] = ts_str
        wx.update(parsed)
        return wx

    # Raw WX string (e.g. "c220s004g005t077h50b10132" or "220/004g005t077...").
    candidate = info[1:] if info.startswith("_") else info
    parsed, hits = _parse_wx_fields(candidate)
    if hits >= 2 and any(
        k in parsed for k in ("temp_f", "pressure_hpa", "humidity_pct", "wind_gust_mph", "rain_1h_in", "rain_24h_in", "rain_midnight_in")
    ):
        return parsed
    return None


def _format_wx_summary(wx: dict[str, Any]) -> str:
    parts: list[str] = []
    if "temp_f" in wx:
        parts.append(f"{wx['temp_f']}F ({wx['temp_c']}C)")
    if "wind_dir_deg" in wx or "wind_speed_mph" in wx:
        wdir = f"{wx['wind_dir_deg']}deg" if "wind_dir_deg" in wx else "---"
        wspd = f"{wx['wind_speed_mph']}mph" if "wind_speed_mph" in wx else "--mph"
        wpart = f"wind {wdir} {wspd}"
        if "wind_gust_mph" in wx:
            wpart += f" gust {wx['wind_gust_mph']}mph"
        parts.append(wpart)
    elif "wind_gust_mph" in wx:
        parts.append(f"gust {wx['wind_gust_mph']}mph")
    if "humidity_pct" in wx:
        parts.append(f"RH {wx['humidity_pct']}%")
    if "pressure_hpa" in wx:
        parts.append(f"{wx['pressure_hpa']}hPa")
    if "rain_1h_in" in wx:
        parts.append(f"rain1h {wx['rain_1h_in']:.2f}in")
    if "rain_24h_in" in wx:
        parts.append(f"rain24h {wx['rain_24h_in']:.2f}in")
    if "rain_midnight_in" in wx:
        parts.append(f"rainMid {wx['rain_midnight_in']:.2f}in")
    return "WX " + " ".join(parts) if parts else "WX"


@dataclass
class _PendingAck:
    msg_id: str
    envelope_id: str
    recipient: str
    tnc2_line: bytes
    attempt: int
    next_retry_ts: float


class AprsIsAdapter(LinkAdapter):
    """HOWLINK transport adapter for APRS-IS TCP servers (default rotate.aprs2.net:14580)."""

    kind: ClassVar[str] = "aprs_is"
    display_name: ClassVar[str] = "APRS-IS"

    def __init__(self, link_id: str, config: dict[str, Any], ctx: AdapterContext) -> None:
        super().__init__(link_id, config, ctx)
        self._callsign = normalize_address("aprs", str(config.get("callsign", "N0CALL"))) or "N0CALL"
        self._tocall = str(config.get("tocall", "APHOWL")).strip().upper() or "APHOWL"
        self._host = str(config.get("host", DEFAULT_APRS_IS_HOST))
        self._port = int(config.get("port", DEFAULT_APRS_IS_PORT))
        self._filter = str(config.get("filter", "")).strip()
        self._receive_only = bool(config.get("receive_only", False))
        if config.get("passcode") is not None:
            self._passcode = int(config["passcode"])
        elif self._receive_only:
            self._passcode = -1
        else:
            self._passcode = aprs_passcode(self._callsign)

        self._symbol_table = str(config.get("symbol_table", "/"))[:1] or "/"
        self._symbol_code = str(config.get("symbol_code", "-"))[:1] or "-"
        self._auto_ack = bool(config.get("auto_ack", True))
        self._radio_group = str(config.get("radio_group", "independent"))
        self._reconnect_backoff_s = max(0.05, float(config.get("reconnect_backoff_s", 1.0)))
        self._reconnect_max_backoff_s = max(
            self._reconnect_backoff_s, float(config.get("reconnect_max_backoff_s", 60.0))
        )
        delays = config.get("ack_retry_delays_s", (5.0, 12.0, 25.0))
        self._ack_retry_delays = tuple(float(d) for d in delays)
        self._dup_ttl_s = float(config.get("dup_ttl_s", 600.0))
        self._min_reack_s = float(config.get("min_reack_interval_s", 2.0))

        self._sock_lock = threading.Lock()
        self._sock: Optional[socket.socket] = None
        self._stop_event = threading.Event()
        self._io_thread: Optional[threading.Thread] = None
        self._retry_thread: Optional[threading.Thread] = None
        self._connected = False
        self._verified: Optional[bool] = None
        self._server_banner = ""

        self._state_lock = threading.Lock()
        self._msg_seq = 0
        self._pending_acks: dict[str, _PendingAck] = {}
        self._seen_inbound: OrderedDict[tuple[str, str], tuple[float, float]] = OrderedDict()

    def start(self) -> None:
        if self._io_thread is not None and self._io_thread.is_alive():
            return
        self._stop_event.clear()
        self.ctx.emit_link_state("connecting", mode="APRS-IS", detail=f"{self._host}:{self._port}")
        self._io_thread = threading.Thread(
            target=self._io_loop, name=f"howlink-aprs-is-io-{self.link_id}", daemon=True
        )
        self._retry_thread = threading.Thread(
            target=self._retry_loop, name=f"howlink-aprs-is-ack-{self.link_id}", daemon=True
        )
        self._io_thread.start()
        self._retry_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._close_socket()
        for t in (self._io_thread, self._retry_thread):
            if t is not None:
                t.join(timeout=3.0)
        self._io_thread = None
        self._retry_thread = None
        self._connected = False
        self.ctx.emit_link_state("stopped", mode="APRS-IS")

    def _close_socket(self) -> None:
        with self._sock_lock:
            sock = self._sock
            self._sock = None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.TEXT, EnvelopeKind.POSITION, EnvelopeKind.TELEMETRY}),
            max_text_bytes=67,
            max_file_bytes=0,
            supports_ack=True,
            supports_store_forward=False,
            supports_broadcast=True,
            supports_direct=True,
            supports_encryption=False,
            encryption_active=False,
            regulatory_domain=RegulatoryDomain.AMATEUR_PART97,
            half_duplex_rf=False,
            radio_group="independent",
            modes=("APRS-IS",),
        )

    def health(self) -> dict[str, Any]:
        with self._state_lock:
            pending = len(self._pending_acks)
        return {
            "ok": self._connected,
            "link_id": self.link_id,
            "kind": self.kind,
            "host": self._host,
            "port": self._port,
            "callsign": self._callsign,
            "verified": self._verified,
            "receive_only": self._passcode < 0,
            "pending_acks": pending,
            "busy": False,
        }

    def _next_msg_id(self) -> str:
        with self._state_lock:
            self._msg_seq = (self._msg_seq + 1) % 99999
            if self._msg_seq == 0:
                self._msg_seq = 1
            return str(self._msg_seq)

    def _format_login_line(self) -> str:
        line = f"user {self._callsign} pass {self._passcode} vers HOWLINK 0.2"
        if self._filter:
            line += f" filter {self._filter}"
        return line + "\r\n"

    def _build_tnc2_line(self, info_text: str) -> bytes:
        line = f"{self._callsign}>{self._tocall},TCPIP*:{info_text}\r\n"
        return line.encode("ascii", errors="replace")

    def _send_line(self, data: bytes) -> None:
        with self._sock_lock:
            sock = self._sock
            if sock is None:
                raise ConnectionError("APRS-IS socket is not connected")
            sock.sendall(data)

    def send(self, req: SendRequest) -> SendResult:
        if self._passcode < 0:
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error="APRS-IS receive-only (passcode -1)",
            )

        if req.kind == EnvelopeKind.POSITION:
            if req.lat is None or req.lon is None:
                return SendResult(ok=False, status=EnvelopeStatus.FAILED, error="missing lat/lon")
            info = encode_aprs_position(
                req.lat,
                req.lon,
                alt_m=req.alt_m,
                comment=req.text,
                symbol_table=self._symbol_table,
                symbol_code=self._symbol_code,
                messaging=True,
                timestamp_utc=req.meta.get("timestamp_utc"),
            )
            line_bytes = self._build_tnc2_line(info)
            try:
                self._send_line(line_bytes)
                return SendResult(
                    ok=True,
                    transport_id=new_id(),
                    status=EnvelopeStatus.SENT,
                    rf_meta={"lat": req.lat, "lon": req.lon, "alt_m": req.alt_m},
                    raw_meta={"aprs_info": info},
                )
            except (OSError, ConnectionError) as exc:
                return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        recip = normalize_address("aprs", req.recipient) if req.recipient else ""
        if not recip or recip in ("*", "ALL", "CQ"):
            info = f">{sanitize_aprs_text(req.text)}"
            line_bytes = self._build_tnc2_line(info)
            try:
                self._send_line(line_bytes)
                return SendResult(
                    ok=True,
                    transport_id=new_id(),
                    status=EnvelopeStatus.SENT,
                    raw_meta={"aprs_info": info},
                )
            except (OSError, ConnectionError) as exc:
                return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        want_ack = bool(req.meta.get("want_ack", True))
        msg_id = str(req.meta.get("msg_id") or (self._next_msg_id() if want_ack else ""))
        info = encode_aprs_message(recip, req.text, msg_id=msg_id or None)
        line_bytes = self._build_tnc2_line(info)
        try:
            self._send_line(line_bytes)
        except (OSError, ConnectionError) as exc:
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        if msg_id and self._ack_retry_delays:
            key = f"{recip}:{msg_id}"
            with self._state_lock:
                self._pending_acks[key] = _PendingAck(
                    msg_id=msg_id,
                    envelope_id=req.envelope_id,
                    recipient=recip,
                    tnc2_line=line_bytes,
                    attempt=0,
                    next_retry_ts=time.monotonic() + self._ack_retry_delays[0],
                )

        return SendResult(
            ok=True,
            transport_id=msg_id or new_id(),
            status=EnvelopeStatus.SENT,
            raw_meta={"aprs_info": info, "msg_id": msg_id},
        )

    def _io_loop(self) -> None:
        backoff = self._reconnect_backoff_s
        while not self._stop_event.is_set():
            connected_at = 0.0
            try:
                sock = socket.create_connection((self._host, self._port), timeout=5.0)
                sock.settimeout(1.0)
                with self._sock_lock:
                    self._sock = sock
                sock.sendall(self._format_login_line().encode("ascii", errors="replace"))
                connected_at = time.monotonic()
                self._connected = True
                self._verified = None
                self.ctx.emit_link_state(
                    "connected", mode="APRS-IS", detail=f"{self._host}:{self._port}"
                )
                self._read_loop(sock)
            except OSError as exc:
                self._connected = False
                self.ctx.emit_link_state("degraded", mode="APRS-IS", detail=str(exc))
            finally:
                self._close_socket()
            if connected_at and (time.monotonic() - connected_at) >= 5.0:
                backoff = self._reconnect_backoff_s
            if not self._stop_event.is_set():
                self._stop_event.wait(backoff)
                backoff = min(self._reconnect_max_backoff_s, backoff * 2.0)

    def _read_loop(self, sock: socket.socket) -> None:
        buf = bytearray()
        while not self._stop_event.is_set():
            try:
                chunk = sock.recv(4096)
            except socket.timeout:
                continue
            if not chunk:
                raise ConnectionError("APRS-IS server closed connection")
            buf.extend(chunk)
            while True:
                nl = buf.find(b"\n")
                if nl < 0:
                    if len(buf) > 16384:
                        buf.clear()
                    break
                raw_line = bytes(buf[:nl])
                del buf[: nl + 1]
                line = raw_line.decode("utf-8", errors="replace").rstrip("\r")
                if not line:
                    continue
                if line.startswith("#"):
                    self._handle_comment(line)
                else:
                    self._handle_tnc2_line(line)

    def _handle_comment(self, line: str) -> None:
        self._server_banner = line
        lower = line.lower()
        if "logresp" in lower:
            if " unverified" in lower:
                self._verified = False
            elif " verified" in lower:
                self._verified = True
            self.ctx.emit_link_state(
                "connected",
                mode="APRS-IS",
                detail=line.lstrip("# ").strip(),
                metrics={"verified": self._verified},
            )

    def _retry_loop(self) -> None:
        while not self._stop_event.is_set():
            now = time.monotonic()
            to_resend: list[_PendingAck] = []
            expired: list[_PendingAck] = []
            with self._state_lock:
                for key, item in list(self._pending_acks.items()):
                    if now < item.next_retry_ts:
                        continue
                    if item.attempt >= len(self._ack_retry_delays):
                        expired.append(self._pending_acks.pop(key))
                    else:
                        item.attempt += 1
                        delay = (
                            self._ack_retry_delays[item.attempt]
                            if item.attempt < len(self._ack_retry_delays)
                            else self._ack_retry_delays[-1]
                        )
                        item.next_retry_ts = now + delay
                        to_resend.append(item)

            for item in to_resend:
                try:
                    self._send_line(item.tnc2_line)
                    self.ctx.emit_event(
                        "aprs_is_retry",
                        {
                            "link_id": self.link_id,
                            "envelope_id": item.envelope_id,
                            "msg_id": item.msg_id,
                            "attempt": item.attempt,
                        },
                    )
                except OSError:
                    pass
            for item in expired:
                self.ctx.update_status(
                    item.envelope_id,
                    EnvelopeStatus.DEGRADED,
                    detail=f"APRS-IS ack timeout for msg {item.msg_id}",
                )
            self._stop_event.wait(0.25)

    def _handle_tnc2_line(self, line: str) -> None:
        frame = parse_tnc2_frame(line)
        if frame is None:
            return
        sender = frame["src"]
        dst = frame["dst"]
        path = list(frame["path"])
        info_text = frame["info"]
        now = time.time()

        # 1. APRS message / ACK / REJ.
        msg = parse_aprs_message(info_text)
        if msg is not None:
            addressee = msg["addressee"]
            if msg["kind"] == "ack":
                if addressee != self._callsign:
                    return
                key = f"{sender}:{msg['msg_id']}"
                with self._state_lock:
                    pending = self._pending_acks.pop(key, None)
                if pending is not None:
                    self.ctx.update_status(
                        pending.envelope_id,
                        EnvelopeStatus.ACKED,
                        detail=f"APRS-IS ack {msg['msg_id']}",
                        raw_meta={"path": path},
                    )
                return
            if msg["kind"] == "rej":
                if addressee != self._callsign:
                    return
                key = f"{sender}:{msg['msg_id']}"
                with self._state_lock:
                    pending = self._pending_acks.pop(key, None)
                if pending is not None:
                    self.ctx.update_status(
                        pending.envelope_id,
                        EnvelopeStatus.FAILED,
                        detail=f"APRS-IS rej {msg['msg_id']}",
                    )
                return

            msg_id = msg["msg_id"]
            addressed_to_us = addressee == self._callsign
            is_duplicate = False
            should_ack = False
            if addressed_to_us and msg_id:
                dedup_key = (sender, msg_id)
                mono_now = time.monotonic()
                with self._state_lock:
                    for k, (first_ts, _) in list(self._seen_inbound.items()):
                        if mono_now - first_ts > self._dup_ttl_s:
                            self._seen_inbound.pop(k, None)
                    prev = self._seen_inbound.get(dedup_key)
                    if prev is not None:
                        is_duplicate = True
                        first_ts, last_ack_ts = prev
                        if (
                            self._auto_ack
                            and self._passcode >= 0
                            and (mono_now - last_ack_ts) >= self._min_reack_s
                        ):
                            should_ack = True
                            self._seen_inbound[dedup_key] = (first_ts, mono_now)
                    else:
                        should_ack = self._auto_ack and self._passcode >= 0
                        self._seen_inbound[dedup_key] = (mono_now, mono_now)
                        while len(self._seen_inbound) > 512:
                            self._seen_inbound.popitem(last=False)

                if should_ack:
                    try:
                        self._send_line(self._build_tnc2_line(encode_aprs_ack(sender, msg_id)))
                    except OSError:
                        pass

            if is_duplicate:
                return

            self.ctx.emit_peer(
                PeerInfo(
                    link_id=self.link_id,
                    link_kind=self.kind,
                    address=sender,
                    display_name=sender,
                    last_seen=now,
                    meta={"path": path},
                )
            )
            env = Envelope(
                id=new_id(),
                ts=now,
                direction=Direction.RX,
                contact_id=None,
                sender=sender,
                recipient=addressee,
                link_id=self.link_id,
                link_kind=self.kind,
                mode="APRS-IS",
                kind=EnvelopeKind.TEXT,
                text=str(msg["text"]),
                status=EnvelopeStatus.RX,
                rf_meta={},
                raw_meta={"dst": dst, "path": path, "msg_id": msg_id, "tnc2": line},
                thread_key=compute_thread_key(
                    Direction.RX, None, sender, addressee, self.link_id, self.kind
                ),
            )
            self.ctx.emit_rx(env)
            return

        # 2. APRS Weather telemetry (check before plain position so '_' symbol emits TELEMETRY).
        wx = parse_aprs_wx(info_text)
        if wx is not None:
            self.ctx.emit_peer(
                PeerInfo(
                    link_id=self.link_id,
                    link_kind=self.kind,
                    address=sender,
                    display_name=sender,
                    lat=wx.get("lat"),
                    lon=wx.get("lon"),
                    alt_m=wx.get("alt_m"),
                    last_seen=now,
                    meta={"path": path, "wx": wx},
                )
            )
            rf_meta: dict[str, Any] = {"wx": wx}
            for coord_key in ("lat", "lon", "alt_m"):
                if coord_key in wx:
                    rf_meta[coord_key] = wx[coord_key]
            env = Envelope(
                id=new_id(),
                ts=now,
                direction=Direction.RX,
                contact_id=None,
                sender=sender,
                recipient=dst,
                link_id=self.link_id,
                link_kind=self.kind,
                mode="APRS-IS",
                kind=EnvelopeKind.TELEMETRY,
                text=_format_wx_summary(wx),
                status=EnvelopeStatus.RX,
                rf_meta=rf_meta,
                raw_meta={"dst": dst, "path": path, "tnc2": line, "wx": wx},
                thread_key=compute_thread_key(
                    Direction.RX, None, sender, dst, self.link_id, self.kind
                ),
            )
            self.ctx.emit_rx(env)
            return

        # 3. Uncompressed position (!, =, /, @).
        pos = parse_aprs_position(info_text)
        if pos is not None:
            self.ctx.emit_peer(
                PeerInfo(
                    link_id=self.link_id,
                    link_kind=self.kind,
                    address=sender,
                    display_name=sender,
                    lat=pos["lat"],
                    lon=pos["lon"],
                    alt_m=pos["alt_m"],
                    last_seen=now,
                    meta={
                        "symbol_table": pos["symbol_table"],
                        "symbol_code": pos["symbol_code"],
                        "path": path,
                    },
                )
            )
            env = Envelope(
                id=new_id(),
                ts=now,
                direction=Direction.RX,
                contact_id=None,
                sender=sender,
                recipient=dst,
                link_id=self.link_id,
                link_kind=self.kind,
                mode="APRS-IS",
                kind=EnvelopeKind.POSITION,
                text=pos["comment"] or f"{pos['lat']:.4f}, {pos['lon']:.4f}",
                status=EnvelopeStatus.RX,
                rf_meta={
                    "lat": pos["lat"],
                    "lon": pos["lon"],
                    "alt_m": pos["alt_m"],
                    "symbol_table": pos["symbol_table"],
                    "symbol_code": pos["symbol_code"],
                },
                raw_meta={"dst": dst, "path": path, "tnc2": line, "position": pos},
                thread_key=compute_thread_key(
                    Direction.RX, None, sender, dst, self.link_id, self.kind
                ),
            )
            self.ctx.emit_rx(env)


# ---------------------------------------------------------------------------
# Loopback MockAprsIsServer
# ---------------------------------------------------------------------------


class _AprsIsTCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_cls: Any,
        owner: MockAprsIsServer,
    ) -> None:
        self.owner = owner
        super().__init__(server_address, handler_cls)


class _AprsIsHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        owner: MockAprsIsServer = self.server.owner  # type: ignore[attr-defined]
        owner._register(self.request)
        buf = bytearray()
        logged_in = False
        try:
            self.request.sendall(b"# howlink-mock-aprs-is 0.2\r\n")
            while True:
                chunk = self.request.recv(4096)
                if not chunk:
                    break
                buf.extend(chunk)
                while True:
                    nl = buf.find(b"\n")
                    if nl < 0:
                        break
                    line = bytes(buf[:nl]).decode("utf-8", errors="replace").rstrip("\r")
                    del buf[: nl + 1]
                    if not line or line.startswith("#"):
                        continue
                    if not logged_in:
                        m = _LOGIN_RE.match(line)
                        if m:
                            logged_in = True
                            call = normalize_address("aprs", m.group(1))
                            supplied = int(m.group(2))
                            ok = supplied >= 0 and supplied == aprs_passcode(call)
                            status = "verified" if ok else "unverified"
                            owner._record_login(line)
                            self.request.sendall(
                                f"# logresp {call} {status}, server MOCK\r\n".encode("ascii")
                            )
                            continue
                    owner._broadcast(self.request, line)
        except OSError:
            pass
        finally:
            owner._unregister(self.request)


class MockAprsIsServer:
    """In-process loopback TCP APRS-IS server for testing AprsIsAdapter."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        echo_self: bool = False,
    ) -> None:
        self.host = host
        self._bind_port = int(port)
        self.echo_self = bool(echo_self)
        self._lock = threading.Lock()
        self._clients: list[socket.socket] = []
        self.logins: list[str] = []
        self.lines: list[str] = []
        self._server: Optional[_AprsIsTCPServer] = None
        self._thread: Optional[threading.Thread] = None
        self.port: int = 0

    def start(self) -> MockAprsIsServer:
        if self._server is not None:
            return self
        srv = _AprsIsTCPServer((self.host, self._bind_port), _AprsIsHandler, self)
        self.port = int(srv.server_address[1])
        self._server = srv
        self._thread = threading.Thread(
            target=srv.serve_forever, name=f"mock-aprs-is-{self.port}", daemon=True
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        srv = self._server
        self._server = None
        with self._lock:
            clients = list(self._clients)
            self._clients.clear()
        for c in clients:
            try:
                c.close()
            except OSError:
                pass
        if srv is not None:
            srv.shutdown()
            srv.server_close()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def __enter__(self) -> MockAprsIsServer:
        return self.start()

    def __exit__(self, *args: Any) -> None:
        self.stop()

    def _register(self, sock: socket.socket) -> None:
        with self._lock:
            self._clients.append(sock)

    def _unregister(self, sock: socket.socket) -> None:
        with self._lock:
            if sock in self._clients:
                self._clients.remove(sock)

    def _record_login(self, line: str) -> None:
        with self._lock:
            self.logins.append(line)

    def inject_line(self, tnc2_line: str) -> None:
        """Push a TNC2 frame line to all connected clients."""
        wire = (tnc2_line.rstrip("\r\n") + "\r\n").encode("utf-8")
        with self._lock:
            targets = list(self._clients)
        for sock in targets:
            try:
                sock.sendall(wire)
            except OSError:
                self._unregister(sock)

    def _broadcast(self, sender: Optional[socket.socket], line: str) -> None:
        wire = (line.rstrip("\r\n") + "\r\n").encode("utf-8")
        with self._lock:
            self.lines.append(line)
            targets = [c for c in self._clients if self.echo_self or c is not sender]
        for sock in targets:
            try:
                sock.sendall(wire)
            except OSError:
                self._unregister(sock)
