"""APRS TCP KISS (:8001) + AX.25 UI adapter and KissReflector for HOWLINK."""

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

logger = logging.getLogger(__name__)

# KISS framing bytes
FEND = 0xC0
FESC = 0xDB
TFEND = 0xDC
TFESC = 0xDD
KISS_CMD_DATA = 0x00

AX25_CTRL_UI = 0x03
AX25_PID_NO_L3 = 0xF0

_APRS_MSG_RE = re.compile(r"^:([A-Za-z0-9\- ]{9}):(.*)$", re.DOTALL)
_APRS_ACK_RE = re.compile(r"^ack([A-Za-z0-9]{1,5})$", re.IGNORECASE)
_APRS_REJ_RE = re.compile(r"^rej([A-Za-z0-9]{1,5})$", re.IGNORECASE)
_APRS_POS_RE = re.compile(
    r"^(\d{2})(\d{2}\.\d{2})([NS])(.)(\d{3})(\d{2}\.\d{2})([EW])(.)(.*)$",
    re.DOTALL,
)
_APRS_ALT_RE = re.compile(r"/A=(-?\d{6})")


# ---------------------------------------------------------------------------
# KISS framing
# ---------------------------------------------------------------------------

def kiss_escape(payload: bytes) -> bytes:
    out = bytearray()
    for b in payload:
        if b == FEND:
            out.extend((FESC, TFEND))
        elif b == FESC:
            out.extend((FESC, TFESC))
        else:
            out.append(b)
    return bytes(out)


def kiss_unescape(payload: bytes) -> bytes:
    out = bytearray()
    i = 0
    n = len(payload)
    while i < n:
        b = payload[i]
        if b == FESC and i + 1 < n:
            nxt = payload[i + 1]
            if nxt == TFEND:
                out.append(FEND)
            elif nxt == TFESC:
                out.append(FESC)
            else:
                out.append(nxt)
            i += 2
        else:
            out.append(b)
            i += 1
    return bytes(out)


def kiss_encode(ax25_frame: bytes, *, port: int = 0, cmd: int = KISS_CMD_DATA) -> bytes:
    cmd_byte = ((port & 0x0F) << 4) | (cmd & 0x0F)
    return bytes((FEND,)) + kiss_escape(bytes((cmd_byte,)) + ax25_frame) + bytes((FEND,))


class KissDecoder:
    """Streaming KISS frame decoder handling arbitrary TCP chunk boundaries."""

    def __init__(self, max_frame_size: int = 1024) -> None:
        self.max_frame_size = max(2, int(max_frame_size))
        self._buf = bytearray()
        self._in_frame = False
        self._overflow = False

    def reset(self) -> None:
        self._buf.clear()
        self._in_frame = False
        self._overflow = False

    def feed(self, data: bytes) -> list[tuple[int, int, bytes]]:
        """Return list of ``(port, cmd, ax25_bytes)`` decoded from ``data``."""
        frames: list[tuple[int, int, bytes]] = []
        for b in data:
            if b == FEND:
                if self._in_frame and not self._overflow and self._buf:
                    raw = kiss_unescape(bytes(self._buf))
                    if 2 <= len(raw) <= self.max_frame_size:
                        hdr = raw[0]
                        frames.append(((hdr >> 4) & 0x0F, hdr & 0x0F, raw[1:]))
                self._buf.clear()
                self._overflow = False
                self._in_frame = True
                continue
            if self._in_frame and not self._overflow:
                if len(self._buf) >= self.max_frame_size * 2:
                    self._buf.clear()
                    self._overflow = True
                else:
                    self._buf.append(b)
        return frames


# ---------------------------------------------------------------------------
# AX.25 UI frame encode / decode
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Ax25Frame:
    dst: str
    src: str
    digis: tuple[tuple[str, bool], ...]  # (callsign-ssid, h_bit_repeated)
    control: int
    pid: int
    info: bytes


def _split_callsign(call: str) -> tuple[str, int]:
    cleaned = call.strip().upper()
    if "-" in cleaned:
        base, ssid_s = cleaned.split("-", 1)
        try:
            ssid = max(0, min(15, int(ssid_s)))
        except ValueError:
            ssid = 0
    else:
        base, ssid = cleaned, 0
    return base[:6].ljust(6), ssid


def _encode_ax25_addr(call: str, *, last: bool, h_or_c: bool = False) -> bytes:
    base, ssid = _split_callsign(call)
    out = bytearray((ord(ch) << 1) & 0xFE for ch in base)
    last_byte = 0x60 | ((ssid & 0x0F) << 1) | (0x80 if h_or_c else 0x00) | (0x01 if last else 0x00)
    out.append(last_byte)
    return bytes(out)


def _decode_ax25_addr(chunk: bytes) -> tuple[str, bool, bool]:
    chars = "".join(chr((b >> 1) & 0x7F) for b in chunk[:6]).strip()
    ext = chunk[6]
    ssid = (ext >> 1) & 0x0F
    h_or_c = bool(ext & 0x80)
    is_last = bool(ext & 0x01)
    call = f"{chars}-{ssid}" if ssid > 0 else chars
    return call, h_or_c, is_last


def encode_ax25_ui(
    src: str,
    dst: str,
    info: bytes,
    *,
    digis: tuple[str | tuple[str, bool], ...] = (),
) -> bytes:
    """Encode an AX.25 UI frame (control 0x03, PID 0xF0)."""
    out = bytearray()
    out.extend(_encode_ax25_addr(dst, last=False, h_or_c=True))
    out.extend(_encode_ax25_addr(src, last=(len(digis) == 0), h_or_c=False))
    for i, entry in enumerate(digis):
        if isinstance(entry, tuple):
            d_call, h_bit = entry
        else:
            d_call, h_bit = entry, False
        out.extend(_encode_ax25_addr(d_call, last=(i == len(digis) - 1), h_or_c=bool(h_bit)))
    out.append(AX25_CTRL_UI)
    out.append(AX25_PID_NO_L3)
    out.extend(info)
    return bytes(out)


def decode_ax25_ui(frame: bytes) -> Optional[Ax25Frame]:
    """Decode an AX.25 UI frame, preserving digipeater H-bits."""
    if len(frame) < 16:
        return None
    pos = 0
    addrs: list[tuple[str, bool]] = []
    is_last = False
    while True:
        if pos + 7 > len(frame):
            return None
        call, h_or_c, is_last = _decode_ax25_addr(frame[pos : pos + 7])
        addrs.append((call, h_or_c))
        pos += 7
        if is_last or len(addrs) >= 10:
            break
    if not is_last or len(addrs) < 2 or pos + 2 > len(frame):
        return None
    ctrl = frame[pos]
    pid = frame[pos + 1]
    if ctrl != AX25_CTRL_UI or pid != AX25_PID_NO_L3:
        return None
    info = frame[pos + 2 :]
    return Ax25Frame(
        dst=addrs[0][0],
        src=addrs[1][0],
        digis=tuple(addrs[2:]),
        control=ctrl,
        pid=pid,
        info=info,
    )


# ---------------------------------------------------------------------------
# APRS message and position codecs
# ---------------------------------------------------------------------------

def sanitize_aprs_text(text: str) -> str:
    """Strip disallowed APRS message characters ``{``, ``|``, ``~`` and clamp to 67 chars."""
    cleaned = text.replace("{", "").replace("|", "").replace("~", "")
    cleaned = cleaned.replace("\r", " ").replace("\n", " ").strip()
    return cleaned[:67]


def encode_aprs_message(addressee: str, text: str, msg_id: Optional[str] = None) -> str:
    """Encode an APRS directed message (``:ADDRESSEE:text{id``)."""
    addr9 = normalize_address("aprs", addressee)[:9].ljust(9)
    body = sanitize_aprs_text(text)
    if msg_id:
        mid = re.sub(r"[^A-Za-z0-9]", "", str(msg_id))[:5]
        return f":{addr9}:{body}{{{mid}" if mid else f":{addr9}:{body}"
    return f":{addr9}:{body}"


def encode_aprs_ack(addressee: str, msg_id: str) -> str:
    addr9 = normalize_address("aprs", addressee)[:9].ljust(9)
    mid = re.sub(r"[^A-Za-z0-9]", "", str(msg_id))[:5]
    return f":{addr9}:ack{mid}"


def parse_aprs_message(info_text: str) -> Optional[dict[str, Any]]:
    """Parse an APRS message, ack, or rej info field."""
    m = _APRS_MSG_RE.match(info_text)
    if not m:
        return None
    addressee = normalize_address("aprs", m.group(1))
    payload = m.group(2)
    ack_m = _APRS_ACK_RE.match(payload.strip())
    if ack_m:
        return {"kind": "ack", "addressee": addressee, "msg_id": ack_m.group(1)}
    rej_m = _APRS_REJ_RE.match(payload.strip())
    if rej_m:
        return {"kind": "rej", "addressee": addressee, "msg_id": rej_m.group(1)}
    msg_id: Optional[str] = None
    body = payload
    if "{" in payload:
        body, rest = payload.rsplit("{", 1)
        mid = re.sub(r"[^A-Za-z0-9]", "", rest)[:5]
        msg_id = mid or None
    return {"kind": "message", "addressee": addressee, "text": body.strip(), "msg_id": msg_id}


def _format_lat(lat: float) -> str:
    hemi = "N" if lat >= 0.0 else "S"
    val = abs(lat)
    deg = int(val)
    mins = (val - deg) * 60.0
    if mins >= 59.995:
        deg += 1
        mins = 0.0
    return f"{deg:02d}{mins:05.2f}{hemi}"


def _format_lon(lon: float) -> str:
    hemi = "E" if lon >= 0.0 else "W"
    val = abs(lon)
    deg = int(val)
    mins = (val - deg) * 60.0
    if mins >= 59.995:
        deg += 1
        mins = 0.0
    return f"{deg:03d}{mins:05.2f}{hemi}"


def encode_aprs_position(
    lat: float,
    lon: float,
    *,
    alt_m: Optional[float] = None,
    comment: str = "",
    symbol_table: str = "/",
    symbol_code: str = "-",
    messaging: bool = True,
    timestamp_utc: Optional[float] = None,
) -> str:
    """Encode an uncompressed APRS position report using ``!``, ``=``, ``/``, or ``@``."""
    sym_t = (symbol_table or "/")[0]
    sym_c = (symbol_code or "-")[0]
    if timestamp_utc is not None:
        prefix = "@" if messaging else "/"
        tm = time.gmtime(timestamp_utc)
        ts_str = f"{tm.tm_mday:02d}{tm.tm_hour:02d}{tm.tm_min:02d}z"
    else:
        prefix = "=" if messaging else "!"
        ts_str = ""
    out = f"{prefix}{ts_str}{_format_lat(lat)}{sym_t}{_format_lon(lon)}{sym_c}"
    if alt_m is not None:
        alt_ft = int(round(float(alt_m) / 0.3048))
        out += f"/A={alt_ft:06d}"
    clean_comment = sanitize_aprs_text(comment)
    if clean_comment:
        out += f" {clean_comment}" if alt_m is not None else clean_comment
    return out


def parse_aprs_position(info_text: str) -> Optional[dict[str, Any]]:
    """Parse uncompressed APRS position reports starting with ``!``, ``=``, ``/``, or ``@``."""
    if not info_text or info_text[0] not in ("!", "=", "/", "@"):
        return None
    prefix = info_text[0]
    body = info_text[1:]
    if prefix in ("/", "@"):
        if len(body) < 7:
            return None
        timestamp_str = body[:7]
        body = body[7:]
    else:
        timestamp_str = ""
    m = _APRS_POS_RE.match(body)
    if not m:
        return None
    lat_deg, lat_min, lat_h, sym_t, lon_deg, lon_min, lon_h, sym_c, rest = m.groups()
    lat_min_f = float(lat_min)
    lon_min_f = float(lon_min)
    if lat_min_f >= 60.0 or lon_min_f >= 60.0:
        return None
    lat = int(lat_deg) + lat_min_f / 60.0
    if lat_h == "S":
        lat = -lat
    lon = int(lon_deg) + lon_min_f / 60.0
    if lon_h == "W":
        lon = -lon
    if abs(lat) > 90.0 or abs(lon) > 180.0:
        return None
    alt_m: Optional[float] = None
    alt_m_match = _APRS_ALT_RE.search(rest)
    if alt_m_match:
        alt_m = round(int(alt_m_match.group(1)) * 0.3048, 2)
        rest = _APRS_ALT_RE.sub("", rest).strip()
    return {
        "prefix": prefix,
        "timestamp": timestamp_str,
        "messaging": prefix in ("=", "@"),
        "lat": round(lat, 6),
        "lon": round(lon, 6),
        "alt_m": alt_m,
        "symbol_table": sym_t,
        "symbol_code": sym_c,
        "comment": rest.strip(),
    }


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------

@dataclass
class _PendingAck:
    msg_id: str
    envelope_id: str
    recipient: str
    kiss_bytes: bytes
    attempt: int
    next_retry_ts: float


class AprsAdapter(LinkAdapter):
    """HOWLINK transport adapter for APRS over TCP KISS (:8001) and AX.25 UI."""

    kind: ClassVar[str] = "aprs"
    display_name: ClassVar[str] = "APRS (KISS/AX.25)"

    def __init__(self, link_id: str, config: dict[str, Any], ctx: AdapterContext) -> None:
        super().__init__(link_id, config, ctx)
        self._callsign = normalize_address("aprs", str(config.get("callsign", "HOWL"))) or "HOWL"
        self._tocall = str(config.get("tocall", "APHOWL")).strip().upper() or "APHOWL"
        raw_path = config.get("path", ("WIDE1-1",))
        if isinstance(raw_path, str):
            self._path = tuple(p.strip().upper() for p in raw_path.split(",") if p.strip())
        else:
            self._path = tuple(str(p).strip().upper() for p in raw_path if str(p).strip())
        self._host = str(config.get("host", "127.0.0.1"))
        self._port = int(config.get("port", 8001))
        self._kiss_port = int(config.get("kiss_port", 0))
        self._symbol_table = str(config.get("symbol_table", "/"))[:1] or "/"
        self._symbol_code = str(config.get("symbol_code", "-"))[:1] or "-"
        self._auto_ack = bool(config.get("auto_ack", True))
        self._reconnect_s = float(config.get("reconnect_s", 2.0))
        self._radio_group = str(config.get("radio_group", "rig0"))
        delays = config.get("ack_retry_delays_s", (5.0, 12.0, 25.0))
        self._ack_retry_delays = tuple(float(d) for d in delays)
        self._dup_ttl_s = float(config.get("dup_ttl_s", 600.0))
        self._min_reack_s = float(config.get("min_reack_interval_s", 2.0))
        self._carrier_hold_s = max(0.0, float(config.get("carrier_hold_s", 0.25)))

        self._sock_lock = threading.Lock()
        self._sock: Optional[socket.socket] = None
        self._stop_event = threading.Event()
        self._io_thread: Optional[threading.Thread] = None
        self._retry_thread: Optional[threading.Thread] = None
        self._connected = False
        self._decoder = KissDecoder(max_frame_size=1024)

        self._state_lock = threading.Lock()
        self._tx_busy = False
        self._busy_until = 0.0
        self._msg_seq = 0
        self._pending_acks: dict[str, _PendingAck] = {}
        # (sender_norm, msg_id) -> (first_seen_ts, last_ack_ts)
        self._seen_inbound: OrderedDict[tuple[str, str], tuple[float, float]] = OrderedDict()

    def start(self) -> None:
        if self._io_thread is not None and self._io_thread.is_alive():
            return
        self._stop_event.clear()
        self.ctx.emit_link_state("connecting", mode="APRS-KISS", detail=f"{self._host}:{self._port}")
        self._io_thread = threading.Thread(
            target=self._io_loop, name=f"howlink-aprs-io-{self.link_id}", daemon=True
        )
        self._retry_thread = threading.Thread(
            target=self._retry_loop, name=f"howlink-aprs-ack-{self.link_id}", daemon=True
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
        with self._state_lock:
            self._tx_busy = False
            self._busy_until = 0.0
        self.ctx.emit_link_state("stopped", mode="APRS-KISS")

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
            kinds=frozenset({EnvelopeKind.TEXT, EnvelopeKind.POSITION}),
            max_text_bytes=67,
            max_file_bytes=0,
            supports_ack=True,
            supports_store_forward=False,
            supports_broadcast=True,
            supports_direct=True,
            supports_encryption=False,
            encryption_active=False,
            regulatory_domain=RegulatoryDomain.AMATEUR_PART97,
            half_duplex_rf=True,
            radio_group=self._radio_group,
            modes=("APRS-KISS",),
            estimated_bps=1200.0,
        )

    def is_busy(self) -> bool:
        with self._state_lock:
            return self._tx_busy or (
                self._busy_until > 0.0 and time.monotonic() < self._busy_until
            )

    def health(self) -> dict[str, Any]:
        with self._state_lock:
            pending = len(self._pending_acks)
            busy = self._tx_busy or (
                self._busy_until > 0.0 and time.monotonic() < self._busy_until
            )
        return {
            "ok": self._connected,
            "link_id": self.link_id,
            "kind": self.kind,
            "host": self._host,
            "port": self._port,
            "callsign": self._callsign,
            "pending_acks": pending,
            "busy": busy,
        }

    def _next_msg_id(self) -> str:
        with self._state_lock:
            self._msg_seq = (self._msg_seq + 1) % 99999
            if self._msg_seq == 0:
                self._msg_seq = 1
            return str(self._msg_seq)

    def _send_kiss_bytes(self, frame_bytes: bytes) -> None:
        with self._state_lock:
            self._tx_busy = True
        sent_ok = False
        try:
            with self._sock_lock:
                sock = self._sock
                if sock is None:
                    raise ConnectionError("APRS KISS socket is not connected")
                sock.sendall(frame_bytes)
            sent_ok = True
        finally:
            with self._state_lock:
                self._tx_busy = False
                if sent_ok:
                    airtime_s = min(1.5, max(0.05, len(frame_bytes) * 8.0 / 1200.0))
                    self._busy_until = max(self._busy_until, time.monotonic() + airtime_s)

    def _build_kiss_info(self, info_text: str) -> bytes:
        ax25 = encode_ax25_ui(
            self._callsign,
            self._tocall,
            info_text.encode("ascii", errors="replace"),
            digis=self._path,
        )
        return kiss_encode(ax25, port=self._kiss_port)

    def send(self, req: SendRequest) -> SendResult:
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
            kiss_bytes = self._build_kiss_info(info)
            try:
                self._send_kiss_bytes(kiss_bytes)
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
            kiss_bytes = self._build_kiss_info(info)
            try:
                self._send_kiss_bytes(kiss_bytes)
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
        kiss_bytes = self._build_kiss_info(info)
        try:
            self._send_kiss_bytes(kiss_bytes)
        except (OSError, ConnectionError) as exc:
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        if msg_id and self._ack_retry_delays:
            key = f"{recip}:{msg_id}"
            with self._state_lock:
                self._pending_acks[key] = _PendingAck(
                    msg_id=msg_id,
                    envelope_id=req.envelope_id,
                    recipient=recip,
                    kiss_bytes=kiss_bytes,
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
        while not self._stop_event.is_set():
            try:
                sock = socket.create_connection((self._host, self._port), timeout=3.0)
                sock.settimeout(1.0)
                with self._sock_lock:
                    self._sock = sock
                self._decoder.reset()
                self._connected = True
                self.ctx.emit_link_state(
                    "connected", mode="APRS-KISS", detail=f"{self._host}:{self._port}"
                )
                self._read_loop(sock)
            except OSError as exc:
                self._connected = False
                self.ctx.emit_link_state("degraded", mode="APRS-KISS", detail=str(exc))
            finally:
                self._close_socket()
            if not self._stop_event.is_set():
                self._stop_event.wait(self._reconnect_s)

    def _read_loop(self, sock: socket.socket) -> None:
        self._decoder.reset()
        while not self._stop_event.is_set():
            try:
                chunk = sock.recv(4096)
            except socket.timeout:
                continue
            if not chunk:
                raise ConnectionError("APRS KISS server closed connection")
            for port, cmd, payload in self._decoder.feed(chunk):
                if port != self._kiss_port:
                    continue
                if cmd != KISS_CMD_DATA:
                    continue
                if self._carrier_hold_s > 0.0:
                    with self._state_lock:
                        self._busy_until = max(
                            self._busy_until, time.monotonic() + self._carrier_hold_s
                        )
                self._handle_ax25_frame(payload, kiss_port=port)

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
                    self._send_kiss_bytes(item.kiss_bytes)
                    self.ctx.emit_event(
                        "aprs_retry",
                        {"link_id": self.link_id, "envelope_id": item.envelope_id, "msg_id": item.msg_id, "attempt": item.attempt},
                    )
                except OSError:
                    pass
            for item in expired:
                self.ctx.update_status(
                    item.envelope_id,
                    EnvelopeStatus.DEGRADED,
                    detail=f"APRS ack timeout for msg {item.msg_id}",
                )
            self._stop_event.wait(0.25)

    def _handle_ax25_frame(self, payload: bytes, *, kiss_port: int = 0) -> None:
        ax = decode_ax25_ui(payload)
        if ax is None:
            return
        sender = normalize_address("aprs", ax.src)
        info_text = ax.info.decode("ascii", errors="replace")
        now = time.time()
        digi_meta = [{"call": c, "repeated": h} for c, h in ax.digis]

        # Check APRS message / ACK / REJ first.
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
                        detail=f"APRS ack {msg['msg_id']}",
                        raw_meta={"digis": digi_meta},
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
                        detail=f"APRS rej {msg['msg_id']}",
                    )
                return

            # Regular APRS message.
            msg_id = msg["msg_id"]
            addressed_to_us = addressee == self._callsign
            is_duplicate = False
            should_ack = False
            if addressed_to_us and msg_id:
                dedup_key = (sender, msg_id)
                mono_now = time.monotonic()
                with self._state_lock:
                    # Prune stale dedup entries.
                    for k, (first_ts, _) in list(self._seen_inbound.items()):
                        if mono_now - first_ts > self._dup_ttl_s:
                            self._seen_inbound.pop(k, None)
                    prev = self._seen_inbound.get(dedup_key)
                    if prev is not None:
                        is_duplicate = True
                        first_ts, last_ack_ts = prev
                        if self._auto_ack and (mono_now - last_ack_ts) >= self._min_reack_s:
                            should_ack = True
                            self._seen_inbound[dedup_key] = (first_ts, mono_now)
                    else:
                        should_ack = self._auto_ack
                        self._seen_inbound[dedup_key] = (mono_now, mono_now)
                        while len(self._seen_inbound) > 512:
                            self._seen_inbound.popitem(last=False)

                if should_ack:
                    try:
                        self._send_kiss_bytes(self._build_kiss_info(encode_aprs_ack(sender, msg_id)))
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
                    hops=sum(1 for _, h in ax.digis if h),
                    last_seen=now,
                    meta={"digis": digi_meta},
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
                mode="APRS-KISS",
                kind=EnvelopeKind.TEXT,
                text=str(msg["text"]),
                status=EnvelopeStatus.RX,
                rf_meta={"hops": sum(1 for _, h in ax.digis if h)},
                raw_meta={"dst": ax.dst, "digis": digi_meta, "msg_id": msg_id, "kiss_port": kiss_port},
                thread_key=compute_thread_key(
                    Direction.RX, None, sender, addressee, self.link_id, self.kind
                ),
            )
            self.ctx.emit_rx(env)
            return

        # Position report (!, =, /, @).
        pos = parse_aprs_position(info_text)
        if pos is not None:
            self.ctx.emit_peer(
                PeerInfo(
                    link_id=self.link_id,
                    link_kind=self.kind,
                    address=sender,
                    display_name=sender,
                    hops=sum(1 for _, h in ax.digis if h),
                    lat=pos["lat"],
                    lon=pos["lon"],
                    alt_m=pos["alt_m"],
                    last_seen=now,
                    meta={"symbol_table": pos["symbol_table"], "symbol_code": pos["symbol_code"], "digis": digi_meta},
                )
            )
            env = Envelope(
                id=new_id(),
                ts=now,
                direction=Direction.RX,
                contact_id=None,
                sender=sender,
                recipient=ax.dst,
                link_id=self.link_id,
                link_kind=self.kind,
                mode="APRS-KISS",
                kind=EnvelopeKind.POSITION,
                text=pos["comment"] or f"{pos['lat']:.4f}, {pos['lon']:.4f}",
                status=EnvelopeStatus.RX,
                rf_meta={
                    "lat": pos["lat"],
                    "lon": pos["lon"],
                    "alt_m": pos["alt_m"],
                    "symbol_table": pos["symbol_table"],
                    "symbol_code": pos["symbol_code"],
                    "hops": sum(1 for _, h in ax.digis if h),
                },
                raw_meta={"dst": ax.dst, "digis": digi_meta, "position": pos},
                thread_key=compute_thread_key(
                    Direction.RX, None, sender, ax.dst, self.link_id, self.kind
                ),
            )
            self.ctx.emit_rx(env)


# ---------------------------------------------------------------------------
# Loopback KISS reflector server
# ---------------------------------------------------------------------------

class _KissTCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int], handler_cls: Any, owner: KissReflector):
        self.owner = owner
        super().__init__(server_address, handler_cls)


class _KissHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        owner: KissReflector = self.server.owner  # type: ignore[attr-defined]
        owner._register(self.request)
        decoder = KissDecoder()
        try:
            while True:
                data = self.request.recv(4096)
                if not data:
                    break
                for port, cmd, payload in decoder.feed(data):
                    owner._reflect(self.request, kiss_encode(payload, port=port, cmd=cmd), payload)
        except OSError:
            pass
        finally:
            owner._unregister(self.request)


class KissReflector:
    """In-process TCP KISS loopback reflector bridging multiple APRS adapters."""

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
        self.frames: list[bytes] = []
        self._server: Optional[_KissTCPServer] = None
        self._thread: Optional[threading.Thread] = None
        self.port: int = 0

    def start(self) -> KissReflector:
        if self._server is not None:
            return self
        srv = _KissTCPServer((self.host, self._bind_port), _KissHandler, self)
        self.port = int(srv.server_address[1])
        self._server = srv
        self._thread = threading.Thread(
            target=srv.serve_forever, name=f"kiss-reflector-{self.port}", daemon=True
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

    def __enter__(self) -> KissReflector:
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

    def inject_ax25(self, ax25_frame: bytes, *, port: int = 0) -> None:
        wire = kiss_encode(ax25_frame, port=port)
        self._reflect(None, wire, ax25_frame)

    def _reflect(
        self, sender: Optional[socket.socket], wire: bytes, ax25_frame: bytes
    ) -> None:
        with self._lock:
            self.frames.append(ax25_frame)
            targets = [
                c for c in self._clients if self.echo_self or c is not sender
            ]
        for sock in targets:
            try:
                sock.sendall(wire)
            except OSError:
                self._unregister(sock)
