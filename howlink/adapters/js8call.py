"""JS8Call TCP JSON API (:2442) adapter and MockJS8CallServer for HOWLINK."""

from __future__ import annotations

import json
import logging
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

_JS8_MODES = ("SLOW", "NORMAL", "FAST", "TURBO")
_MAX_LINE_BYTES = 65536


def _safe_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _safe_int(val: Any) -> Optional[int]:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


class Js8CallAdapter(LinkAdapter):
    """HOWLINK transport adapter for the JS8Call newline-delimited TCP JSON API."""

    kind: ClassVar[str] = "js8call"
    display_name: ClassVar[str] = "JS8Call TCP API"

    def __init__(self, link_id: str, config: dict[str, Any], ctx: AdapterContext) -> None:
        super().__init__(link_id, config, ctx)
        self._callsign = normalize_address("js8call", str(config.get("callsign", "HOWL"))) or "HOWL"
        self._host = str(config.get("host", "127.0.0.1"))
        self._port = int(config.get("port", 2442))
        self._grid = str(config.get("grid", "")).strip().upper()
        self._mode = str(config.get("mode", "NORMAL")).strip().upper()
        self._reconnect_s = float(config.get("reconnect_s", 2.0))
        self._emit_activity = bool(config.get("emit_activity", True))
        self._radio_group = str(config.get("radio_group", "rig0"))

        self._sock_lock = threading.Lock()
        self._sock: Optional[socket.socket] = None
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

        self._connected = False
        self._ptt_active = False
        self._tx_frame_active = False
        self._tx_frame_until = 0.0
        self._dial_hz: Optional[int] = None
        self._last_snr_db: Optional[float] = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self.ctx.emit_link_state("connecting", mode=self._mode, detail=f"{self._host}:{self._port}")
        self._thread = threading.Thread(
            target=self._io_loop, name=f"howlink-js8-{self.link_id}", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._close_socket()
        if self._thread is not None:
            self._thread.join(timeout=3.0)
            self._thread = None
        self._connected = False
        self._ptt_active = False
        self._tx_frame_active = False
        self.ctx.emit_link_state("stopped", mode=self._mode)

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
            kinds=frozenset({EnvelopeKind.TEXT}),
            max_text_bytes=120,
            max_file_bytes=0,
            supports_ack=False,
            supports_store_forward=True,
            supports_broadcast=True,
            supports_direct=True,
            supports_encryption=False,
            encryption_active=False,
            regulatory_domain=RegulatoryDomain.AMATEUR_PART97,
            half_duplex_rf=True,
            radio_group=self._radio_group,
            modes=_JS8_MODES,
        )

    def is_busy(self) -> bool:
        return self._ptt_active or (
            self._tx_frame_active and time.monotonic() < self._tx_frame_until
        )

    def set_mode(self, mode: str) -> dict[str, Any]:
        target = str(mode).strip().upper()
        if target not in _JS8_MODES:
            raise ValueError(f"Unsupported JS8Call mode {mode!r}; expected one of {_JS8_MODES}")
        self._mode = target
        self.ctx.emit_link_state("connected" if self._connected else "degraded", mode=self._mode)
        return {"mode": self._mode}

    def health(self) -> dict[str, Any]:
        return {
            "ok": self._connected,
            "link_id": self.link_id,
            "kind": self.kind,
            "host": self._host,
            "port": self._port,
            "callsign": self._callsign,
            "mode": self._mode,
            "busy": self.is_busy(),
            "ptt": self._ptt_active,
            "dial_hz": self._dial_hz,
            "last_snr_db": self._last_snr_db,
        }

    def _send_json(self, obj: dict[str, Any]) -> None:
        line = (json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8")
        with self._sock_lock:
            sock = self._sock
            if sock is None:
                raise ConnectionError("JS8Call TCP socket is not connected")
            sock.sendall(line)

    def _format_tx_value(self, req: SendRequest) -> str:
        recip = normalize_address("js8call", req.recipient) if req.recipient else ""
        text = req.text.strip()
        cmd = str(req.meta.get("js8_cmd", "")).strip().upper()

        if recip in ("@HB", "HB", "HEARTBEAT") or cmd in ("@HB", "HB", "HEARTBEAT"):
            base = text or self._grid
            return f"@HB {base}".strip()
        if not recip or recip in ("*", "ALL", "@ALLCALL", "ALLCALL"):
            return f"@ALLCALL {text}".strip() if text else "@ALLCALL"
        if cmd == "MSG":
            body = text if text.upper().startswith("MSG ") else f"MSG {text}".strip()
            return f"{recip} {body}".strip()
        if not text:
            return recip
        return f"{recip} {text}".strip()

    def send(self, req: SendRequest) -> SendResult:
        value = self._format_tx_value(req)
        if not value:
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error="empty JS8Call message")
        tid = new_id()
        frame = {
            "type": "TX.SEND_MESSAGE",
            "value": value,
            "params": {"_ID": tid, "SPEED": self._mode},
        }
        try:
            self._send_json(frame)
            return SendResult(
                ok=True,
                transport_id=tid,
                status=EnvelopeStatus.SENT,
                rf_meta={"mode": self._mode, "bytes": len(value.encode("utf-8"))},
                raw_meta={"js8_value": value},
            )
        except (OSError, ConnectionError) as exc:
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

    def announce(self) -> SendResult:
        req = SendRequest(
            envelope_id=new_id(),
            recipient="@HB",
            kind=EnvelopeKind.TEXT,
            text=self._grid,
            meta={"js8_cmd": "HB"},
        )
        return self.send(req)

    def _io_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                sock = socket.create_connection((self._host, self._port), timeout=3.0)
                sock.settimeout(1.0)
                with self._sock_lock:
                    self._sock = sock
                self._connected = True
                self.ctx.emit_link_state(
                    "connected", mode=self._mode, detail=f"{self._host}:{self._port}"
                )
                # Query station state on connect.
                try:
                    self._send_json({"type": "STATION.GET_CALLSIGN", "value": "", "params": {}})
                    self._send_json({"type": "RIG.GET_FREQ", "value": "", "params": {}})
                except OSError:
                    pass
                self._read_loop(sock)
            except OSError as exc:
                self._connected = False
                self._ptt_active = False
                self._tx_frame_active = False
                self.ctx.emit_link_state("degraded", mode=self._mode, detail=str(exc))
            finally:
                self._close_socket()
            if not self._stop_event.is_set():
                self._stop_event.wait(self._reconnect_s)

    def _read_loop(self, sock: socket.socket) -> None:
        buf = b""
        discarding = False
        while not self._stop_event.is_set():
            try:
                chunk = sock.recv(4096)
            except socket.timeout:
                continue
            if not chunk:
                raise ConnectionError("JS8Call server closed connection")
            if discarding:
                nl_idx = chunk.find(b"\n")
                if nl_idx == -1:
                    continue
                chunk = chunk[nl_idx + 1 :]
                discarding = False
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                if len(line) > _MAX_LINE_BYTES:
                    logger.warning(
                        "Dropping oversized JS8Call JSON line (%d bytes > %d)",
                        len(line),
                        _MAX_LINE_BYTES,
                    )
                    continue
                raw = line.strip()
                if not raw:
                    continue
                try:
                    msg = json.loads(raw.decode("utf-8", errors="replace"))
                except json.JSONDecodeError:
                    logger.debug("Ignoring invalid JS8Call JSON line: %r", raw[:120])
                    continue
                if isinstance(msg, dict):
                    self._handle_message(msg)
            if len(buf) > _MAX_LINE_BYTES:
                logger.warning(
                    "Dropping oversized unterminated JS8Call JSON line (> %d bytes)",
                    _MAX_LINE_BYTES,
                )
                buf = b""
                discarding = True

    def _handle_message(self, msg: dict[str, Any]) -> None:
        msg_type = str(msg.get("type", "")).strip().upper()
        value = str(msg.get("value", "") or "")
        params = msg.get("params") if isinstance(msg.get("params"), dict) else {}
        now = time.time()

        if msg_type == "RIG.PTT":
            ptt_raw = params.get("PTT", value)
            if isinstance(ptt_raw, str):
                self._ptt_active = ptt_raw.strip().lower() in ("1", "true", "on", "tx")
            else:
                self._ptt_active = bool(ptt_raw)
            if not self._ptt_active:
                self._tx_frame_active = False
            return

        if msg_type == "TX.FRAME":
            self._tx_frame_active = bool(value.strip() or params.get("TEXT"))
            self._tx_frame_until = time.monotonic() + 18.0
            return

        if msg_type == "TX.STATUS":
            st = str(params.get("STATUS", value)).strip().upper()
            if st in ("IDLE", "DONE", "RX", ""):
                self._tx_frame_active = False
            return

        if msg_type == "STATION.CALLSIGN" and value.strip():
            self._callsign = normalize_address("js8call", value)
            return

        if msg_type == "RIG.FREQ":
            self._dial_hz = _safe_int(params.get("DIAL"))
            return

        if msg_type == "RX.SPOT":
            call = normalize_address("js8call", str(params.get("CALL") or value.split(":")[0]))
            snr = _safe_float(params.get("SNR"))
            grid = str(params.get("GRID", "")).strip().upper()
            freq = _safe_int(params.get("FREQ"))
            offset = _safe_int(params.get("OFFSET"))
            if snr is not None:
                self._last_snr_db = snr
            if call:
                self.ctx.emit_peer(
                    PeerInfo(
                        link_id=self.link_id,
                        link_kind=self.kind,
                        address=call,
                        display_name=call,
                        snr_db=snr,
                        last_seen=now,
                        meta={"grid": grid, "freq_hz": freq, "offset_hz": offset, "source": "spot"},
                    )
                )
            self.ctx.emit_event(
                "js8call_spot",
                {"link_id": self.link_id, "call": call, "grid": grid, "snr_db": snr, "freq_hz": freq},
            )
            return

        if msg_type == "RX.DIRECTED":
            sender = normalize_address("js8call", str(params.get("FROM", ""))) or "UNKNOWN"
            recip = normalize_address("js8call", str(params.get("TO", self._callsign))) or self._callsign
            text = str(params.get("TEXT") or value).strip()
            snr = _safe_float(params.get("SNR"))
            grid = str(params.get("GRID", "")).strip().upper()
            offset = _safe_int(params.get("OFFSET"))
            freq = _safe_int(params.get("FREQ"))
            if snr is not None:
                self._last_snr_db = snr
            self.ctx.emit_peer(
                PeerInfo(
                    link_id=self.link_id,
                    link_kind=self.kind,
                    address=sender,
                    display_name=sender,
                    snr_db=snr,
                    last_seen=now,
                    meta={"grid": grid, "offset_hz": offset, "freq_hz": freq, "source": "directed"},
                )
            )
            env = Envelope(
                id=new_id(),
                ts=now,
                direction=Direction.RX,
                contact_id=None,
                sender=sender,
                recipient=recip,
                link_id=self.link_id,
                link_kind=self.kind,
                mode=self._mode,
                kind=EnvelopeKind.TEXT,
                text=text,
                status=EnvelopeStatus.RX,
                rf_meta={"snr_db": snr, "offset_hz": offset, "freq_hz": freq, "cmd": params.get("CMD", "")},
                raw_meta=dict(params),
                thread_key=compute_thread_key(
                    Direction.RX, None, sender, recip, self.link_id, self.kind
                ),
            )
            self.ctx.emit_rx(env)
            return

        if msg_type == "RX.ACTIVITY" and self._emit_activity:
            text = str(params.get("TEXT") or value).strip()
            if not text:
                return
            snr = _safe_float(params.get("SNR"))
            offset = _safe_int(params.get("OFFSET"))
            freq = _safe_int(params.get("FREQ"))
            if snr is not None:
                self._last_snr_db = snr
            sender = "JS8"
            if ":" in text:
                cand = text.split(":", 1)[0].strip()
                if cand and len(cand) <= 12 and " " not in cand:
                    sender = normalize_address("js8call", cand)
            env = Envelope(
                id=new_id(),
                ts=now,
                direction=Direction.RX,
                contact_id=None,
                sender=sender,
                recipient="@ALLCALL",
                link_id=self.link_id,
                link_kind=self.kind,
                mode=self._mode,
                kind=EnvelopeKind.TEXT,
                text=text,
                status=EnvelopeStatus.RX,
                rf_meta={"snr_db": snr, "offset_hz": offset, "freq_hz": freq, "activity": True},
                raw_meta=dict(params),
                thread_key=compute_thread_key(
                    Direction.RX, None, sender, "@ALLCALL", self.link_id, self.kind
                ),
            )
            self.ctx.emit_rx(env)


class _JS8TCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int], handler_cls: Any, owner: MockJS8CallServer):
        self.owner = owner
        super().__init__(server_address, handler_cls)


class _JS8ClientHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        owner: MockJS8CallServer = self.server.owner  # type: ignore[attr-defined]
        owner._register_client(self.request)
        try:
            for raw in self.rfile:
                line = raw.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line.decode("utf-8", errors="replace"))
                except json.JSONDecodeError:
                    continue
                if isinstance(msg, dict):
                    owner._handle_client_msg(self.request, msg)
        except OSError:
            pass
        finally:
            owner._unregister_client(self.request)


class MockJS8CallServer:
    """Pure stdlib TCP JSON simulator for JS8Call (:2442)."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        callsign: str = "N0MOCK",
        grid: str = "FN31",
        dial_hz: int = 7078000,
    ) -> None:
        self.host = host
        self._bind_port = int(port)
        self.callsign = callsign
        self.grid = grid
        self.dial_hz = int(dial_hz)

        self._lock = threading.Lock()
        self._clients: list[socket.socket] = []
        self.tx_history: list[str] = []
        self._server: Optional[_JS8TCPServer] = None
        self._thread: Optional[threading.Thread] = None
        self.port: int = 0

    def start(self) -> MockJS8CallServer:
        if self._server is not None:
            return self
        srv = _JS8TCPServer((self.host, self._bind_port), _JS8ClientHandler, self)
        self.port = int(srv.server_address[1])
        self._server = srv
        self._thread = threading.Thread(
            target=srv.serve_forever, name=f"mock-js8call-{self.port}", daemon=True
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

    def __enter__(self) -> MockJS8CallServer:
        return self.start()

    def __exit__(self, *args: Any) -> None:
        self.stop()

    def _register_client(self, sock: socket.socket) -> None:
        with self._lock:
            self._clients.append(sock)

    def _unregister_client(self, sock: socket.socket) -> None:
        with self._lock:
            if sock in self._clients:
                self._clients.remove(sock)

    def _send_to(self, sock: socket.socket, obj: dict[str, Any]) -> None:
        data = (json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8")
        try:
            sock.sendall(data)
        except OSError:
            self._unregister_client(sock)

    def broadcast(self, obj: dict[str, Any], *, exclude: Optional[socket.socket] = None) -> None:
        data = (json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8")
        with self._lock:
            targets = [c for c in self._clients if c is not exclude]
        for sock in targets:
            try:
                sock.sendall(data)
            except OSError:
                self._unregister_client(sock)

    def inject_directed(
        self,
        from_call: str,
        to_call: str,
        text: str,
        *,
        snr_db: float = -18.0,
        grid: str = "",
        offset_hz: int = 1200,
    ) -> None:
        self.broadcast(
            {
                "type": "RX.DIRECTED",
                "value": f"{from_call}: {to_call} {text}",
                "params": {
                    "FROM": from_call,
                    "TO": to_call,
                    "TEXT": text,
                    "SNR": snr_db,
                    "GRID": grid,
                    "OFFSET": offset_hz,
                    "FREQ": self.dial_hz + offset_hz,
                    "UTC": int(time.time() * 1000),
                },
            }
        )

    def inject_activity(
        self, text: str, *, snr_db: float = -22.0, offset_hz: int = 1000
    ) -> None:
        self.broadcast(
            {
                "type": "RX.ACTIVITY",
                "value": text,
                "params": {
                    "TEXT": text,
                    "SNR": snr_db,
                    "OFFSET": offset_hz,
                    "FREQ": self.dial_hz + offset_hz,
                    "UTC": int(time.time() * 1000),
                },
            }
        )

    def inject_spot(
        self, call: str, *, grid: str = "EM10", snr_db: float = -24.0, offset_hz: int = 1500
    ) -> None:
        self.broadcast(
            {
                "type": "RX.SPOT",
                "value": f"{call}: @HB {grid}",
                "params": {
                    "CALL": call,
                    "GRID": grid,
                    "SNR": snr_db,
                    "OFFSET": offset_hz,
                    "FREQ": self.dial_hz + offset_hz,
                    "UTC": int(time.time() * 1000),
                },
            }
        )

    def _handle_client_msg(self, sock: socket.socket, msg: dict[str, Any]) -> None:
        msg_type = str(msg.get("type", "")).strip().upper()
        value = str(msg.get("value", "") or "")
        params = msg.get("params") if isinstance(msg.get("params"), dict) else {}

        if msg_type == "STATION.GET_CALLSIGN":
            self._send_to(sock, {"type": "STATION.CALLSIGN", "value": self.callsign, "params": {}})
        elif msg_type == "STATION.GET_GRID":
            self._send_to(sock, {"type": "STATION.GRID", "value": self.grid, "params": {}})
        elif msg_type == "RIG.GET_FREQ":
            self._send_to(
                sock,
                {"type": "RIG.FREQ", "value": "", "params": {"DIAL": self.dial_hz, "OFFSET": 1500}},
            )
        elif msg_type == "TX.SEND_MESSAGE":
            with self._lock:
                self.tx_history.append(value)
            self.broadcast({"type": "RIG.PTT", "value": "on", "params": {"PTT": True}})
            self.broadcast({"type": "TX.FRAME", "value": value, "params": {"TEXT": value}})
            # Deliver to other connected clients as RX.DIRECTED if addressed, else RX.ACTIVITY.
            parts = value.strip().split(None, 1)
            if len(parts) == 2 and not parts[0].startswith("@"):
                to_call, body = parts[0], parts[1]
                self.broadcast(
                    {
                        "type": "RX.DIRECTED",
                        "value": f"{self.callsign}: {to_call} {body}",
                        "params": {
                            "FROM": self.callsign,
                            "TO": to_call,
                            "TEXT": body,
                            "SNR": -12,
                            "OFFSET": 1500,
                            "FREQ": self.dial_hz + 1500,
                            "UTC": int(time.time() * 1000),
                        },
                    },
                    exclude=sock,
                )
            else:
                self.broadcast(
                    {
                        "type": "RX.ACTIVITY",
                        "value": f"{self.callsign}: {value}",
                        "params": {
                            "TEXT": f"{self.callsign}: {value}",
                            "SNR": -15,
                            "OFFSET": 1500,
                            "FREQ": self.dial_hz + 1500,
                            "UTC": int(time.time() * 1000),
                        },
                    },
                    exclude=sock,
                )
            self.broadcast({"type": "RIG.PTT", "value": "off", "params": {"PTT": False}})
            self._send_to(
                sock,
                {"type": "TX.STATUS", "value": "DONE", "params": {"_ID": params.get("_ID", "")}},
            )
