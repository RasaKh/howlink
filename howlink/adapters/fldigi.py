"""fldigi XML-RPC transport adapter and loopback MockFldigiServer for HOWLINK."""

from __future__ import annotations

import http.client
import logging
import re
import threading
import time
from typing import Any, ClassVar, Optional
from xmlrpc.client import Binary as XmlRpcBinary, Error as XmlRpcError, ServerProxy, Transport
from xmlrpc.server import SimpleXMLRPCRequestHandler, SimpleXMLRPCServer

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

_DEFAULT_MODEMS = ("PSK31", "MFSK32", "OLIVIA-8-500", "RTTY", "CW", "MT63-2KL")
_WRAP_BEG = "[WRAP:beg]"
_WRAP_END = "[WRAP:end]"
_WRAP_FN_RE = re.compile(r"\[WRAP:fn\s+([^\]]+)\]", re.IGNORECASE)
_WRAP_CHK_RE = re.compile(r"\[WRAP:chksum\s+([0-9A-Fa-f]{1,8})\]", re.IGNORECASE)
_FLMSG_HDR_RE = re.compile(r"<flmsg\b[^>]*>", re.IGNORECASE)
_FLMSG_TAG_RE = re.compile(r"<([A-Z0-9_]{1,24})>([^<\r\n]*)", re.IGNORECASE)
_DE_CALL_RE = re.compile(r"\bDE\s+([A-Z0-9]{1,3}\d[A-Z0-9]{1,4}(?:-[A-Z0-9]{1,2})?)\b", re.IGNORECASE)


class _TimeoutTransport(Transport):
    """Stdlib XML-RPC HTTP transport with an explicit per-request socket timeout."""

    def __init__(self, timeout: float = 2.5, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.timeout = float(timeout)

    def make_connection(self, host: Any) -> http.client.HTTPConnection:
        if self._connection and host == self._connection[0]:
            return self._connection[1]
        chost, self._extra_headers, _ = self.get_host_info(host)
        conn = http.client.HTTPConnection(chost, timeout=self.timeout)
        self._connection = host, conn
        return conn


def _parse_flmsg(body: str) -> dict[str, Any]:
    """Extract header/field metadata from an flmsg payload block."""
    fields: dict[str, str] = {}
    # Standard NBEMS .k2s format: :tag:len\nvalue (or :tag:len value)
    pos = 0
    n = len(body)
    while pos < n:
        idx = body.find(":", pos)
        if idx < 0:
            break
        # Must start at beginning of line (or string)
        if idx > 0 and body[idx - 1] not in ("\n", "\r"):
            pos = idx + 1
            continue
        colon2 = body.find(":", idx + 1)
        if colon2 < 0 or colon2 - idx > 24:
            pos = idx + 1
            continue
        tag = body[idx + 1 : colon2].strip().lower()
        nl = body.find("\n", colon2 + 1)
        sp = body.find(" ", colon2 + 1)
        sep = nl if (sp < 0 or (0 <= nl < sp)) else sp
        if sep < 0:
            break
        len_str = body[colon2 + 1 : sep].strip()
        if tag and len_str.isdigit():
            val_len = int(len_str)
            val_start = sep + 1
            val = body[val_start : val_start + val_len].strip()
            if tag not in fields:
                fields[tag] = val
            pos = val_start + val_len
        else:
            pos = colon2 + 1
    for match in _FLMSG_TAG_RE.finditer(body):
        key = match.group(1).strip().lower()
        val = match.group(2).strip()
        if key and val and key not in ("flmsg", "wrap") and key not in fields:
            fields[key] = val
    return fields


def _strip_wrap_headers(inner: str) -> tuple[str, str, str]:
    """Return ``(filename, checksum, clean_body)`` for a WRAP interior block."""
    filename = "wrap_message.txt"
    checksum = ""
    fn_match = _WRAP_FN_RE.search(inner)
    if fn_match:
        filename = fn_match.group(1).strip() or filename
    chk_match = _WRAP_CHK_RE.search(inner)
    if chk_match:
        checksum = chk_match.group(1).strip().upper()
    cleaned = inner
    cleaned = cleaned.replace("[WRAP:crlf]", "\r\n").replace("[WRAP:lf]", "\n")
    cleaned = _WRAP_FN_RE.sub("", cleaned)
    cleaned = _WRAP_CHK_RE.sub("", cleaned)
    return filename, checksum, cleaned.strip("\r\n")


class WrapStreamScanner:
    """Incremental scanner extracting ``[WRAP:beg]...[WRAP:end]`` and ``<flmsg>`` blocks."""

    def __init__(self, max_buffer_chars: int = 65536) -> None:
        self._buf = ""
        self._max_buffer_chars = max(4096, int(max_buffer_chars))

    def reset(self) -> None:
        self._buf = ""

    def _has_open_block(self) -> bool:
        if _WRAP_BEG in self._buf:
            return True
        fm_match = _FLMSG_HDR_RE.search(self._buf)
        if fm_match is not None and self._buf.lower().find("</flmsg>", fm_match.end()) == -1:
            return True
        return False

    def pending_text(self) -> str:
        """Return any buffered text not inside an open WRAP or flmsg block."""
        if self._has_open_block():
            return ""
        return self._buf

    def drain_plain(self) -> str:
        """Drain buffered plain text when no open WRAP or flmsg block is active."""
        if self._has_open_block():
            return ""
        out = self._buf
        self._buf = ""
        return out

    def feed(self, chunk: str) -> list[dict[str, Any]]:
        """Consume newly received RX text and return parsed events.

        Each returned dict has ``type`` in ``{"text", "wrap", "flmsg"}``.
        """
        if chunk:
            self._buf += chunk
        events: list[dict[str, Any]] = []

        while self._buf:
            beg_idx = self._buf.find(_WRAP_BEG)
            if beg_idx == -1:
                # Look for standalone <flmsg>...</flmsg> or <flmsg ...> blocks.
                fm_match = _FLMSG_HDR_RE.search(self._buf)
                if fm_match is None:
                    # Wait if the tail might be the start of a [WRAP:beg] or <flmsg> tag.
                    hold = 0
                    for marker in (_WRAP_BEG, "<flmsg"):
                        max_k = min(len(marker) - 1, len(self._buf))
                        for k in range(max_k, 0, -1):
                            if self._buf.lower().endswith(marker[:k].lower()):
                                hold = max(hold, k)
                                break
                    emit_end = len(self._buf) - hold
                    if emit_end > 0:
                        text_part = self._buf[:emit_end]
                        self._buf = self._buf[emit_end:]
                        if "\n" in text_part or "\r" in text_part:
                            nl = max(text_part.rfind("\n"), text_part.rfind("\r"))
                            ready = text_part[: nl + 1]
                            rem = text_part[nl + 1 :]
                            self._buf = rem + self._buf
                            if ready.strip():
                                events.append({"type": "text", "text": ready})
                        else:
                            # Put back until newline or caller calls drain_plain().
                            self._buf = text_part + self._buf
                    break

                # Emit any plain text before <flmsg>.
                if fm_match.start() > 0:
                    pre = self._buf[: fm_match.start()]
                    if pre.strip():
                        events.append({"type": "text", "text": pre})
                end_tag = self._buf.lower().find("</flmsg>", fm_match.end())
                if end_tag == -1:
                    if len(self._buf) - fm_match.start() > self._max_buffer_chars:
                        events.append({"type": "text", "text": self._buf})
                        self._buf = ""
                    else:
                        self._buf = self._buf[fm_match.start() :]
                    break
                end_pos = end_tag + len("</flmsg>")
                raw_flmsg = self._buf[fm_match.start() : end_pos]
                self._buf = self._buf[end_pos:]
                events.append(
                    {
                        "type": "flmsg",
                        "filename": "flmsg.k2s",
                        "body": raw_flmsg,
                        "fields": _parse_flmsg(raw_flmsg),
                    }
                )
                continue

            # Emit any plain text before [WRAP:beg].
            if beg_idx > 0:
                pre = self._buf[:beg_idx]
                if pre.strip():
                    events.append({"type": "text", "text": pre})
                self._buf = self._buf[beg_idx:]

            end_idx = self._buf.find(_WRAP_END, len(_WRAP_BEG))
            if end_idx == -1:
                if len(self._buf) > self._max_buffer_chars:
                    # Drop stalled open block to bound memory.
                    events.append({"type": "text", "text": self._buf})
                    self._buf = ""
                break

            inner = self._buf[len(_WRAP_BEG) : end_idx]
            self._buf = self._buf[end_idx + len(_WRAP_END) :]
            filename, checksum, clean_body = _strip_wrap_headers(inner)
            is_flmsg = bool(_FLMSG_HDR_RE.search(clean_body))
            ev: dict[str, Any] = {
                "type": "flmsg" if is_flmsg else "wrap",
                "filename": filename,
                "checksum": checksum,
                "body": clean_body,
                "raw": _WRAP_BEG + inner + _WRAP_END,
            }
            if is_flmsg:
                ev["fields"] = _parse_flmsg(clean_body)
            events.append(ev)

        return events


def _extract_sender(text: str) -> str:
    m = _DE_CALL_RE.search(text)
    if m:
        return normalize_address("fldigi", m.group(1))
    return "FLDIGI"


class FldigiAdapter(LinkAdapter):
    """HOWLINK transport adapter talking to fldigi's XML-RPC server."""

    kind: ClassVar[str] = "fldigi"
    display_name: ClassVar[str] = "fldigi XML-RPC"

    def __init__(self, link_id: str, config: dict[str, Any], ctx: AdapterContext) -> None:
        super().__init__(link_id, config, ctx)
        self._callsign = normalize_address("fldigi", str(config.get("callsign", "HOWL"))) or "HOWL"
        self._host = str(config.get("host", "127.0.0.1"))
        self._port = int(config.get("port", 7362))
        self._url = str(config.get("url", f"http://{self._host}:{self._port}/RPC2"))
        self._rpc_timeout = float(config.get("rpc_timeout_s", 2.5))
        self._poll_interval_s = float(config.get("poll_interval_s", 0.25))
        self._idle_flush_s = float(config.get("idle_flush_s", 1.0))
        self._radio_group = str(config.get("radio_group", "rig0"))

        self._rpc_lock = threading.Lock()
        self._transport = _TimeoutTransport(timeout=self._rpc_timeout)
        self._proxy: Optional[ServerProxy] = ServerProxy(
            self._url,
            transport=self._transport,
            allow_none=True,
            use_builtin_types=True,
        )

        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._connected = False
        self._version = ""
        self._mode = str(config.get("mode", "PSK31"))
        self._available_modems: tuple[str, ...] = _DEFAULT_MODEMS
        self._rx_cursor = 0
        self._last_rx_ts = 0.0
        self._trx_status = "RX"
        self._scanner = WrapStreamScanner()

    def _rpc(self, method_path: str, *args: Any) -> Any:
        with self._rpc_lock:
            if self._proxy is None:
                self._transport = _TimeoutTransport(timeout=self._rpc_timeout)
                self._proxy = ServerProxy(
                    self._url,
                    transport=self._transport,
                    allow_none=True,
                    use_builtin_types=True,
                )
            fn: Any = self._proxy
            for part in method_path.split("."):
                fn = getattr(fn, part)
            return fn(*args)

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self.ctx.emit_link_state("connecting", mode=self._mode, detail=self._url)
        self._thread = threading.Thread(
            target=self._poll_loop, name=f"howlink-fldigi-{self.link_id}", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=3.0)
            self._thread = None
        with self._rpc_lock:
            if self._transport is not None:
                try:
                    self._transport.close()
                except Exception:
                    pass
            self._proxy = None
        self._connected = False
        self.ctx.emit_link_state("stopped", mode=self._mode)

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.TEXT, EnvelopeKind.FILE}),
            max_text_bytes=4096,
            max_file_bytes=65536,
            supports_ack=False,
            supports_store_forward=False,
            supports_broadcast=True,
            supports_direct=True,
            supports_encryption=False,
            encryption_active=False,
            regulatory_domain=RegulatoryDomain.AMATEUR_PART97,
            half_duplex_rf=True,
            radio_group=self._radio_group,
            modes=self._available_modems,
        )

    def is_busy(self) -> bool:
        try:
            status = str(self._rpc("main.get_trx_status") or "RX").strip().upper()
            self._trx_status = status
        except Exception:
            return False
        return status in ("TX", "TUNE")

    def set_mode(self, mode: str) -> dict[str, Any]:
        target = str(mode).strip()
        if not target:
            raise ValueError("mode must be non-empty")
        self._rpc("modem.set_by_name", target)
        actual = str(self._rpc("modem.get_name") or target)
        self._mode = actual
        self.ctx.emit_link_state("connected" if self._connected else "degraded", mode=actual)
        return {"mode": actual}

    def abort_tx(self) -> bool:
        try:
            self._rpc("main.abort")
            return True
        except Exception:
            try:
                self._rpc("main.rx")
                return True
            except Exception:
                return False

    def health(self) -> dict[str, Any]:
        return {
            "ok": self._connected,
            "link_id": self.link_id,
            "kind": self.kind,
            "url": self._url,
            "version": self._version,
            "mode": self._mode,
            "trx_status": self._trx_status,
            "rx_cursor": self._rx_cursor,
            "busy": self._trx_status in ("TX", "TUNE"),
        }

    def send(self, req: SendRequest) -> SendResult:
        if req.kind == EnvelopeKind.FILE:
            raw_text = req.payload.decode("utf-8", errors="replace") if req.payload else req.text
            fname = req.filename or "message.txt"
            payload_text = f"{_WRAP_BEG}\n[WRAP:fn {fname}]\n{raw_text}\n{_WRAP_END}\n"
        else:
            body = req.text.strip()
            if not body:
                return SendResult(ok=False, status=EnvelopeStatus.FAILED, error="empty message")
            recip = normalize_address("fldigi", req.recipient) if req.recipient else ""
            if recip and recip not in ("*", "CQ", "ALL"):
                payload_text = f"{recip} DE {self._callsign}: {body}\n"
            else:
                payload_text = f"{body}\n"

        # Auto-append ^r so fldigi automatically drops back to RX after sending.
        if "^r" not in payload_text:
            payload_text = payload_text.rstrip() + " ^r\n"

        try:
            if req.mode and req.mode != self._mode:
                self.set_mode(req.mode)
            self._rpc("text.clear_tx")
            self._rpc("text.add_tx", payload_text)
            self._rpc("main.tx")
            return SendResult(
                ok=True,
                transport_id=new_id(),
                status=EnvelopeStatus.SENT,
                rf_meta={"mode": self._mode, "bytes": len(payload_text.encode("utf-8"))},
            )
        except (XmlRpcError, OSError, TimeoutError) as exc:
            logger.warning("fldigi send failed on %s: %s", self.link_id, exc)
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

    def _connect_handshake(self) -> None:
        version = str(self._rpc("fldigi.version") or "")
        names_raw = self._rpc("modem.get_names")
        if isinstance(names_raw, (list, tuple)) and names_raw:
            self._available_modems = tuple(str(n) for n in names_raw)
        cur_mode = str(self._rpc("modem.get_name") or self._mode)
        cur_len = int(self._rpc("rx.get_length") or 0)
        self._version = version
        self._mode = cur_mode
        # Start reading from current buffer end unless empty.
        self._rx_cursor = max(0, cur_len)
        self._trx_status = str(self._rpc("main.get_trx_status") or "RX").strip().upper()
        self._connected = True
        self.ctx.emit_link_state(
            "connected",
            mode=self._mode,
            detail=f"fldigi {self._version}".strip(),
            metrics={"modems": len(self._available_modems)},
        )

    def _poll_rx_once(self) -> None:
        self._trx_status = str(self._rpc("main.get_trx_status") or "RX").strip().upper()
        cur_len = int(self._rpc("rx.get_length") or 0)
        if cur_len < self._rx_cursor:
            # fldigi cleared its RX text pane; reset cursor to start of new data.
            self._rx_cursor = 0
            self._scanner.reset()
        if cur_len > self._rx_cursor:
            delta = cur_len - self._rx_cursor
            raw_data = self._rpc("rx.get_data", self._rx_cursor, delta)
            self._rx_cursor = cur_len
            if isinstance(raw_data, XmlRpcBinary):
                text = raw_data.data.decode("utf-8", errors="replace")
            elif isinstance(raw_data, (bytes, bytearray)):
                text = bytes(raw_data).decode("utf-8", errors="replace")
            else:
                text = str(raw_data or "")
            if text:
                self._last_rx_ts = time.monotonic()
                for ev in self._scanner.feed(text):
                    self._emit_scanned_event(ev)
        elif (
            self._scanner.pending_text().strip()
            and (time.monotonic() - self._last_rx_ts) >= self._idle_flush_s
        ):
            flushed = self._scanner.drain_plain()
            if flushed.strip():
                self._emit_scanned_event({"type": "text", "text": flushed})

    def _emit_scanned_event(self, ev: dict[str, Any]) -> None:
        now = time.time()
        ev_type = ev.get("type", "text")
        if ev_type == "text":
            text = str(ev.get("text", "")).strip()
            if not text:
                return
            sender = _extract_sender(text)
            if sender != "FLDIGI":
                self.ctx.emit_peer(
                    PeerInfo(
                        link_id=self.link_id,
                        link_kind=self.kind,
                        address=sender,
                        display_name=sender,
                        last_seen=now,
                        meta={"mode": self._mode},
                    )
                )
            env = Envelope(
                id=new_id(),
                ts=now,
                direction=Direction.RX,
                contact_id=None,
                sender=sender,
                recipient=self._callsign,
                link_id=self.link_id,
                link_kind=self.kind,
                mode=self._mode,
                kind=EnvelopeKind.TEXT,
                text=text,
                status=EnvelopeStatus.RX,
                thread_key=compute_thread_key(
                    Direction.RX, None, sender, self._callsign, self.link_id, self.kind
                ),
            )
            self.ctx.emit_rx(env)
            return

        body = str(ev.get("body", ""))
        filename = str(ev.get("filename", "wrap.txt"))
        fields = ev.get("fields", {}) or {}
        mime = "application/x-flmsg" if ev_type == "flmsg" else "text/plain"
        art = self.ctx.store_artifact(
            body.encode("utf-8"),
            EnvelopeKind.FILE.value,
            mime,
            filename,
            meta={"checksum": ev.get("checksum", ""), "flmsg": fields, "type": ev_type},
        )
        sender = normalize_address("fldigi", str(fields.get("call") or fields.get("from") or "")) or _extract_sender(body)
        summary = f"[{ev_type.upper()}] {filename}"
        if fields.get("form"):
            summary += f" ({fields['form']})"
        if fields.get("msg"):
            summary += f": {str(fields['msg'])[:120]}"
        env = Envelope(
            id=new_id(),
            ts=now,
            direction=Direction.RX,
            contact_id=None,
            sender=sender,
            recipient=self._callsign,
            link_id=self.link_id,
            link_kind=self.kind,
            mode=self._mode,
            kind=EnvelopeKind.FILE,
            text=summary,
            artifact_id=art.id,
            status=EnvelopeStatus.RX,
            raw_meta={"wrap_type": ev_type, "filename": filename, "checksum": ev.get("checksum", ""), "flmsg": fields},
            thread_key=compute_thread_key(
                Direction.RX, None, sender, self._callsign, self.link_id, self.kind
            ),
        )
        self.ctx.emit_rx(env)
        self.ctx.emit_event("fldigi_wrap", {"link_id": self.link_id, "type": ev_type, "filename": filename, "artifact_id": art.id})

    def _poll_loop(self) -> None:
        while not self._stop_event.is_set():
            if not self._connected:
                try:
                    self._connect_handshake()
                except Exception as exc:
                    self._connected = False
                    self.ctx.emit_link_state("degraded", mode=self._mode, detail=str(exc))
                    self._stop_event.wait(2.0)
                    continue
            try:
                self._poll_rx_once()
            except Exception as exc:
                self._connected = False
                self.ctx.emit_link_state("degraded", mode=self._mode, detail=str(exc))
                self._stop_event.wait(1.0)
                continue
            self._stop_event.wait(self._poll_interval_s)


class _QuietXMLRPCRequestHandler(SimpleXMLRPCRequestHandler):
    rpc_paths = ("/RPC2", "/")

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return


class MockFldigiServer:
    """In-process stdlib XML-RPC simulator for fldigi with optional peer linking."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        version: str = "4.2.05-mock",
        modems: tuple[str, ...] = _DEFAULT_MODEMS,
        default_modem: str = "PSK31",
        tx_duration_s: float = 0.05,
    ) -> None:
        self.host = host
        self._bind_port = int(port)
        self.version = version
        self._modems = list(modems)
        self._modem = default_modem if default_modem in self._modems else self._modems[0]
        self._tx_duration_s = float(tx_duration_s)

        self._lock = threading.Lock()
        self._rx_buf = ""
        self._tx_buf = ""
        self._trx_status = "RX"
        self._peers: list[MockFldigiServer] = []
        self.tx_history: list[str] = []

        self._server: Optional[SimpleXMLRPCServer] = None
        self._thread: Optional[threading.Thread] = None
        self.port: int = 0

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}/RPC2"

    def link_peer(self, other: MockFldigiServer, bidirectional: bool = True) -> None:
        """Connect this mock fldigi instance to another so TX delivers to peer RX."""
        with self._lock:
            if other not in self._peers:
                self._peers.append(other)
        if bidirectional:
            other.link_peer(self, bidirectional=False)

    def inject_rx(self, text: str) -> None:
        with self._lock:
            self._rx_buf += text

    def clear_rx(self) -> bool:
        with self._lock:
            self._rx_buf = ""
        return True

    def start(self) -> MockFldigiServer:
        if self._server is not None:
            return self
        server = SimpleXMLRPCServer(
            (self.host, self._bind_port),
            requestHandler=_QuietXMLRPCRequestHandler,
            allow_none=True,
            logRequests=False,
        )
        server.allow_reuse_address = True
        self.port = int(server.server_address[1])

        server.register_function(lambda: self.version, "fldigi.version")
        server.register_function(self._get_names, "modem.get_names")
        server.register_function(self._get_name, "modem.get_name")
        server.register_function(self._set_by_name, "modem.set_by_name")
        server.register_function(self._rx_get_length, "rx.get_length")
        server.register_function(self._rx_get_data, "rx.get_data")
        server.register_function(self.clear_rx, "rx.clear")
        server.register_function(self._text_clear_tx, "text.clear_tx")
        server.register_function(self._text_add_tx, "text.add_tx")
        server.register_function(self._text_get_tx, "text.get_tx")
        server.register_function(self._main_tx, "main.tx")
        server.register_function(self._main_rx, "main.rx")
        server.register_function(self._main_rx, "main.abort")
        server.register_function(self._get_trx_status, "main.get_trx_status")

        self._server = server
        self._thread = threading.Thread(
            target=server.serve_forever, name=f"mock-fldigi-{self.port}", daemon=True
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        srv = self._server
        self._server = None
        if srv is not None:
            srv.shutdown()
            srv.server_close()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def __enter__(self) -> MockFldigiServer:
        return self.start()

    def __exit__(self, *args: Any) -> None:
        self.stop()

    def _get_names(self) -> list[str]:
        with self._lock:
            return list(self._modems)

    def _get_name(self) -> str:
        with self._lock:
            return self._modem

    def _set_by_name(self, name: str) -> str:
        with self._lock:
            target = str(name)
            if target not in self._modems:
                self._modems.append(target)
            self._modem = target
            return self._modem

    def _rx_get_length(self) -> int:
        with self._lock:
            return len(self._rx_buf)

    def _rx_get_data(self, start: int = 0, length: int = -1) -> str:
        with self._lock:
            s = max(0, int(start))
            if length is None or int(length) < 0:
                return self._rx_buf[s:]
            return self._rx_buf[s : s + int(length)]

    def _text_clear_tx(self) -> bool:
        with self._lock:
            self._tx_buf = ""
        return True

    def _text_add_tx(self, text: str) -> bool:
        with self._lock:
            self._tx_buf += str(text)
        return True

    def _text_get_tx(self) -> str:
        with self._lock:
            return self._tx_buf

    def _get_trx_status(self) -> str:
        with self._lock:
            return self._trx_status

    def _main_rx(self) -> bool:
        with self._lock:
            self._trx_status = "RX"
        return True

    def _main_tx(self) -> bool:
        with self._lock:
            payload = self._tx_buf
            self._tx_buf = ""
            auto_rx = "^r" in payload
            delivered = payload.replace("^r", "")
            self._trx_status = "TX"
            self.tx_history.append(payload)
            peers = list(self._peers)

        def _finish_tx() -> None:
            for peer in peers:
                peer.inject_rx(delivered)
            if auto_rx:
                with self._lock:
                    self._trx_status = "RX"

        if self._tx_duration_s > 0.0:
            t = threading.Timer(self._tx_duration_s, _finish_tx)
            t.daemon = True
            t.start()
        else:
            _finish_tx()
        return True
