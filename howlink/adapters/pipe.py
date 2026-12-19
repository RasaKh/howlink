"""Generic JSON-lines subprocess adapter for HowLink.

Spawns a configured child command (``shell=False`` by default,
``start_new_session=True``) and exchanges newline-delimited JSON objects over
``stdin``/``stdout``:

  - Parent -> child: ``hello``, ``tx``, ``ping``, ``pong``, ``announce``,
    ``abort``, ``set_mode``, ``shutdown``.
  - Child -> parent: ``hello``, ``rx``, ``receipt``, ``peer``, ``status``,
    ``ping``, ``pong``, ``shutdown``.

Enforces a 4 MiB line guard on stdout/stdin, keeps a bounded ``stderr`` tail
ring, restarts exited children with exponential backoff, and performs clean
``shutdown`` -> ``SIGTERM`` -> ``SIGKILL`` process-group teardown.
"""

from __future__ import annotations

import base64
import collections
import json
import mimetypes
import os
import shlex
import signal
import subprocess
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

DEFAULT_MAX_LINE_BYTES = 4 * 1024 * 1024  # 4 MiB
_STDERR_MAX_LINE_BYTES = 8192
_PROTOCOL_VERSION = 1

_STATUS_MAP = {s.value: s for s in EnvelopeStatus}
_KIND_MAP = {k.value: k for k in EnvelopeKind}


def _parse_regulatory_domain(raw: Any) -> RegulatoryDomain:
    if isinstance(raw, RegulatoryDomain):
        return raw
    if isinstance(raw, str):
        try:
            return RegulatoryDomain(raw.strip().lower())
        except ValueError:
            pass
    return RegulatoryDomain.UNKNOWN


def _iter_bounded_lines(stream: Any, max_bytes: int, on_oversize: Any):
    """Yield newline-terminated raw byte lines from a binary pipe without OOMing.

    Lines exceeding ``max_bytes`` are discarded up to the next newline and
    ``on_oversize(length)`` is invoked.
    """
    buf = bytearray()
    discarding = False
    discarded_len = 0
    read_fn = getattr(stream, "read", None)
    if read_fn is None:
        return
    while True:
        chunk = read_fn(65536)
        if not chunk:
            if discarding:
                on_oversize(discarded_len)
            elif buf:
                yield bytes(buf)
            return
        start = 0
        while start < len(chunk):
            nl = chunk.find(b"\n", start)
            if discarding:
                if nl < 0:
                    discarded_len += len(chunk) - start
                    start = len(chunk)
                else:
                    discarded_len += nl - start
                    on_oversize(discarded_len)
                    discarding = False
                    discarded_len = 0
                    start = nl + 1
                continue
            if nl < 0:
                piece = chunk[start:]
                if len(buf) + len(piece) > max_bytes:
                    discarding = True
                    discarded_len = len(buf) + len(piece)
                    buf.clear()
                else:
                    buf.extend(piece)
                start = len(chunk)
            else:
                piece = chunk[start:nl]
                if len(buf) + len(piece) > max_bytes:
                    on_oversize(len(buf) + len(piece))
                    buf.clear()
                else:
                    buf.extend(piece)
                    line = bytes(buf)
                    buf.clear()
                    yield line
                start = nl + 1


class PipeAdapter(LinkAdapter):
    """LinkAdapter bridging any external program over JSON-lines stdio."""

    kind: ClassVar[str] = "pipe"
    display_name: ClassVar[str] = "Subprocess Pipe"

    def __init__(self, link_id: str, config: dict, ctx: AdapterContext) -> None:
        super().__init__(link_id, config, ctx)
        raw_cmd = config.get("command") if "command" in config else config.get("cmd")
        self.shell = bool(config.get("shell", False))
        if isinstance(raw_cmd, (list, tuple)):
            if not raw_cmd:
                raise ValueError("pipe command list must not be empty")
            if self.shell:
                self.command: str | list[str] = " ".join(shlex.quote(str(x)) for x in raw_cmd)
            else:
                self.command = [str(x) for x in raw_cmd]
        elif isinstance(raw_cmd, str) and raw_cmd.strip():
            self.command = raw_cmd if self.shell else shlex.split(raw_cmd)
        else:
            raise ValueError("pipe adapter requires non-empty 'command'")

        self.cwd: str | None = str(config["cwd"]) if config.get("cwd") else None
        self.extra_env: dict[str, str] = {
            str(k): str(v) for k, v in (config.get("env") or {}).items()
        }
        self.max_line_bytes = int(config.get("max_line_bytes", DEFAULT_MAX_LINE_BYTES))
        if self.max_line_bytes < 1024:
            raise ValueError("max_line_bytes must be >= 1024")
        self.stderr_tail_lines = max(1, int(config.get("stderr_tail_lines", 100)))
        self.restart = bool(config.get("restart", True))
        self.restart_backoff_s = max(0.05, float(config.get("restart_backoff_s", 0.5)))
        self.restart_max_backoff_s = max(
            self.restart_backoff_s, float(config.get("restart_max_backoff_s", 30.0))
        )
        self.stable_uptime_s = float(config.get("stable_uptime_s", 5.0))
        self.shutdown_timeout_s = max(0.1, float(config.get("shutdown_timeout_s", 2.0)))
        self.term_timeout_s = max(0.1, float(config.get("term_timeout_s", 2.0)))
        self.ping_interval_s = max(0.0, float(config.get("ping_interval_s", 0.0)))
        self.regulatory_domain = _parse_regulatory_domain(config.get("regulatory_domain"))
        self.radio_group = str(config.get("radio_group") or "independent")
        self.half_duplex_rf = bool(config.get("half_duplex_rf", False))
        self._caps_override: dict[str, Any] = dict(config.get("capabilities") or {})
        self._remote_info: dict[str, Any] = {}

        # Runtime state
        self._lock = threading.RLock()
        self._write_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._running = False
        self._connected = False
        self._proc: subprocess.Popen[bytes] | None = None
        self._supervisor_thread: threading.Thread | None = None
        self._stderr_tail: collections.deque[str] = collections.deque(
            maxlen=self.stderr_tail_lines
        )
        self._restarts = 0
        self._last_exit_code: int | None = None
        self._last_error = ""
        self._last_pong_ts = 0.0
        self._last_rtt_ms: float | None = None
        self._pending_pings: dict[str, float] = {}
        self._oversized_lines = 0
        self._tx_count = 0
        self._rx_count = 0

    # -- lifecycle -------------------------------------------------------

    def start(self) -> None:
        with self._lock:
            if self._running:
                return
            self._stop_event.clear()
            self._running = True
            self._last_error = ""
            thread = threading.Thread(
                target=self._supervisor_loop,
                name=f"pipe-supervisor-{self.link_id}",
                daemon=True,
            )
            self._supervisor_thread = thread
        thread.start()

    def stop(self) -> None:
        with self._lock:
            self._stop_event.set()
            self._running = False
            self._connected = False
            proc = self._proc
            sup = self._supervisor_thread
            self._supervisor_thread = None

        if proc is not None:
            self._terminate_proc(proc)
        if sup is not None and sup.is_alive():
            sup.join(timeout=self.shutdown_timeout_s + self.term_timeout_s + 2.0)
        self.ctx.emit_link_state("stopped", detail="pipe stopped")

    def _supervisor_loop(self) -> None:
        backoff = self.restart_backoff_s
        while not self._stop_event.is_set():
            started_at = time.monotonic()
            try:
                proc = self._spawn()
            except Exception as exc:
                with self._lock:
                    self._last_error = f"spawn failed: {exc}"
                    self._connected = False
                self.ctx.emit_link_state("error", detail=f"spawn failed: {exc}")
                if not self.restart or self._stop_event.is_set():
                    break
                if self._stop_event.wait(backoff):
                    break
                backoff = min(self.restart_max_backoff_s, backoff * 2.0)
                with self._lock:
                    self._restarts += 1
                continue

            should_stop = False
            with self._lock:
                if self._stop_event.is_set():
                    should_stop = True
                else:
                    self._proc = proc
                    self._connected = True
            if should_stop:
                self._terminate_proc(proc)
                self._close_streams(proc)
                break
            self.ctx.emit_link_state(
                "connected",
                detail=f"pid {proc.pid}",
                metrics={"pid": proc.pid},
            )

            self._write_json(
                {
                    "type": "hello",
                    "link_id": self.link_id,
                    "protocol": _PROTOCOL_VERSION,
                }
            )

            stdout_thread = threading.Thread(
                target=self._read_stdout,
                args=(proc,),
                name=f"pipe-stdout-{self.link_id}",
                daemon=True,
            )
            stderr_thread = threading.Thread(
                target=self._read_stderr,
                args=(proc,),
                name=f"pipe-stderr-{self.link_id}",
                daemon=True,
            )
            stdout_thread.start()
            stderr_thread.start()

            ping_thread: threading.Thread | None = None
            if self.ping_interval_s > 0:
                ping_thread = threading.Thread(
                    target=self._ping_loop,
                    args=(proc,),
                    name=f"pipe-ping-{self.link_id}",
                    daemon=True,
                )
                ping_thread.start()

            rc = proc.wait()
            stdout_thread.join(timeout=1.0)
            stderr_thread.join(timeout=1.0)
            if ping_thread is not None:
                ping_thread.join(timeout=0.5)
            self._close_streams(proc)

            with self._lock:
                if self._proc is proc:
                    self._proc = None
                self._connected = False
                self._last_exit_code = rc

            uptime = time.monotonic() - started_at
            if self._stop_event.is_set() or not self.restart:
                break

            if uptime >= self.stable_uptime_s:
                backoff = self.restart_backoff_s
            self.ctx.emit_link_state(
                "reconnecting",
                detail=f"exited with code {rc}; restarting in {backoff:.2f}s",
                metrics={"exit_code": rc, "backoff_s": backoff},
            )
            if self._stop_event.wait(backoff):
                break
            backoff = min(self.restart_max_backoff_s, backoff * 2.0)
            with self._lock:
                self._restarts += 1

    def _spawn(self) -> subprocess.Popen[bytes]:
        env = os.environ.copy()
        env.update(self.extra_env)
        return subprocess.Popen(
            self.command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            shell=self.shell,
            cwd=self.cwd,
            env=env,
            bufsize=0,
            start_new_session=True,
        )

    def _terminate_proc(self, proc: subprocess.Popen[bytes]) -> None:
        if proc.poll() is not None:
            return
        # 1. Polite JSON shutdown message + close stdin.
        try:
            self._write_json({"type": "shutdown", "reason": "stop"}, proc=proc)
        except Exception:
            pass
        with self._write_lock:
            try:
                if proc.stdin is not None and not proc.stdin.closed:
                    proc.stdin.close()
            except Exception:
                pass
        try:
            proc.wait(timeout=self.shutdown_timeout_s)
            return
        except subprocess.TimeoutExpired:
            pass

        # 2. SIGTERM to process group.
        self._kill_group(proc.pid, signal.SIGTERM)
        try:
            proc.wait(timeout=self.term_timeout_s)
            return
        except subprocess.TimeoutExpired:
            pass

        # 3. SIGKILL to process group.
        self._kill_group(proc.pid, signal.SIGKILL)
        try:
            proc.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            pass

    @staticmethod
    def _kill_group(pid: int, sig: int) -> None:
        try:
            pgid = os.getpgid(pid)
            os.killpg(pgid, sig)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                os.kill(pid, sig)
            except (ProcessLookupError, PermissionError, OSError):
                pass

    @staticmethod
    def _close_streams(proc: subprocess.Popen[bytes]) -> None:
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except Exception:
                    pass

    # -- IO loops --------------------------------------------------------

    def _write_json(
        self,
        obj: dict[str, Any],
        proc: subprocess.Popen[bytes] | None = None,
    ) -> bool:
        encoded = (json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8")
        if len(encoded) > self.max_line_bytes:
            raise ValueError(
                f"outbound JSON line exceeds max_line_bytes ({len(encoded)} > {self.max_line_bytes})"
            )
        with self._write_lock:
            target = proc if proc is not None else self._proc
            if target is None or target.poll() is not None or target.stdin is None:
                return False
            try:
                target.stdin.write(encoded)
                target.stdin.flush()
                return True
            except (BrokenPipeError, ValueError, OSError) as exc:
                with self._lock:
                    self._last_error = f"stdin write failed: {exc}"
                return False

    def _ping_loop(self, proc: subprocess.Popen[bytes]) -> None:
        while not self._stop_event.is_set() and proc.poll() is None:
            if self._stop_event.wait(self.ping_interval_s):
                return
            if proc.poll() is not None:
                return
            ping_id = uuid.uuid4().hex[:12]
            with self._lock:
                self._pending_pings[ping_id] = time.monotonic()
                if len(self._pending_pings) > 32:
                    self._pending_pings.pop(next(iter(self._pending_pings)), None)
            self._write_json({"type": "ping", "id": ping_id, "ts": time.time()}, proc=proc)

    def _read_stderr(self, proc: subprocess.Popen[bytes]) -> None:
        stream = proc.stderr
        if stream is None:
            return

        def _on_oversize(length: int) -> None:
            with self._lock:
                self._stderr_tail.append(f"[stderr line truncated: {length} bytes]")

        try:
            for raw in _iter_bounded_lines(stream, _STDERR_MAX_LINE_BYTES, _on_oversize):
                line = raw.decode("utf-8", errors="replace").rstrip("\r")
                with self._lock:
                    self._stderr_tail.append(line)
        except Exception:
            pass

    def _read_stdout(self, proc: subprocess.Popen[bytes]) -> None:
        stream = proc.stdout
        if stream is None:
            return

        def _on_oversize(length: int) -> None:
            with self._lock:
                self._oversized_lines += 1
                self._last_error = f"dropped oversized stdout line ({length} bytes)"

        try:
            for raw in _iter_bounded_lines(stream, self.max_line_bytes, _on_oversize):
                line = raw.decode("utf-8", errors="replace").strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except ValueError as exc:
                    with self._lock:
                        self._last_error = f"invalid JSON from pipe: {exc}"
                    continue
                if isinstance(msg, dict):
                    self._handle_message(msg, proc)
        except Exception as exc:
            with self._lock:
                self._last_error = f"stdout reader error: {exc}"

    def _handle_message(
        self, msg: dict[str, Any], proc: subprocess.Popen[bytes]
    ) -> None:
        mtype = str(msg.get("type") or "").strip().lower()
        try:
            if mtype == "hello":
                with self._lock:
                    self._remote_info = dict(msg)
                self.ctx.emit_link_state(
                    "connected",
                    mode=str(msg.get("mode") or ""),
                    detail=str(msg.get("display_name") or msg.get("name") or f"pid {proc.pid}"),
                    metrics={"pid": proc.pid, "protocol": msg.get("protocol")},
                )
                return

            if mtype == "ping":
                self._write_json(
                    {"type": "pong", "id": msg.get("id"), "ts": time.time()},
                    proc=proc,
                )
                return

            if mtype == "pong":
                now = time.monotonic()
                with self._lock:
                    self._last_pong_ts = time.time()
                    ping_id = msg.get("id")
                    if ping_id in self._pending_pings:
                        sent = self._pending_pings.pop(ping_id)
                        self._last_rtt_ms = round((now - sent) * 1000.0, 2)
                return

            if mtype == "status":
                self.ctx.emit_link_state(
                    str(msg.get("status") or "ok"),
                    mode=str(msg.get("mode") or ""),
                    detail=str(msg.get("detail") or ""),
                    metrics=msg.get("metrics") if isinstance(msg.get("metrics"), dict) else None,
                )
                return

            if mtype == "peer":
                addr = str(msg.get("address") or msg.get("id") or "")
                if not addr:
                    return
                peer = PeerInfo(
                    link_id=self.link_id,
                    link_kind=self.kind,
                    address=addr,
                    display_name=str(msg.get("display_name") or addr),
                    snr_db=msg.get("snr_db"),
                    rssi_dbm=msg.get("rssi_dbm"),
                    hops=msg.get("hops"),
                    battery_pct=msg.get("battery_pct"),
                    lat=msg.get("lat"),
                    lon=msg.get("lon"),
                    alt_m=msg.get("alt_m"),
                    last_seen=float(msg.get("last_seen") or time.time()),
                    meta=dict(msg.get("meta") or {}),
                )
                self.ctx.emit_peer(peer)
                return

            if mtype == "receipt":
                env_id = str(msg.get("id") or msg.get("envelope_id") or "")
                if not env_id:
                    return
                raw_status = str(msg.get("status") or "sent").strip().lower()
                status = _STATUS_MAP.get(raw_status, EnvelopeStatus.SENT)
                self.ctx.update_status(
                    env_id,
                    status,
                    detail=str(msg.get("detail") or msg.get("error") or ""),
                    rf_meta=msg.get("rf_meta") if isinstance(msg.get("rf_meta"), dict) else None,
                    raw_meta=msg,
                )
                return

            if mtype == "rx":
                self._handle_rx(msg)
                return

            if mtype == "shutdown":
                self.ctx.emit_link_state(
                    "disconnected",
                    detail=str(msg.get("reason") or "child requested shutdown"),
                )
                return
        except Exception as exc:
            with self._lock:
                self._last_error = f"pipe message {mtype!r} error: {exc}"

    def _handle_rx(self, msg: dict[str, Any]) -> None:
        raw_kind = str(msg.get("kind") or "text").strip().lower()
        kind = _KIND_MAP.get(raw_kind, EnvelopeKind.TEXT)
        raw_status = str(msg.get("status") or "rx").strip().lower()
        status = _STATUS_MAP.get(raw_status, EnvelopeStatus.RX)
        sender = str(msg.get("sender") or msg.get("from") or "UNKNOWN")
        recipient = str(msg.get("recipient") or msg.get("to") or "")
        text = str(msg.get("text") or "")
        artifact_id: str | None = None

        payload_b64 = msg.get("payload_b64")
        if payload_b64:
            data = base64.b64decode(payload_b64, validate=True)
            filename = os.path.basename(str(msg.get("filename") or f"pipe-{kind.value}.bin"))
            mime = str(
                msg.get("mime_type")
                or mimetypes.guess_type(filename)[0]
                or "application/octet-stream"
            )
            art = self.ctx.store_artifact(
                data,
                kind.value,
                mime,
                filename,
                meta={"sender": sender, "link_id": self.link_id},
            )
            artifact_id = art.id

        env = Envelope(
            id=str(msg.get("id") or uuid.uuid4().hex),
            ts=float(msg.get("ts") or time.time()),
            direction=Direction.RX,
            contact_id=str(msg.get("contact_id") or f"{self.link_id}:{sender}"),
            sender=sender,
            recipient=recipient,
            link_id=self.link_id,
            link_kind=self.kind,
            mode=str(msg.get("mode") or ""),
            kind=kind,
            text=text,
            artifact_id=artifact_id,
            status=status,
            rf_meta=dict(msg.get("rf_meta") or {}),
            thread_key=str(msg.get("thread_key") or f"{self.link_id}:{sender}"),
            raw_meta=dict(msg.get("raw_meta") or msg),
        )
        with self._lock:
            self._rx_count += 1
        self.ctx.emit_rx(env)

    # -- LinkAdapter interface -------------------------------------------

    def capabilities(self) -> AdapterCapabilities:
        remote_caps = self._remote_info.get("capabilities")
        merged = dict(self._caps_override)
        if isinstance(remote_caps, dict):
            merged.update(remote_caps)

        raw_kinds = merged.get("kinds")
        if isinstance(raw_kinds, (list, tuple, set, frozenset)) and raw_kinds:
            kinds = frozenset(_KIND_MAP[str(k).lower()] for k in raw_kinds if str(k).lower() in _KIND_MAP)
        else:
            kinds = frozenset({EnvelopeKind.TEXT, EnvelopeKind.FILE, EnvelopeKind.VOICE, EnvelopeKind.IMAGE})

        modes_raw = merged.get("modes") or self._remote_info.get("modes") or ()
        modes = tuple(str(m) for m in modes_raw) if isinstance(modes_raw, (list, tuple)) else ()

        return AdapterCapabilities(
            kinds=kinds or frozenset({EnvelopeKind.TEXT}),
            max_text_bytes=merged.get("max_text_bytes"),
            max_file_bytes=merged.get("max_file_bytes"),
            max_audio_s=merged.get("max_audio_s"),
            supports_ack=bool(merged.get("supports_ack", True)),
            supports_store_forward=bool(merged.get("supports_store_forward", False)),
            supports_broadcast=bool(merged.get("supports_broadcast", True)),
            supports_direct=bool(merged.get("supports_direct", True)),
            supports_encryption=bool(merged.get("supports_encryption", False)),
            encryption_active=bool(merged.get("encryption_active", False)),
            regulatory_domain=_parse_regulatory_domain(
                merged.get("regulatory_domain", self.regulatory_domain)
            ),
            half_duplex_rf=bool(merged.get("half_duplex_rf", self.half_duplex_rf)),
            radio_group=str(merged.get("radio_group") or self.radio_group),
            modes=modes,
        )

    def send(self, req: SendRequest) -> SendResult:
        msg: dict[str, Any] = {
            "type": "tx",
            "id": req.envelope_id,
            "recipient": req.recipient,
            "kind": str(req.kind),
            "text": req.text,
            "filename": req.filename,
            "mime_type": req.mime_type,
            "mode": req.mode,
            "lat": req.lat,
            "lon": req.lon,
            "alt_m": req.alt_m,
            "channel": req.channel,
            "meta": dict(req.meta or {}),
        }
        if req.payload:
            msg["payload_b64"] = base64.b64encode(req.payload).decode("ascii")

        try:
            ok = self._write_json(msg)
        except ValueError as exc:
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        if not ok:
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error="pipe subprocess not running",
            )
        with self._lock:
            self._tx_count += 1
        return SendResult(
            ok=True,
            transport_id=req.envelope_id,
            status=EnvelopeStatus.TX,
        )

    def announce(self) -> SendResult:
        if not self._write_json({"type": "announce"}):
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error="pipe subprocess not running",
            )
        return SendResult(
            ok=True,
            status=EnvelopeStatus.SENT,
        )

    def abort_tx(self, envelope_id: str | None = None) -> bool:
        return self._write_json({"type": "abort", "id": envelope_id or ""})

    def set_mode(self, mode: str) -> str:
        clean = str(mode).strip()
        self._write_json({"type": "set_mode", "mode": clean})
        return clean

    def ping(self) -> None:
        ping_id = uuid.uuid4().hex[:12]
        with self._lock:
            self._pending_pings[ping_id] = time.monotonic()
        self._write_json({"type": "ping", "id": ping_id, "ts": time.time()})

    def health(self) -> dict:
        with self._lock:
            pid = self._proc.pid if self._proc is not None and self._proc.poll() is None else None
            return {
                "ok": self._running and pid is not None,
                "backend": "pipe",
                "running": self._running,
                "connected": self._connected,
                "pid": pid,
                "restarts": self._restarts,
                "last_exit_code": self._last_exit_code,
                "last_error": self._last_error,
                "last_pong_ts": self._last_pong_ts,
                "last_rtt_ms": self._last_rtt_ms,
                "oversized_lines": self._oversized_lines,
                "tx_count": self._tx_count,
                "rx_count": self._rx_count,
                "stderr_tail": list(self._stderr_tail),
            }
