"""CrowCall digital HF/UHF radio adapter for HowLink.

Supports three modes:
  - ``http`` (default): talks to a running CrowCall station web API using
    stdlib ``urllib.request`` (no ``Origin``/``Referer``/``Sec-Fetch-Site``
    headers so CrowCall's same-origin CSRF check accepts requests cleanly).
    Event ingestion tries lazy ``socketio.Client`` first, then a built-in
    stdlib Engine.IO v4 HTTP long-polling client, then ``/api/recordings``
    HTTP polling.
  - ``inproc``: wraps ``crowcall.station.Station`` directly (lazy import).
  - ``sim``: connects to an in-process ``SimCrowcallBus`` loopback hub.
"""

from __future__ import annotations

import collections
import json
import mimetypes
import os
import random
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Callable, ClassVar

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

_DEFAULT_URL = "http://127.0.0.1:5001"
_MAX_SEEN_IDS = 512
_HEX4_RE = re.compile(r"^[0-9a-fA-F]{1,8}$")
_SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._ -]+")
_EIO_SEP = "\x1e"

_SIM_BUSES_LOCK = threading.Lock()
_SIM_BUSES: dict[str, "SimCrowcallBus"] = {}


def _get_sim_bus(name: str = "default") -> "SimCrowcallBus":
    with _SIM_BUSES_LOCK:
        bus = _SIM_BUSES.get(name)
        if bus is None:
            bus = SimCrowcallBus(name=name)
            _SIM_BUSES[name] = bus
        return bus


def _sanitize_filename(name: str, fallback: str = "payload.bin") -> str:
    base = os.path.basename(name or "").strip()
    cleaned = _SAFE_NAME_RE.sub("_", base)[:120].strip()
    return cleaned or fallback


def _encode_multipart(
    field_name: str,
    filename: str,
    content_type: str,
    data: bytes,
) -> tuple[bytes, str]:
    """Build a minimal RFC 7578 multipart/form-data body using stdlib only."""
    boundary = f"----howlink-{uuid.uuid4().hex}"
    safe_name = _sanitize_filename(filename).replace('"', "_")
    safe_ct = re.sub(r"[\r\n]", "", content_type or "application/octet-stream")
    parts = [
        f"--{boundary}\r\n".encode("ascii"),
        (
            f'Content-Disposition: form-data; name="{field_name}"; '
            f'filename="{safe_name}"\r\n'
        ).encode("utf-8"),
        f"Content-Type: {safe_ct}\r\n\r\n".encode("ascii"),
        data,
        f"\r\n--{boundary}--\r\n".encode("ascii"),
    ]
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def _parse_content_disposition_filename(header_val: str | None) -> str:
    if not header_val:
        return ""
    m = re.search(r'filename="([^"]+)"', header_val)
    if m:
        return _sanitize_filename(m.group(1), "")
    m = re.search(r"filename=([^;\s]+)", header_val)
    if m:
        return _sanitize_filename(m.group(1), "")
    return ""


def _parse_regulatory_domain(raw: Any) -> RegulatoryDomain:
    if isinstance(raw, RegulatoryDomain):
        return raw
    if isinstance(raw, str):
        try:
            return RegulatoryDomain(raw.strip().lower())
        except ValueError:
            pass
    return RegulatoryDomain.AMATEUR_PART97


class SimCrowcallBus:
    """In-process CrowCall station hub for deterministic sim loopback tests."""

    def __init__(self, name: str = "default") -> None:
        self.name = name
        self._lock = threading.RLock()
        self._stations: dict[str, "CrowCallAdapter"] = {}
        self._audio: dict[str, bytes] = {}
        self._texts: dict[str, str] = {}
        self._files: dict[str, tuple[str, bytes]] = {}
        self._aborted: set[str] = set()
        self._next_id = 1

    def register(self, callsign: str, adapter: "CrowCallAdapter") -> None:
        with self._lock:
            self._stations[callsign.upper()[:8]] = adapter

    def unregister(self, callsign: str) -> None:
        with self._lock:
            self._stations.pop(callsign.upper()[:8], None)

    def alloc_msg_id(self) -> str:
        with self._lock:
            mid = self._next_id & 0xFFFF
            self._next_id = (self._next_id + 1) & 0xFFFF
            if self._next_id == 0:
                self._next_id = 1
            return f"{mid:04x}"

    def abort(self, msg_id: str) -> bool:
        with self._lock:
            self._aborted.add(msg_id.lower())
            return True

    def get_audio(self, msg_id: str) -> bytes | None:
        with self._lock:
            return self._audio.get(msg_id.lower())

    def get_text(self, msg_id: str) -> str | None:
        with self._lock:
            return self._texts.get(msg_id.lower())

    def get_file(self, msg_id: str) -> tuple[str, bytes] | None:
        with self._lock:
            return self._files.get(msg_id.lower())

    def beacon(self, sender_call: str, snr_db: float = 12.0) -> None:
        sender = sender_call.upper()[:8]
        with self._lock:
            targets = [ad for call, ad in self._stations.items() if call != sender]
        payload = {"call": sender, "snr": snr_db}
        for target in targets:
            target._on_crowcall_event("station", payload)

    def send(
        self,
        sender: "CrowCallAdapter",
        sender_call: str,
        *,
        kind: str,
        payload: bytes,
        text: str = "",
        filename: str = "",
        msg_id: str | None = None,
        delay_s: float = 0.02,
        auto_ack: bool = True,
        loopback: bool = False,
        peer_call: str = "PEER",
        async_dispatch: bool = True,
    ) -> str:
        mid = (msg_id or self.alloc_msg_id()).lower()
        sender_norm = sender_call.upper()[:8]
        with self._lock:
            if kind == "voice":
                self._audio[mid] = payload
            elif kind == "text":
                self._texts[mid] = text
            elif kind == "file":
                self._files[mid] = (filename or f"unnamed-{mid}.bin", payload)
            others = [(c, a) for c, a in self._stations.items() if c != sender_norm]

        def _deliver() -> None:
            sender._on_crowcall_event(
                "tx_start",
                {"msg_id": mid, "kind": kind, "name": filename, "modem": "sim"},
            )
            if delay_s > 0:
                time.sleep(delay_s)
            with self._lock:
                if mid in self._aborted:
                    self._aborted.discard(mid)
                    sender._on_crowcall_event(
                        "tx_aborted", {"msg_id": mid, "sent": 0, "of": 1}
                    )
                    return
            sender._on_crowcall_event(
                "tx_done",
                {"msg_id": mid, "kind": kind, "name": filename, "repair": False},
            )
            confirmed_by: list[str] = []
            rx_base: dict[str, Any] = {
                "msg_id": mid,
                "kind": kind,
                "have": 1,
                "of": 1,
                "lost": 0,
                "repaired": 0,
                "loss_pct": 0.0,
                "intact": True,
                "degraded": False,
                "mode": sender._codec2_mode,
                "modem": "sim",
                "hops": 0,
            }
            if kind == "text":
                rx_base["text"] = text[:16000]
                rx_base["truncated_display"] = len(text) > 16000
                rx_base["bytes"] = len(text.encode("utf-8"))
            elif kind == "file":
                rx_base["filename"] = filename or f"unnamed-{mid}.bin"
                rx_base["bytes"] = len(payload)
            elif kind == "voice":
                rx_base["seconds"] = 1.0

            if others:
                for call, target in others:
                    evt = {**rx_base, "call": sender_norm}
                    target._on_crowcall_event("rx_done", evt)
                    if auto_ack:
                        confirmed_by.append(call)
            elif loopback:
                rx_call = peer_call.upper()[:8]
                evt = {**rx_base, "call": rx_call}
                sender._on_crowcall_event("rx_done", evt)
                if auto_ack:
                    confirmed_by.append(rx_call)

            if auto_ack and confirmed_by:
                sender._on_crowcall_event(
                    "tx_confirmed",
                    {"msg_id": mid, "call": confirmed_by[0], "confirmed_by": confirmed_by},
                )

        if async_dispatch:
            threading.Thread(
                target=_deliver, name=f"crowcall-sim-{mid}", daemon=True
            ).start()
        else:
            _deliver()
        return mid


class CrowCallAdapter(LinkAdapter):
    """LinkAdapter for CrowCall stations (http, inproc, or sim loopback)."""

    kind: ClassVar[str] = "crowcall"
    display_name: ClassVar[str] = "CrowCall"

    def __init__(self, link_id: str, config: dict, ctx: AdapterContext) -> None:
        super().__init__(link_id, config, ctx)
        self.mode = str(config.get("mode") or config.get("backend") or "http").strip().lower()
        if self.mode not in ("http", "inproc", "sim"):
            raise ValueError(f"unsupported crowcall adapter mode: {self.mode!r}")

        self.base_url = str(config.get("url") or config.get("base_url") or _DEFAULT_URL).rstrip("/")
        self.callsign = str(config.get("callsign") or config.get("call") or "HOWLINK").upper()[:8]
        self.timeout_s = float(config.get("timeout_s", 15.0))
        self.poll_interval_s = max(0.25, float(config.get("poll_interval_s", 2.0)))
        self.event_transport = str(config.get("transport") or "auto").strip().lower()
        self.replay_existing = bool(config.get("replay_existing", False))
        self.regulatory_domain = _parse_regulatory_domain(config.get("regulatory_domain"))
        self.radio_group = str(config.get("radio_group") or "independent")
        self._codec2_mode = str(config.get("codec2_mode") or "1400")
        self._voice_modem = str(config.get("voice_modem") or "balanced")

        # Sim options
        self._sim_bus: SimCrowcallBus | None = config.get("sim_bus")
        self._sim_bus_name = str(config.get("sim_bus_name") or "default")
        self._sim_delay_s = float(config.get("sim_delay_s", 0.02))
        self._sim_auto_ack = bool(config.get("sim_auto_ack", True))
        self._sim_loopback = bool(config.get("sim_loopback", True))
        self._sim_peer_call = str(config.get("sim_peer_call") or "PEER").upper()[:8]
        self._sim_async = bool(config.get("sim_async", True))

        # Runtime state
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._running = False
        self._connected = False
        self._event_mode = "none"
        self._last_error = ""
        self._state_cache: dict[str, Any] = {}
        self._mid_to_env: dict[str, str] = {}
        self._early_events: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        self._last_tx_mid: str | None = None
        self._seen_rx: collections.deque[str] = collections.deque(maxlen=_MAX_SEEN_IDS)
        self._seen_rx_set: set[str] = set()
        self._seen_recordings: set[str] = set()
        self._tx_count = 0
        self._rx_count = 0

        # Live handles
        self._sio_client: Any = None
        self._poll_thread: threading.Thread | None = None
        self._station: Any = None
        self._inproc_proto: Any = None

    # -- lifecycle -------------------------------------------------------

    def start(self) -> None:
        with self._lock:
            if self._running:
                return
            self._stop_event.clear()
            self._running = True
            self._last_error = ""

        try:
            if self.mode == "sim":
                self._start_sim()
            elif self.mode == "inproc":
                self._start_inproc()
            else:
                self._start_http()
        except Exception as exc:
            with self._lock:
                self._running = False
                self._connected = False
                self._last_error = str(exc)
            self.ctx.emit_link_state("error", mode=self._codec2_mode, detail=str(exc))
            raise

    def stop(self) -> None:
        with self._lock:
            self._stop_event.set()
            self._running = False
            self._connected = False
            sio_client = self._sio_client
            self._sio_client = None
            station = self._station
            self._station = None
            poll_thread = self._poll_thread
            self._poll_thread = None
            sim_bus = self._sim_bus if self.mode == "sim" else None

        if sio_client is not None:
            try:
                sio_client.disconnect()
            except Exception:
                pass
        if station is not None:
            try:
                station.close()
            except Exception:
                pass
        if sim_bus is not None:
            sim_bus.unregister(self.callsign)
        if poll_thread is not None and poll_thread.is_alive():
            poll_thread.join(timeout=3.0)
        self.ctx.emit_link_state("stopped", mode=self._codec2_mode, detail=self.mode)

    def _start_sim(self) -> None:
        if self._sim_bus is None:
            self._sim_bus = _get_sim_bus(self._sim_bus_name)
        self._sim_bus.register(self.callsign, self)
        with self._lock:
            self._connected = True
            self._event_mode = "sim"
        self.ctx.emit_link_state("connected", mode=self._codec2_mode, detail="sim")

    def _start_inproc(self) -> None:
        crowcall_path = self.config.get("crowcall_path")
        inserted = False
        if crowcall_path:
            abs_path = os.path.abspath(str(crowcall_path))
            if abs_path not in sys.path:
                sys.path.insert(0, abs_path)
                inserted = True
        try:
            try:
                from crowcall import protocol as proto_mod  # type: ignore
                from crowcall import station as station_mod  # type: ignore
            except ImportError:
                import protocol as proto_mod  # type: ignore
                import station as station_mod  # type: ignore
        finally:
            if inserted and crowcall_path:
                abs_path = os.path.abspath(str(crowcall_path))
                if abs_path in sys.path and sys.path[0] == abs_path:
                    # Leave path intact if station submodules lazy-import later.
                    pass

        hub_raw = self.config.get("hub_addr") or self.config.get("hub") or "127.0.0.1:45000"
        if isinstance(hub_raw, (tuple, list)) and len(hub_raw) == 2:
            hub_addr = (str(hub_raw[0]), int(hub_raw[1]))
        else:
            hub_addr = station_mod.parse_hub_addr(str(hub_raw))

        kwargs = dict(self.config.get("station_kwargs") or {})
        kwargs.setdefault("mode", self._codec2_mode)
        kwargs.setdefault("voice_modem", self._voice_modem)
        kwargs["emit"] = self._on_crowcall_event
        if "channel_key" in self.config and "channel_key" not in kwargs:
            kwargs["channel_key"] = self.config["channel_key"]
        if "pacing" in self.config and "pacing" not in kwargs:
            kwargs["pacing"] = bool(self.config["pacing"])
        if "save" in self.config and "save" not in kwargs:
            kwargs["save"] = bool(self.config["save"])

        st = station_mod.Station(self.callsign, hub_addr, **kwargs)
        with self._lock:
            self._station = st
            self._inproc_proto = proto_mod
            self._connected = True
            self._event_mode = "inproc"
            self._codec2_mode = str(getattr(st, "mode", self._codec2_mode))
            self._voice_modem = str(getattr(st, "voice_modem", self._voice_modem))
        self.ctx.emit_link_state("connected", mode=self._codec2_mode, detail="inproc")

    def _start_http(self) -> None:
        # Refresh initial state if server is reachable; tolerate transient offline start.
        try:
            state = self._http_json("GET", "/api/state")
            with self._lock:
                self._state_cache = state
                if state.get("call"):
                    self.callsign = str(state["call"]).upper()[:8]
                if state.get("mode"):
                    self._codec2_mode = str(state["mode"])
                if state.get("voice_modem"):
                    self._voice_modem = str(state["voice_modem"])
        except Exception as exc:
            with self._lock:
                self._last_error = f"initial /api/state failed: {exc}"

        if self.event_transport in ("auto", "socketio"):
            if self._try_start_socketio():
                return
            if self.event_transport == "socketio":
                raise RuntimeError("socketio client unavailable or failed to connect")

        thread = threading.Thread(
            target=self._http_event_worker,
            name=f"crowcall-events-{self.link_id}",
            daemon=True,
        )
        with self._lock:
            self._poll_thread = thread
        thread.start()

    def _try_start_socketio(self) -> bool:
        try:
            import socketio  # type: ignore
        except ImportError:
            return False

        client = socketio.Client(reconnection=True, logger=False, engineio_logger=False)

        @client.event
        def connect() -> None:
            with self._lock:
                self._connected = True
                self._event_mode = "socketio"
                self._last_error = ""
            self.ctx.emit_link_state("connected", mode=self._codec2_mode, detail="socketio")

        @client.event
        def disconnect() -> None:
            with self._lock:
                self._connected = False
            if not self._stop_event.is_set():
                self.ctx.emit_link_state(
                    "disconnected", mode=self._codec2_mode, detail="socketio"
                )

        for evt_name in (
            "station",
            "tx_start",
            "tx_done",
            "tx_confirmed",
            "tx_aborted",
            "rx_done",
            "rx_error",
        ):
            def _make_handler(name: str) -> Callable[[Any], None]:
                def _handler(data: Any = None) -> None:
                    self._on_crowcall_event(name, data if isinstance(data, dict) else {})
                return _handler

            client.on(evt_name, _make_handler(evt_name))

        try:
            client.connect(
                self.base_url,
                wait_timeout=min(self.timeout_s, 5.0),
            )
        except Exception as exc:
            with self._lock:
                self._last_error = f"socketio connect failed: {exc}"
            try:
                client.disconnect()
            except Exception:
                pass
            return False

        with self._lock:
            self._sio_client = client
            self._connected = True
            self._event_mode = "socketio"
        return True

    # -- Engine.IO v4 long-polling + /api/recordings fallback ------------

    def _http_event_worker(self) -> None:
        if not self.replay_existing:
            self._seed_recordings()

        use_eio = self.event_transport in ("auto", "eio_poll")
        if use_eio:
            while not self._stop_event.is_set():
                ok = self._run_eio_session()
                if self._stop_event.is_set():
                    return
                if not ok and self.event_transport == "auto":
                    break
                self._stop_event.wait(1.5)

        if self._stop_event.is_set():
            return
        with self._lock:
            self._event_mode = "http_poll"
            self._connected = False
        self._http_poll_loop()

    def _eio_url(self, sid: str | None = None) -> str:
        nonce = f"{int(time.time() * 1000)}-{random.randint(1000, 9999)}"
        params = {"EIO": "4", "transport": "polling", "t": nonce}
        if sid:
            params["sid"] = sid
        return f"{self.base_url}/socket.io/?{urllib.parse.urlencode(params)}"

    def _run_eio_session(self) -> bool:
        """Run one Engine.IO v4 HTTP long-polling session.

        Returns True if the session connected and received events before dropping,
        False if the initial handshake failed (so caller can fall back).
        """
        try:
            body = self._http_request("GET", self._eio_url(), timeout=min(self.timeout_s, 6.0))
        except Exception as exc:
            with self._lock:
                self._last_error = f"eio handshake failed: {exc}"
            return False

        sid = ""
        ping_interval_s = 25.0
        for pkt in body.decode("utf-8", errors="replace").split(_EIO_SEP):
            if pkt.startswith("0"):
                try:
                    info = json.loads(pkt[1:])
                    sid = str(info.get("sid") or "")
                    if info.get("pingInterval"):
                        ping_interval_s = max(2.0, float(info["pingInterval"]) / 1000.0)
                except ValueError:
                    return False
                break
        if not sid:
            return False

        try:
            self._http_request(
                "POST",
                self._eio_url(sid),
                data=b"40",
                headers={"Content-Type": "text/plain;charset=UTF-8"},
                timeout=min(self.timeout_s, 6.0),
            )
        except Exception as exc:
            with self._lock:
                self._last_error = f"eio connect packet failed: {exc}"
            return False

        poll_timeout = min(max(ping_interval_s + 5.0, 5.0), 30.0)
        with self._lock:
            self._connected = True
            self._event_mode = "eio_poll"
            self._last_error = ""
        self.ctx.emit_link_state("connected", mode=self._codec2_mode, detail="eio_poll")

        while not self._stop_event.is_set():
            try:
                raw = self._http_request("GET", self._eio_url(sid), timeout=poll_timeout)
            except Exception as exc:
                if not self._stop_event.is_set():
                    with self._lock:
                        self._connected = False
                        self._last_error = f"eio poll error: {exc}"
                    self.ctx.emit_link_state(
                        "disconnected", mode=self._codec2_mode, detail="eio_poll"
                    )
                return True

            text = raw.decode("utf-8", errors="replace")
            if not text:
                continue
            for pkt in text.split(_EIO_SEP):
                if not pkt:
                    continue
                if pkt.startswith("2"):
                    pong = ("3" + pkt[1:]).encode("utf-8")
                    try:
                        self._http_request(
                            "POST",
                            self._eio_url(sid),
                            data=pong,
                            headers={"Content-Type": "text/plain;charset=UTF-8"},
                            timeout=min(self.timeout_s, 6.0),
                        )
                    except Exception:
                        return True
                elif pkt == "1" or pkt.startswith("41"):
                    return True
                elif pkt.startswith("42"):
                    self._handle_sio_event_packet(pkt[2:])
        return True

    def _handle_sio_event_packet(self, body: str) -> None:
        # Strip optional numeric ack id prefix before '[' if present.
        idx = body.find("[")
        if idx < 0:
            return
        try:
            arr = json.loads(body[idx:])
        except ValueError:
            return
        if not isinstance(arr, list) or not arr:
            return
        evt = str(arr[0])
        payload = arr[1] if len(arr) > 1 and isinstance(arr[1], dict) else {}
        self._on_crowcall_event(evt, payload)

    def _seed_recordings(self) -> None:
        try:
            data = self._http_json("GET", "/api/recordings")
        except Exception:
            return
        with self._lock:
            for rec in data.get("records") or []:
                rec_id = rec.get("id")
                if rec_id:
                    self._seen_recordings.add(str(rec_id))

    def _http_poll_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                data = self._http_json("GET", "/api/recordings")
                records = list(data.get("records") or [])
                # Process oldest first for chronological emission.
                for rec in reversed(records):
                    rec_id = str(rec.get("id") or "")
                    if not rec_id:
                        continue
                    with self._lock:
                        if rec_id in self._seen_recordings:
                            continue
                        self._seen_recordings.add(rec_id)
                    self._ingest_recording_entry(rec)
                emit_connected = False
                with self._lock:
                    if not self._connected:
                        self._connected = True
                        self._last_error = ""
                        emit_connected = True
                if emit_connected:
                    self.ctx.emit_link_state(
                        "connected", mode=self._codec2_mode, detail="http_poll"
                    )
            except Exception as exc:
                emit_disconnected = False
                with self._lock:
                    if self._connected:
                        self._connected = False
                        emit_disconnected = True
                    self._last_error = f"http_poll failed: {exc}"
                if emit_disconnected and not self._stop_event.is_set():
                    self.ctx.emit_link_state(
                        "disconnected", mode=self._codec2_mode, detail="http_poll"
                    )
            if self._stop_event.wait(self.poll_interval_s):
                break

    def _ingest_recording_entry(self, rec: dict[str, Any]) -> None:
        rec_id = str(rec.get("id") or "")
        meta = rec.get("meta") or {}
        if meta.get("direction") != "rx":
            return
        mid = str(meta.get("msg_id") or "").lower()
        kind = str(meta.get("kind") or "unknown").lower()
        have = set(rec.get("have") or [])
        evt: dict[str, Any] = {
            "msg_id": mid,
            "kind": kind,
            "call": meta.get("callsign") or "UNKNOWN",
            "record": rec_id,
            "have": meta.get("have"),
            "of": meta.get("total") or meta.get("chunks"),
            "lost": meta.get("lost", 0),
            "repaired": len(meta.get("repaired") or [])
            if isinstance(meta.get("repaired"), list)
            else meta.get("repaired", 0),
            "loss_pct": meta.get("loss_pct", 0.0),
            "degraded": bool(meta.get("degraded") or meta.get("payload_intact") is False),
            "intact": meta.get("payload_intact", not bool(meta.get("degraded"))),
            "mode": (meta.get("codec2") or {}).get("mode", ""),
        }
        if kind == "text":
            if rec.get("text_preview") and not rec.get("text_truncated"):
                evt["text"] = rec["text_preview"]
            elif "message.txt" in have:
                evt["text"] = ""
                evt["truncated_display"] = True
        elif kind == "file":
            evt["filename"] = meta.get("file_name") or meta.get("payload_name") or f"unnamed-{mid}.bin"
        self._on_crowcall_event("rx_done", evt)

    # -- LinkAdapter interface -------------------------------------------

    def capabilities(self) -> AdapterCapabilities:
        demo = bool(self._state_cache.get("demo"))
        enc_active = bool(self._state_cache.get("channel_key_active"))
        modes_raw = self._state_cache.get("modes")
        modes = (
            tuple(str(m) for m in modes_raw)
            if isinstance(modes_raw, (list, tuple)) and modes_raw
            else ("1400", "2400", "3200", "700C")
        )
        return AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.VOICE, EnvelopeKind.TEXT, EnvelopeKind.FILE}),
            max_text_bytes=4096 if demo else None,
            max_file_bytes=16384 if demo else None,
            max_audio_s=None,
            supports_ack=True,
            supports_store_forward=True,
            supports_broadcast=True,
            supports_direct=True,
            supports_encryption=True,
            encryption_active=enc_active,
            regulatory_domain=self.regulatory_domain,
            half_duplex_rf=True,
            radio_group=self.radio_group,
            modes=modes,
        )

    def send(self, req: SendRequest) -> SendResult:
        if req.kind == EnvelopeKind.TEXT:
            if not req.text and not req.payload:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="empty text payload"
                )
            text = req.text if req.text else req.payload.decode("utf-8", errors="replace")
            return self._send_text(req, text)

        if req.kind == EnvelopeKind.VOICE:
            if not req.payload:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="empty voice payload"
                )
            return self._send_voice(req)

        if req.kind in (EnvelopeKind.FILE, EnvelopeKind.IMAGE):
            if not req.payload:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="empty file payload"
                )
            return self._send_file(req)

        return SendResult(
            ok=False,
            status=EnvelopeStatus.FAILED,
            error=f"crowcall does not support kind {req.kind}",
        )

    def _send_text(self, req: SendRequest, text: str) -> SendResult:
        if self.mode == "sim":
            assert self._sim_bus is not None
            mid = self._sim_bus.alloc_msg_id()
            self._register_tx(mid, req.envelope_id)
            self._sim_bus.send(
                self,
                self.callsign,
                kind="text",
                payload=text.encode("utf-8"),
                text=text,
                msg_id=mid,
                delay_s=self._sim_delay_s,
                auto_ack=self._sim_auto_ack,
                loopback=self._sim_loopback,
                peer_call=self._sim_peer_call,
                async_dispatch=self._sim_async,
            )
            with self._lock:
                self._tx_count += 1
            return SendResult(
                ok=True,
                transport_id=mid,
                status=EnvelopeStatus.TX,
                rf_meta={"msg_id": mid, "mode": req.mode or self._codec2_mode},
            )

        if self.mode == "inproc":
            st = self._station
            P = self._inproc_proto
            if st is None or P is None:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="station not started"
                )
            try:
                msg_id, chunks, est, info = st.send_data(text.encode("utf-8"), P.KIND_TEXT)
                mid = f"{msg_id:04x}"
                self._register_tx(mid, req.envelope_id)
                with self._lock:
                    self._tx_count += 1
                return SendResult(
                    ok=True,
                    transport_id=mid,
                    status=EnvelopeStatus.TX,
                    rf_meta={"msg_id": mid, "chunks": chunks, "air_s": est.get("air_s")},
                    raw_meta={**info, "estimate": est},
                )
            except Exception as exc:
                return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        try:
            resp = self._http_json("POST", "/api/text", payload={"text": text})
            mid = str(resp.get("msg_id") or "").lower()
            if mid:
                self._register_tx(mid, req.envelope_id)
            with self._lock:
                self._tx_count += 1
            return SendResult(
                ok=True,
                transport_id=mid,
                status=EnvelopeStatus.TX,
                rf_meta={
                    "msg_id": mid,
                    "chunks": resp.get("chunks"),
                    "air_s": resp.get("air_s"),
                },
                raw_meta=resp,
            )
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

    def _send_voice(self, req: SendRequest) -> SendResult:
        filename = _sanitize_filename(req.filename or "voice.wav", "voice.wav")
        suffix = os.path.splitext(filename)[1].lower() or ".wav"
        mime = req.mime_type or mimetypes.guess_type(filename)[0] or "audio/wav"

        if self.mode == "sim":
            assert self._sim_bus is not None
            mid = self._sim_bus.alloc_msg_id()
            self._register_tx(mid, req.envelope_id)
            self._sim_bus.send(
                self,
                self.callsign,
                kind="voice",
                payload=req.payload,
                filename=filename,
                msg_id=mid,
                delay_s=self._sim_delay_s,
                auto_ack=self._sim_auto_ack,
                loopback=self._sim_loopback,
                peer_call=self._sim_peer_call,
                async_dispatch=self._sim_async,
            )
            with self._lock:
                self._tx_count += 1
            return SendResult(
                ok=True,
                transport_id=mid,
                status=EnvelopeStatus.TX,
                rf_meta={"msg_id": mid, "mode": req.mode or self._codec2_mode},
            )

        if self.mode == "inproc":
            st = self._station
            if st is None:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="station not started"
                )
            try:
                msg_id, chunks, secs, cstats = st.send_recording(req.payload, suffix)
                mid = f"{msg_id:04x}"
                self._register_tx(mid, req.envelope_id)
                with self._lock:
                    self._tx_count += 1
                return SendResult(
                    ok=True,
                    transport_id=mid,
                    status=EnvelopeStatus.TX,
                    rf_meta={"msg_id": mid, "chunks": chunks, "speech_s": round(secs, 2)},
                    raw_meta=dict(cstats),
                )
            except Exception as exc:
                return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        try:
            body, ctype = _encode_multipart("audio", filename, mime, req.payload)
            raw = self._http_request(
                "POST",
                f"{self.base_url}/api/send",
                data=body,
                headers={"Content-Type": ctype},
            )
            resp = json.loads(raw.decode("utf-8"))
            mid = str(resp.get("msg_id") or "").lower()
            if mid:
                self._register_tx(mid, req.envelope_id)
            with self._lock:
                self._tx_count += 1
            return SendResult(
                ok=True,
                transport_id=mid,
                status=EnvelopeStatus.TX,
                rf_meta={
                    "msg_id": mid,
                    "chunks": resp.get("chunks"),
                    "speech_s": resp.get("speech_s"),
                    "air_s": resp.get("air_s"),
                },
                raw_meta=resp,
            )
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

    def _send_file(self, req: SendRequest) -> SendResult:
        filename = _sanitize_filename(req.filename or "payload.bin", "payload.bin")
        mime = req.mime_type or mimetypes.guess_type(filename)[0] or "application/octet-stream"

        if self.mode == "sim":
            assert self._sim_bus is not None
            mid = self._sim_bus.alloc_msg_id()
            self._register_tx(mid, req.envelope_id)
            self._sim_bus.send(
                self,
                self.callsign,
                kind="file",
                payload=req.payload,
                filename=filename,
                msg_id=mid,
                delay_s=self._sim_delay_s,
                auto_ack=self._sim_auto_ack,
                loopback=self._sim_loopback,
                peer_call=self._sim_peer_call,
                async_dispatch=self._sim_async,
            )
            with self._lock:
                self._tx_count += 1
            return SendResult(
                ok=True,
                transport_id=mid,
                status=EnvelopeStatus.TX,
                rf_meta={"msg_id": mid, "mode": req.mode or self._codec2_mode},
            )

        if self.mode == "inproc":
            st = self._station
            P = self._inproc_proto
            if st is None or P is None:
                return SendResult(
                    ok=False, status=EnvelopeStatus.FAILED, error="station not started"
                )
            try:
                msg_id, chunks, est, info = st.send_data(req.payload, P.KIND_FILE, filename)
                mid = f"{msg_id:04x}"
                self._register_tx(mid, req.envelope_id)
                with self._lock:
                    self._tx_count += 1
                return SendResult(
                    ok=True,
                    transport_id=mid,
                    status=EnvelopeStatus.TX,
                    rf_meta={"msg_id": mid, "chunks": chunks, "air_s": est.get("air_s")},
                    raw_meta={**info, "estimate": est},
                )
            except Exception as exc:
                return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        try:
            body, ctype = _encode_multipart("file", filename, mime, req.payload)
            raw = self._http_request(
                "POST",
                f"{self.base_url}/api/file",
                data=body,
                headers={"Content-Type": ctype},
            )
            resp = json.loads(raw.decode("utf-8"))
            mid = str(resp.get("msg_id") or "").lower()
            if mid:
                self._register_tx(mid, req.envelope_id)
            with self._lock:
                self._tx_count += 1
            return SendResult(
                ok=True,
                transport_id=mid,
                status=EnvelopeStatus.TX,
                rf_meta={
                    "msg_id": mid,
                    "chunks": resp.get("chunks"),
                    "air_s": resp.get("air_s"),
                },
                raw_meta=resp,
            )
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

    def announce(self) -> SendResult:
        if self.mode == "sim":
            if self._sim_bus is None:
                return SendResult(
                    ok=False,
                    status=EnvelopeStatus.FAILED,
                    error="sim bus not initialized",
                )
            self._sim_bus.beacon(self.callsign)
            return SendResult(
                ok=True,
                status=EnvelopeStatus.SENT,
                rf_meta={"mode": "sim"},
            )
        if self.mode == "inproc":
            st = self._station
            P = self._inproc_proto
            if st is not None and P is not None:
                ctrl = st._control_mode()
                pkt = P.pack(P.T_BEACON, st.call, 0, modem_mode=ctrl)
                threading.Thread(target=st._send, args=(pkt, ctrl), daemon=True).start()
                return SendResult(
                    ok=True,
                    status=EnvelopeStatus.SENT,
                    rf_meta={"mode": "inproc"},
                )
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error="station not started",
            )
        try:
            resp = self._http_json("POST", "/api/audio_test", payload={})
            return SendResult(
                ok=True,
                status=EnvelopeStatus.SENT,
                rf_meta={"mode": "http"},
                raw_meta=resp,
            )
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error=str(exc),
            )

    def abort_tx(self, msg_id: str | None = None) -> bool:
        target = (msg_id or self._last_tx_mid or "").lower()
        if not target or not _HEX4_RE.match(target):
            return False
        if self.mode == "sim":
            if self._sim_bus is not None:
                return self._sim_bus.abort(target)
            return False
        if self.mode == "inproc":
            st = self._station
            if st is not None:
                val = int(target, 16)
                with st.lock:
                    rec = st.outbox.get(val)
                    if rec:
                        rec["aborted"] = True
                        rec["next_retry_at"] = None
                        return True
            return False
        try:
            self._http_json("POST", f"/api/abort/{target}", payload={})
            return True
        except Exception as exc:
            with self._lock:
                self._last_error = f"abort {target} failed: {exc}"
            return False

    def set_mode(self, mode: str) -> str:
        clean = str(mode).strip()
        if self.mode == "http":
            resp = self._http_json("POST", "/api/settings", payload={"mode": clean})
            new_mode = str(resp.get("mode") or clean)
        elif self.mode == "inproc" and self._station is not None:
            self._station.mode = clean
            new_mode = str(self._station.mode)
        else:
            new_mode = clean
        self._codec2_mode = new_mode
        return new_mode

    def is_busy(self) -> bool:
        if self.mode == "inproc" and self._station is not None:
            return bool(getattr(self._station, "_tx_active", False))
        return False

    def health(self) -> dict:
        with self._lock:
            return {
                "ok": self._running and self._connected,
                "backend": self.mode,
                "event_transport": self._event_mode,
                "callsign": self.callsign,
                "base_url": self.base_url if self.mode == "http" else "",
                "codec2_mode": self._codec2_mode,
                "connected": self._connected,
                "running": self._running,
                "tx_count": self._tx_count,
                "rx_count": self._rx_count,
                "last_error": self._last_error,
            }

    # -- event mapping & payload fetch -----------------------------------

    def _register_tx(self, mid: str, envelope_id: str) -> None:
        key = mid.lower()
        replay: list[tuple[str, dict[str, Any]]] = []
        with self._lock:
            self._mid_to_env[key] = envelope_id
            self._last_tx_mid = key
            if len(self._mid_to_env) > _MAX_SEEN_IDS:
                oldest = next(iter(self._mid_to_env))
                self._mid_to_env.pop(oldest, None)
            replay = self._early_events.pop(key, [])
        for evt_name, data in replay:
            self._apply_tx_event(evt_name, key, envelope_id, data)

    def _on_crowcall_event(self, event: str, data: dict[str, Any]) -> None:
        try:
            if event == "station":
                call = str(data.get("call") or "").upper()
                if not call:
                    return
                peer = PeerInfo(
                    link_id=self.link_id,
                    link_kind=self.kind,
                    address=call,
                    display_name=call,
                    snr_db=data.get("snr"),
                    last_seen=time.time(),
                    meta=dict(data),
                )
                self.ctx.emit_peer(peer)
                return

            if event in ("tx_start", "tx_done", "tx_confirmed", "tx_aborted"):
                mid = str(data.get("msg_id") or "").lower()
                if not mid:
                    return
                with self._lock:
                    env_id = self._mid_to_env.get(mid)
                    if env_id is None:
                        buf = self._early_events.setdefault(mid, [])
                        if len(buf) < 16:
                            buf.append((event, dict(data)))
                        if len(self._early_events) > 64:
                            oldest = next(iter(self._early_events))
                            self._early_events.pop(oldest, None)
                        return
                self._apply_tx_event(event, mid, env_id, data)
                return

            if event == "rx_done":
                self._handle_rx_done(data)
        except Exception as exc:
            with self._lock:
                self._last_error = f"event {event} error: {exc}"

    def _apply_tx_event(
        self,
        event: str,
        mid: str,
        env_id: str,
        data: dict[str, Any],
    ) -> None:
        rf_meta = {"msg_id": mid}
        for k in ("modem", "mode", "chunks", "air_s", "speech_s", "confirmed_by", "call"):
            if k in data and data[k] is not None:
                rf_meta[k] = data[k]
        if event == "tx_start":
            self.ctx.update_status(
                env_id, EnvelopeStatus.TX, detail="tx_start", rf_meta=rf_meta, raw_meta=data
            )
        elif event == "tx_done":
            self.ctx.update_status(
                env_id, EnvelopeStatus.SENT, detail="tx_done", rf_meta=rf_meta, raw_meta=data
            )
        elif event == "tx_confirmed":
            who = data.get("confirmed_by") or ([data["call"]] if data.get("call") else [])
            detail = f"confirmed by {', '.join(str(x) for x in who)}" if who else "confirmed"
            self.ctx.update_status(
                env_id, EnvelopeStatus.ACKED, detail=detail, rf_meta=rf_meta, raw_meta=data
            )
        elif event == "tx_aborted":
            self.ctx.update_status(
                env_id,
                EnvelopeStatus.ABORTED,
                detail="tx_aborted",
                rf_meta=rf_meta,
                raw_meta=data,
            )

    def _mark_rx_seen(self, key: str) -> bool:
        with self._lock:
            if key in self._seen_rx_set:
                return False
            if len(self._seen_rx) == self._seen_rx.maxlen:
                dropped = self._seen_rx.popleft()
                self._seen_rx_set.discard(dropped)
            self._seen_rx.append(key)
            self._seen_rx_set.add(key)
            self._rx_count += 1
            return True

    def _handle_rx_done(self, data: dict[str, Any]) -> None:
        mid = str(data.get("msg_id") or "").lower()
        sender = str(data.get("call") or "UNKNOWN").upper()
        record_id = str(data.get("record") or "")
        dedup_key = f"{sender}:{mid}:{record_id}"
        if not self._mark_rx_seen(dedup_key):
            return

        kind_str = str(data.get("kind") or "unknown").lower()
        degraded = bool(data.get("degraded"))
        status = EnvelopeStatus.DEGRADED if degraded else EnvelopeStatus.RX
        rf_meta = {
            k: data[k]
            for k in (
                "msg_id",
                "mode",
                "modem",
                "aicodix",
                "have",
                "of",
                "lost",
                "repaired",
                "loss_pct",
                "hops",
                "intact",
                "compression",
                "record",
                "seconds",
            )
            if k in data and data[k] is not None
        }
        mode_val = str(data.get("mode") or self._codec2_mode)
        artifact_id: str | None = None
        text = ""

        if kind_str == "voice":
            env_kind = EnvelopeKind.VOICE
            wav_bytes = self._fetch_audio(mid, record_id)
            if wav_bytes:
                art = self.ctx.store_artifact(
                    wav_bytes,
                    "voice",
                    "audio/wav",
                    f"crowcall-{mid or 'rx'}.wav",
                    meta={"msg_id": mid, "sender": sender, "record": record_id},
                )
                artifact_id = art.id
        elif kind_str == "text":
            env_kind = EnvelopeKind.TEXT
            text = str(data.get("text") or "")
            if data.get("truncated_display") or (not text and data.get("bytes", 0)):
                full = self._fetch_text(mid, record_id)
                if full is not None:
                    text = full
        elif kind_str == "file":
            env_kind = EnvelopeKind.FILE
            fname = _sanitize_filename(
                str(data.get("filename") or f"unnamed-{mid or 'rx'}.bin")
            )
            payload_bytes, header_fname = self._fetch_file(mid, record_id, fname)
            if header_fname:
                fname = header_fname
            text = fname
            if payload_bytes is not None:
                mime = mimetypes.guess_type(fname)[0] or "application/octet-stream"
                art = self.ctx.store_artifact(
                    payload_bytes,
                    "file",
                    mime,
                    fname,
                    meta={"msg_id": mid, "sender": sender, "record": record_id},
                )
                artifact_id = art.id
        else:
            status = EnvelopeStatus.DEGRADED
            raw_bytes = self._fetch_raw_stream(mid, record_id)
            if raw_bytes:
                env_kind = EnvelopeKind.FILE
                art = self.ctx.store_artifact(
                    raw_bytes,
                    "file",
                    "application/octet-stream",
                    f"crowcall-{mid or 'rx'}.raw",
                    meta={"msg_id": mid, "sender": sender, "degraded": True},
                )
                artifact_id = art.id
            else:
                env_kind = EnvelopeKind.SYSTEM
            text = str(data.get("error") or f"unknown crowcall payload {mid}")

        env = Envelope(
            id=uuid.uuid4().hex,
            ts=time.time(),
            direction=Direction.RX,
            contact_id=f"{self.link_id}:{sender}",
            sender=sender,
            recipient=self.callsign,
            link_id=self.link_id,
            link_kind=self.kind,
            mode=mode_val,
            kind=env_kind,
            text=text,
            artifact_id=artifact_id,
            status=status,
            rf_meta=rf_meta,
            thread_key=f"{self.link_id}:{sender}",
            raw_meta=dict(data),
        )
        self.ctx.emit_rx(env)

    def _fetch_audio(self, mid: str, record_id: str) -> bytes | None:
        if self.mode == "sim" and self._sim_bus is not None:
            return self._sim_bus.get_audio(mid)
        if self.mode == "inproc" and self._station is not None:
            return self._station.audio.get(mid)
        if mid:
            try:
                return self._http_request("GET", f"{self.base_url}/api/audio/{mid}")
            except Exception:
                pass
        if record_id:
            try:
                return self._http_request(
                    "GET", f"{self.base_url}/api/recordings/{record_id}/file/speech.wav"
                )
            except Exception:
                pass
        return None

    def _fetch_text(self, mid: str, record_id: str) -> str | None:
        if self.mode == "sim" and self._sim_bus is not None:
            return self._sim_bus.get_text(mid)
        if self.mode == "inproc" and self._station is not None:
            return self._station.texts.get(mid)
        if mid:
            try:
                raw = self._http_request("GET", f"{self.base_url}/api/payload/{mid}")
                return raw.decode("utf-8", errors="replace")
            except Exception:
                pass
        if record_id:
            try:
                raw = self._http_request(
                    "GET", f"{self.base_url}/api/recordings/{record_id}/file/message.txt"
                )
                return raw.decode("utf-8", errors="replace")
            except Exception:
                pass
        return None

    def _fetch_file(
        self, mid: str, record_id: str, fallback_name: str
    ) -> tuple[bytes | None, str]:
        if self.mode == "sim" and self._sim_bus is not None:
            entry = self._sim_bus.get_file(mid)
            if entry is None:
                return None, fallback_name
            return entry[1], entry[0]
        if self.mode == "inproc" and self._station is not None:
            entry = self._station.files.get(mid)
            if entry is None:
                return None, fallback_name
            return entry[1], _sanitize_filename(entry[0], fallback_name)
        if mid:
            try:
                raw, headers = self._http_request_with_headers(
                    "GET", f"{self.base_url}/api/payload/{mid}"
                )
                hdr_name = _parse_content_disposition_filename(
                    headers.get("Content-Disposition")
                )
                return raw, hdr_name or fallback_name
            except Exception:
                pass
        if record_id:
            try:
                encoded = urllib.parse.quote(fallback_name, safe="")
                raw = self._http_request(
                    "GET",
                    f"{self.base_url}/api/recordings/{record_id}/file/file/{encoded}",
                )
                return raw, fallback_name
            except Exception:
                pass
        return None, fallback_name

    def _fetch_raw_stream(self, mid: str, record_id: str) -> bytes | None:
        if self.mode == "http" and record_id:
            try:
                return self._http_request(
                    "GET", f"{self.base_url}/api/recordings/{record_id}/file/stream.raw"
                )
            except Exception:
                pass
        return None

    # -- stdlib HTTP helpers (no Origin / Referer / Sec-Fetch-Site) ------

    def _http_json(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        data: bytes | None = None
        headers: dict[str, str] = {}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        raw = self._http_request(method, url, data=data, headers=headers)
        if not raw:
            return {}
        parsed = json.loads(raw.decode("utf-8"))
        return parsed if isinstance(parsed, dict) else {"value": parsed}

    def _http_request(
        self,
        method: str,
        url: str,
        *,
        data: bytes | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> bytes:
        raw, _ = self._http_request_with_headers(
            method, url, data=data, headers=headers, timeout=timeout
        )
        return raw

    def _http_request_with_headers(
        self,
        method: str,
        url: str,
        *,
        data: bytes | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> tuple[bytes, dict[str, str]]:
        # Intentionally omit Origin, Referer, and Sec-Fetch-Site headers so
        # CrowCall's CSRF guard treats this as a non-browser local client.
        clean_headers = {
            k: v
            for k, v in (headers or {}).items()
            if k.lower() not in ("origin", "referer", "sec-fetch-site")
        }
        req = urllib.request.Request(
            url, data=data, headers=clean_headers, method=method.upper()
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout_s) as resp:
                resp_headers = {k: v for k, v in resp.headers.items()}
                return resp.read(), resp_headers
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")[:300]
            raise RuntimeError(f"HTTP {exc.code} {method} {url}: {body}") from exc


# Alias matching howlink.plugins.BUILTIN_ADAPTERS naming.
CrowcallAdapter = CrowCallAdapter
