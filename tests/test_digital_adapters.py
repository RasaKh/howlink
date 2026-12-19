"""Tests for CrowCallAdapter, ReticulumAdapter, MeshtasticAdapter, and PipeAdapter."""

from __future__ import annotations

import base64
import importlib
import json
import queue
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import pytest

from howlink.adapters.crowcall import CrowCallAdapter, SimCrowcallBus
from howlink.adapters.meshtastic import (
    MESHTASTIC_MAX_UTF8_BYTES,
    MeshtasticAdapter,
    SimMeshtasticBus,
    normalize_node_id,
    split_utf8_chunks,
)
from howlink.adapters.pipe import PipeAdapter
from howlink.adapters.reticulum import (
    ReticulumAdapter,
    SimReticulumBus,
    deterministic_lxmf_hash,
    normalize_lxmf_hash,
)
from howlink.models import EnvelopeKind, EnvelopeStatus, SendRequest, new_id
from howlink.store import Store


# ---------------------------------------------------------------------------
# CrowCallAdapter (SimCrowcallBus + Mock HTTP/EIO v4 + http_poll fallback)
# ---------------------------------------------------------------------------


def test_crowcall_sim_bus_text_voice_file_abort_and_beacon(make_harness) -> None:
    bus = SimCrowcallBus("cc-test")
    h_a = make_harness("cc-alpha")
    h_b = make_harness("cc-bravo")

    ad_a = CrowCallAdapter(
        "cc-alpha",
        {"mode": "sim", "callsign": "ALPHA", "sim_bus": bus, "sim_delay_s": 0.01},
        h_a.ctx,
    )
    ad_b = CrowCallAdapter(
        "cc-bravo",
        {"mode": "sim", "callsign": "BRAVO", "sim_bus": bus, "sim_delay_s": 0.01},
        h_b.ctx,
    )

    ad_a.start()
    ad_b.start()
    try:
        # Beacon -> peer discovery
        ad_a.announce()
        assert h_b.wait_until(lambda: len(h_b.peers) >= 1)
        assert h_b.peers[0].address == "ALPHA"

        # Text TX -> TX, SENT, ACKED on sender; RX on peer
        env_txt_id = new_id()
        res_txt = ad_a.send(
            SendRequest(
                envelope_id=env_txt_id,
                recipient="BRAVO",
                kind=EnvelopeKind.TEXT,
                text="CQ CQ from Alpha",
            )
        )
        assert res_txt.ok is True
        assert h_a.wait_until(
            lambda: any(
                s["envelope_id"] == env_txt_id and s["status"] == EnvelopeStatus.ACKED
                for s in h_a.statuses
            )
        )
        assert [s["status"] for s in h_a.statuses if s["envelope_id"] == env_txt_id] == [
            EnvelopeStatus.TX,
            EnvelopeStatus.SENT,
            EnvelopeStatus.ACKED,
        ]
        assert h_b.wait_until(lambda: any(e.kind == EnvelopeKind.TEXT for e in h_b.rx))
        rx_txt = next(e for e in h_b.rx if e.kind == EnvelopeKind.TEXT)
        assert rx_txt.sender == "ALPHA"
        assert rx_txt.text == "CQ CQ from Alpha"

        # Voice & File TX -> stored as artifacts on receiver
        wav_bytes = b"RIFF" + b"\x00\x00\x00\x00WAVEfmt " + b"\x01" * 32
        res_v = ad_a.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="BRAVO",
                kind=EnvelopeKind.VOICE,
                payload=wav_bytes,
                filename="qso.wav",
            )
        )
        assert res_v.ok is True
        assert h_b.wait_until(lambda: any(e.kind == EnvelopeKind.VOICE for e in h_b.rx))
        rx_v = next(e for e in h_b.rx if e.kind == EnvelopeKind.VOICE)
        assert rx_v.artifact_id is not None
        assert h_b.store.read_artifact_bytes(rx_v.artifact_id) == wav_bytes

        file_bytes = b"HOWLINK binary payload"
        res_f = ad_a.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="BRAVO",
                kind=EnvelopeKind.FILE,
                payload=file_bytes,
                filename="brief.txt",
            )
        )
        assert res_f.ok is True
        assert h_b.wait_until(lambda: any(e.kind == EnvelopeKind.FILE for e in h_b.rx))
        rx_f = next(e for e in h_b.rx if e.kind == EnvelopeKind.FILE)
        assert rx_f.artifact_id is not None
        assert h_b.store.read_artifact_bytes(rx_f.artifact_id) == file_bytes

        # Abort TX mid-flight
        ad_slow = CrowCallAdapter(
            "cc-slow",
            {"mode": "sim", "callsign": "SLOW", "sim_bus": bus, "sim_delay_s": 0.25},
            make_harness("cc-slow").ctx,
        )
        ad_slow.start()
        try:
            env_ab_id = new_id()
            res_ab = ad_slow.send(
                SendRequest(
                    envelope_id=env_ab_id,
                    recipient="BRAVO",
                    kind=EnvelopeKind.TEXT,
                    text="abort me",
                )
            )
            assert res_ab.ok is True
            assert ad_slow.abort_tx(res_ab.transport_id) is True
        finally:
            ad_slow.stop()
    finally:
        ad_a.stop()
        ad_b.stop()


class _MockCrowcallServerState:
    def __init__(self, *, enable_eio: bool) -> None:
        self.enable_eio = enable_eio
        self.lock = threading.Lock()
        self.eio_queue: queue.Queue[str] = queue.Queue()
        self.eio_posts: list[str] = []
        self.recordings: list[dict[str, Any]] = []
        self.seen_headers: list[dict[str, str]] = []
        self.texts: dict[str, str] = {}
        self.next_id = 0x1000


def _start_mock_crowcall_server(state: _MockCrowcallServerState) -> tuple[ThreadingHTTPServer, str]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, code: int, obj: Any) -> None:
            raw = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)
            if parsed.path == "/api/state":
                self._send_json(200, {"call": "N0MOCK", "mode": "1400", "voice_modem": "balanced"})
                return
            if parsed.path == "/api/recordings":
                with state.lock:
                    recs = list(state.recordings)
                self._send_json(200, {"records": recs})
                return
            if parsed.path == "/socket.io/":
                if not state.enable_eio:
                    self._send_json(404, {"error": "no socketio"})
                    return
                if "sid" not in qs:
                    pkt = '0{"sid":"mock-sid-1","upgrades":[],"pingInterval":10000,"pingTimeout":10000}'
                    raw = pkt.encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/plain; charset=UTF-8")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    return
                try:
                    pkt = state.eio_queue.get(timeout=0.5)
                except queue.Empty:
                    pkt = "6"  # EIO noop
                raw = pkt.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=UTF-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length > 0 else b""
            with state.lock:
                state.seen_headers.append({k.lower(): v for k, v in self.headers.items()})

            if parsed.path == "/socket.io/":
                if not state.enable_eio:
                    self._send_json(404, {"error": "no socketio"})
                    return
                with state.lock:
                    state.eio_posts.append(body.decode("utf-8", errors="replace"))
                raw = b"ok"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return

            if parsed.path == "/api/text":
                payload = json.loads(body.decode("utf-8"))
                with state.lock:
                    state.next_id += 1
                    mid = f"{state.next_id:04x}"
                    state.texts[mid] = payload["text"]
                self._send_json(200, {"msg_id": mid, "chunks": 1, "air_s": 0.4})
                return

            self._send_json(404, {"error": "not found"})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def test_crowcall_http_eio_v4_and_http_poll_fallback(monkeypatch, make_harness) -> None:
    # Block python-socketio so CrowCallAdapter exercises stdlib Engine.IO v4 & http_poll
    monkeypatch.setitem(sys.modules, "socketio", None)

    # 1. Engine.IO v4 long-polling mode
    state_eio = _MockCrowcallServerState(enable_eio=True)
    srv_eio, url_eio = _start_mock_crowcall_server(state_eio)
    h1 = make_harness("cc-eio")
    ad_eio = CrowCallAdapter(
        "cc-eio",
        {"mode": "http", "url": url_eio, "transport": "auto", "timeout_s": 2.0},
        h1.ctx,
    )
    try:
        ad_eio.start()
        assert h1.wait_until(lambda: ad_eio.health()["event_transport"] == "eio_poll")
        assert ad_eio.callsign == "N0MOCK"

        # Send text over HTTP and verify no browser CSRF headers were sent
        env_id = new_id()
        res = ad_eio.send(
            SendRequest(envelope_id=env_id, recipient="K1ABC", kind=EnvelopeKind.TEXT, text="via http")
        )
        assert res.ok is True
        for hdrs in state_eio.seen_headers:
            assert "origin" not in hdrs
            assert "referer" not in hdrs
            assert "sec-fetch-site" not in hdrs

        # Push Engine.IO ping ('2') + rx_done + tx_confirmed in one batch
        rx_pkt = '42["rx_done",{"msg_id":"aa01","kind":"text","call":"K1ABC","text":"hello eio"}]'
        ack_pkt = f'42["tx_confirmed",{{"msg_id":"{res.transport_id}","call":"K1ABC"}}]'
        state_eio.eio_queue.put("2\x1e" + rx_pkt + "\x1e" + ack_pkt)

        assert h1.wait_until(lambda: len(h1.rx) == 1)
        assert h1.rx[0].text == "hello eio"
        assert h1.rx[0].sender == "K1ABC"
        assert h1.wait_until(
            lambda: any(
                s["envelope_id"] == env_id and s["status"] == EnvelopeStatus.ACKED
                for s in h1.statuses
            )
        )
        assert h1.wait_until(lambda: "3" in state_eio.eio_posts)
    finally:
        ad_eio.stop()
        srv_eio.shutdown()
        srv_eio.server_close()

    # 2. http_poll fallback when /socket.io/ returns 404
    state_poll = _MockCrowcallServerState(enable_eio=False)
    srv_poll, url_poll = _start_mock_crowcall_server(state_poll)
    h2 = make_harness("cc-poll")
    ad_poll = CrowCallAdapter(
        "cc-poll",
        {
            "mode": "http",
            "url": url_poll,
            "transport": "auto",
            "poll_interval_s": 0.25,
            "timeout_s": 2.0,
        },
        h2.ctx,
    )
    try:
        ad_poll.start()
        assert h2.wait_until(lambda: ad_poll.health()["event_transport"] == "http_poll")
        with state_poll.lock:
            state_poll.recordings.append(
                {
                    "id": "rec-001",
                    "have": ["message.txt"],
                    "text_preview": "polled fallback rx",
                    "text_truncated": False,
                    "meta": {
                        "direction": "rx",
                        "msg_id": "bb02",
                        "kind": "text",
                        "callsign": "W1AW",
                        "codec2": {"mode": "1400"},
                    },
                }
            )
        assert h2.wait_until(lambda: len(h2.rx) == 1, timeout=4.0)
        assert h2.rx[0].sender == "W1AW"
        assert h2.rx[0].text == "polled fallback rx"
    finally:
        ad_poll.stop()
        srv_poll.shutdown()
        srv_poll.server_close()


# ---------------------------------------------------------------------------
# ReticulumAdapter
# ---------------------------------------------------------------------------


def test_reticulum_import_without_rns_lxmf(monkeypatch) -> None:
    monkeypatch.setitem(sys.modules, "RNS", None)
    monkeypatch.setitem(sys.modules, "LXMF", None)
    import howlink.adapters.reticulum as ret_mod

    reloaded = importlib.reload(ret_mod)
    assert hasattr(reloaded, "ReticulumAdapter")
    assert hasattr(reloaded, "SimReticulumBus")


def test_reticulum_sim_bus_hashes_announces_attachments_and_status(make_harness) -> None:
    h_hex = deterministic_lxmf_hash("alice")
    assert len(h_hex) == 32
    assert normalize_lxmf_hash(f"<{h_hex.upper()}>") == h_hex
    assert normalize_lxmf_hash(f"0x{h_hex[:8]}:{h_hex[8:]}") == h_hex
    with pytest.raises(ValueError):
        normalize_lxmf_hash("not-a-hash")

    bus = SimReticulumBus("lxmf-test")
    h_a = make_harness("lxmf-a")
    h_b = make_harness("lxmf-b")

    ad_a = ReticulumAdapter(
        "lxmf-a",
        {
            "backend": "sim",
            "display_name": "AliceNode",
            "sim_bus": bus,
            "sim_delay_s": 0.01,
            "sim_auto_announce": False,
        },
        h_a.ctx,
    )
    ad_b = ReticulumAdapter(
        "lxmf-b",
        {
            "backend": "sim",
            "display_name": "BobNode",
            "sim_bus": bus,
            "sim_delay_s": 0.01,
            "sim_auto_announce": False,
        },
        h_b.ctx,
    )

    ad_a.start()
    ad_b.start()
    try:
        bus.set_hops(ad_a.address, ad_b.address, 2)
        ad_a.announce()
        assert h_b.wait_until(lambda: len(h_b.peers) == 1)
        assert h_b.peers[0].address == ad_a.address
        assert h_b.peers[0].display_name == "AliceNode"
        assert h_b.peers[0].hops == 2

        # Send file + image attachments -> ACKED and stored on peer
        env_img = new_id()
        png_stub = b"\x89PNG\r\n\x1a\n" + b"\x00" * 24
        res_img = ad_a.send(
            SendRequest(
                envelope_id=env_img,
                recipient=ad_b.address,
                kind=EnvelopeKind.IMAGE,
                text="Field photo",
                payload=png_stub,
                filename="field.png",
            )
        )
        assert res_img.ok is True
        assert h_a.wait_until(
            lambda: any(
                s["envelope_id"] == env_img and s["status"] == EnvelopeStatus.ACKED
                for s in h_a.statuses
            )
        )
        assert h_b.wait_until(lambda: any(e.kind == EnvelopeKind.IMAGE for e in h_b.rx))
        rx_img = next(e for e in h_b.rx if e.kind == EnvelopeKind.IMAGE)
        assert rx_img.artifact_id is not None
        assert h_b.store.read_artifact_bytes(rx_img.artifact_id) == png_stub

        env_file = new_id()
        res_file = ad_a.send(
            SendRequest(
                envelope_id=env_file,
                recipient=ad_b.address,
                kind=EnvelopeKind.FILE,
                text="Sitrep",
                payload=b"SITREP: ALL CLEAR",
                filename="sitrep.txt",
            )
        )
        assert res_file.ok is True
        assert h_b.wait_until(lambda: any(e.kind == EnvelopeKind.FILE for e in h_b.rx))
        rx_file = next(e for e in h_b.rx if e.kind == EnvelopeKind.FILE)
        assert rx_file.artifact_id is not None
        assert h_b.store.read_artifact_bytes(rx_file.artifact_id) == b"SITREP: ALL CLEAR"

        # Forced failure -> EnvelopeStatus.FAILED
        bus.set_fail(ad_b.address, True)
        env_fail = new_id()
        ad_a.send(
            SendRequest(
                envelope_id=env_fail,
                recipient=ad_b.address,
                kind=EnvelopeKind.TEXT,
                text="Should fail",
            )
        )
        assert h_a.wait_until(
            lambda: any(
                s["envelope_id"] == env_fail and s["status"] == EnvelopeStatus.FAILED
                for s in h_a.statuses
            )
        )
    finally:
        ad_a.stop()
        ad_b.stop()


# ---------------------------------------------------------------------------
# MeshtasticAdapter
# ---------------------------------------------------------------------------


def test_meshtastic_import_without_deps_and_node_normalization(monkeypatch) -> None:
    monkeypatch.setitem(sys.modules, "meshtastic", None)
    monkeypatch.setitem(sys.modules, "pubsub", None)
    import howlink.adapters.meshtastic as mesh_mod

    importlib.reload(mesh_mod)
    assert normalize_node_id("A1B2C3D4") == "!a1b2c3d4"
    assert normalize_node_id("0xA1B2C3D4") == "!a1b2c3d4"
    assert normalize_node_id(0xA1B2C3D4) == "!a1b2c3d4"
    assert normalize_node_id("!a1b2c3d4") == "!a1b2c3d4"
    assert normalize_node_id("broadcast") == "^all"
    assert normalize_node_id(0xFFFFFFFF) == "^all"
    with pytest.raises(ValueError):
        normalize_node_id("invalid-node")


def test_meshtastic_sim_utf8_budget_position_and_routing_ack_nak(make_harness) -> None:
    bus = SimMeshtasticBus("mesh-test")
    h_a = make_harness("mesh-a")
    h_b = make_harness("mesh-b")

    ad_err = MeshtasticAdapter(
        "mesh-a",
        {
            "backend": "sim",
            "node_id": "A1B2C3D4",
            "channel": 0,
            "overflow_policy": "error",
            "sim_bus": bus,
            "sim_delay_s": 0.01,
        },
        h_a.ctx,
    )
    ad_b = MeshtasticAdapter(
        "mesh-b",
        {
            "backend": "sim",
            "node_id": "!deadbeef",
            "channel": 0,
            "sim_bus": bus,
            "sim_delay_s": 0.01,
        },
        h_b.ctx,
    )

    ad_err.start()
    ad_b.start()
    try:
        # Multi-byte UTF-8 string: 100 chars * 4 bytes = 400 bytes > 200 B limit
        long_utf8 = "🛰" * 100
        assert len(long_utf8) == 100
        assert len(long_utf8.encode("utf-8")) > MESHTASTIC_MAX_UTF8_BYTES

        res_err = ad_err.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="!deadbeef",
                kind=EnvelopeKind.TEXT,
                text=long_utf8,
            )
        )
        assert res_err.ok is False
        assert res_err.status == EnvelopeStatus.FAILED
        assert "200 UTF-8 bytes" in res_err.error

        # Split policy chunks cleanly on UTF-8 boundaries and waits for all routing ACKs
        chunks = split_utf8_chunks(long_utf8, MESHTASTIC_MAX_UTF8_BYTES)
        assert len(chunks) >= 2
        assert all(len(c.encode("utf-8")) <= MESHTASTIC_MAX_UTF8_BYTES for c in chunks)

        h_split = make_harness("mesh-split")
        ad_split = MeshtasticAdapter(
            "mesh-split",
            {
                "backend": "sim",
                "node_id": "!11223344",
                "channel": 0,
                "overflow_policy": "split",
                "sim_bus": bus,
                "sim_delay_s": 0.01,
            },
            h_split.ctx,
        )
        ad_split.start()
        try:
            env_split = new_id()
            res_split = ad_split.send(
                SendRequest(
                    envelope_id=env_split,
                    recipient="DEADBEEF",
                    kind=EnvelopeKind.TEXT,
                    text=long_utf8,
                )
            )
            assert res_split.ok is True
            assert res_split.rf_meta["chunks"] == len(chunks)
            assert h_split.wait_until(
                lambda: any(
                    s["envelope_id"] == env_split and s["status"] == EnvelopeStatus.ACKED
                    for s in h_split.statuses
                )
            )
            assert h_b.wait_until(lambda: len(h_b.rx) >= len(chunks))

            # Position packet RX + peer update
            env_pos = new_id()
            res_pos = ad_err.send(
                SendRequest(
                    envelope_id=env_pos,
                    recipient="!deadbeef",
                    kind=EnvelopeKind.POSITION,
                    lat=37.7749,
                    lon=-122.4194,
                    alt_m=42.0,
                )
            )
            assert res_pos.ok is True
            assert h_b.wait_until(lambda: any(e.kind == EnvelopeKind.POSITION for e in h_b.rx))
            pos_env = next(e for e in h_b.rx if e.kind == EnvelopeKind.POSITION)
            assert pos_env.rf_meta["lat"] == pytest.approx(37.7749, abs=1e-4)
            assert pos_env.rf_meta["lon"] == pytest.approx(-122.4194, abs=1e-4)
            assert any(p.address == "!a1b2c3d4" and p.lat is not None for p in h_b.peers)

            # ROUTING_APP NAK sets EnvelopeStatus.FAILED
            bus.set_nak("!deadbeef", "MAX_RETRANSMIT")
            env_nak = new_id()
            ad_err.send(
                SendRequest(
                    envelope_id=env_nak,
                    recipient="!deadbeef",
                    kind=EnvelopeKind.TEXT,
                    text="will nak",
                )
            )
            assert h_a.wait_until(
                lambda: any(
                    s["envelope_id"] == env_nak and s["status"] == EnvelopeStatus.FAILED
                    for s in h_a.statuses
                )
            )
        finally:
            ad_split.stop()
    finally:
        ad_err.stop()
        ad_b.stop()


# ---------------------------------------------------------------------------
# PipeAdapter
# ---------------------------------------------------------------------------


def test_pipe_adapter_echo_restart_guards_and_clean_shutdown(
    tmp_path: Path, make_harness
) -> None:
    marker = tmp_path / "run_count.txt"
    script = tmp_path / "echo_worker.py"
    script.write_text(
        """
import json, pathlib, sys

marker = pathlib.Path(sys.argv[1])
count = int(marker.read_text()) + 1 if marker.exists() else 1
marker.write_text(str(count))

if count == 1:
    print(json.dumps({"type": "hello", "name": "crash-once"}), flush=True)
    sys.exit(1)

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    mtype = msg.get("type")
    if mtype == "hello":
        print(json.dumps({"type": "hello", "name": "echo-worker", "protocol": 1}), flush=True)
    elif mtype == "ping":
        print(json.dumps({"type": "pong", "id": msg.get("id")}), flush=True)
    elif mtype == "tx":
        if msg.get("text") == "TEST_GUARDS":
            sys.stdout.write("not-valid-json\\n")
            sys.stdout.write(("X" * 2048) + "\\n")
            sys.stdout.flush()
        print(json.dumps({"type": "receipt", "id": msg["id"], "status": "acked"}), flush=True)
        print(
            json.dumps({
                "type": "rx",
                "id": "rx-" + msg["id"],
                "sender": "PEER1",
                "recipient": msg.get("recipient", ""),
                "kind": "text",
                "text": "ECHO:" + msg.get("text", ""),
            }),
            flush=True,
        )
    elif mtype == "shutdown":
        print(json.dumps({"type": "shutdown", "reason": "bye"}), flush=True)
        break
""".lstrip(),
        encoding="utf-8",
    )

    h = make_harness("pipe0")
    ad = PipeAdapter(
        "pipe0",
        {
            "command": [sys.executable, "-u", str(script), str(marker)],
            "max_line_bytes": 1024,
            "restart": True,
            "restart_backoff_s": 0.05,
            "restart_max_backoff_s": 0.2,
            "shutdown_timeout_s": 1.5,
        },
        h.ctx,
    )
    ad.start()
    try:
        # Wait for initial crash and automatic restart (run #2)
        assert h.wait_until(lambda: ad.health()["restarts"] >= 1 and ad.health()["ok"] is True, timeout=4.0)
        assert h.wait_until(lambda: ad._remote_info.get("name") == "echo-worker", timeout=3.0)

        # Ping/pong RTT measurement
        ad.ping()
        assert h.wait_until(lambda: ad.health()["last_pong_ts"] > 0.0, timeout=3.0)

        # Send TX triggering malformed JSON + oversize (>1024 B) line + valid receipt/rx
        env_id = new_id()
        res = ad.send(
            SendRequest(
                envelope_id=env_id,
                recipient="PEER1",
                kind=EnvelopeKind.TEXT,
                text="TEST_GUARDS",
            )
        )
        assert res.ok is True
        assert h.wait_until(
            lambda: any(
                s["envelope_id"] == env_id and s["status"] == EnvelopeStatus.ACKED
                for s in h.statuses
            ),
            timeout=3.0,
        )
        assert h.wait_until(lambda: any(e.text == "ECHO:TEST_GUARDS" for e in h.rx), timeout=3.0)

        health = ad.health()
        assert health["oversized_lines"] >= 1
        assert "invalid JSON" in health["last_error"] or "oversized" in health["last_error"]
    finally:
        ad.stop()
        assert ad.health()["running"] is False
        assert ad.health()["pid"] is None


# ---------------------------------------------------------------------------
# Regression tests
# ---------------------------------------------------------------------------


def test_meshtastic_sync_and_split_early_ack_race(make_harness) -> None:
    bus = SimMeshtasticBus("mesh-race")
    h_a = make_harness("mesh-race-a")
    h_b = make_harness("mesh-race-b")

    ad_a = MeshtasticAdapter(
        "mesh-race-a",
        {
            "backend": "sim",
            "node_id": "!aaaa1111",
            "channel": 0,
            "overflow_policy": "split",
            "sim_bus": bus,
            "sim_delay_s": 0.0,
            "sim_async": False,
        },
        h_a.ctx,
    )
    ad_b = MeshtasticAdapter(
        "mesh-race-b",
        {
            "backend": "sim",
            "node_id": "!bbbb2222",
            "channel": 0,
            "sim_bus": bus,
            "sim_delay_s": 0.0,
            "sim_async": False,
        },
        h_b.ctx,
    )
    ad_a.start()
    ad_b.start()
    try:
        # 1. Fast synchronous single-chunk text ACK (sim_async=False)
        env_txt = new_id()
        res_txt = ad_a.send(
            SendRequest(
                envelope_id=env_txt,
                recipient="!bbbb2222",
                kind=EnvelopeKind.TEXT,
                text="sync ping",
            )
        )
        assert res_txt.ok is True
        assert [s["status"] for s in h_a.statuses if s["envelope_id"] == env_txt] == [
            EnvelopeStatus.ACKED
        ]

        # 2. Fast synchronous position ACK (sim_async=False)
        env_pos = new_id()
        res_pos = ad_a.send(
            SendRequest(
                envelope_id=env_pos,
                recipient="!bbbb2222",
                kind=EnvelopeKind.POSITION,
                lat=37.0,
                lon=-122.0,
            )
        )
        assert res_pos.ok is True
        assert [s["status"] for s in h_a.statuses if s["envelope_id"] == env_pos] == [
            EnvelopeStatus.ACKED
        ]

        # 3. Multi-chunk split where chunk 1 ACKs synchronously before chunk 2 is sent
        long_utf8 = "🛰" * 100
        chunks = split_utf8_chunks(long_utf8, MESHTASTIC_MAX_UTF8_BYTES)
        assert len(chunks) >= 2

        statuses_between: list[EnvelopeStatus] = []
        orig_send_text = bus.send_text
        calls = 0

        def wrapped_send_text(*args: Any, **kwargs: Any) -> int:
            nonlocal calls
            calls += 1
            if calls == 2:
                statuses_between.extend(
                    s["status"] for s in h_a.statuses if s["envelope_id"] == env_split
                )
            return orig_send_text(*args, **kwargs)

        bus.send_text = wrapped_send_text  # type: ignore[method-assign]
        try:
            env_split = new_id()
            res_split = ad_a.send(
                SendRequest(
                    envelope_id=env_split,
                    recipient="!bbbb2222",
                    kind=EnvelopeKind.TEXT,
                    text=long_utf8,
                )
            )
        finally:
            bus.send_text = orig_send_text  # type: ignore[method-assign]

        assert res_split.ok is True
        assert statuses_between == []  # must NOT mark ACKED after chunk 1 alone
        assert [s["status"] for s in h_a.statuses if s["envelope_id"] == env_split] == [
            EnvelopeStatus.ACKED
        ]

        # 4. Multi-chunk split where chunk 1 ACKs before chunk 2 NAKs -> FAILED only, never ACKED
        calls2 = 0

        def nak_on_second(*args: Any, **kwargs: Any) -> int:
            nonlocal calls2
            calls2 += 1
            if calls2 == 2:
                bus.set_nak("!bbbb2222", "MAX_RETRANSMIT")
            return orig_send_text(*args, **kwargs)

        bus.send_text = nak_on_second  # type: ignore[method-assign]
        try:
            env_split_nak = new_id()
            ad_a.send(
                SendRequest(
                    envelope_id=env_split_nak,
                    recipient="!bbbb2222",
                    kind=EnvelopeKind.TEXT,
                    text=long_utf8,
                )
            )
        finally:
            bus.send_text = orig_send_text  # type: ignore[method-assign]
            bus.set_nak("!bbbb2222", None)

        assert [s["status"] for s in h_a.statuses if s["envelope_id"] == env_split_nak] == [
            EnvelopeStatus.FAILED
        ]
    finally:
        ad_a.stop()
        ad_b.stop()


def test_pipe_adapter_stop_during_spawn_terminates_proc(tmp_path: Path, make_harness) -> None:
    import subprocess

    script = tmp_path / "sleeper.py"
    script.write_text("import time\ntime.sleep(30)\n", encoding="utf-8")

    h = make_harness("pipe-spawn-race")
    ad = PipeAdapter(
        "pipe-spawn-race",
        {"command": [sys.executable, "-u", str(script)], "restart": True},
        h.ctx,
    )

    spawned_ev = threading.Event()
    proceed_ev = threading.Event()
    spawned_procs: list[subprocess.Popen[bytes]] = []
    orig_spawn = ad._spawn

    def slow_spawn() -> subprocess.Popen[bytes]:
        proc = orig_spawn()
        spawned_procs.append(proc)
        spawned_ev.set()
        proceed_ev.wait(timeout=3.0)
        return proc

    ad._spawn = slow_spawn  # type: ignore[method-assign]
    ad.start()
    assert spawned_ev.wait(timeout=3.0)
    sup = ad._supervisor_thread
    # Call stop() while _spawn() has created proc but not yet returned it to supervisor loop
    stop_thread = threading.Thread(target=ad.stop)
    stop_thread.start()
    assert h.wait_until(lambda: ad._stop_event.is_set(), timeout=2.0)
    proceed_ev.set()
    stop_thread.join(timeout=5.0)
    if sup is not None:
        sup.join(timeout=5.0)
        assert not sup.is_alive()

    assert len(spawned_procs) == 1
    assert spawned_procs[0].poll() is not None
    assert not any(ev.get("status") == "connected" for ev in h.link_states)
    assert ad.health()["connected"] is False
    assert ad.health()["pid"] is None


def test_announce_returns_send_result(tmp_path: Path, make_harness) -> None:
    from howlink.models import SendResult

    # CrowCall (sim)
    h_cc = make_harness("cc-ann")
    ad_cc = CrowCallAdapter(
        "cc-ann",
        {"mode": "sim", "callsign": "ALPHA", "sim_bus": SimCrowcallBus("ann-cc")},
        h_cc.ctx,
    )
    ad_cc.start()
    try:
        res_cc = ad_cc.announce()
        assert isinstance(res_cc, SendResult)
        assert res_cc.ok is True
    finally:
        ad_cc.stop()

    # Reticulum (sim)
    h_lx = make_harness("lx-ann")
    ad_lx = ReticulumAdapter(
        "lx-ann",
        {
            "backend": "sim",
            "sim_bus": SimReticulumBus("ann-lx"),
            "sim_auto_announce": False,
        },
        h_lx.ctx,
    )
    ad_lx.start()
    try:
        res_lx = ad_lx.announce()
        assert isinstance(res_lx, SendResult)
        assert res_lx.ok is True
    finally:
        ad_lx.stop()

    # Pipe (stopped -> ok=False; running -> ok=True)
    script = tmp_path / "ann_worker.py"
    script.write_text(
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    if json.loads(line).get('type') == 'shutdown': break\n",
        encoding="utf-8",
    )
    h_p = make_harness("pipe-ann")
    ad_p = PipeAdapter(
        "pipe-ann",
        {"command": [sys.executable, "-u", str(script)], "restart": False},
        h_p.ctx,
    )
    stopped_res = ad_p.announce()
    assert isinstance(stopped_res, SendResult)
    assert stopped_res.ok is False

    ad_p.start()
    try:
        assert h_p.wait_until(lambda: ad_p.health()["ok"] is True, timeout=3.0)
        res_p = ad_p.announce()
        assert isinstance(res_p, SendResult)
        assert res_p.ok is True
    finally:
        ad_p.stop()


def test_crowcall_http_poll_emits_connected_only_after_recordings_succeeds(
    monkeypatch, make_harness
) -> None:
    monkeypatch.setitem(sys.modules, "socketio", None)
    gate = {"fail_recordings": True}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/api/state":
                raw = json.dumps({"call": "N0POLL", "mode": "1400"}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            if parsed.path == "/api/recordings":
                if gate["fail_recordings"]:
                    self.send_response(503)
                    self.end_headers()
                    return
                raw = json.dumps({"records": []}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            self.send_response(404)
            self.end_headers()

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    url = f"http://127.0.0.1:{srv.server_address[1]}"

    h = make_harness("cc-poll-gate")
    ad = CrowCallAdapter(
        "cc-poll-gate",
        {
            "mode": "http",
            "url": url,
            "transport": "auto",
            "poll_interval_s": 0.25,
            "timeout_s": 2.0,
        },
        h.ctx,
    )
    try:
        ad.start()
        assert h.wait_until(lambda: ad.health()["event_transport"] == "http_poll", timeout=3.0)
        assert h.wait_until(lambda: "http_poll failed" in ad.health()["last_error"], timeout=3.0)
        assert not any(
            ev.get("state") == "connected" or ev.get("status") == "connected"
            for ev in h.link_states
        )
        assert ad.health()["connected"] is False

        gate["fail_recordings"] = False
        assert h.wait_until(
            lambda: any(
                (ev.get("state") == "connected" or ev.get("status") == "connected")
                and ev.get("detail") == "http_poll"
                for ev in h.link_states
            ),
            timeout=3.0,
        )
        assert ad.health()["connected"] is True
    finally:
        ad.stop()
        srv.shutdown()
        srv.server_close()
