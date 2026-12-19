"""Live cross-project integration test: HOWLINK CrowCallAdapter <-> real CrowCall stations."""

from __future__ import annotations

import json
import socket
import sys
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any

import pytest
from werkzeug.serving import make_server

from howlink.adapters.crowcall import CrowCallAdapter
from howlink.models import Direction, EnvelopeKind, EnvelopeStatus, SendRequest, new_id

CROWCALL_DIR = Path("/home/ubuntu/Portfolio/crowcall")


def _crowcall_venv_site_packages() -> list[Path]:
    return sorted((CROWCALL_DIR / ".venv" / "lib").glob("python*/site-packages"))


@pytest.fixture()
def crowcall_env():
    if not (CROWCALL_DIR / "app.py").is_file():
        pytest.skip(f"crowcall repo not found at {CROWCALL_DIR}")

    added_paths: list[str] = []
    # crowcall depends on flask_socketio / python-socketio; if not installed in the
    # active venv, fall back to crowcall's own venv site-packages.
    try:
        import flask_socketio  # noqa: F401
    except ImportError:
        for sp in _crowcall_venv_site_packages():
            sp_str = str(sp)
            if sp_str not in sys.path:
                sys.path.append(sp_str)
                added_paths.append(sp_str)

    cc_str = str(CROWCALL_DIR)
    if cc_str not in sys.path:
        sys.path.insert(0, cc_str)
        added_paths.append(cc_str)

    import app as cc_app  # type: ignore
    import hub as cc_hub  # type: ignore
    import protocol as cc_proto  # type: ignore
    import station as cc_station  # type: ignore

    yield cc_app, cc_hub, cc_proto, cc_station

    for p in added_paths:
        while p in sys.path:
            sys.path.remove(p)


def _alloc_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_live_crowcall_http_bridge_alpha_bravo_roundtrip(
    make_harness, tmp_path: Path, crowcall_env
) -> None:
    cc_app, cc_hub, cc_proto, cc_station = crowcall_env

    hub_port = _alloc_udp_port()
    assert cc_hub.ensure_local_hub("127.0.0.1", hub_port) is True

    bravo_events: list[tuple[str, dict[str, Any]]] = []
    bravo_lock = threading.Lock()

    def _bravo_emit(event: str, data: dict[str, Any] | None = None) -> None:
        with bravo_lock:
            bravo_events.append((event, dict(data or {})))

    prev_st = cc_app.ST
    prev_demo = cc_app.DEMO_MODE
    cc_app.DEMO_MODE = False
    cc_proto.set_channel_key(None)

    alpha = cc_app.Station(
        "ALPHA",
        ("127.0.0.1", hub_port),
        pacing=False,
        save=False,
        config_path=str(tmp_path / "alpha.json"),
        rec_root=str(tmp_path / "rec_alpha"),
    )
    bravo = cc_station.Station(
        "BRAVO",
        ("127.0.0.1", hub_port),
        pacing=False,
        save=False,
        config_path=str(tmp_path / "bravo.json"),
        rec_root=str(tmp_path / "rec_bravo"),
        emit=_bravo_emit,
    )
    cc_app.ST = alpha

    server = make_server("127.0.0.1", 0, cc_app.app, threaded=True)
    http_port = int(server.server_port)
    srv_thread = threading.Thread(
        target=server.serve_forever, name="crowcall-wsgi-test", daemon=True
    )
    srv_thread.start()

    # Let both HubTransport RX loops register their UDP endpoints with the hub.
    time.sleep(0.1)

    base_url = f"http://127.0.0.1:{http_port}"
    h = make_harness("cc-live-alpha")
    adapter = CrowCallAdapter(
        "cc-live-alpha",
        {
            "mode": "http",
            "base_url": base_url,
            "callsign": "HOWL",
            "timeout_s": 5.0,
        },
        h.ctx,
    )

    try:
        # 1. GET /api/state discovers ALPHA
        with urllib.request.urlopen(f"{base_url}/api/state", timeout=3.0) as resp:
            state_json = json.loads(resp.read().decode("utf-8"))
        assert state_json["call"] == "ALPHA"

        adapter.start()
        assert h.wait_until(lambda: adapter.health()["connected"] is True, timeout=5.0)
        assert adapter.callsign == "ALPHA"
        assert adapter.health()["callsign"] == "ALPHA"

        # 2. HOWLINK CrowCallAdapter -> ALPHA -> BRAVO receives -> BRAVO sends T_DONE -> ALPHA tx_confirmed -> ACKED
        env_tx_id = new_id()
        tx_text = "Live bridge CQ from HOWLINK via ALPHA"
        res = adapter.send(
            SendRequest(
                envelope_id=env_tx_id,
                recipient="BRAVO",
                kind=EnvelopeKind.TEXT,
                text=tx_text,
            )
        )
        assert res.ok is True
        assert res.transport_id

        def _bravo_got_text() -> bool:
            with bravo_lock:
                return any(
                    ev == "rx_done" and data.get("text") == tx_text
                    for ev, data in bravo_events
                )

        assert h.wait_until(_bravo_got_text, timeout=5.0)
        assert h.wait_until(
            lambda: any(
                s["envelope_id"] == env_tx_id and s["status"] == EnvelopeStatus.ACKED
                for s in h.statuses
            ),
            timeout=5.0,
        )

        # 3. BRAVO sends text & file -> ALPHA receives -> CrowCallAdapter emits inbound Envelopes
        inbound_text = "Bravo copy solid 599"
        bravo.send_data(inbound_text.encode("utf-8"), cc_proto.KIND_TEXT)
        assert h.wait_until(
            lambda: any(
                e.kind == EnvelopeKind.TEXT and e.text == inbound_text for e in h.rx
            ),
            timeout=5.0,
        )
        rx_text_env = next(
            e for e in h.rx if e.kind == EnvelopeKind.TEXT and e.text == inbound_text
        )
        assert rx_text_env.direction == Direction.RX
        assert rx_text_env.sender == "BRAVO"
        assert rx_text_env.recipient == "ALPHA"

        inbound_file_bytes = b"HOWLINK-CROWCALL-LIVE-PAYLOAD\n0123456789\n"
        bravo.send_data(inbound_file_bytes, cc_proto.KIND_FILE, "telemetry.bin")
        assert h.wait_until(
            lambda: any(
                e.kind == EnvelopeKind.FILE and e.text == "telemetry.bin" for e in h.rx
            ),
            timeout=5.0,
        )
        rx_file_env = next(
            e for e in h.rx if e.kind == EnvelopeKind.FILE and e.text == "telemetry.bin"
        )
        assert rx_file_env.sender == "BRAVO"
        assert rx_file_env.artifact_id is not None
        assert h.store.read_artifact_bytes(rx_file_env.artifact_id) == inbound_file_bytes
    finally:
        adapter.stop()
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=3.0)
        alpha.close()
        bravo.close()
        cc_app.ST = prev_st
        cc_app.DEMO_MODE = prev_demo
