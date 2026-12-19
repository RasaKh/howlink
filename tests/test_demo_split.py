"""Tests for the dual-station ALPHA <-> BRAVO split-screen demo and CLI."""

from __future__ import annotations

import base64
import time
from typing import Any

import pytest
from werkzeug.test import Client
from werkzeug.wrappers import Response

from howlink.cli import _build_parser
from howlink.demo import ALPHA_NODE_ID, BRAVO_NODE_ID, create_dual_demo
from howlink.sstv_dsp import encode_png, generate_test_pattern


def _headers(origin: str = "http://localhost") -> dict[str, str]:
    return {
        "X-Howlink-Request": "1",
        "Origin": origin,
    }


def _wait_for_envelope(
    client: Client,
    station_prefix: str,
    *,
    link_id: str,
    predicate: Any,
    timeout_s: float = 8.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last_msgs: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        resp = client.get(f"{station_prefix}/api/messages?link_id={link_id}&limit=50")
        assert resp.status_code == 200
        data = resp.get_json()
        msgs = data.get("messages", []) if isinstance(data, dict) else []
        last_msgs = msgs
        for msg in msgs:
            if predicate(msg):
                return msg
        time.sleep(0.05)
    raise AssertionError(
        f"Timed out waiting for {link_id} envelope on {station_prefix}; saw {last_msgs!r}"
    )


def _wait_for_connected(bundle: Any, timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        ok = True
        for core in (bundle.alpha, bundle.bravo):
            for lid in ("aprs0", "aprs_is0", "js80", "fldigi0"):
                ad = core.get_adapter(lid)
                if ad is None or not ad.health().get("ok"):
                    ok = False
                    break
        if ok:
            return
        time.sleep(0.05)


def test_demo_routes_csp_contacts_and_cross_station_delivery() -> None:
    bundle = create_dual_demo(seed=7, auto_start=True)
    tmp_paths = [t.name for t in bundle._tmpdirs]
    try:
        _wait_for_connected(bundle)
        client = Client(bundle.app, Response)

        # Root shell, CSP, static assets, and health endpoint.
        r_root = client.get("/")
        assert r_root.status_code == 200
        html = r_root.get_data(as_text=True)
        assert "/alpha/?embed=1" in html
        assert "/bravo/?embed=1" in html
        assert "/static/demo.js" in html
        assert "/static/demo.css" in html
        assert "onclick=" not in html.lower()
        assert "innerhtml" not in html.lower()
        assert "https://" not in html.lower()
        csp = r_root.headers.get("Content-Security-Policy", "")
        assert "default-src 'self'" in csp
        assert "script-src 'self'" in csp
        assert "style-src 'self'" in csp
        assert "frame-src 'self'" in csp
        assert "object-src 'none'" in csp

        r_js = client.get("/static/demo.js")
        assert r_js.status_code == 200
        js_src = r_js.get_data(as_text=True)
        assert "addEventListener" in js_src
        assert "innerhtml" not in js_src.lower()

        r_css = client.get("/static/demo.css")
        assert r_css.status_code == 200
        assert "#1f3a5c" in r_css.get_data(as_text=True)

        r_health = client.get("/health")
        assert r_health.status_code == 200
        assert r_health.get_json() == {
            "ok": True,
            "mode": "dual_demo",
            "stations": ["ALPHA", "BRAVO"],
        }

        # Bare mount paths redirect to trailing slash preserving query strings.
        r_redir = client.get("/alpha?embed=1")
        assert r_redir.status_code == 302
        assert r_redir.headers["Location"] == "/alpha/?embed=1"

        r_redir_b = client.get("/bravo")
        assert r_redir_b.status_code == 302
        assert r_redir_b.headers["Location"] == "/bravo/"

        # Mounted station UIs permit same-origin iframe embedding.
        for prefix in ("/alpha/", "/bravo/"):
            r_ui = client.get(prefix)
            assert r_ui.status_code == 200
            ui_csp = r_ui.headers.get("Content-Security-Policy", "")
            assert "frame-ancestors 'self'" in ui_csp
            assert r_ui.headers.get("X-Frame-Options") == "SAMEORIGIN"

        # State and pre-seeded cross-contacts.
        r_alpha_state = client.get("/alpha/api/state")
        r_bravo_state = client.get("/bravo/api/state")
        assert r_alpha_state.status_code == 200
        assert r_bravo_state.status_code == 200
        alpha_state = r_alpha_state.get_json()
        bravo_state = r_bravo_state.get_json()
        assert alpha_state["station"]["callsign"] == "ALPHA"
        assert bravo_state["station"]["callsign"] == "BRAVO"

        alpha_contacts = {c["display_name"]: c for c in alpha_state["contacts"]}
        bravo_contacts = {c["display_name"]: c for c in bravo_state["contacts"]}
        assert "BRAVO" in alpha_contacts
        assert "ALPHA" in bravo_contacts
        expected_schemes = {"crowcall", "lxmf", "meshtastic", "aprs", "aprs_is", "fldigi", "js8call"}
        assert {ep["scheme"] for ep in alpha_contacts["BRAVO"]["endpoints"]} == expected_schemes
        assert {ep["scheme"] for ep in bravo_contacts["ALPHA"]["endpoints"]} == expected_schemes

        # CSRF & same-origin enforcement under subpath.
        r_no_hdr = client.post(
            "/alpha/api/send",
            json={"link_id": "crowcall0", "recipient": "BRAVO", "text": "blocked"},
        )
        assert r_no_hdr.status_code == 403
        r_bad_origin = client.post(
            "/alpha/api/send",
            json={"link_id": "crowcall0", "recipient": "BRAVO", "text": "blocked"},
            headers=_headers("https://evil.example"),
        )
        assert r_bad_origin.status_code == 403

        # Subscribe to BRAVO's event bus to verify audio.spectrum events fire on ALPHA TX.
        bravo_spec_q = bundle.bravo.bus.subscribe_queue(("audio.spectrum",), maxsize=64)
        try:
            # 1. crowcall0: ALPHA -> BRAVO
            r_cc = client.post(
                "/alpha/api/send",
                json={"link_id": "crowcall0", "recipient": "BRAVO", "text": "cc-hello-bravo"},
                headers=_headers(),
            )
            assert r_cc.status_code == 201, r_cc.get_data(as_text=True)
            rx_cc = _wait_for_envelope(
                client,
                "/bravo",
                link_id="crowcall0",
                predicate=lambda m: m.get("direction") == "rx" and m.get("text") == "cc-hello-bravo",
            )
            assert rx_cc["sender"] == "ALPHA"

            # 2. meshtastic0: ALPHA -> BRAVO
            r_mesh = client.post(
                "/alpha/api/send",
                json={
                    "link_id": "meshtastic0",
                    "recipient": BRAVO_NODE_ID,
                    "text": "mesh-hello-bravo",
                },
                headers=_headers(),
            )
            assert r_mesh.status_code == 201, r_mesh.get_data(as_text=True)
            rx_mesh = _wait_for_envelope(
                client,
                "/bravo",
                link_id="meshtastic0",
                predicate=lambda m: m.get("direction") == "rx" and m.get("text") == "mesh-hello-bravo",
            )
            assert rx_mesh["sender"] == ALPHA_NODE_ID

            # 3. lxmf0: ALPHA -> BRAVO
            r_lxmf = client.post(
                "/alpha/api/send",
                json={
                    "link_id": "lxmf0",
                    "recipient": bundle.bravo_lxmf_hash,
                    "text": "lxmf-hello-bravo",
                },
                headers=_headers(),
            )
            assert r_lxmf.status_code == 201, r_lxmf.get_data(as_text=True)
            rx_lxmf = _wait_for_envelope(
                client,
                "/bravo",
                link_id="lxmf0",
                predicate=lambda m: m.get("direction") == "rx" and m.get("text") == "lxmf-hello-bravo",
            )
            assert rx_lxmf["sender"] == bundle.alpha_lxmf_hash

            # 4. aprs0: ALPHA -> BRAVO
            r_aprs = client.post(
                "/alpha/api/send",
                json={"link_id": "aprs0", "recipient": "BRAVO-10", "text": "aprs-hello-bravo"},
                headers=_headers(),
            )
            assert r_aprs.status_code == 201, r_aprs.get_data(as_text=True)
            rx_aprs = _wait_for_envelope(
                client,
                "/bravo",
                link_id="aprs0",
                predicate=lambda m: m.get("direction") == "rx" and m.get("text") == "aprs-hello-bravo",
            )
            assert rx_aprs["sender"] == "ALPHA-10"

            # 5. fldigi0: ALPHA -> BRAVO
            r_fl = client.post(
                "/alpha/api/send",
                json={"link_id": "fldigi0", "recipient": "BRAVO", "text": "fldigi-hello-bravo"},
                headers=_headers(),
            )
            assert r_fl.status_code == 201, r_fl.get_data(as_text=True)
            rx_fl = _wait_for_envelope(
                client,
                "/bravo",
                link_id="fldigi0",
                predicate=lambda m: m.get("direction") == "rx" and "fldigi-hello-bravo" in m.get("text", ""),
            )
            assert "DE ALPHA" in rx_fl["text"]
            assert rx_fl["sender"] in ("ALPHA", "FLDIGI")

            # 6. sstv0 (fastbw): live NumPy modulation ALPHA -> paired SimAudioChannel -> BRAVO decode.
            pattern = generate_test_pattern(64, 48, color=False, label="ALPHA")
            src_png = encode_png(pattern)
            r_sstv = client.post(
                "/alpha/api/send",
                json={
                    "link_id": "sstv0",
                    "kind": "image",
                    "mode": "fastbw",
                    "recipient": "BRAVO",
                    "filename": "alpha_fastbw.png",
                    "mime_type": "image/png",
                    "payload_b64": base64.b64encode(src_png).decode("ascii"),
                },
                headers=_headers(),
            )
            assert r_sstv.status_code == 201, r_sstv.get_data(as_text=True)
            bundle.alpha_channel.flush()
            rx_sstv = _wait_for_envelope(
                client,
                "/bravo",
                link_id="sstv0",
                predicate=lambda m: m.get("direction") == "rx"
                and m.get("kind") == "image"
                and bool(m.get("artifact_id")),
                timeout_s=10.0,
            )
            art_id = rx_sstv["artifact_id"]
            r_art = client.get(f"/bravo/api/artifacts/{art_id}?inline=1")
            assert r_art.status_code == 200
            assert r_art.mimetype == "image/png"
            assert r_art.get_data().startswith(b"\x89PNG\r\n\x1a\n")

            # Confirm audio.spectrum was published on BRAVO's EventBus during ALPHA's SSTV TX.
            assert not bravo_spec_q.empty()
            spec_ev = bravo_spec_q.get_nowait()
            assert spec_ev.topic == "audio.spectrum"
            assert spec_ev.payload.get("bins_b64")
        finally:
            bravo_spec_q.close()

        # SSE stream under subpath returns event-stream header and initial comment.
        r_sse = client.get("/alpha/api/events", buffered=False)
        try:
            assert r_sse.status_code == 200
            assert r_sse.mimetype == "text/event-stream"
            first_chunk = next(r_sse.response)
            assert b"connected" in first_chunk
        finally:
            r_sse.close()
    finally:
        bundle.stop()
        # Idempotent stop.
        bundle.stop()

    import os

    for p in tmp_paths:
        assert not os.path.exists(p)


def test_demo_session_cookie_scoped_to_subpath() -> None:
    bundle = create_dual_demo(seed=11, auto_start=False, auth_token="demo-secret-123")
    try:
        client = Client(bundle.app, Response)
        assert client.get("/alpha/api/state").status_code == 401
        assert client.get("/bravo/api/state").status_code == 401

        r_login = client.post(
            "/alpha/api/auth/login",
            json={"token": "demo-secret-123"},
            headers=_headers(),
        )
        assert r_login.status_code == 200
        set_cookie = r_login.headers.get("Set-Cookie", "")
        assert "howlink_session=" in set_cookie
        assert "Path=/alpha" in set_cookie

        assert client.get("/alpha/api/state").status_code == 200
        assert client.get("/bravo/api/state").status_code == 401
    finally:
        bundle.stop()


def test_cli_demo_flag_parses() -> None:
    parser = _build_parser()
    args = parser.parse_args(["--demo", "--host", "127.0.0.1", "--port", "9090"])
    assert args.demo is True
    assert args.sandbox is False
    assert args.host == "127.0.0.1"
    assert args.port == 9090
    with pytest.raises(SystemExit):
        # Ensure main doesn't allow --demo + --sandbox together.
        from howlink.cli import main

        main(["--demo", "--sandbox"])
