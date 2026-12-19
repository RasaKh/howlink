"""Web security, REST API, SSE streaming, and sandbox E2E tests for HOWLINK."""

from __future__ import annotations

import base64
import http.client
import json
import tempfile
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from werkzeug.serving import make_server

from howlink import sstv_dsp
from howlink.models import EnvelopeKind
from howlink.plugins import LinkAdapter
from howlink.router import HowlinkCore
from howlink.sandbox import create_sandbox
from howlink.web import ARTIFACT_CSP, create_app

_CSRF_HEADERS = {"X-Howlink-Request": "1"}


def _wait_until(predicate: Any, timeout: float = 5.0, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def _make_tiny_png_bytes() -> bytes:
    img = np.zeros((16, 16), dtype=np.uint8)
    img[4:12, 4:12] = 220
    return sstv_dsp.encode_png(img)


class _DummyAdapter(LinkAdapter):
    """Minimal in-memory adapter for unit security tests."""

    kind = "pipe"
    display_name = "Dummy"

    def start(self) -> None:
        return None

    def stop(self) -> None:
        return None

    def capabilities(self):
        from howlink.models import AdapterCapabilities, RegulatoryDomain

        return AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.TEXT}),
            regulatory_domain=RegulatoryDomain.IP_PRIVATE,
            half_duplex_rf=False,
        )

    def send(self, req):
        from howlink.models import EnvelopeStatus, SendResult

        return SendResult(ok=True, transport_id="dummy-1", status=EnvelopeStatus.SENT)


@pytest.fixture
def security_app(tmp_path):
    core = HowlinkCore(data_dir=tmp_path, db_path=tmp_path / "sec.db", station_callsign="W1HOW")
    core.register_adapter("pipe0", _DummyAdapter("pipe0", {}, core.make_adapter_context("pipe0", "pipe")))
    core.start()
    try:
        yield core
    finally:
        core.stop()


@pytest.fixture
def sandbox_env() -> Iterator[tuple[HowlinkCore, Any, Any]]:
    core = create_sandbox(seed=42, auto_start=True)
    # Wait for local TCP-backed mock adapters (aprs0, fldigi0, js80) to connect.
    ready = _wait_until(
        lambda: all(
            (ad := core.get_adapter(lid)) is not None and bool(ad.health().get("ok"))
            for lid in ("aprs0", "fldigi0", "js80")
        ),
        timeout=5.0,
    )
    assert ready, "sandbox TCP adapters did not connect within timeout"
    app = create_app(core, sandbox=True, heartbeat_s=0.5)
    client = app.test_client()
    try:
        yield core, app, client
    finally:
        core.stop()


# ---------------------------------------------------------------------------
# Security Tests (Flask test client)
# ---------------------------------------------------------------------------


def test_security_csrf_origin_and_header_guards(security_app: HowlinkCore) -> None:
    app = create_app(security_app, sandbox=False, auth_token=None)
    client = app.test_client()

    # Missing X-Howlink-Request on mutating methods -> 403
    r1 = client.post("/api/contacts", json={"display_name": "Alice"})
    assert r1.status_code == 403
    assert "X-Howlink-Request" in r1.get_json()["error"]

    r2 = client.delete("/api/contacts/nonexistent")
    assert r2.status_code == 403

    r3 = client.post("/api/auth/login", json={"token": "x"})
    assert r3.status_code == 403

    # Origin mismatch -> 403
    r4 = client.post(
        "/api/contacts",
        json={"display_name": "Evil"},
        headers={"X-Howlink-Request": "1", "Origin": "https://evil.example"},
    )
    assert r4.status_code == 403
    assert "origin" in r4.get_json()["error"].lower()

    # Referer mismatch when Origin absent -> 403
    r5 = client.post(
        "/api/contacts",
        json={"display_name": "EvilRef"},
        headers={"X-Howlink-Request": "1", "Referer": "https://evil.example/form.html"},
    )
    assert r5.status_code == 403
    assert "referer" in r5.get_json()["error"].lower()

    # Sec-Fetch-Site: cross-site -> 403
    r6 = client.post(
        "/api/contacts",
        json={"display_name": "CrossSite"},
        headers={"X-Howlink-Request": "1", "Sec-Fetch-Site": "cross-site"},
    )
    assert r6.status_code == 403

    # Same-origin + X-Howlink-Request -> allowed (201)
    r_ok = client.post(
        "/api/contacts",
        json={"display_name": "Alice"},
        headers={"X-Howlink-Request": "1", "Origin": "http://localhost"},
    )
    assert r_ok.status_code == 201


def test_security_auth_cookie_bearer_logout_and_no_query_token(
    security_app: HowlinkCore,
) -> None:
    token = "super-secret-token-99"
    app = create_app(security_app, sandbox=False, auth_token=token)
    client = app.test_client()

    # Health endpoint remains unauthenticated and reports auth status
    h = client.get("/api/health")
    assert h.status_code == 200
    assert h.get_json()["auth_required"] is True
    assert h.get_json()["authenticated"] is False

    # Protected routes return 401 without auth
    for path in ("/api/state", "/api/messages", "/api/contacts", "/api/events", "/api/relay/rules"):
        res = client.get(path)
        assert res.status_code == 401, f"expected 401 for {path}"

    r_post = client.post("/api/contacts", json={"display_name": "Blocked"}, headers=_CSRF_HEADERS)
    assert r_post.status_code == 401

    # ?token= query parameter must be ignored (still 401)
    r_qs = client.get(f"/api/state?token={token}")
    assert r_qs.status_code == 401
    r_qs_ev = client.get(f"/api/events?token={token}")
    assert r_qs_ev.status_code == 401

    # Invalid login returns 401
    bad_login = client.post("/api/auth/login", json={"token": "wrong"}, headers=_CSRF_HEADERS)
    assert bad_login.status_code == 401

    # Valid login sets HttpOnly; SameSite=Strict cookie and unlocks routes
    login_res = client.post("/api/auth/login", json={"token": token}, headers=_CSRF_HEADERS)
    assert login_res.status_code == 200
    assert login_res.get_json()["authenticated"] is True
    set_cookies = login_res.headers.getlist("Set-Cookie")
    assert any(
        "howlink_session=" in c and "HttpOnly" in c and "SameSite=Strict" in c
        for c in set_cookies
    )

    state_res = client.get("/api/state")
    assert state_res.status_code == 200
    create_res = client.post(
        "/api/contacts",
        json={"display_name": "CookieUser"},
        headers=_CSRF_HEADERS,
    )
    assert create_res.status_code == 201

    # Logout clears session and re-locks routes
    logout_res = client.post("/api/auth/logout", headers=_CSRF_HEADERS)
    assert logout_res.status_code == 200
    assert logout_res.get_json()["authenticated"] is False
    assert client.get("/api/state").status_code == 401

    # Authorization: Bearer <token> works on a fresh client without cookie
    bearer_client = app.test_client()
    b_headers = {"Authorization": f"Bearer {token}"}
    assert bearer_client.get("/api/state", headers=b_headers).status_code == 200
    assert (
        bearer_client.post(
            "/api/contacts",
            json={"display_name": "BearerUser"},
            headers={**_CSRF_HEADERS, **b_headers},
        ).status_code
        == 201
    )


def test_security_csp_headers_on_html(security_app: HowlinkCore) -> None:
    app = create_app(security_app, sandbox=False, auth_token=None)
    client = app.test_client()

    res = client.get("/")
    assert res.status_code == 200
    assert "text/html" in res.content_type
    csp = res.headers.get("Content-Security-Policy", "")
    assert "default-src 'self'" in csp
    assert "object-src 'none'" in csp
    assert "base-uri 'none'" in csp
    assert "frame-ancestors 'none'" in csp
    assert res.headers.get("X-Content-Type-Options") == "nosniff"
    assert res.headers.get("X-Frame-Options") == "DENY"
    assert res.headers.get("Referrer-Policy") == "no-referrer"


def test_security_artifact_inline_magic_bytes_and_traversal(security_app: HowlinkCore) -> None:
    app = create_app(security_app, sandbox=False, auth_token=None)
    client = app.test_client()

    html_art = security_app.store.save_artifact(
        b"<html><body><script>alert(1)</script></body></html>",
        orig_filename="payload.html",
        mime_type="text/html",
        kind=EnvelopeKind.FILE,
    )
    png_bytes = _make_tiny_png_bytes()
    png_art = security_app.store.save_artifact(
        png_bytes,
        orig_filename="image.png",
        mime_type="image/png",
        kind=EnvelopeKind.IMAGE,
    )
    wav_bytes = b"RIFF\x24\x00\x00\x00WAVEfmt \x10\x00\x00\x00"
    wav_art = security_app.store.save_artifact(
        wav_bytes,
        orig_filename="clip.wav",
        mime_type="audio/wav",
        kind=EnvelopeKind.VOICE,
    )

    # Default download without ?inline=1 -> attachment + nosniff + sandbox CSP
    r_dl = client.get(f"/api/artifacts/{png_art.id}")
    assert r_dl.status_code == 200
    assert r_dl.headers.get("X-Content-Type-Options") == "nosniff"
    assert r_dl.headers.get("Content-Security-Policy") == ARTIFACT_CSP
    assert r_dl.headers.get("Content-Disposition", "").startswith("attachment;")
    assert r_dl.mimetype == "application/octet-stream"

    # HTML / arbitrary payload with ?inline=1 must STILL force attachment + sandbox CSP
    r_html = client.get(f"/api/artifacts/{html_art.id}?inline=1")
    assert r_html.status_code == 200
    assert r_html.headers.get("X-Content-Type-Options") == "nosniff"
    assert r_html.headers.get("Content-Security-Policy") == ARTIFACT_CSP
    assert r_html.headers.get("Content-Disposition", "").startswith("attachment;")
    assert r_html.mimetype == "application/octet-stream"

    # Magic-byte verified PNG with ?inline=1 serves image/png inline
    r_png = client.get(f"/api/artifacts/{png_art.id}?inline=1")
    assert r_png.status_code == 200
    assert r_png.mimetype == "image/png"
    assert r_png.headers.get("Content-Disposition", "").startswith("inline;")
    assert r_png.headers.get("X-Content-Type-Options") == "nosniff"
    assert r_png.headers.get("Content-Security-Policy") == ARTIFACT_CSP
    assert r_png.data == png_bytes

    # Magic-byte verified WAV with ?inline=1 serves audio/wav inline
    r_wav = client.get(f"/api/artifacts/{wav_art.id}?inline=1")
    assert r_wav.status_code == 200
    assert r_wav.mimetype == "audio/wav"
    assert r_wav.headers.get("Content-Disposition", "").startswith("inline;")

    # Unknown and traversal artifact IDs return 404
    assert client.get("/api/artifacts/does-not-exist").status_code == 404
    assert client.get("/api/artifacts/..%2F..%2Fetc%2Fpasswd").status_code == 404
    assert client.get("/api/artifacts/../../etc/passwd").status_code == 404


def test_security_sandbox_endpoints_forbidden_when_disabled(security_app: HowlinkCore) -> None:
    app = create_app(security_app, sandbox=False, auth_token=None)
    client = app.test_client()

    r_sim = client.post(
        "/api/sandbox/simulate",
        json={"action": "aprs_beacon"},
        headers=_CSRF_HEADERS,
    )
    assert r_sim.status_code == 403

    r_imp = client.post(
        "/api/sandbox/impair",
        json={"snr_db": 10.0},
        headers=_CSRF_HEADERS,
    )
    assert r_imp.status_code == 403


def test_security_ssrf_and_runtime_daemon_override_guards(security_app: HowlinkCore) -> None:
    app = create_app(security_app, sandbox=False, auth_token=None)
    client = app.test_client()

    # Relay rules must reject allow_encrypted_to_amateur=True
    r_enc = client.post(
        "/api/relay/rules",
        json={
            "name": "bad_rule",
            "src_link_id": "pipe0",
            "dst_link_id": "pipe0",
            "allow_encrypted_to_amateur": True,
        },
        headers=_CSRF_HEADERS,
    )
    assert r_enc.status_code == 400
    assert "allow_encrypted_to_amateur" in r_enc.get_json()["error"]

    # Mutating routes must reject runtime daemon / rigctl / serial override keys
    override_cases = [
        ("/api/send", {"link_id": "pipe0", "text": "hi", "daemon_url": "http://169.254.169.254/"}),
        ("/api/send", {"link_id": "pipe0", "text": "hi", "meta": {"daemon_host": "10.0.0.1"}}),
        ("/api/forward/some-id", {"dst_link_id": "pipe0", "daemon_port": 9999}),
        ("/api/rig/profile", {"profile_id": "2m_crowcall", "rigctld_host": "127.0.0.2"}),
        ("/api/rig/freq", {"freq_hz": 145050000, "rigctld_port": 4533}),
        ("/api/links/pipe0/mode", {"mode": "ECHO", "serial_port": "/dev/ttyUSB9"}),
        (
            "/api/relay/rules",
            {"name": "r1", "dst_link_id": "pipe0", "daemon_command": ["/bin/sh"]},
        ),
    ]
    for path, body in override_cases:
        res = client.post(path, json=body, headers=_CSRF_HEADERS)
        assert res.status_code == 400, f"expected 400 for {path} with {body}"
        assert "config/CLI-only" in res.get_json()["error"]


# ---------------------------------------------------------------------------
# Sandbox E2E Tests
# ---------------------------------------------------------------------------


def test_sandbox_state_hydration(sandbox_env) -> None:
    _core, _app, client = sandbox_env
    res = client.get("/api/state")
    assert res.status_code == 200
    data = res.get_json()

    assert data["sandbox"] is True
    assert data["auth_required"] is False
    assert isinstance(data["impairments"], dict)

    link_ids = {l["link_id"] for l in data["links"]}
    assert link_ids == {
        "crowcall0",
        "lxmf0",
        "meshtastic0",
        "fldigi0",
        "js80",
        "aprs0",
        "aprs_is0",
        "sstv0",
        "pipe0",
    }
    assert len(data["links"]) >= 9

    profile_ids = {p["id"] for p in data["profiles"]}
    assert profile_ids == {"2m_crowcall", "2m_aprs", "40m_psk31", "40m_js8", "20m_sstv"}
    assert len(data["profiles"]) == 5

    contact_names = {c["display_name"] for c in data["contacts"]}
    assert {"Alice", "Bob"}.issubset(contact_names)


def test_sandbox_contacts_crud_and_endpoints(sandbox_env) -> None:
    _core, _app, client = sandbox_env

    # Create
    c_res = client.post(
        "/api/contacts",
        json={
            "display_name": "Carol",
            "callsign": "N1CAR",
            "preferred_link_id": "aprs0",
            "notes": "Portable VHF",
            "endpoints": [
                {"scheme": "crowcall", "address": "CAROL", "link_id": "crowcall0", "priority": 10}
            ],
        },
        headers=_CSRF_HEADERS,
    )
    assert c_res.status_code == 201
    carol = c_res.get_json()["contact"]
    carol_id = carol["id"]
    assert carol["display_name"] == "Carol"
    assert carol["callsign"] == "N1CAR"
    assert len(carol["endpoints"]) == 1

    # Add endpoint
    ep_res = client.post(
        f"/api/contacts/{carol_id}/endpoints",
        json={
            "scheme": "aprs",
            "address": "N1CAR-7",
            "link_id": "aprs0",
            "label": "HT",
            "verified": True,
        },
        headers=_CSRF_HEADERS,
    )
    assert ep_res.status_code == 201
    assert ep_res.get_json()["endpoint"]["uri"] == "aprs:N1CAR-7"

    # Verify via GET /api/contacts
    list_res = client.get("/api/contacts?search=Carol")
    assert list_res.status_code == 200
    found = [c for c in list_res.get_json()["contacts"] if c["id"] == carol_id]
    assert len(found) == 1
    assert len(found[0]["endpoints"]) == 2

    # Delete
    del_res = client.delete(f"/api/contacts/{carol_id}", headers=_CSRF_HEADERS)
    assert del_res.status_code == 200
    assert del_res.get_json()["deleted"] == carol_id

    after_res = client.get("/api/contacts")
    assert all(c["id"] != carol_id for c in after_res.get_json()["contacts"])


def test_sandbox_send_across_links(sandbox_env) -> None:
    _core, _app, client = sandbox_env
    contacts = client.get("/api/contacts").get_json()["contacts"]
    bob = next(c for c in contacts if c["display_name"] == "Bob")
    png_b64 = base64.b64encode(_make_tiny_png_bytes()).decode("ascii")

    cases = [
        {"link_id": "crowcall0", "recipient": "ALICE", "kind": "text", "text": "CrowCall E2E"},
        {"link_id": "aprs0", "recipient": "W1AW-7", "kind": "text", "text": "APRS E2E"},
        {"link_id": "meshtastic0", "recipient": "!a1b2c3d4", "kind": "text", "text": "Mesh E2E"},
        {"link_id": "fldigi0", "recipient": "W1AW", "kind": "text", "text": "Fldigi E2E"},
        {"link_id": "js80", "recipient": "K1ABC", "kind": "text", "text": "JS8 E2E"},
        {"link_id": "lxmf0", "contact_id": bob["id"], "kind": "text", "text": "LXMF E2E"},
        {
            "link_id": "sstv0",
            "kind": "image",
            "mode": "fastbw",
            "text": "SSTV E2E",
            "payload_b64": png_b64,
            "filename": "e2e.png",
            "mime_type": "image/png",
        },
    ]

    sent_ids: list[str] = []
    for body in cases:
        res = client.post("/api/send", json=body, headers=_CSRF_HEADERS)
        assert res.status_code == 201, f"send failed for {body['link_id']}: {res.get_json()}"
        payload = res.get_json()
        assert payload["ok"] is True
        env = payload["envelope"]
        assert env["link_id"] == body["link_id"]
        sent_ids.append(env["id"])

    msgs_res = client.get("/api/messages?limit=100")
    assert msgs_res.status_code == 200
    msg_ids = {m["id"] for m in msgs_res.get_json()["messages"]}
    assert set(sent_ids).issubset(msg_ids)


def test_sandbox_forward_part97_and_oversize_guards(sandbox_env) -> None:
    _core, _app, client = sandbox_env

    # Send a 120-byte text on meshtastic0 (encryption_active=True, max_text_bytes=200)
    long_text = "MESH-SITREP-" + ("X" * 108)
    tx_res = client.post(
        "/api/send",
        json={"link_id": "meshtastic0", "recipient": "!a1b2c3d4", "kind": "text", "text": long_text},
        headers=_CSRF_HEADERS,
    )
    assert tx_res.status_code == 201
    src_id = tx_res.get_json()["envelope"]["id"]

    # Forwarding to APRS (Part-97 + 67-byte max) without overrides -> 409 with plan/errors
    blk_res = client.post(
        f"/api/forward/{src_id}",
        json={"dst_link_id": "aprs0", "recipient": "W1AW-7"},
        headers=_CSRF_HEADERS,
    )
    assert blk_res.status_code == 409
    blk_data = blk_res.get_json()
    assert blk_data["ok"] is False
    plan = blk_data["plan"]
    assert plan["requires_declassify_confirm"] is True
    assert len(plan["errors"]) >= 2
    assert blk_data["error"] == "; ".join(plan["errors"])

    # Declassify alone still fails oversize check (409)
    blk2 = client.post(
        f"/api/forward/{src_id}",
        json={
            "dst_link_id": "aprs0",
            "recipient": "W1AW-7",
            "confirm_declassify_to_amateur": True,
        },
        headers=_CSRF_HEADERS,
    )
    assert blk2.status_code == 409
    blk2_data = blk2.get_json()
    assert blk2_data["plan"]["blocked_reason"] == "text_too_large"
    assert blk2_data["error"] == "; ".join(blk2_data["plan"]["errors"])

    # Explicit truncate_text=True + confirm_declassify_to_amateur=True succeeds (201)
    ok_res = client.post(
        f"/api/forward/{src_id}",
        json={
            "dst_link_id": "aprs0",
            "recipient": "W1AW-7",
            "truncate_text": True,
            "confirm_declassify_to_amateur": True,
        },
        headers=_CSRF_HEADERS,
    )
    assert ok_res.status_code == 201
    ok_data = ok_res.get_json()
    assert ok_data["ok"] is True
    assert ok_data["plan"]["truncated"] is True
    fwd_env = ok_data["envelope"]
    assert fwd_env["link_id"] == "aprs0"
    assert len(fwd_env["text"].encode("utf-8")) <= 67


def test_sandbox_rig_profiles_and_fldigi_mode_switching(sandbox_env) -> None:
    _core, _app, client = sandbox_env

    r1 = client.post(
        "/api/rig/profile",
        json={"profile_id": "20m_sstv"},
        headers=_CSRF_HEADERS,
    )
    assert r1.status_code == 200
    assert r1.get_json()["rig"]["rig_state"]["freq_hz"] == 14_230_000
    assert r1.get_json()["rig"]["rig_state"]["mode"] == "USB"

    r2 = client.post(
        "/api/rig/profile",
        json={"profile_id": "40m_psk31"},
        headers=_CSRF_HEADERS,
    )
    assert r2.status_code == 200
    assert r2.get_json()["rig"]["rig_state"]["freq_hz"] == 7_070_000
    assert r2.get_json()["rig"]["rig_state"]["mode"] == "USB"

    m_res = client.post(
        "/api/links/fldigi0/mode",
        json={"mode": "MFSK32"},
        headers=_CSRF_HEADERS,
    )
    assert m_res.status_code == 200
    m_data = m_res.get_json()
    assert m_data["result"]["mode"] == "MFSK32"
    assert isinstance(m_data["capabilities"], dict)
    assert "modes" in m_data["capabilities"]


def test_sandbox_simulate_and_impair(sandbox_env) -> None:
    _core, _app, client = sandbox_env

    imp = client.post(
        "/api/sandbox/impair",
        json={
            "snr_db": 22.0,
            "fade_depth_db": 2.0,
            "fade_hz": 0.5,
            "drop_pct": 0.0,
            "delay_ms": 0.0,
        },
        headers=_CSRF_HEADERS,
    )
    assert imp.status_code == 200
    assert imp.get_json()["impairments"]["snr_db"] == pytest.approx(22.0)

    imp_alias = client.post(
        "/api/sandbox/impair",
        json={"fade_rate_hz": 1.25},
        headers=_CSRF_HEADERS,
    )
    assert imp_alias.status_code == 200
    assert imp_alias.get_json()["impairments"]["fade_hz"] == pytest.approx(1.25)

    for action in ("aprs_beacon", "crowcall_rx", "mesh_rx", "js8_rx", "fldigi_rx"):
        res = client.post(
            "/api/sandbox/simulate",
            json={"action": action},
            headers=_CSRF_HEADERS,
        )
        assert res.status_code == 200, f"simulate {action} failed: {res.get_json()}"
        assert res.get_json()["ok"] is True

    sstv_res = client.post(
        "/api/sandbox/simulate",
        json={"action": "sstv_rx", "mode": "fastbw", "blocking": True, "label": "E2ESIM"},
        headers=_CSRF_HEADERS,
    )
    assert sstv_res.status_code == 200
    assert sstv_res.get_json()["mode"] == "fastbw"

    # Wait briefly for async protocol listeners (fldigi poll / aprs / js8) to emit RX envelopes.
    received_links: set[str] = set()

    def _all_rx_present() -> bool:
        msgs = client.get("/api/messages?limit=100").get_json()["messages"]
        received_links.clear()
        for m in msgs:
            if m["direction"] == "rx":
                received_links.add(m["link_id"])
        return {"aprs0", "crowcall0", "meshtastic0", "js80", "fldigi0", "sstv0"}.issubset(
            received_links
        )

    assert _wait_until(_all_rx_present, timeout=5.0), f"missing RX links: {received_links}"


def _read_sse_until(
    resp: http.client.HTTPResponse,
    predicate: Any,
    timeout: float = 8.0,
) -> list[dict[str, Any]]:
    """Read SSE frames from a streaming HTTPResponse until predicate(events) is True."""
    events: list[dict[str, Any]] = []
    cur: dict[str, Any] = {}
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        raw_line = resp.fp.readline()
        if not raw_line:
            break
        line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
        if line == "":
            if cur:
                events.append(cur)
                cur = {}
                if predicate(events):
                    return events
            continue
        if line.startswith(":"):
            continue
        if ":" in line:
            field, val = line.split(":", 1)
            val = val.lstrip(" ")
            if field == "id":
                cur["id"] = int(val)
            elif field == "event":
                cur["event"] = val
            elif field == "data":
                prev = cur.get("data_raw", "")
                cur["data_raw"] = f"{prev}\n{val}" if prev else val
                try:
                    cur["data"] = json.loads(cur["data_raw"])
                except json.JSONDecodeError:
                    pass
    return events


def test_sandbox_live_sse_stream_and_last_event_id_replay(sandbox_env) -> None:
    _core, app, client = sandbox_env

    server = make_server("127.0.0.1", 0, app, threaded=True)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()

    try:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10.0)
        conn.request("GET", "/api/events")
        resp = conn.getresponse()
        assert resp.status == 200
        assert resp.getheader("Content-Type", "").startswith("text/event-stream")
        assert resp.getheader("X-Accel-Buffering") == "no"
        assert "no-cache" in resp.getheader("Cache-Control", "")

        # Trigger live CrowCall RX and SSTV RX (fastbw) while SSE stream is open.
        def _trigger_events() -> None:
            time.sleep(0.05)
            client.post(
                "/api/sandbox/simulate",
                json={"action": "crowcall_rx", "text": "SSE live envelope"},
                headers=_CSRF_HEADERS,
            )
            client.post(
                "/api/sandbox/simulate",
                json={"action": "sstv_rx", "mode": "fastbw", "blocking": True, "label": "SSE"},
                headers=_CSRF_HEADERS,
            )

        trig = threading.Thread(target=_trigger_events, daemon=True)
        trig.start()

        events = _read_sse_until(
            resp,
            lambda evs: any(e.get("event") == "envelope" for e in evs)
            and any(e.get("event") == "sstv_scanline" for e in evs),
            timeout=10.0,
        )
        trig.join(timeout=5.0)
        conn.close()

        ev_names = {e.get("event") for e in events}
        assert "envelope" in ev_names
        assert "sstv_scanline" in ev_names
        first_env = next(e for e in events if e.get("event") == "envelope")
        replay_from_id = int(first_env["id"])

        # Emit one more envelope after closing SSE, then reconnect with Last-Event-ID.
        marker_text = "SSE replay marker message"
        sim_after = client.post(
            "/api/sandbox/simulate",
            json={"action": "crowcall_rx", "text": marker_text},
            headers=_CSRF_HEADERS,
        )
        assert sim_after.status_code == 200

        conn2 = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
        conn2.request("GET", "/api/events", headers={"Last-Event-ID": str(replay_from_id)})
        resp2 = conn2.getresponse()
        assert resp2.status == 200

        replayed = _read_sse_until(
            resp2,
            lambda evs: any(
                e.get("event") == "envelope"
                and isinstance(e.get("data"), dict)
                and marker_text in str(e["data"].get("text", ""))
                for e in evs
            ),
            timeout=5.0,
        )
        conn2.close()

        assert any(
            e.get("event") == "envelope"
            and marker_text in str((e.get("data") or {}).get("text", ""))
            and int(e["id"]) > replay_from_id
            for e in replayed
        )
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=3.0)


def test_malformed_numeric_fields_return_400(security_app: HowlinkCore) -> None:
    app = create_app(security_app, sandbox=False, auth_token=None)
    client = app.test_client()

    # JSON /api/send with invalid lat/lon/alt_m -> 400
    for bad_body in (
        {"link_id": "pipe0", "kind": "position", "lat": "not-a-float", "lon": -71.0},
        {"link_id": "pipe0", "kind": "position", "lat": 42.0, "lon": "bad"},
        {"link_id": "pipe0", "kind": "position", "lat": 42.0, "lon": -71.0, "alt_m": []},
    ):
        res = client.post("/api/send", json=bad_body, headers=_CSRF_HEADERS)
        assert res.status_code == 400, f"expected 400 for {bad_body}, got {res.status_code}"

    # Multipart /api/send with invalid lat -> 400
    mp_res = client.post(
        "/api/send",
        data={"link_id": "pipe0", "kind": "position", "lat": "bad", "lon": "-71.0"},
        content_type="multipart/form-data",
        headers=_CSRF_HEADERS,
    )
    assert mp_res.status_code == 400

    # /api/contacts with invalid endpoint priority -> 400
    c_bad = client.post(
        "/api/contacts",
        json={
            "display_name": "BadPrio",
            "endpoints": [{"scheme": "aprs", "address": "K1ABC", "priority": "high"}],
        },
        headers=_CSRF_HEADERS,
    )
    assert c_bad.status_code == 400

    # /api/contacts/<id>/endpoints with invalid priority -> 400
    c_ok = client.post(
        "/api/contacts",
        json={"display_name": "GoodContact"},
        headers=_CSRF_HEADERS,
    )
    assert c_ok.status_code == 201
    cid = c_ok.get_json()["contact"]["id"]
    ep_bad = client.post(
        f"/api/contacts/{cid}/endpoints",
        json={"scheme": "aprs", "address": "K1ABC", "priority": "urgent"},
        headers=_CSRF_HEADERS,
    )
    assert ep_bad.status_code == 400


def test_core_stop_closes_bus_and_store_before_cleanup_hooks() -> None:
    tmpdir = tempfile.TemporaryDirectory(prefix="howlink-stop-test-")
    tmp_path = Path(tmpdir.name)
    core = HowlinkCore(data_dir=tmp_path, db_path=tmp_path / "wal.db", station_callsign="W1HOW")
    core.register_adapter("pipe0", _DummyAdapter("pipe0", {}, core.make_adapter_context("pipe0", "pipe")))
    core.start()
    core.send_message(link_id="pipe0", recipient="echo", text="ensure WAL exists")

    order: list[str] = []
    orig_bus_close = core.bus.close
    orig_store_close = core.store.close

    def _spy_bus_close() -> None:
        order.append("bus.close")
        orig_bus_close()

    def _spy_store_close() -> None:
        order.append("store.close")
        orig_store_close()

    def _cleanup_hook() -> None:
        order.append("tmpdir.cleanup")
        tmpdir.cleanup()

    core.bus.close = _spy_bus_close  # type: ignore[method-assign]
    core.store.close = _spy_store_close  # type: ignore[method-assign]
    core.add_cleanup_hook(_cleanup_hook)

    core.stop()

    assert order == ["bus.close", "store.close", "tmpdir.cleanup"]
    assert not tmp_path.exists()
