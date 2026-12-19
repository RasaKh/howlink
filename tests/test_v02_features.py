"""Verification tests for HOWLINK v0.2 features."""

from __future__ import annotations

import json
from pathlib import Path
import re
import sys
import time
from typing import Any

import pytest

from howlink.adapters.aprs_is import (
    AprsIsAdapter,
    MockAprsIsServer,
    aprs_passcode,
    parse_aprs_wx,
)
from howlink.adapters.fldigi import WrapStreamScanner
from howlink.adapters.pipe import PipeAdapter
from howlink.config import HowlinkConfig, StationConfig
from howlink.emcomm import (
    TACTICAL_MACROS,
    Ics213Message,
    encode_ics213_compact,
    encode_ics213_flmsg,
    format_macro,
)
from howlink.export import export_adif
from howlink.models import (
    AdapterCapabilities,
    Direction,
    Envelope,
    EnvelopeKind,
    EnvelopeStatus,
    RegulatoryDomain,
    SendRequest,
    SendResult,
)
from howlink.plugins import LinkAdapter
from howlink.router import HowlinkCore
from howlink.sandbox import create_sandbox
from howlink.web import ARTIFACT_CSP, create_app

_CSRF_HEADERS = {"X-Howlink-Request": "1"}
_ADIF_FIELD_RE = re.compile(r"<([A-Z0-9_]+):(\d+)(?::[A-Z])?>", re.IGNORECASE)


def _wait_until(predicate: Any, timeout: float = 8.0, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def _parse_adif_tags(adif_text: str) -> list[tuple[str, int, str]]:
    """Parse all ``<TAG:LEN>VAL`` fields and verify exact character lengths."""
    tags: list[tuple[str, int, str]] = []
    pos = 0
    while pos < len(adif_text):
        m = _ADIF_FIELD_RE.search(adif_text, pos)
        if m is None:
            break
        tag = m.group(1).upper()
        length = int(m.group(2))
        val_start = m.end()
        val_end = val_start + length
        assert val_end <= len(adif_text), f"ADIF tag {tag}:{length} truncated at {val_start}"
        val = adif_text[val_start:val_end]
        tags.append((tag, length, val))
        pos = val_end
    return tags


class _StubOkAdapter(LinkAdapter):
    kind = "pipe"
    display_name = "Stub"

    def start(self) -> None:
        return None

    def stop(self) -> None:
        return None

    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.TEXT}),
            regulatory_domain=RegulatoryDomain.IP_PRIVATE,
            half_duplex_rf=False,
        )

    def send(self, req: SendRequest) -> SendResult:
        return SendResult(ok=True, transport_id="stub-1", status=EnvelopeStatus.SENT)


# ---------------------------------------------------------------------------
# 1. APRS-IS passcode, handshake, TNC2 messaging + auto-ACK, position, WX
# ---------------------------------------------------------------------------


def test_aprs_passcode_known_vectors() -> None:
    assert aprs_passcode("N0CALL") == 13023
    assert aprs_passcode("n0call-9") == 13023
    w1aw = aprs_passcode("W1AW")
    assert isinstance(w1aw, int)
    assert 0 <= w1aw <= 32767
    assert aprs_passcode("w1aw-7") == w1aw


def test_aprs_is_adapter_handshake_message_position_and_wx(make_harness) -> None:
    h = make_harness("aprs_is0")
    with MockAprsIsServer(host="127.0.0.1", port=0) as srv:
        adapter = AprsIsAdapter(
            "aprs_is0",
            {
                "callsign": "W1HOW-10",
                "host": "127.0.0.1",
                "port": srv.port,
                "reconnect_backoff_s": 0.1,
                "ack_retry_delays_s": (0.4, 0.8),
            },
            h.ctx,
        )
        adapter.start()
        try:
            assert _wait_until(
                lambda: adapter.health()["ok"] and adapter.health()["verified"] is True,
                timeout=4.0,
            )
            assert len(srv.logins) == 1
            expected_pass = aprs_passcode("W1HOW-10")
            assert f"user W1HOW-10 pass {expected_pass} vers HOWLINK 0.2" in srv.logins[0]

            # Outbound TNC2 message + remote ACK
            tx_res = adapter.send(
                SendRequest(
                    envelope_id="env-aprs-is-tx-1",
                    recipient="K1ABC-7",
                    kind=EnvelopeKind.TEXT,
                    text="Test APRS-IS msg",
                )
            )
            assert tx_res.ok
            assert tx_res.transport_id
            assert _wait_until(
                lambda: any(
                    f"W1HOW-10>APHOWL,TCPIP*::K1ABC-7  :Test APRS-IS msg{{{tx_res.transport_id}"
                    in line
                    for line in srv.lines
                )
            )

            srv.inject_line(f"K1ABC-7>APRS,TCPIP*::W1HOW-10 :ack{tx_res.transport_id}")
            assert h.wait_until(
                lambda: any(
                    s["envelope_id"] == "env-aprs-is-tx-1"
                    and s["status"] == EnvelopeStatus.ACKED
                    for s in h.statuses
                )
            )

            # Inbound TNC2 message + auto-ACK
            srv.inject_line("K1ABC-7>APRS,TCPIP*::W1HOW-10 :Need status report{42")
            assert h.wait_until(
                lambda: any(
                    e.kind == EnvelopeKind.TEXT
                    and e.sender == "K1ABC-7"
                    and e.text == "Need status report"
                    for e in h.rx
                )
            )
            assert _wait_until(
                lambda: any(
                    "W1HOW-10>APHOWL,TCPIP*::K1ABC-7  :ack42" in line for line in srv.lines
                )
            )

            # Inbound position frame
            srv.inject_line("N1XYZ-9>APRS,WIDE1-1,qAR,W1HOW:!4221.61N/07103.53W>Mobile rig")
            assert h.wait_until(
                lambda: any(
                    e.kind == EnvelopeKind.POSITION and e.sender == "N1XYZ-9" for e in h.rx
                )
            )
            pos_env = next(
                e for e in h.rx if e.kind == EnvelopeKind.POSITION and e.sender == "N1XYZ-9"
            )
            assert pos_env.rf_meta["lat"] == pytest.approx(42.360167, abs=1e-3)
            assert pos_env.rf_meta["lon"] == pytest.approx(-71.058833, abs=1e-3)

            # Inbound WX telemetry frame
            srv.inject_line(
                "EW1234>APRS,TCPIP*:!4221.94N/07103.70W_090/012g020t072r000p000h58b10162"
            )
            assert h.wait_until(
                lambda: any(
                    e.kind == EnvelopeKind.TELEMETRY and e.sender == "EW1234" for e in h.rx
                )
            )
            wx_env = next(
                e for e in h.rx if e.kind == EnvelopeKind.TELEMETRY and e.sender == "EW1234"
            )
            wx = wx_env.rf_meta["wx"]
            assert wx["temp_c"] == 22.2
            assert wx["wind_dir_deg"] == 90
            assert wx["wind_speed_mph"] == 12
            assert wx["humidity_pct"] == 58
            assert wx["pressure_hpa"] == 1016.2
        finally:
            adapter.stop()


def test_parse_aprs_wx_formats() -> None:
    posless = parse_aprs_wx("_04151230c220s004g005t077h00b10132")
    assert posless is not None
    assert posless["wind_dir_deg"] == 220
    assert posless["wind_speed_mph"] == 4
    assert posless["temp_c"] == 25.0
    assert posless["humidity_pct"] == 100
    assert posless["pressure_hpa"] == 1013.2


# ---------------------------------------------------------------------------
# 2. EmComm ICS-213 & tactical macros
# ---------------------------------------------------------------------------


def test_emcomm_ics213_flmsg_wrap_scanner_roundtrip() -> None:
    msg = Ics213Message(
        incident_name="WINTER STORM",
        to_name="Bob",
        to_position="IC",
        from_name="Alice",
        from_position="Ops Chief",
        subject="Generator Fuel",
        date_str="2026-12-19",
        time_str="1030",
        message="Need 50 gal diesel at EOC.",
        approved_by="W1AW",
        reply="Dispatched unit 3.",
    )
    encoded = encode_ics213_flmsg(msg)
    assert "[WRAP:beg][WRAP:fn ics213.k2s]" in encoded
    assert "[WRAP:end]" in encoded

    scanner = WrapStreamScanner()
    mid = len(encoded) // 2
    assert scanner.feed(encoded[:mid]) == []
    events = scanner.feed(encoded[mid:])
    assert len(events) == 1
    ev = events[0]
    assert ev["type"] == "flmsg"
    assert ev["filename"] == "ics213.k2s"
    assert len(ev["checksum"]) == 4

    fields = ev["fields"]
    assert fields["hdr_fm"] == "Alice"
    assert fields["inc"] == "WINTER STORM"
    assert fields["to"] == "Bob, IC"
    assert fields["fm"] == "Alice, Ops Chief"
    assert fields["sb"] == "Generator Fuel"
    assert fields["dt"] == "2026-12-19"
    assert fields["tm"] == "1030"
    assert fields["mg"] == "Need 50 gal diesel at EOC."
    assert fields["ab"] == "W1AW"
    assert fields["rp"] == "Dispatched unit 3."


def test_emcomm_ics213_compact_and_tactical_macros() -> None:
    long_msg = Ics213Message(
        incident_name="FLOOD-2026",
        to_name="EOC",
        from_name="W1HOW",
        subject="Shelter Status café",
        date_str="2026-12-19",
        time_str="1100",
        message="All roads east of river closed due to high water; backup power active 🚨 " * 3,
        approved_by="K1ABC",
    )
    compact_uncapped = encode_ics213_compact(long_msg)
    assert compact_uncapped.startswith("ICS213 | [FLOOD-2026]")
    assert "SBJ:Shelter Status café" in compact_uncapped

    compact_67 = encode_ics213_compact(long_msg, max_bytes=67)
    raw_67 = compact_67.encode("utf-8")
    assert len(raw_67) <= 67
    assert raw_67.decode("utf-8") == compact_67

    assert {"checkin_ok", "need_help_sos", "cq_call", "qth_beacon"} <= set(TACTICAL_MACROS)

    for macro_id in TACTICAL_MACROS:
        text, is_emergency = format_macro(
            macro_id,
            callsign="w1how",
            grid="fn31pr",
            lat=42.3601,
            lon=-71.0589,
            note="Café relay check with extra long tactical commentary 🚨",
            max_bytes=67,
        )
        assert is_emergency is (macro_id == "need_help_sos")
        assert "W1HOW" in text
        assert len(text.encode("utf-8")) <= 67


# ---------------------------------------------------------------------------
# 3. ADIF 3.1.4 & JSON export + HTTP endpoints
# ---------------------------------------------------------------------------


def test_export_adif_tag_lengths_and_http_endpoints(tmp_path: Path) -> None:
    envelopes = [
        Envelope(
            id="env-1",
            ts=1734600000.0,
            direction=Direction.RX,
            contact_id=None,
            sender="K1ABC",
            recipient="W1HOW",
            link_id="js80",
            link_kind="js8call",
            mode="NORMAL",
            kind=EnvelopeKind.TEXT,
            text="73 de K1ABC",
            rf_meta={"freq_hz": 7_078_000, "snr_db": -12, "grid": "FN42ab"},
        ),
        Envelope(
            id="env-2",
            ts=1734600120.0,
            direction=Direction.TX,
            contact_id=None,
            sender="W1HOW",
            recipient="W1AW-7",
            link_id="aprs_is0",
            link_kind="aprs_is",
            mode="APRS-IS",
            kind=EnvelopeKind.POSITION,
            text="Field beacon",
            rf_meta={"freq_hz": 144_390_000, "lat": 42.3601, "lon": -71.0589},
        ),
    ]
    adif = export_adif(envelopes, station_call="W1HOW", station_grid="FN31pr")
    assert "<ADIF_VER:5>3.1.4" in adif
    assert "<EOH>" in adif
    assert adif.count("<EOR>") == 2

    parsed = _parse_adif_tags(adif)
    for tag, length, val in parsed:
        assert len(val) == length, f"{tag} length mismatch: {length} != {len(val)}"

    tag_map: dict[str, list[str]] = {}
    for tag, _length, val in parsed:
        tag_map.setdefault(tag, []).append(val)

    assert tag_map["ADIF_VER"] == ["3.1.4"]
    assert tag_map["CALL"] == ["K1ABC", "W1AW-7"]
    assert tag_map["MODE"] == ["MFSK", "PKT"]
    assert tag_map["SUBMODE"] == ["JS8", "APRS"]
    assert tag_map["FREQ"] == ["7.078", "144.39"]
    assert "FN42ab" in tag_map["GRIDSQUARE"]
    assert tag_map["MY_GRIDSQUARE"] == ["FN31pr", "FN31pr"]

    cfg = HowlinkConfig(
        station=StationConfig(callsign="W1HOW", grid="FN31pr"),
        data_dir=str(tmp_path),
        db_path=str(tmp_path / "export.db"),
    )
    core = HowlinkCore(config=cfg)
    core.register_adapter(
        "pipe0",
        _StubOkAdapter("pipe0", {}, core.make_adapter_context("pipe0", "pipe")),
    )
    core.start()
    try:
        for env in envelopes:
            core.store.save_envelope(env)

        app = create_app(core, sandbox=False)
        client = app.test_client()

        r_adif = client.get("/api/export/adif")
        assert r_adif.status_code == 200
        assert "howlink-logbook.adi" in r_adif.headers.get("Content-Disposition", "")
        assert r_adif.headers.get("Content-Security-Policy") == ARTIFACT_CSP
        assert r_adif.headers.get("X-Content-Type-Options") == "nosniff"
        adif_http = r_adif.get_data(as_text=True)
        assert "<ADIF_VER:5>3.1.4" in adif_http
        http_tags = _parse_adif_tags(adif_http)
        assert len(http_tags) == len(parsed)
        for tag, length, val in http_tags:
            assert len(val) == length, f"HTTP {tag} length mismatch: {length} != {len(val)}"

        r_json = client.get("/api/export/json")
        assert r_json.status_code == 200
        assert "howlink-logbook.json" in r_json.headers.get("Content-Disposition", "")
        assert r_json.headers.get("Content-Security-Policy") == ARTIFACT_CSP
        payload = json.loads(r_json.get_data(as_text=True))
        assert payload["format"] == "howlink-export"
        assert payload["version"] == "0.2.0"
        assert payload["station"]["callsign"] == "W1HOW"
        assert len(payload["envelopes"]) == 2
    finally:
        core.stop()


# ---------------------------------------------------------------------------
# 4. Sandbox FastBW video, aprs_wx, and EmComm REST endpoints
# ---------------------------------------------------------------------------


def test_fastbw_video_and_sandbox_v02_endpoints() -> None:
    core = create_sandbox(seed=42, auto_start=True)
    try:
        ready = _wait_until(
            lambda: all(
                (ad := core.get_adapter(lid)) is not None and bool(ad.health().get("ok"))
                for lid in ("aprs0", "aprs_is0", "fldigi0", "js80")
            ),
            timeout=6.0,
        )
        assert ready, "sandbox adapters did not connect in time"

        app = create_app(core, sandbox=True, heartbeat_s=0.5)
        client = app.test_client()

        scanline_events: list[dict[str, Any]] = []
        sub_q = core.bus.subscribe_queue(("sstv.scanline", "sstv_scanline"), maxsize=2048)
        try:
            # A. POST /api/sandbox/simulate {"action": "fastbw_video", "blocking": true}
            r_sim_vid = client.post(
                "/api/sandbox/simulate",
                json={"action": "fastbw_video", "blocking": True, "frames": 3, "label": "SIM"},
                headers=_CSRF_HEADERS,
            )
            assert r_sim_vid.status_code == 200
            sim_data = r_sim_vid.get_json()
            assert sim_data["ok"] is True
            assert sim_data["frames"] == 3
            assert sim_data["result"]["ok"] is True

            assert _wait_until(
                lambda: len(
                    [
                        e
                        for e in core.store.list_envelopes(link_id="sstv0", limit=50)
                        if e.kind == EnvelopeKind.IMAGE and e.mode == "fastbw"
                    ]
                )
                >= 3,
                timeout=8.0,
            )
            while not sub_q.empty():
                scanline_events.append(sub_q.get_nowait().payload)
            assert len(scanline_events) >= 3 * 40
            assert any(ev.get("mode") == "fastbw" for ev in scanline_events)

            # B. Direct POST /api/sstv/video (3 animated FastBW frames)
            before_count = len(
                [
                    e
                    for e in core.store.list_envelopes(link_id="sstv0", limit=50)
                    if e.kind == EnvelopeKind.IMAGE and e.mode == "fastbw"
                ]
            )
            scanline_events.clear()
            r_vid = client.post(
                "/api/sstv/video",
                json={
                    "link_id": "sstv0",
                    "demo_frames": 3,
                    "label": "LIVE",
                    "recipient": "CQ",
                    "max_tx_s": 30.0,
                },
                headers=_CSRF_HEADERS,
            )
            assert r_vid.status_code == 201
            vid_data = r_vid.get_json()
            assert vid_data["ok"] is True
            assert vid_data["frames"] == 3

            sstv = core.get_adapter("sstv0")
            assert _wait_until(
                lambda: (sub := getattr(sstv, "_audio_sub", None)) is not None
                and sub.queue.empty(),
                timeout=6.0,
            )
            sstv.flush_rx()

            assert _wait_until(
                lambda: len(
                    [
                        e
                        for e in core.store.list_envelopes(link_id="sstv0", limit=50)
                        if e.kind == EnvelopeKind.IMAGE and e.mode == "fastbw"
                    ]
                )
                >= before_count + 3,
                timeout=8.0,
            )
            while not sub_q.empty():
                scanline_events.append(sub_q.get_nowait().payload)
            assert len(scanline_events) >= 3 * 40

            # C. POST /api/sandbox/simulate {"action": "aprs_wx"}
            r_wx = client.post(
                "/api/sandbox/simulate",
                json={"action": "aprs_wx", "callsign": "EW9999"},
                headers=_CSRF_HEADERS,
            )
            assert r_wx.status_code == 200
            assert r_wx.get_json()["ok"] is True
            assert _wait_until(
                lambda: any(
                    e.kind == EnvelopeKind.TELEMETRY and e.sender == "EW9999"
                    for e in core.store.list_envelopes(link_id="aprs_is0", limit=50)
                ),
                timeout=5.0,
            )
            wx_env = next(
                e
                for e in core.store.list_envelopes(link_id="aprs_is0", limit=50)
                if e.kind == EnvelopeKind.TELEMETRY and e.sender == "EW9999"
            )
            assert wx_env.rf_meta["wx"]["wind_dir_deg"] == 90
            assert wx_env.rf_meta["wx"]["pressure_hpa"] == 1016.2

            # D. POST /api/emcomm/macro
            r_macro = client.post(
                "/api/emcomm/macro",
                json={
                    "link_id": "aprs_is0",
                    "macro_id": "need_help_sos",
                    "recipient": "K1ABC-7",
                    "note": "Drill check",
                },
                headers=_CSRF_HEADERS,
            )
            assert r_macro.status_code == 201
            macro_data = r_macro.get_json()
            assert macro_data["ok"] is True
            assert macro_data["emergency"] is True
            assert "SOS NEED HELP" in macro_data["text"]
            assert len(macro_data["text"].encode("utf-8")) <= 67

            # E. POST /api/emcomm/ics213 (fldigi -> flmsg, aprs_is -> compact)
            ics_payload = {
                "incident_name": "DRILL-1",
                "to_name": "Bob",
                "to_position": "IC",
                "from_name": "Alice",
                "from_position": "Ops",
                "subject": "Status",
                "date_str": "2026-12-19",
                "time_str": "1200",
                "message": "Station operational and standing by on 40m.",
                "approved_by": "W1HOW",
            }
            r_ics_fl = client.post(
                "/api/emcomm/ics213",
                json={"link_id": "fldigi0", **ics_payload},
                headers=_CSRF_HEADERS,
            )
            assert r_ics_fl.status_code == 201
            fl_data = r_ics_fl.get_json()
            assert fl_data["ok"] is True
            assert fl_data["format"] == "flmsg"
            assert "[WRAP:beg][WRAP:fn ics213.k2s]" in fl_data["envelope"]["text"]

            r_ics_aprs = client.post(
                "/api/emcomm/ics213",
                json={"link_id": "aprs_is0", "recipient": "K1ABC-7", **ics_payload},
                headers=_CSRF_HEADERS,
            )
            assert r_ics_aprs.status_code == 201
            aprs_data = r_ics_aprs.get_json()
            assert aprs_data["ok"] is True
            assert aprs_data["format"] == "compact"
            assert len(aprs_data["envelope"]["text"].encode("utf-8")) <= 67
        finally:
            sub_q.close()
    finally:
        core.stop()


# ---------------------------------------------------------------------------
# 5. examples/echo_pipe_plugin.py live execution via PipeAdapter
# ---------------------------------------------------------------------------


def test_examples_echo_pipe_plugin_live(make_harness) -> None:
    plugin_path = Path(__file__).resolve().parent.parent / "examples" / "echo_pipe_plugin.py"
    assert plugin_path.is_file()

    h = make_harness("echo_example")
    adapter = PipeAdapter(
        "echo_example",
        {
            "command": [sys.executable, "-u", str(plugin_path)],
            "restart": False,
            "regulatory_domain": "ip_private",
        },
        h.ctx,
    )
    adapter.start()
    try:
        assert h.wait_until(
            lambda: any(s["status"] == "connected" for s in h.link_states),
            timeout=5.0,
        )
        assert adapter.health()["ok"] is True

        adapter.announce()
        assert h.wait_until(lambda: any(p.address == "ECHO" for p in h.peers), timeout=4.0)

        res_txt = adapter.send(
            SendRequest(
                envelope_id="pipe-txt-1",
                recipient="BOB",
                kind=EnvelopeKind.TEXT,
                text="ping echo",
            )
        )
        assert res_txt.ok
        assert h.wait_until(
            lambda: any(
                s["envelope_id"] == "pipe-txt-1" and s["status"] == EnvelopeStatus.ACKED
                for s in h.statuses
            )
        )
        assert h.wait_until(
            lambda: any(
                e.kind == EnvelopeKind.TEXT and e.text == "echo: ping echo" for e in h.rx
            )
        )

        res_file = adapter.send(
            SendRequest(
                envelope_id="pipe-file-1",
                recipient="BOB",
                kind=EnvelopeKind.FILE,
                payload=b"\x01\x02\x03\x04",
                filename="sample.bin",
            )
        )
        assert res_file.ok
        assert h.wait_until(
            lambda: any(
                e.kind == EnvelopeKind.FILE and e.artifact_id is not None for e in h.rx
            )
        )
        file_env = next(e for e in h.rx if e.kind == EnvelopeKind.FILE)
        assert h.store.read_artifact_bytes(file_env.artifact_id) == b"\x01\x02\x03\x04"
    finally:
        adapter.stop()
