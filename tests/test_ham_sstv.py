"""Tests for FldigiAdapter, Js8CallAdapter, AprsAdapter, and SstvAdapter + sstv_dsp."""

from __future__ import annotations

import sys
import threading
import time
import types
from pathlib import Path
from xmlrpc.client import Binary as XmlRpcBinary
from xmlrpc.server import SimpleXMLRPCServer

import numpy as np
import pytest

from howlink import sstv_dsp
from howlink.adapters.aprs import (
    AprsAdapter,
    KissDecoder,
    KissReflector,
    decode_ax25_ui,
    encode_aprs_ack,
    encode_aprs_message,
    encode_ax25_ui,
    kiss_encode,
    parse_aprs_message,
    parse_aprs_position,
    sanitize_aprs_text,
)
from howlink.adapters.fldigi import FldigiAdapter, MockFldigiServer, WrapStreamScanner
from howlink.adapters.js8call import Js8CallAdapter, MockJS8CallServer
from howlink.adapters.sstv import HUB_RATE, SstvAdapter
from howlink.config import load_config
from howlink.models import EnvelopeKind, EnvelopeStatus, SendRequest, new_id
from howlink.plugins import AdapterRegistry
from howlink.radio import AdapterOwnership, AudioHub, RadioManager, SimAudioChannel
from howlink.rigctl import MockRigControl


# ---------------------------------------------------------------------------
# FldigiAdapter + MockFldigiServer
# ---------------------------------------------------------------------------


def test_fldigi_adapter_modem_incremental_rx_tx_and_wrap_flmsg(make_harness) -> None:
    srv_a = MockFldigiServer(tx_duration_s=0.02).start()
    srv_b = MockFldigiServer(tx_duration_s=0.02).start()
    srv_a.link_peer(srv_b)

    h_a = make_harness("fldigi-a")
    h_b = make_harness("fldigi-b")

    ad_a = FldigiAdapter(
        "fldigi-a",
        {"host": srv_a.host, "port": srv_a.port, "callsign": "K1ABC", "poll_interval_s": 0.05},
        h_a.ctx,
    )
    ad_b = FldigiAdapter(
        "fldigi-b",
        {"host": srv_b.host, "port": srv_b.port, "callsign": "W1AW", "poll_interval_s": 0.05},
        h_b.ctx,
    )

    ad_a.start()
    ad_b.start()
    try:
        assert h_a.wait_until(lambda: ad_a.health()["ok"] is True)
        assert h_b.wait_until(lambda: ad_b.health()["ok"] is True)

        # modem.set_by_name
        mode_res = ad_a.set_mode("MFSK32")
        assert mode_res["mode"] == "MFSK32"
        assert srv_a._get_name() == "MFSK32"

        # Send with auto ^r -> MockFldigiServer strips ^r for peer and returns to RX
        res = ad_a.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="W1AW",
                kind=EnvelopeKind.TEXT,
                text="TEST FLDIGI QSO",
            )
        )
        assert res.ok is True
        assert any("^r" in tx for tx in srv_a.tx_history)
        assert h_b.wait_until(lambda: len(h_b.rx) >= 1)
        assert "TEST FLDIGI QSO" in h_b.rx[0].text
        assert "^r" not in h_b.rx[0].text
        assert h_b.wait_until(lambda: srv_a._get_trx_status() == "RX")

        # Incremental rx.get_data + [WRAP] and <flmsg> extraction across chunks
        srv_b.inject_rx("CQ CQ ")
        time.sleep(0.08)
        srv_b.inject_rx("DE N0CALL\n")
        assert h_b.wait_until(lambda: any("N0CALL" in e.text for e in h_b.rx))
        assert any(p.address == "N0CALL" for p in h_b.peers)

        wrap_part1 = "[WRAP:beg]\n[WRAP:fn sitrep.k2s]\n<flmsg>3.0\n<CALL>K1ABC\n"
        wrap_part2 = "<FORM>ICS213\n<MSG>Bridge open\n</flmsg>\n[WRAP:end]\n"
        srv_b.inject_rx(wrap_part1)
        time.sleep(0.08)
        srv_b.inject_rx(wrap_part2)

        assert h_b.wait_until(lambda: any(e.kind == EnvelopeKind.FILE for e in h_b.rx))
        flmsg_env = next(e for e in h_b.rx if e.kind == EnvelopeKind.FILE)
        assert flmsg_env.raw_meta["wrap_type"] == "flmsg"
        assert flmsg_env.raw_meta["filename"] == "sitrep.k2s"
        assert flmsg_env.raw_meta["flmsg"]["form"] == "ICS213"
        assert flmsg_env.artifact_id is not None
        art_bytes = h_b.store.read_artifact_bytes(flmsg_env.artifact_id)
        assert art_bytes is not None and b"Bridge open" in art_bytes
    finally:
        ad_a.stop()
        ad_b.stop()
        srv_a.stop()
        srv_b.stop()


# ---------------------------------------------------------------------------
# Js8CallAdapter + MockJS8CallServer
# ---------------------------------------------------------------------------


def test_js8call_adapter_spot_directed_and_rig_ptt_busy(make_harness) -> None:
    srv = MockJS8CallServer(callsign="N0MOCK", grid="FN31", dial_hz=7_078_000).start()
    h_a = make_harness("js8-a")
    h_b = make_harness("js8-b")

    ad_a = Js8CallAdapter(
        "js8-a",
        {"host": srv.host, "port": srv.port, "callsign": "HOWL", "grid": "FN31"},
        h_a.ctx,
    )
    ad_b = Js8CallAdapter(
        "js8-b",
        {"host": srv.host, "port": srv.port, "callsign": "W1AW", "grid": "FN31"},
        h_b.ctx,
    )

    ad_a.start()
    ad_b.start()
    try:
        assert h_a.wait_until(
            lambda: ad_a.health()["ok"] is True and ad_a.health()["callsign"] == "N0MOCK"
        )
        assert h_b.wait_until(
            lambda: ad_b.health()["ok"] is True and ad_b.health()["callsign"] == "N0MOCK"
        )

        # -24 dB spot
        srv.inject_spot("K1ABC", grid="EM10", snr_db=-24.0, offset_hz=1500)
        assert h_a.wait_until(lambda: any(p.address == "K1ABC" for p in h_a.peers))
        spot_peer = next(p for p in h_a.peers if p.address == "K1ABC")
        assert spot_peer.snr_db == pytest.approx(-24.0)
        assert spot_peer.meta["grid"] == "EM10"
        assert any(ev["type"] == "js8call_spot" for ev in h_a.events)

        # Directed RX
        srv.inject_directed("W1AW", "HOWL", "SNR -18?", snr_db=-18.0, grid="FN31")
        assert h_a.wait_until(lambda: any("SNR -18?" in e.text for e in h_a.rx))
        dir_env = next(e for e in h_a.rx if "SNR -18?" in e.text)
        assert dir_env.sender == "W1AW"
        assert dir_env.rf_meta["snr_db"] == pytest.approx(-18.0)

        # Directed TX delivered via MockJS8CallServer to peer client
        tx_res = ad_a.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="W1AW",
                kind=EnvelopeKind.TEXT,
                text="ROGER QSL",
            )
        )
        assert tx_res.ok is True
        assert h_b.wait_until(lambda: any("ROGER QSL" in e.text for e in h_b.rx))

        # RIG.PTT busy detection (wait for previous TX PTT-off to settle first)
        assert h_a.wait_until(lambda: ad_a.is_busy() is False)
        srv.broadcast({"type": "RIG.PTT", "value": "on", "params": {"PTT": True}})
        assert h_a.wait_until(lambda: ad_a.is_busy() is True)
        srv.broadcast({"type": "RIG.PTT", "value": "off", "params": {"PTT": False}})
        assert h_a.wait_until(lambda: ad_a.is_busy() is False)
    finally:
        ad_a.stop()
        ad_b.stop()
        srv.stop()


# ---------------------------------------------------------------------------
# AprsAdapter + KissReflector
# ---------------------------------------------------------------------------


def test_aprs_ax25_digis_67b_sanitize_and_kiss_fragmentation() -> None:
    raw_ax25 = encode_ax25_ui(
        "K1ABC-1",
        "APHOWL",
        b":W1AW     :Hello{1",
        digis=(("WIDE1-1", True), ("WIDE2-1", False)),
    )
    decoded = decode_ax25_ui(raw_ax25)
    assert decoded is not None
    assert decoded.src == "K1ABC-1"
    assert decoded.dst == "APHOWL"
    assert decoded.digis == (("WIDE1-1", True), ("WIDE2-1", False))

    wire = kiss_encode(raw_ax25, port=0)
    kdec = KissDecoder()
    # Feed byte-by-byte to verify arbitrary TCP chunk boundary handling
    frames = []
    for i in range(len(wire)):
        frames.extend(kdec.feed(wire[i : i + 1]))
    assert len(frames) == 1
    assert frames[0][2] == raw_ax25

    # 67 B clamp and {|~ stripping
    dirty = "Hi {there}| ~friend~ " + ("A" * 100)
    sanitized = sanitize_aprs_text(dirty)
    assert "{" not in sanitized and "|" not in sanitized and "~" not in sanitized
    assert len(sanitized) == 67

    encoded_msg = encode_aprs_message("W1AW-0", dirty, msg_id="42")
    parsed = parse_aprs_message(encoded_msg)
    assert parsed is not None
    assert parsed["kind"] == "message"
    assert parsed["addressee"] == "W1AW"
    assert parsed["msg_id"] == "42"
    assert len(parsed["text"]) <= 67


def test_aprs_adapter_kiss_reflector_auto_ack_retry_and_position(make_harness) -> None:
    reflector = KissReflector().start()
    h_a = make_harness("aprs-a")
    h_b = make_harness("aprs-b")

    ad_a = AprsAdapter(
        "aprs-a",
        {
            "host": reflector.host,
            "port": reflector.port,
            "callsign": "K1ABC",
            "path": ["WIDE1-1", "WIDE2-1"],
            "ack_retry_delays_s": (0.15, 0.30),
        },
        h_a.ctx,
    )
    ad_b = AprsAdapter(
        "aprs-b",
        {
            "host": reflector.host,
            "port": reflector.port,
            "callsign": "W1AW",
            "auto_ack": True,
            "min_reack_interval_s": 0.05,
        },
        h_b.ctx,
    )

    ad_a.start()
    ad_b.start()
    try:
        assert h_a.wait_until(lambda: ad_a.health()["ok"] is True)
        assert h_b.wait_until(lambda: ad_b.health()["ok"] is True)
        deadline = time.monotonic() + 2.0
        while len(reflector._clients) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(reflector._clients) == 2

        # Directed message -> B auto-ACKs -> A transitions to ACKED
        env_msg = new_id()
        res_msg = ad_a.send(
            SendRequest(
                envelope_id=env_msg,
                recipient="W1AW",
                kind=EnvelopeKind.TEXT,
                text="Field check {ok|~",
            )
        )
        assert res_msg.ok is True
        assert h_b.wait_until(lambda: len(h_b.rx) >= 1)
        assert h_b.rx[0].text == "Field check ok"
        assert h_b.rx[0].raw_meta["digis"][0]["call"] == "WIDE1-1"

        assert h_a.wait_until(
            lambda: any(
                s["envelope_id"] == env_msg and s["status"] == EnvelopeStatus.ACKED
                for s in h_a.statuses
            )
        )

        # Position report over KissReflector
        res_pos = ad_a.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="*",
                kind=EnvelopeKind.POSITION,
                text="Basecamp",
                lat=42.3601,
                lon=-71.0589,
                alt_m=150.0,
            )
        )
        assert res_pos.ok is True
        assert h_b.wait_until(lambda: any(e.kind == EnvelopeKind.POSITION for e in h_b.rx))
        rx_pos = next(e for e in h_b.rx if e.kind == EnvelopeKind.POSITION)
        assert rx_pos.rf_meta["lat"] == pytest.approx(42.3601, abs=0.001)
        assert rx_pos.rf_meta["lon"] == pytest.approx(-71.0589, abs=0.001)
        assert rx_pos.rf_meta["alt_m"] == pytest.approx(150.0, abs=1.0)

        # Retry + DEGRADED timeout when target does not ACK
        env_unacked = new_id()
        ad_a.send(
            SendRequest(
                envelope_id=env_unacked,
                recipient="N0GHOST",
                kind=EnvelopeKind.TEXT,
                text="Anyone there?",
            )
        )
        assert h_a.wait_until(
            lambda: sum(
                1
                for ev in h_a.events
                if ev["type"] == "aprs_retry" and ev["payload"]["envelope_id"] == env_unacked
            )
            >= 2,
            timeout=3.0,
        )
        assert h_a.wait_until(
            lambda: any(
                s["envelope_id"] == env_unacked and s["status"] == EnvelopeStatus.DEGRADED
                for s in h_a.statuses
            ),
            timeout=3.0,
        )
    finally:
        ad_a.stop()
        ad_b.stop()
        reflector.stop()


# ---------------------------------------------------------------------------
# SstvAdapter + sstv_dsp
# ---------------------------------------------------------------------------


def test_sstv_adapter_robot8bw_loopback(make_harness) -> None:
    rig = MockRigControl()
    sim = SimAudioChannel(
        sample_rate=48000,
        frame_ms=20,
        snr_db=25.0,
        speed_factor=8.0,
        loopback=True,
        seed=7,
    )
    hub = AudioHub(sample_rate=48000, frame_ms=20, post_unkey_mute_ms=10, sim_channel=sim)
    sim.attach_rx_hub(hub)
    sim.attach_mock_rig(rig)

    mgr = RadioManager()
    mgr.register_rig("rig0", rig, audio_hub=hub)

    h = make_harness("sstv0", radio_manager=mgr)
    ad = SstvAdapter("sstv0", {"mode": "robot8bw", "callsign": "K1ABC", "radio_group": "rig0"}, h.ctx)
    ad.start()
    try:
        pattern = sstv_dsp.generate_test_pattern(160, 120, color=False, label="R8BW")
        png_in = sstv_dsp.encode_png(pattern)
        res = ad.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="*",
                kind=EnvelopeKind.IMAGE,
                payload=png_in,
                mode="robot8bw",
            )
        )
        assert res.ok is True
        assert res.status == EnvelopeStatus.SENT
        # Allow rx hub thread to drain remaining buffered frames, then flush demodulator
        time.sleep(0.15)
        ad.flush_rx()
        assert h.wait_until(lambda: len(h.rx) == 1, timeout=3.0)

        rx_env = h.rx[0]
        assert rx_env.kind == EnvelopeKind.IMAGE
        assert rx_env.mode == "robot8bw"
        assert rx_env.artifact_id is not None
        out_png = h.store.read_artifact_bytes(rx_env.artifact_id)
        assert out_png is not None
        decoded = sstv_dsp.decode_png(out_png)
        assert decoded.shape == (120, 160)
        assert ad._audio_sub.overruns == 0
        # Verify high structural similarity with input pattern
        corr = float(np.corrcoef(pattern.ravel().astype(np.float64), decoded.ravel().astype(np.float64))[0, 1])
        assert corr > 0.85
    finally:
        ad.stop()
        mgr.close()


def test_sstv_dsp_three_frame_continuous_fastbw() -> None:
    mod = sstv_dsp.SstvModulator(sample_rate=8000)
    demod = sstv_dsp.SstvDemodulator(sample_rate=8000)

    imgs = [
        sstv_dsp.generate_test_pattern(64, 48, color=False, label=f"F{i}")
        for i in range(1, 4)
    ]
    waves = [mod.encode_frame(img, mode="fastbw", include_vis=False) for img in imgs]
    stream = np.concatenate(waves)

    frames = []
    chunk = 320
    for off in range(0, len(stream), chunk):
        frames.extend(demod.feed(stream[off : off + chunk]))
    frames.extend(demod.flush())

    assert len(frames) == 3
    for idx, frame in enumerate(frames):
        assert frame.mode == "fastbw"
        assert (frame.height, frame.width) == (48, 64)
        assert frame.color is False
        assert frame.sync_locked_lines == 48
        corr = float(np.corrcoef(imgs[idx].ravel().astype(np.float64), frame.image.ravel().astype(np.float64))[0, 1])
        assert corr > 0.80


def test_sstv_dsp_robot36_impaired_and_zero_pillow_png_roundtrip(monkeypatch) -> None:
    # Enforce zero-Pillow pure-NumPy PNG encode/decode/resize path
    monkeypatch.setitem(sys.modules, "PIL", None)
    monkeypatch.setitem(sys.modules, "PIL.Image", None)
    monkeypatch.setattr(sstv_dsp, "_PILImage", None)

    src_img = sstv_dsp.generate_test_pattern(320, 240, color=True, label="ROBOT36")
    src_png = sstv_dsp.encode_png(src_img)
    resized = sstv_dsp.load_and_resize(src_png, 320, 240, color=True)
    assert resized.shape == (240, 320, 3)

    mod = sstv_dsp.SstvModulator(sample_rate=8000)
    clean_wave = mod.encode_frame(resized, mode="robot36", include_vis=True)
    impaired = sstv_dsp.impair_audio(
        clean_wave,
        8000,
        snr_db=10.0,
        fade_hz=0.4,
        fade_depth_db=10.0,
        slant_ppm=400.0,
        seed=99,
    )

    demod = sstv_dsp.SstvDemodulator(sample_rate=8000)
    frames = demod.feed(impaired)
    frames.extend(demod.flush())

    assert len(frames) == 1
    frame = frames[0]
    assert frame.mode == "robot36"
    assert frame.vis_code == 0x08
    assert (frame.height, frame.width) == (240, 320)
    assert frame.color is True
    assert abs(frame.slant_ppm - 400.0) < 50.0
    assert frame.sync_locked_lines >= 200

    # Pure-NumPy PNG roundtrip
    out_png = frame.to_png()
    roundtrip = sstv_dsp.decode_png(out_png)
    assert np.array_equal(roundtrip, frame.image)

    # Color channel correlation remains high despite 10 dB SNR, 400 ppm slant, and 10 dB QSB fade
    corr = float(
        np.corrcoef(
            src_img.ravel().astype(np.float64),
            roundtrip.ravel().astype(np.float64),
        )[0, 1]
    )
    assert corr > 0.75


# ---------------------------------------------------------------------------
# Audit Regression Tests
# ---------------------------------------------------------------------------


def test_sstv_activated_on_radio_manager_no_csma_deadlock_and_releases_lease(make_harness) -> None:
    rig = MockRigControl()
    sim = SimAudioChannel(
        sample_rate=HUB_RATE,
        frame_ms=20,
        snr_db=25.0,
        speed_factor=8.0,
        loopback=True,
        seed=11,
    )
    hub = AudioHub(sample_rate=HUB_RATE, frame_ms=20, post_unkey_mute_ms=10, sim_channel=sim)
    sim.attach_rx_hub(hub)
    sim.attach_mock_rig(rig)

    mgr = RadioManager()
    group = mgr.register_rig("rig0", rig, audio_hub=hub)
    h = make_harness("sstv-mgr", radio_manager=mgr)
    ad = SstvAdapter("sstv-mgr", {"mode": "fastbw", "callsign": "K1ABC", "radio_group": "rig0"}, h.ctx)
    mgr.register_adapter("sstv-mgr", ad, ownership=AdapterOwnership.AUDIO_HUB)
    mgr.switch_to("rig0", "sstv-mgr")
    try:
        # Idle adapter is not busy; active demodulator sync run triggers carrier sense.
        assert ad.is_busy() is False
        ad._demod._in_sync_run = True
        assert ad.is_busy() is True
        ad._demod._in_sync_run = False
        assert ad.is_busy() is False

        # Activated adapter transmits cleanly without CSMA self-deadlocking on itself.
        res = ad.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="*",
                kind=EnvelopeKind.IMAGE,
                text="OK",
                mode="fastbw",
            )
        )
        assert res.ok is True
        assert res.status == EnvelopeStatus.SENT
        assert group.arbiter.active_lease is None
        assert rig.get_ptt_cached() is False

        # When group.audio_hub is None and sim_channel fallback runs, lease must still release.
        group.audio_hub = None  # type: ignore[assignment]
        ad._audio_hub = None
        ad._explicit_sim = sim
        res_sim = ad.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="*",
                kind=EnvelopeKind.IMAGE,
                text="SIM",
                mode="fastbw",
            )
        )
        assert res_sim.ok is True
        assert group.arbiter.active_lease is None
        assert rig.get_ptt_cached() is False
        assert ad.is_busy() is False
    finally:
        ad.stop()
        mgr.close()


def test_sstv_sounddevice_tx_rate_padding_and_abort(make_harness, monkeypatch) -> None:
    recorded: dict[str, object] = {"chunks": [], "aborted": False, "closed": False}

    class _FakeOutputStream:
        def __init__(self, *, samplerate, channels, dtype, blocksize, device=None) -> None:
            recorded["samplerate"] = samplerate
            recorded["channels"] = channels
            recorded["dtype"] = dtype
            recorded["blocksize"] = blocksize
            recorded["device"] = device

        def start(self) -> None:
            recorded["started"] = True

        def write(self, data) -> None:
            chunks = recorded["chunks"]
            assert isinstance(chunks, list)
            chunks.append(np.asarray(data, dtype=np.float32).copy())
            if recorded.get("abort_on_chunk") == len(chunks):
                ad.abort_tx()

        def abort(self) -> None:
            recorded["aborted"] = True

        def stop(self) -> None:
            recorded["stopped"] = True

        def close(self) -> None:
            recorded["closed"] = True

    fake_sd = types.SimpleNamespace(OutputStream=_FakeOutputStream)
    monkeypatch.setitem(sys.modules, "sounddevice", fake_sd)

    rig = MockRigControl()
    mgr = RadioManager()
    group = mgr.register_rig("rig0", rig)
    group.audio_hub = None  # type: ignore[assignment]
    h = make_harness("sstv-sd", radio_manager=mgr)
    ad = SstvAdapter(
        "sstv-sd",
        {
            "mode": "fastbw",
            "callsign": "K1ABC",
            "radio_group": "rig0",
            "use_sounddevice": True,
            "lead_ms": 100,
            "tail_ms": 200,
            "tx_gain": 0.8,
        },
        h.ctx,
    )
    try:
        res = ad.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="*",
                kind=EnvelopeKind.IMAGE,
                text="SD",
                mode="fastbw",
            )
        )
        assert res.ok is True
        assert recorded["samplerate"] == HUB_RATE
        assert recorded["channels"] == 1
        assert recorded["closed"] is True
        assert group.arbiter.active_lease is None
        assert rig.get_ptt_cached() is False
        all_audio = np.concatenate(recorded["chunks"], axis=0).reshape(-1)  # type: ignore[arg-type]
        lead_n = int(round(HUB_RATE * 0.1))
        tail_n = int(round(HUB_RATE * 0.2))
        assert np.all(all_audio[:lead_n] == 0.0)
        assert np.all(all_audio[-tail_n:] == 0.0)
        assert np.max(np.abs(all_audio[lead_n:-tail_n])) > 0.1

        # Verify abort_tx interrupts streaming and releases lease
        recorded["chunks"] = []
        recorded["aborted"] = False
        recorded["closed"] = False
        recorded["abort_on_chunk"] = 2
        res_abort = ad.send(
            SendRequest(
                envelope_id=new_id(),
                recipient="*",
                kind=EnvelopeKind.IMAGE,
                text="AB",
                mode="fastbw",
            )
        )
        assert res_abort.ok is False
        assert res_abort.status == EnvelopeStatus.ABORTED
        assert recorded["aborted"] is True
        assert recorded["closed"] is True
        assert group.arbiter.active_lease is None
        assert rig.get_ptt_cached() is False
    finally:
        ad.stop()
        mgr.close()


def test_aprs_audit_fixes_ack_addr_ui_validation_kiss_port_and_bounds(make_harness) -> None:
    # Non-UI control/PID rejected
    valid = encode_ax25_ui("K1ABC", "APHOWL", b":W1AW     :hi")
    assert decode_ax25_ui(valid) is not None
    bad_ctrl = bytearray(valid)
    bad_ctrl[14] = 0x00
    assert decode_ax25_ui(bytes(bad_ctrl)) is None
    bad_pid = bytearray(valid)
    bad_pid[15] = 0xCF
    assert decode_ax25_ui(bytes(bad_pid)) is None

    # Missing is_last bit across 10 addresses rejected
    no_last = bytearray()
    for i in range(10):
        no_last.extend(b"\x82\xa0\x90\x9e\xae\x98\x60")  # extension bit 0
    no_last.extend(b"\x03\xf0test")
    assert decode_ax25_ui(bytes(no_last)) is None

    # KissDecoder max_frame_size=1024 enforcement
    kdec = KissDecoder(max_frame_size=1024)
    ok_frame = bytes((0x00,)) + (b"A" * 1023)
    assert len(kdec.feed(bytes((0xC0,)) + ok_frame + bytes((0xC0,)))) == 1
    too_big = bytes((0x00,)) + (b"A" * 1024)
    assert kdec.feed(bytes((0xC0,)) + too_big + bytes((0xC0,))) == []
    # Unbounded garbage without FEND must recover cleanly on next FEND
    assert kdec.feed(bytes((0xC0,)) + (b"X" * 3000) + bytes((0xC0,))) == []
    assert len(kdec.feed(bytes((0x00,)) + b"OK" + bytes((0xC0,)))) == 1

    # Position bounds checks (|lat| <= 90, |lon| <= 180, minutes < 60)
    assert parse_aprs_position("!4236.00N/07103.50W-") is not None
    assert parse_aprs_position("!9000.00N/18000.00W-") is not None
    assert parse_aprs_position("!9000.01N/07103.50W-") is None
    assert parse_aprs_position("!9100.00S/07103.50W-") is None
    assert parse_aprs_position("!4236.00N/18000.01E-") is None
    assert parse_aprs_position("!4260.00N/07103.50W-") is None
    assert parse_aprs_position("!4236.00N/07160.00W-") is None

    # Foreign-addressee ACK/REJ ignored + kiss_port filtering + is_busy()
    reflector = KissReflector().start()
    h = make_harness("aprs-audit")
    ad = AprsAdapter(
        "aprs-audit",
        {
            "host": reflector.host,
            "port": reflector.port,
            "callsign": "K1ABC",
            "kiss_port": 1,
            "ack_retry_delays_s": (5.0,),
            "carrier_hold_s": 0.15,
        },
        h.ctx,
    )
    ad.start()
    try:
        assert h.wait_until(lambda: ad.health()["ok"] is True)
        deadline = time.monotonic() + 2.0
        while len(reflector._clients) < 1 and time.monotonic() < deadline:
            time.sleep(0.01)

        env_id = new_id()
        res = ad.send(
            SendRequest(
                envelope_id=env_id,
                recipient="W1AW",
                kind=EnvelopeKind.TEXT,
                text="Check ACK",
                meta={"msg_id": "77"},
            )
        )
        assert res.ok is True
        assert ad.is_busy() is True

        # ACK addressed to someone else (N0OTHER) must be ignored
        foreign_ack = encode_ax25_ui("W1AW", "APHOWL", encode_aprs_ack("N0OTHER", "77").encode("ascii"))
        reflector.inject_ax25(foreign_ack, port=1)
        time.sleep(0.1)
        assert f"W1AW:77" in ad._pending_acks
        assert not any(s["envelope_id"] == env_id for s in h.statuses)

        # Frame on wrong KISS port (0 != 1) must be ignored
        wrong_port_msg = encode_ax25_ui("W1AW", "APHOWL", encode_aprs_message("K1ABC", "Wrong port").encode("ascii"))
        reflector.inject_ax25(wrong_port_msg, port=0)
        time.sleep(0.1)
        assert not any("Wrong port" in e.text for e in h.rx)

        # ACK addressed to us on matching KISS port (1) transitions to ACKED
        real_ack = encode_ax25_ui("W1AW", "APHOWL", encode_aprs_ack("K1ABC", "77").encode("ascii"))
        reflector.inject_ax25(real_ack, port=1)
        assert h.wait_until(
            lambda: any(
                s["envelope_id"] == env_id and s["status"] == EnvelopeStatus.ACKED
                for s in h.statuses
            )
        )
        assert "W1AW:77" not in ad._pending_acks
    finally:
        ad.stop()
        reflector.stop()


def test_fldigi_binary_utf8_and_open_flmsg_buffered_across_idle_flush(make_harness) -> None:
    # Unit-level scanner check
    scanner = WrapStreamScanner()
    scanner.feed("<flmsg>3.0\n<CALL>K1ABC\n")
    assert scanner.pending_text() == ""
    assert scanner.drain_plain() == ""
    evs = scanner.feed("<FORM>ICS213\n<MSG>Still open\n</flmsg>\n")
    assert len(evs) == 1 and evs[0]["type"] == "flmsg"

    # Real XML-RPC server returning xmlrpc.client.Binary with UTF-8 bytes
    rx_bytes = bytearray()
    lock = threading.Lock()
    srv = SimpleXMLRPCServer(("127.0.0.1", 0), allow_none=True, logRequests=False)
    port = int(srv.server_address[1])
    srv.register_function(lambda: "4.2.05", "fldigi.version")
    srv.register_function(lambda: ["PSK31"], "modem.get_names")
    srv.register_function(lambda: "PSK31", "modem.get_name")
    srv.register_function(lambda: "RX", "main.get_trx_status")

    def _rx_len() -> int:
        with lock:
            return len(rx_bytes)

    def _rx_data(start: int = 0, length: int = -1) -> XmlRpcBinary:
        with lock:
            s = max(0, int(start))
            chunk = bytes(rx_bytes[s:]) if length < 0 else bytes(rx_bytes[s : s + int(length)])
            return XmlRpcBinary(chunk)

    srv.register_function(_rx_len, "rx.get_length")
    srv.register_function(_rx_data, "rx.get_data")
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()

    h = make_harness("fldigi-bin")
    ad = FldigiAdapter(
        "fldigi-bin",
        {
            "host": "127.0.0.1",
            "port": port,
            "callsign": "K1ABC",
            "poll_interval_s": 0.03,
            "idle_flush_s": 0.08,
        },
        h.ctx,
    )
    ad.start()
    try:
        assert h.wait_until(lambda: ad.health()["ok"] is True)

        # Direct xmlrpc.client.Binary decoding guard (even without use_builtin_types conversion)
        orig_rpc = ad._rpc
        ad._rpc = lambda m, *a: (  # type: ignore[method-assign]
            "RX"
            if m == "main.get_trx_status"
            else (12 if m == "rx.get_length" else XmlRpcBinary("Café OK\n".encode("utf-8")))
        )
        ad._rx_cursor = 0
        ad._poll_rx_once()
        ad._rpc = orig_rpc  # type: ignore[method-assign]
        ad._rx_cursor = 0
        assert h.wait_until(lambda: any("Café OK" in e.text for e in h.rx))

        # UTF-8 via ServerProxy(use_builtin_types=True) + <flmsg> held across idle_flush_s
        with lock:
            rx_bytes.extend("<flmsg>3.0\n<CALL>W1AW\n<MSG>Bridge café ".encode("utf-8"))
        time.sleep(0.25)  # Exceeds idle_flush_s=0.08
        assert not any(e.kind == EnvelopeKind.TEXT and "<flmsg>" in e.text for e in h.rx)

        with lock:
            rx_bytes.extend("open\n</flmsg>\n".encode("utf-8"))
        assert h.wait_until(lambda: any(e.kind == EnvelopeKind.FILE for e in h.rx))
        flmsg_env = next(e for e in h.rx if e.kind == EnvelopeKind.FILE)
        assert flmsg_env.raw_meta["wrap_type"] == "flmsg"
        assert "Bridge café open" in flmsg_env.raw_meta["flmsg"]["msg"]
    finally:
        ad.stop()
        srv.shutdown()
        srv.server_close()
        thread.join(timeout=2.0)


def test_js8call_read_loop_line_length_cap(make_harness) -> None:
    srv = MockJS8CallServer(callsign="N0MOCK", grid="FN31").start()
    h = make_harness("js8-cap")
    ad = Js8CallAdapter("js8-cap", {"host": srv.host, "port": srv.port, "callsign": "HOWL"}, h.ctx)
    ad.start()
    try:
        assert h.wait_until(lambda: ad.health()["ok"] is True)
        assert h.wait_until(lambda: len(srv._clients) >= 1)
        with srv._lock:
            client = srv._clients[0]
        oversized = (b"X" * 70000) + b"\n"
        client.sendall(oversized)
        srv.inject_directed("W1AW", "HOWL", "AFTER HUGE")
        assert h.wait_until(lambda: any("AFTER HUGE" in e.text for e in h.rx))
    finally:
        ad.stop()
        srv.stop()


def test_sstv_dsp_color_type_4_png_roundtrip() -> None:
    gray = np.tile(np.linspace(0, 255, 32, dtype=np.uint8), (24, 1))
    alpha = np.full((24, 32), 180, dtype=np.uint8)
    ga = np.stack([gray, alpha], axis=2)

    png_bytes = sstv_dsp.encode_png(ga)
    decoded = sstv_dsp.decode_png(png_bytes)
    assert decoded.shape == (24, 32, 2)
    assert np.array_equal(decoded, ga)

    gray_out = sstv_dsp._rgb_to_gray(decoded)
    assert gray_out.shape == (24, 32)
    assert np.allclose(gray_out, gray.astype(np.float32))

    rgb_out = sstv_dsp._ensure_rgb(decoded)
    assert rgb_out.shape == (24, 32, 3)
    assert np.allclose(rgb_out[:, :, 0], gray.astype(np.float32))
    assert np.allclose(rgb_out[:, :, 1], gray.astype(np.float32))
    assert np.allclose(rgb_out[:, :, 2], gray.astype(np.float32))

    resized_gray = sstv_dsp.load_and_resize(png_bytes, 16, 12, color=False)
    assert resized_gray.shape == (12, 16)
    resized_rgb = sstv_dsp.load_and_resize(png_bytes, 16, 12, color=True)
    assert resized_rgb.shape == (12, 16, 3)


def test_example_config_adapters_resolve_via_registry() -> None:
    cfg_path = Path(__file__).resolve().parent.parent / "deploy" / "howlink.toml.example"
    cfg = load_config(cfg_path)
    reg = AdapterRegistry()
    for preset in cfg.presets.values():
        if preset.adapter:
            reg.resolve(preset.adapter)
    for link in cfg.links.values():
        reg.resolve(link.adapter)
