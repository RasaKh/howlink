"""Tests for RadioManager/RadioGroup/RadioArbiter, AudioHub/SimAudioChannel, and RigctldClient."""

from __future__ import annotations

import math
import socket
import socketserver
import threading
import time
from typing import Any

import pytest

from howlink.models import RigProfile
from howlink.radio import (
    AdapterOwnership,
    AudioHub,
    BeaconSuppressedError,
    ParkStrategy,
    RadioArbiter,
    RadioManager,
    SimAudioChannel,
    SlotState,
    TotCooldownError,
    TxPriority,
)
from howlink.rigctl import MockRigControl, RigError, RigctldClient, db_to_s_meter


# ---------------------------------------------------------------------------
# RadioGroup, RadioArbiter, RadioManager
# ---------------------------------------------------------------------------


def test_radio_group_state_transitions_and_ownership() -> None:
    rig = MockRigControl(freq_hz=145_050_000, mode="FM", passband_hz=12500)
    mgr = RadioManager()
    group = mgr.register_rig("rig0", rig)
    assert group.state == SlotState.IDLE

    events: list[str] = []

    class _AdapterStub:
        def __init__(self, name: str, *, fail_activate: bool = False) -> None:
            self.name = name
            self.fail_activate = fail_activate

        def activate(self, rg: str, params: dict[str, Any]) -> None:
            assert group.state == SlotState.ACTIVATING
            if self.fail_activate:
                raise RuntimeError("boom activate")
            events.append(f"activate:{self.name}")

        def park(self, rg: str) -> None:
            assert group.state == SlotState.PARKING
            events.append(f"park:{self.name}")

    mgr.register_adapter("a1", _AdapterStub("a1"), ownership=AdapterOwnership.EXCLUSIVE_RIG)
    mgr.register_adapter("a2", _AdapterStub("a2"), ownership=AdapterOwnership.EXCLUSIVE_RIG)
    mgr.register_adapter("hub1", _AdapterStub("hub1"), ownership=AdapterOwnership.AUDIO_HUB)
    mgr.register_adapter("hub2", _AdapterStub("hub2"), ownership=AdapterOwnership.AUDIO_HUB)
    mgr.register_adapter("bad", _AdapterStub("bad", fail_activate=True), ownership=AdapterOwnership.EXCLUSIVE_RIG)

    mgr.switch_to("rig0", "a1")
    assert group.state == SlotState.ACTIVE
    assert group.active_adapter_id == "a1"

    # Switching to another exclusive adapter parks a1 first
    mgr.switch_to("rig0", "a2")
    assert group.state == SlotState.ACTIVE
    assert group.active_adapter_id == "a2"
    assert events == ["activate:a1", "park:a1", "activate:a2"]

    # Switching to AUDIO_HUB parks exclusive a2, then multiple AUDIO_HUB adapters coexist
    mgr.switch_to("rig0", "hub1")
    mgr.switch_to("rig0", "hub2")
    assert set(group.active_adapters) == {"hub1", "hub2"}
    assert "park:a2" in events

    mgr.park_rig("rig0")
    assert group.state == SlotState.IDLE
    assert group.active_adapters == []

    # Fault state when activation raises
    with pytest.raises(RuntimeError, match="boom activate"):
        mgr.switch_to("rig0", "bad")
    assert group.state == SlotState.FAULT
    assert "boom activate" in (group.last_error or "")


def test_radio_arbiter_priorities_ordering() -> None:
    rig = MockRigControl()
    arb = RadioArbiter("rig0", rig, beacon_holdoff_s=0.0)
    order: list[str] = []
    ready_to_wait = threading.Event()

    holder = arb.acquire("holder", priority=TxPriority.INTERACTIVE)
    assert rig.get_ptt() is True

    def waiter(name: str, prio: TxPriority) -> None:
        ready_to_wait.wait(timeout=2.0)
        with arb.acquire(name, priority=prio, check_busy=False) as _lease:
            order.append(name)

    threads = [
        threading.Thread(target=waiter, args=("control", TxPriority.CONTROL)),
        threading.Thread(target=waiter, args=("interactive", TxPriority.INTERACTIVE)),
        threading.Thread(target=waiter, args=("emergency", TxPriority.EMERGENCY)),
    ]
    for t in threads:
        t.start()

    # Wait until all 3 waiters are queued in the condition queue
    deadline = time.monotonic() + 2.0
    ready_to_wait.set()
    while arb.status()["waiters"] < 3 and time.monotonic() < deadline:
        time.sleep(0.005)
    assert arb.status()["waiters"] == 3

    holder.release()
    for t in threads:
        t.join(timeout=3.0)

    assert order == ["emergency", "interactive", "control"]
    assert rig.get_ptt() is False
    arb.close()


def test_radio_arbiter_beacon_suppression_and_holdoff() -> None:
    rig = MockRigControl()
    arb = RadioArbiter("rig0", rig, beacon_holdoff_s=0.12)

    # Active QSO flag suppresses beacon
    arb.set_qso_active(True)
    with pytest.raises(BeaconSuppressedError):
        arb.acquire("bcn", priority=TxPriority.BEACON)
    arb.set_qso_active(False)

    # Immediately after QSO ends, holdoff suppresses beacon
    with pytest.raises(BeaconSuppressedError):
        arb.acquire("bcn", priority=TxPriority.BEACON)

    time.sleep(0.15)
    with arb.acquire("bcn", priority=TxPriority.BEACON) as lease:
        assert lease.priority == TxPriority.BEACON
        assert rig.get_ptt() is True

    # Non-beacon lease also triggers holdoff on release
    with arb.acquire("qso", priority=TxPriority.INTERACTIVE):
        pass
    with pytest.raises(BeaconSuppressedError):
        arb.acquire("bcn2", priority=TxPriority.BEACON)
    time.sleep(0.15)
    with arb.acquire("bcn2", priority=TxPriority.BEACON):
        pass
    arb.close()


def test_radio_arbiter_tot_watchdog_and_cooldown() -> None:
    rig = MockRigControl()
    arb = RadioArbiter("rig0", rig, default_tot_s=0.06, tot_cooldown_s=0.35)
    abort_reasons: list[str] = []
    aborted_ev = threading.Event()

    lease = arb.acquire("long_tx", priority=TxPriority.INTERACTIVE, tot_s=0.06)
    lease.on_abort(lambda reason: (abort_reasons.append(reason), aborted_ev.set()))
    assert rig.get_ptt() is True

    assert aborted_ev.wait(timeout=1.5)
    assert lease.cancelled.is_set()
    assert any("TOT expired" in r for r in abort_reasons)
    assert rig.get_ptt() is False

    # Normal TX blocked during TOT cooldown
    with pytest.raises(TotCooldownError):
        arb.acquire("normal", priority=TxPriority.INTERACTIVE)

    # Emergency bypasses TOT cooldown
    with arb.acquire("emg", priority=TxPriority.EMERGENCY) as emg_lease:
        assert emg_lease.priority == TxPriority.EMERGENCY
        assert rig.get_ptt() is True

    time.sleep(0.4)
    with arb.acquire("after_cd", priority=TxPriority.INTERACTIVE):
        pass
    arb.close()


def test_radio_arbiter_emergency_preemption() -> None:
    rig = MockRigControl()
    arb = RadioArbiter("rig0", rig, beacon_holdoff_s=0.0)
    reasons: list[str] = []
    preempt_ok = threading.Event()
    errors: list[BaseException] = []

    low = arb.acquire("ragchew", priority=TxPriority.INTERACTIVE)
    low.on_abort(reasons.append)
    assert rig.get_ptt() is True

    def emergency_tx() -> None:
        try:
            with arb.acquire("mayday", priority=TxPriority.EMERGENCY, preempt=True) as high:
                assert low.cancelled.is_set()
                assert reasons and "preempted by mayday" in reasons[0]
                assert arb.active_lease is high
                assert rig.get_ptt() is True
                preempt_ok.set()
        except BaseException as exc:
            errors.append(exc)

    t = threading.Thread(target=emergency_tx)
    t.start()
    t.join(timeout=3.0)
    assert not errors
    assert preempt_ok.is_set()
    assert rig.get_ptt() is False
    arb.close()


# ---------------------------------------------------------------------------
# AudioHub & SimAudioChannel
# ---------------------------------------------------------------------------


def test_audio_hub_fanout_overrun_isolation_and_mute() -> None:
    hub = AudioHub(sample_rate=48000, frame_ms=20, post_unkey_mute_ms=80)
    fast_sub = hub.subscribe("fast", maxsize=64)
    slow_sub = hub.subscribe("slow", maxsize=2)

    try:
        # Publish 10 frames (200 ms) at once
        samples = [0.25] * (hub.frame_samples * 10)
        delivered = hub.publish_rx(samples, rate=48000)

        # Fast subscriber got all 10 frames with 0 overruns; slow got 2 with 8 overruns
        assert fast_sub.frames_received == 10
        assert fast_sub.overruns == 0
        assert slow_sub.frames_received == 2
        assert slow_sub.overruns == 8
        assert delivered == 12
    finally:
        hub.close()


def test_sim_audio_channel_awgn_snr_calibration() -> None:
    # Wide passband matching AudioHub/SimAudioChannel calibration at 48 kHz
    sim = SimAudioChannel(
        sample_rate=48000,
        frame_ms=20,
        snr_db=15.0,
        passband_low_hz=300.0,
        passband_high_hz=2700.0,
        seed=12345,
        loopback=True,
    )
    # 1200 Hz reference tone at 0.5 amplitude (~0.3535 RMS) for 0.6 s
    n_samples = 48000 * 6 // 10
    tone = [0.5 * math.sin(2.0 * math.pi * 1200.0 * i / 48000.0) for i in range(n_samples)]
    out_frames = sim.transmit(tone, 48000, pace=False)
    sim.end_tx()

    # Flatten excluding first 4 warmup frames for filter settling
    rx_samples = [s for frame in out_frames[4:] for s in frame]
    clean_slice = tone[4 * sim.frame_samples : 4 * sim.frame_samples + len(rx_samples)]
    noise_est = [r - c for r, c in zip(rx_samples, clean_slice)]

    sig_pow = sum(c * c for c in clean_slice) / len(clean_slice)
    noise_pow = sum(n * n for n in noise_est) / len(noise_est)
    measured_snr_db = 10.0 * math.log10(sig_pow / noise_pow)
    assert abs(measured_snr_db - 15.0) < 2.0


def test_sim_audio_channel_schedule_fade() -> None:
    sim = SimAudioChannel(
        sample_rate=48000,
        frame_ms=20,
        snr_db=None,
        signal_s_db=-10.0,
        noise_floor_db=-54.0,
        loopback=True,
    )
    # Schedule a 12 dB fade centered at t=0.30s (from 0.20s to 0.40s)
    sim.schedule_fade(start_s=0.20, duration_s=0.20, depth_db=12.0)

    n_samples = int(48000 * 0.60)
    tone = [0.5 * math.sin(2.0 * math.pi * 1000.0 * i / 48000.0) for i in range(n_samples)]
    frames = sim.transmit(tone, 48000, pace=False)

    def frame_rms(idx: int) -> float:
        f = frames[idx]
        return math.sqrt(sum(x * x for x in f) / len(f))

    rms_before = frame_rms(3)   # t ~ 0.07s
    rms_mid = frame_rms(15)     # t ~ 0.31s (near 12 dB peak attenuation -> ~0.25x amplitude)
    rms_after = frame_rms(26)   # t ~ 0.53s

    drop_db = 20.0 * math.log10(rms_before / max(rms_mid, 1e-9))
    assert 10.5 <= drop_db <= 12.5
    assert abs(rms_after - rms_before) < 0.01


# ---------------------------------------------------------------------------
# Live TCP mock RigctldClient & apply_preset()
# ---------------------------------------------------------------------------


class _RigctldState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.freq = 145_050_000
        self.mode = "FM"
        self.passband = 12500
        self.ptt = 0
        self.strength: float | None = -12.0
        self.drop_next_commands: int = 0
        self.drop_next_unkeys: int = 0
        self.commands: list[str] = []


class _RigctldTCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, addr: tuple[str, int], handler: Any, state: _RigctldState) -> None:
        self.state = state
        super().__init__(addr, handler)


class _RigctldHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        st: _RigctldState = self.server.state  # type: ignore[attr-defined]
        while True:
            raw = self.rfile.readline()
            if not raw:
                return
            line = raw.decode("ascii", errors="replace").strip()
            if not line:
                continue
            with st.lock:
                st.commands.append(line)
                if st.drop_next_commands > 0:
                    st.drop_next_commands -= 1
                    return
                if line == "T 0" and st.drop_next_unkeys > 0:
                    st.drop_next_unkeys -= 1
                    return

                if line == "f":
                    resp = f"{st.freq}\n"
                elif line.startswith("F "):
                    st.freq = int(line.split()[1])
                    resp = "RPRT 0\n"
                elif line == "m":
                    resp = f"{st.mode}\n{st.passband}\n"
                elif line.startswith("M "):
                    parts = line.split()
                    st.mode = parts[1].upper()
                    st.passband = int(parts[2])
                    resp = "RPRT 0\n"
                elif line == "t":
                    resp = f"{st.ptt}\n"
                elif line.startswith("T "):
                    st.ptt = int(line.split()[1])
                    resp = "RPRT 0\n"
                elif line == "l STRENGTH":
                    resp = "RPRT -11\n" if st.strength is None else f"{st.strength:.1f}\n"
                else:
                    resp = "RPRT -4\n"
            self.wfile.write(resp.encode("ascii"))
            self.wfile.flush()


def test_rigctld_client_live_tcp_reconnect_and_3x_unkey() -> None:
    state = _RigctldState()
    srv = _RigctldTCPServer(("127.0.0.1", 0), _RigctldHandler, state)
    port = srv.server_address[1]
    srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
    srv_thread.start()

    client = RigctldClient("127.0.0.1", port, timeout=1.0)
    try:
        client.connect()
        assert client.get_freq() == 145_050_000
        client.set_freq(7_078_000)
        assert client.get_freq() == 7_078_000

        client.set_mode("PKTUSB", 2400)
        assert client.get_mode() == ("PKTUSB", 2400)

        assert client.get_strength() == pytest.approx(-12.0)
        assert db_to_s_meter(-12.0) == "S7"
        assert db_to_s_meter(20.0) == "S9+20"

        with state.lock:
            state.strength = None
        assert client.get_strength() is None
        assert db_to_s_meter(None) == "--"

        # Single-drop reconnect on get_freq (max_reconnects=1)
        with state.lock:
            state.drop_next_commands = 1
        assert client.get_freq() == 7_078_000

        # PTT key and 3x T 0 unkey resilience (drops first 3 T 0 attempts, succeeds on 4th)
        client.set_ptt(True)
        assert client.get_ptt() is True

        with state.lock:
            state.drop_next_unkeys = 3
        client.set_ptt(False)
        assert client.get_ptt() is False
        assert state.commands.count("T 0") == 4
    finally:
        client.close()
        srv.shutdown()
        srv.server_close()


def test_apply_preset_exact_ordering_and_rollback() -> None:
    call_log: list[tuple[str, Any]] = []

    class _TracingRig(MockRigControl):
        def set_ptt(self, on: bool) -> None:
            call_log.append(("set_ptt", on))
            super().set_ptt(on)

        def set_freq(self, hz: int) -> None:
            call_log.append(("set_freq", hz))
            super().set_freq(hz)

        def set_mode(self, mode: str, passband: int = 0) -> None:
            call_log.append(("set_mode", (mode, passband)))
            super().set_mode(mode, passband)

    rig = _TracingRig(freq_hz=145_050_000, mode="FM", passband_hz=12500)
    mgr = RadioManager()
    mgr.register_rig("rig0", rig)

    mgr.register_adapter(
        "old_ad",
        ownership=AdapterOwnership.EXCLUSIVE_RIG,
        activate=lambda rg, p: call_log.append(("activate", "old_ad")),
        park=lambda rg: call_log.append(("park", "old_ad")),
    )
    mgr.register_adapter(
        "js8_0",
        ownership=AdapterOwnership.EXCLUSIVE_RIG,
        activate=lambda rg, p: call_log.append(("activate", "js8_0")),
        park=lambda rg: call_log.append(("park", "js8_0")),
    )
    mgr.register_profile(
        RigProfile(
            id="hf_js8_40m",
            label="40m JS8Call",
            rig_group="rig0",
            freq_hz=7_078_000,
            mode="DIGU",
            passband_hz=2800,
            adapter_id="js8_0",
            tot_s=45.0,
            tx_gain=0.8,
        )
    )

    mgr.switch_to("rig0", "old_ad")
    call_log.clear()

    grp = mgr.apply_preset("hf_js8_40m")
    assert call_log == [
        ("park", "old_ad"),
        ("set_ptt", False),
        ("set_freq", 7_078_000),
        ("set_mode", ("DIGU", 2800)),
        ("activate", "js8_0"),
    ]
    assert grp.active_profile_id == "hf_js8_40m"
    assert rig.get_freq() == 7_078_000
    assert rig.get_mode() == ("DIGU", 2800)

    # Verify rollback restores previous freq/mode/adapter if set_mode fails
    rig.inject_error("set_mode", RigError("CAT rejected"), count=1)
    mgr.register_profile(
        RigProfile(
            id="bad_preset",
            label="Bad",
            rig_group="rig0",
            freq_hz=14_078_000,
            mode="USB",
            passband_hz=2400,
            adapter_id="old_ad",
        )
    )
    with pytest.raises(RigError, match="CAT rejected"):
        mgr.apply_preset("bad_preset", rollback=True)
    assert rig.get_freq() == 7_078_000
    assert rig.get_mode() == ("DIGU", 2800)
    assert grp.active_adapter_id == "js8_0"


# ---------------------------------------------------------------------------
# Regression tests
# ---------------------------------------------------------------------------


def test_audio_hub_loopback_trailing_partial_frame_and_tx_active_guard() -> None:
    sim = SimAudioChannel(
        sample_rate=48000,
        frame_ms=20,
        snr_db=None,
        delay_ms=0.0,
        speed_factor=0.0,
        loopback=True,
    )
    hub = AudioHub(
        sample_rate=48000,
        frame_ms=20,
        post_unkey_mute_ms=500,
        sim_channel=sim,
    )
    sim.attach_rx_hub(hub)
    rig = MockRigControl()
    arb = RadioArbiter("rig-loop", rig, beacon_holdoff_s=0.0)
    sub = hub.subscribe("rx", maxsize=64)

    try:
        # 2.5 frames -> 2 full frames + 1 trailing partial frame flushed by sim.end_tx()
        samples = [0.25] * (hub.frame_samples * 2 + hub.frame_samples // 2)
        with arb.acquire("loop1", priority=TxPriority.INTERACTIVE, check_busy=False) as lease:
            hub.play_tx(samples, 48000, lease, lead_ms=0, tail_ms=0, realtime=False)
        assert sub.frames_received == 3
        assert hub.is_muted() is True

        # Back-to-back loopback TX while post_unkey_mute_ms is still active
        with arb.acquire("loop2", priority=TxPriority.INTERACTIVE, check_busy=False) as lease:
            hub.play_tx(samples, 48000, lease, lead_ms=0, tail_ms=0, realtime=False)
        assert sub.frames_received == 6
    finally:
        arb.close()
        hub.close()

    # Non-loopback hardware TX suppresses publish_rx() via _tx_active during play_tx()
    hw_hub = AudioHub(sample_rate=48000, frame_ms=20, post_unkey_mute_ms=0)
    hw_sub = hw_hub.subscribe("rx", maxsize=16)
    hw_rig = MockRigControl()
    hw_arb = RadioArbiter("rig-hw", hw_rig, beacon_holdoff_s=0.0)
    rx_during_tx: list[int] = []
    tx_started = threading.Event()
    allow_finish = threading.Event()

    def sink(_chunk: Any, _rate: int) -> None:
        if not tx_started.is_set():
            tx_started.set()
            allow_finish.wait(timeout=2.0)

    hw_hub._output_sink = sink
    try:
        lease = hw_arb.acquire("hw-tx", priority=TxPriority.INTERACTIVE, check_busy=False)
        t = threading.Thread(
            target=hw_hub.play_tx,
            args=([0.1] * hw_hub.frame_samples, 48000, lease),
            kwargs={"lead_ms": 0, "tail_ms": 0, "realtime": False},
        )
        t.start()
        assert tx_started.wait(timeout=2.0)
        rx_during_tx.append(hw_hub.publish_rx([0.5] * hw_hub.frame_samples, 48000))
        allow_finish.set()
        t.join(timeout=2.0)
        lease.release()
        assert rx_during_tx == [0]
        assert hw_sub.frames_received == 0
        # After TX finishes (post_unkey_mute_ms=0), RX is delivered again
        assert hw_hub.publish_rx([0.5] * hw_hub.frame_samples, 48000) == 1
        assert hw_sub.frames_received == 1
    finally:
        allow_finish.set()
        hw_arb.close()
        hw_hub.close()


def test_audio_hub_uses_sounddevice_raw_output_stream(monkeypatch) -> None:
    import sys
    import types

    created: list[Any] = []
    written: list[Any] = []

    class _FakeRawOutputStream:
        def __init__(self, **kwargs: Any) -> None:
            created.append(kwargs)
            self.started = False
            self.closed = False

        def start(self) -> None:
            self.started = True

        def write(self, data: Any) -> None:
            written.append(data)

        def stop(self) -> None:
            self.started = False

        def close(self) -> None:
            self.closed = True

    fake_sd = types.SimpleNamespace(
        RawOutputStream=_FakeRawOutputStream,
        OutputStream=lambda **kwargs: (_ for _ in ()).throw(
            AssertionError("expected RawOutputStream, not OutputStream")
        ),
    )
    monkeypatch.setitem(sys.modules, "sounddevice", fake_sd)

    hub = AudioHub(sample_rate=48000, frame_ms=20, post_unkey_mute_ms=0, use_sounddevice=True)
    rig = MockRigControl()
    arb = RadioArbiter("rig-sd", rig, beacon_holdoff_s=0.0)
    try:
        with arb.acquire("sd-tx", priority=TxPriority.INTERACTIVE, check_busy=False) as lease:
            hub.play_tx([0.2] * hub.frame_samples, 48000, lease, lead_ms=0, tail_ms=0, realtime=False)
        assert len(created) == 1
        assert created[0]["dtype"] == "float32"
        assert len(written) == 1
        assert isinstance(written[0], (bytes, bytearray))
        assert len(written[0]) == hub.frame_samples * 4
    finally:
        arb.close()
        hub.close()


def test_radio_arbiter_preempt_key_ptt_false_unkeys_and_qso_check_outside_cond() -> None:
    rig = MockRigControl()
    arb = RadioArbiter("rig-emg", rig, beacon_holdoff_s=0.0)
    try:
        low = arb.acquire("low", priority=TxPriority.INTERACTIVE, check_busy=False)
        assert rig.get_ptt() is True

        errors: list[BaseException] = []

        def emergency_tx() -> None:
            try:
                with arb.acquire(
                    "emg",
                    priority=TxPriority.EMERGENCY,
                    preempt=True,
                    key_ptt=False,
                    check_busy=False,
                ) as high:
                    assert low.cancelled.is_set()
                    assert arb.active_lease is high
                    assert rig.get_ptt() is False
            except BaseException as exc:
                errors.append(exc)

        t = threading.Thread(target=emergency_tx)
        t.start()
        t.join(timeout=2.0)
        assert not errors
        assert rig.get_ptt() is False

        # Verify _qso_checks run without holding arb._cond (another thread can acquire _cond)
        cond_free = threading.Event()

        def qso_check() -> bool:
            def probe() -> None:
                if arb._cond.acquire(blocking=False):
                    try:
                        cond_free.set()
                    finally:
                        arb._cond.release()

            t = threading.Thread(target=probe)
            t.start()
            t.join(timeout=1.0)
            return True

        arb.add_qso_check("ext", qso_check)
        with pytest.raises(BeaconSuppressedError):
            arb.acquire("bcn", priority=TxPriority.BEACON, check_busy=False)
        assert cond_free.is_set()
    finally:
        arb.close()


def test_rigctld_client_closes_socket_on_malformed_framing_preserves_on_rprt() -> None:
    mode_box = {"mode": "rprt_err", "conns": 0}

    class _FaultyHandler(socketserver.StreamRequestHandler):
        def handle(self) -> None:
            mode_box["conns"] += 1
            while True:
                raw = self.rfile.readline()
                if not raw:
                    return
                line = raw.decode("ascii", errors="replace").strip()
                m = mode_box["mode"]
                if m == "rprt_err":
                    resp = b"RPRT -4\n" if line == "f" else b"145050000\n"
                elif m == "bad_rprt":
                    resp = b"RPRT notanint\n"
                elif m == "non_rprt_set":
                    resp = b"145050000\n"
                elif m == "overflow":
                    resp = b"9" * 70000 + b"\n"
                else:
                    resp = b"145050000\n"
                self.wfile.write(resp)
                self.wfile.flush()

    class _Srv(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True

    srv = _Srv(("127.0.0.1", 0), _FaultyHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()

    client = RigctldClient("127.0.0.1", port, timeout=1.0)
    try:
        # Clean RPRT <err> keeps socket open
        client.connect()
        orig_sock = client._handle.sock
        with pytest.raises(RigError, match="RPRT -4"):
            client.get_freq()
        assert client.is_connected() is True
        assert client._handle.sock is orig_sock

        # Malformed RPRT closes socket
        mode_box["mode"] = "bad_rprt"
        with pytest.raises(RigError, match="Malformed RPRT"):
            client.get_freq()
        assert client.is_connected() is False
        assert client._handle.sock is None

        # Unexpected non-RPRT reply on set command closes socket
        mode_box["mode"] = "non_rprt_set"
        client.connect()
        with pytest.raises(RigError, match="Unexpected non-RPRT"):
            client.set_freq(145_000_000)
        assert client.is_connected() is False
        assert client._handle.sock is None

        # Line overflow closes socket and clears buffer
        mode_box["mode"] = "overflow"
        client.connect()
        with pytest.raises(RigError, match="maximum line length"):
            client.get_freq()
        assert client.is_connected() is False
        assert client._handle.sock is None
        assert len(client._rx_buf) == 0
    finally:
        client.close()
        srv.shutdown()
        srv.server_close()
