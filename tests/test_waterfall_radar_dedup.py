"""Tests for Store.is_deduped(), RelayEngine rate-limit preservation, FFT spectrum, and AudioHub."""

from __future__ import annotations

import base64
import math
import queue
import time
from typing import Any

import numpy as np
import pytest

from howlink.bus import EventBus
from howlink.models import (
    AdapterCapabilities,
    Direction,
    Envelope,
    EnvelopeKind,
    EnvelopeStatus,
    RegulatoryDomain,
    RelayRule,
    SendRequest,
    SendResult,
    new_id,
)
from howlink.plugins import AdapterContext, LinkAdapter
from howlink.radio import CANONICAL_RATE, compute_spectrum_64
from howlink.relay import ForwardPlanner, RelayEngine, make_origin_tag
from howlink.sandbox import create_sandbox
from howlink.store import Store


class _StubAdapter(LinkAdapter):
    def __init__(
        self,
        link_id: str,
        caps: AdapterCapabilities,
        *,
        kind: str = "dummy",
    ) -> None:
        ctx = AdapterContext(
            emit_rx=lambda env: None,
            update_status=lambda *a, **kw: None,
            store_artifact=lambda *a, **kw: None,  # type: ignore[arg-type]
            emit_peer=lambda peer: None,
            emit_link_state=lambda *a, **kw: None,
            emit_event=lambda *a, **kw: None,
        )
        super().__init__(link_id, {}, ctx)
        self._caps = caps
        self.kind = kind

    def start(self) -> None:
        return None

    def stop(self) -> None:
        return None

    def capabilities(self) -> AdapterCapabilities:
        return self._caps

    def send(self, req: SendRequest) -> SendResult:
        return SendResult(ok=True, transport_id=new_id(), status=EnvelopeStatus.SENT)


def test_store_is_deduped_and_relay_duplicates_preserve_rate_limit(
    store: Store, bus: EventBus
) -> None:
    # Direct Store.is_deduped() contract: read-only, respects TTL expiry.
    key = "rule-1:orig:deadbeef"
    assert store.is_deduped(key, now=1000.0) is False
    assert store.is_deduped(key, now=1000.0) is False
    assert store.check_and_mark_dedup(key, "rule-1", "env-0", ttl_s=30.0, now=1000.0) is True
    assert store.is_deduped(key, now=1015.0) is True
    assert store.is_deduped(key, now=1030.0) is False

    # RelayEngine rate-limit preservation: 20 duplicate RX messages must not
    # consume rate-limit tokens, leaving all 3 tokens for 3 subsequent unique messages.
    adapters: dict[str, LinkAdapter] = {
        "fldigi0": _StubAdapter(
            "fldigi0",
            AdapterCapabilities(
                kinds=frozenset({EnvelopeKind.TEXT}),
                max_text_bytes=4096,
                regulatory_domain=RegulatoryDomain.AMATEUR_PART97,
            ),
            kind="fldigi",
        ),
        "aprs0": _StubAdapter(
            "aprs0",
            AdapterCapabilities(
                kinds=frozenset({EnvelopeKind.TEXT}),
                max_text_bytes=67,
                regulatory_domain=RegulatoryDomain.AMATEUR_PART97,
            ),
            kind="aprs",
        ),
    }
    planner = ForwardPlanner(store, adapters.get)
    forwarded_texts: list[str] = []

    def send_fn(plan: Any, env: Envelope, rule: RelayRule) -> str:
        forwarded_texts.append(plan.text)
        return new_id()

    store.upsert_relay_rule(
        RelayRule(
            id="rule-dedup-rl",
            name="Fldigi to APRS dedup rate-limit",
            enabled=True,
            src_link_id="fldigi0",
            dst_link_id="aprs0",
            kinds=("text",),
            recipient_override="W1AW",
            max_hops=1,
            rate_limit_per_min=4,
        )
    )

    engine = RelayEngine(store, bus, planner, send_fn)

    def _rx_env(text: str, *, loop_tag: str = "") -> Envelope:
        return store.save_envelope(
            Envelope(
                id=new_id(),
                ts=time.time(),
                direction=Direction.RX,
                contact_id=None,
                sender="K1ABC",
                recipient="HOWL",
                link_id="fldigi0",
                link_kind="fldigi",
                mode="PSK31",
                kind=EnvelopeKind.TEXT,
                text=text,
                loop_tag=loop_tag,
                status=EnvelopeStatus.RX,
            )
        )

    # 1st unique message consumes 1/4 tokens (leaving 3 tokens).
    seed_env = _rx_env("Net check-in seed")
    seed_res = engine.process_envelope(seed_env)
    assert len(seed_res) == 1
    assert seed_res[0]["action"] == "forwarded"
    seed_origin = make_origin_tag(seed_env.id)

    # 20 duplicate RX messages (10 body duplicates + 10 origin duplicates).
    for i in range(10):
        dup_body_env = _rx_env(f"  net   CHECK-IN\tseed  ")
        r_body = engine.process_envelope(dup_body_env)
        assert r_body[0]["action"] == "blocked"
        assert r_body[0]["reason"] == "duplicate_body"

        dup_orig_env = _rx_env(
            f"Different body text #{i}", loop_tag=f"hl:{seed_origin}:0"
        )
        r_orig = engine.process_envelope(dup_orig_env)
        assert r_orig[0]["action"] == "blocked"
        assert r_orig[0]["reason"] == "duplicate_orig"

    # 3 subsequent unique messages must all forward cleanly using the 3 remaining tokens.
    for idx in range(1, 4):
        uniq_env = _rx_env(f"Unique relay payload #{idx}")
        res = engine.process_envelope(uniq_env)
        assert len(res) == 1
        assert res[0]["action"] == "forwarded"

    assert len(forwarded_texts) == 4

    # A 4th subsequent unique message hits the 4/min rate limit, confirming no extra tokens existed.
    extra_env = _rx_env("Unique relay payload #4")
    extra_res = engine.process_envelope(extra_env)
    assert extra_res[0]["action"] == "blocked"
    assert extra_res[0]["reason"] == "rate_limited"


@pytest.mark.parametrize("tone_hz", [1200.0, 1900.0])
def test_compute_spectrum_64_pure_sinusoid_48khz(tone_hz: float) -> None:
    sample_rate = CANONICAL_RATE  # 48000 Hz
    n_samples = 4800  # 100 ms -> > 512 * 6 samples after 6:1 decimation
    t = np.arange(n_samples, dtype=np.float64) / float(sample_rate)
    samples = (0.8 * np.sin(2.0 * math.pi * tone_hz * t)).astype(np.float32)

    spec = compute_spectrum_64(samples, sample_rate=sample_rate)
    assert spec["min_hz"] == 300.0
    assert spec["max_hz"] == 3000.0
    assert abs(spec["peak_hz"] - tone_hz) <= 40.0
    assert -6.0 <= spec["rms_db"] <= -4.0

    bins = list(base64.b64decode(spec["bins_b64"]))
    assert len(bins) == 64

    step_hz = (spec["max_hz"] - spec["min_hz"]) / 64.0
    expected_bin = int((tone_hz - spec["min_hz"]) / step_hz)
    peak_val = max(bins)
    max_bin = bins.index(peak_val)
    max_bin_center_hz = spec["min_hz"] + (max_bin + 0.5) * step_hz
    assert peak_val > 200
    assert abs(max_bin - expected_bin) <= 1
    assert abs(max_bin_center_hz - tone_hz) <= step_hz
    assert bins.count(peak_val) == 1


def test_audio_hub_emits_audio_spectrum_during_sandbox_sstv_loopback() -> None:
    core = create_sandbox(seed=42, auto_start=True)
    spec_q = core.bus.subscribe_queue(("audio.spectrum",), maxsize=256)
    try:
        # 1. Inject SSTV loopback via sandbox simulate("sstv_rx") -> SimAudioChannel -> AudioHub -> audio.spectrum
        sim_res = core.sandbox.simulate(
            "sstv_rx", mode="fastbw", blocking=True, label="SPEC"
        )
        assert sim_res["ok"] is True

        # 2. Also send a real SSTV frame through sstv0 -> AudioHub.play_tx -> SimAudioChannel loopback
        core.switch_rig_profile("20m_sstv")
        time.sleep(0.22)
        send_env = core.send_message(
            link_id="sstv0",
            kind=EnvelopeKind.IMAGE,
            text="RADAR",
            mode="fastbw",
        )
        assert send_env.status in (EnvelopeStatus.SENT, EnvelopeStatus.TX, EnvelopeStatus.QUEUED)

        events: list[dict[str, Any]] = []
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            try:
                ev = spec_q.get(timeout=0.1)
                events.append(ev.payload)
                if len(events) >= 2:
                    break
            except queue.Empty:
                if events:
                    break

        assert len(events) >= 1
        for payload in events:
            assert payload["rig_group"] == "rig0"
            assert payload["min_hz"] == 300.0
            assert payload["max_hz"] == 3000.0
            assert 900.0 <= payload["peak_hz"] <= 2500.0
            assert payload["rms_db"] > -80.0
            raw_bins = base64.b64decode(payload["bins_b64"])
            assert len(raw_bins) == 64
            assert max(raw_bins) > 0
    finally:
        core.stop()
