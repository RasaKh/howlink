"""Unit and integration tests for models, store, bus, and relay modules."""

from __future__ import annotations

import hashlib
import os
import threading
import time
import uuid
from pathlib import Path
from typing import Any

import pytest

from howlink.bus import BusEvent, EventBus
from howlink.config import HowlinkConfig, StationConfig
from howlink.models import (
    AdapterCapabilities,
    Contact,
    ContactEndpoint,
    Direction,
    Envelope,
    EnvelopeKind,
    EnvelopeStatus,
    RegulatoryDomain,
    RelayRule,
    SendRequest,
    SendResult,
    _uuid7_fallback,
    compute_thread_key,
    new_id,
    normalize_address,
)
from howlink.plugins import AdapterContext, AdapterRegistry, LinkAdapter
from howlink.relay import ForwardPlanner, MAX_RELAY_HOPS_LIMIT, RelayEngine
from howlink.router import HowlinkCore
from howlink.store import ArtifactStore, Store


class _DummyAdapter(LinkAdapter):
    kind = "dummy"
    display_name = "Dummy"

    def __init__(
        self,
        link_id: str,
        caps: AdapterCapabilities,
        *,
        kind: str = "dummy",
        healthy: bool = True,
    ) -> None:
        ctx = AdapterContext(
            emit_rx=lambda e: None,
            update_status=lambda *a, **kw: None,
            store_artifact=lambda *a, **kw: None,  # type: ignore[return-value]
            emit_peer=lambda p: None,
            emit_link_state=lambda *a, **kw: None,
            emit_event=lambda *a, **kw: None,
        )
        super().__init__(link_id, {}, ctx)
        self.kind = kind  # type: ignore[misc]
        self._caps = caps
        self._healthy = healthy

    def start(self) -> None:
        pass

    def stop(self) -> None:
        pass

    def capabilities(self) -> AdapterCapabilities:
        return self._caps

    def send(self, req: SendRequest) -> SendResult:
        return SendResult(ok=True, transport_id=new_id(), status=EnvelopeStatus.SENT)

    def health(self) -> dict[str, Any]:
        return {"ok": self._healthy, "ready": self._healthy, "error": "" if self._healthy else "offline"}


# ---------------------------------------------------------------------------
# models.py
# ---------------------------------------------------------------------------


def test_uuidv7_monotonicity_and_format() -> None:
    ids = [new_id() for _ in range(500)]
    assert len(set(ids)) == 500
    for item in ids:
        parsed = uuid.UUID(item)
        assert parsed.version == 7
        assert parsed.variant == uuid.RFC_4122
    assert ids == sorted(ids)

    # Also verify pure-Python fallback monotonicity within the same millisecond.
    fb_ids = [_uuid7_fallback() for _ in range(500)]
    assert len(set(fb_ids)) == 500
    for item in fb_ids:
        parsed = uuid.UUID(item)
        assert parsed.version == 7
        assert parsed.variant == uuid.RFC_4122
    assert fb_ids == sorted(fb_ids)


def test_normalize_address_schemes() -> None:
    assert normalize_address("aprs", "k1abc-0") == "K1ABC"
    assert normalize_address("aprs", "aprs: w1aw-9 ") == "W1AW-9"
    assert normalize_address("meshtastic", "A1B2C3D4") == "!a1b2c3d4"
    assert normalize_address("meshtastic", "0xA1B2C3D4") == "!a1b2c3d4"
    assert normalize_address("meshtastic", "meshtastic:!DEADBEEF") == "!deadbeef"
    assert normalize_address("meshtastic", "broadcast") == "^all"
    assert normalize_address("meshtastic", "^ALL") == "^all"

    raw_lxmf = "<0123:4567:89AB:CDEF:0123:4567:89AB:CDEF>"
    assert normalize_address("lxmf", raw_lxmf) == "0123456789abcdef0123456789abcdef"
    assert normalize_address("crowcall", "  n0call   portable ") == "N0CALL PORTABLE"
    assert normalize_address("fldigi", "fldigi:k1abc") == "K1ABC"
    assert normalize_address("js8call", " w1aw ") == "W1AW"
    assert normalize_address("sstv", " k2xyz ") == "K2XYZ"
    assert normalize_address("pipe", "  worker-1  ") == "worker-1"
    assert normalize_address("aprs", "") == ""


def test_compute_thread_key() -> None:
    assert (
        compute_thread_key(Direction.RX, "c-123", "K1ABC", "W1AW", "aprs0", "aprs")
        == "contact:c-123"
    )
    assert (
        compute_thread_key(Direction.RX, None, "k1abc-0", "W1AW", "aprs0", "aprs")
        == "link:aprs0:K1ABC"
    )
    assert (
        compute_thread_key(Direction.TX, None, "W1AW", "0xA1B2C3D4", "mesh0", "meshtastic")
        == "link:mesh0:!a1b2c3d4"
    )
    assert (
        compute_thread_key(Direction.RX, None, "", "", "", "aprs")
        == "kind:aprs:*"
    )


# ---------------------------------------------------------------------------
# store.py & ArtifactStore
# ---------------------------------------------------------------------------


def test_store_sqlite_wal_and_fts5_search(store: Store) -> None:
    conn = store._conn()
    mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    assert str(mode).lower() == "wal"

    e1 = store.save_envelope(
        Envelope(
            id=new_id(),
            ts=100.0,
            direction=Direction.RX,
            contact_id=None,
            sender="K1ABC",
            recipient="HOWL",
            link_id="aprs0",
            link_kind="aprs",
            mode="APRS-KISS",
            kind=EnvelopeKind.TEXT,
            text="Emergency shelter open at Ridge Road",
            status=EnvelopeStatus.RX,
        )
    )
    e2 = store.save_envelope(
        Envelope(
            id=new_id(),
            ts=200.0,
            direction=Direction.TX,
            contact_id=None,
            sender="HOWL",
            recipient="W1AW",
            link_id="js8_0",
            link_kind="js8call",
            mode="NORMAL",
            kind=EnvelopeKind.TEXT,
            text="Weather report sunny 72F",
            status=EnvelopeStatus.SENT,
        )
    )
    e3 = store.save_envelope(
        Envelope(
            id=new_id(),
            ts=300.0,
            direction=Direction.RX,
            contact_id=None,
            sender="N0CALL",
            recipient="HOWL",
            link_id="aprs0",
            link_kind="aprs",
            mode="APRS-KISS",
            kind=EnvelopeKind.POSITION,
            text="42.3601, -71.0589",
            status=EnvelopeStatus.RX,
        )
    )

    hits = store.list_envelopes(search="shel")
    assert [h.id for h in hits] == [e1.id]

    sender_hits = store.list_envelopes(search="W1AW")
    assert [h.id for h in sender_hits] == [e2.id]

    # Updating text re-indexes via FTS5 update trigger.
    e2_updated = Envelope(
        id=e2.id,
        ts=e2.ts,
        direction=e2.direction,
        contact_id=e2.contact_id,
        sender=e2.sender,
        recipient=e2.recipient,
        link_id=e2.link_id,
        link_kind=e2.link_kind,
        mode=e2.mode,
        kind=e2.kind,
        text="Updated barometer 1013 hPa",
        status=e2.status,
    )
    store.save_envelope(e2_updated)
    assert store.list_envelopes(search="sunny") == []
    assert [h.id for h in store.list_envelopes(search="barometer")] == [e2.id]

    # Pagination via before_id & filters.
    page1 = store.list_envelopes(link_id="aprs0", limit=1)
    assert [h.id for h in page1] == [e3.id]
    page2 = store.list_envelopes(link_id="aprs0", before_id=e3.id, limit=5)
    assert [h.id for h in page2] == [e1.id]


def test_store_contact_endpoint_crud_and_retroactive_assign(store: Store) -> None:
    contact = store.upsert_contact(
        Contact(
            id="",
            display_name="Alice Ops",
            callsign="K1ABC",
            tags=["ares", "vhf"],
            endpoints=[
                ContactEndpoint(
                    id="",
                    contact_id="",
                    scheme="aprs",
                    address="k1abc-0",
                    priority=10,
                )
            ],
        )
    )
    assert contact.id
    assert len(contact.endpoints) == 1
    assert contact.endpoints[0].address == "K1ABC"

    fetched = store.get_contact(contact.id)
    assert fetched is not None
    assert fetched.display_name == "Alice Ops"
    assert store.resolve_contact_for_address("aprs", "K1ABC-0").id == contact.id  # type: ignore[union-attr]

    # Search contacts
    assert [c.id for c in store.list_contacts(search="ares")] == [contact.id]
    assert store.list_contacts(search="nonexistent") == []

    # Save unassigned envelopes before linking a Meshtastic endpoint
    rx_match = store.save_envelope(
        Envelope(
            id=new_id(),
            ts=10.0,
            direction=Direction.RX,
            contact_id=None,
            sender="!a1b2c3d4",
            recipient="^all",
            link_id="mesh0",
            link_kind="meshtastic",
            mode="ch0",
            kind=EnvelopeKind.TEXT,
            text="Inbound mesh check-in",
        )
    )
    tx_match = store.save_envelope(
        Envelope(
            id=new_id(),
            ts=20.0,
            direction=Direction.TX,
            contact_id=None,
            sender="!00000001",
            recipient="0xA1B2C3D4",
            link_id="mesh0",
            link_kind="meshtastic",
            mode="ch0",
            kind=EnvelopeKind.TEXT,
            text="Ack check-in",
        )
    )
    other_link = store.save_envelope(
        Envelope(
            id=new_id(),
            ts=30.0,
            direction=Direction.RX,
            contact_id=None,
            sender="!a1b2c3d4",
            recipient="^all",
            link_id="mesh1",
            link_kind="meshtastic",
            mode="ch0",
            kind=EnvelopeKind.TEXT,
            text="Different link",
        )
    )

    ep, attached_count = store.assign_contact_to_endpoint(
        contact.id,
        "meshtastic",
        "A1B2C3D4",
        link_id="mesh0",
        label="LoRa handheld",
        verified=True,
    )
    assert ep.address == "!a1b2c3d4"
    assert attached_count == 2

    rx_after = store.get_envelope(rx_match.id)
    tx_after = store.get_envelope(tx_match.id)
    other_after = store.get_envelope(other_link.id)
    assert rx_after is not None and rx_after.contact_id == contact.id
    assert rx_after.thread_key == f"contact:{contact.id}"
    assert tx_after is not None and tx_after.contact_id == contact.id
    assert tx_after.thread_key == f"contact:{contact.id}"
    assert other_after is not None and other_after.contact_id is None

    # Delete endpoint and contact; verify ON DELETE SET NULL on envelopes.
    assert store.delete_endpoint(ep.id) is True
    assert store.delete_contact(contact.id) is True
    assert store.get_contact(contact.id) is None
    rx_after_del = store.get_envelope(rx_match.id)
    assert rx_after_del is not None and rx_after_del.contact_id is None


def test_artifact_store_dedup_traversal_and_quota(tmp_path: Path) -> None:
    astore = ArtifactStore(tmp_path / "arts", max_artifact_bytes=128, max_total_bytes=180)
    payload = b"\x89PNG\r\n\x1a\n" + b"A" * 80
    art1 = astore.put(payload, orig_filename="../../evil/photo.png", kind=EnvelopeKind.IMAGE)
    art2 = astore.put(payload, orig_filename="copy.png", kind=EnvelopeKind.IMAGE)

    assert art1.sha256 == hashlib.sha256(payload).hexdigest()
    assert art1.sha256 == art2.sha256
    assert art1.rel_path == art2.rel_path
    assert art1.mime_type == "image/png"
    assert art1.orig_filename == "photo.png"
    assert astore.total_bytes() == len(payload)
    assert astore.read_bytes(art1.rel_path) == payload

    # Traversal and invalid paths rejected
    for bad in ("../etc/passwd", "/etc/passwd", "\\windows\\win.ini", "aa/../../bb", "", "a\x00b", "."):
        with pytest.raises(ValueError):
            astore.resolve_path(bad)

    # Single artifact size limit
    with pytest.raises(ValueError, match="exceeds limit"):
        astore.put(b"X" * 129, orig_filename="big.bin")

    # Total store quota limit enforced
    second = b"B" * 100  # 88 + 100 = 188 > 180
    with pytest.raises(ValueError, match="quota"):
        astore.put(second, orig_filename="second.bin")

    # Deleting frees space within quota
    assert astore.delete(art1.rel_path) is True
    assert astore.total_bytes() == 0
    art3 = astore.put(second, orig_filename="second.bin")
    assert astore.exists(art3.rel_path) is True


# ---------------------------------------------------------------------------
# bus.py
# ---------------------------------------------------------------------------


def test_event_bus_ring_replay_and_overflow_resync() -> None:
    eb = EventBus(ring_size=5, max_workers=2)
    try:
        for i in range(1, 9):
            eb.publish("envelope.rx", {"idx": i})

        assert eb.oldest_seq == 4
        assert eb.latest_seq == 8

        # Within ring window (oldest is 4, last_seq=3 is exact boundary -> no resync)
        evs_ok, resync_ok = eb.replay_since(3)
        assert resync_ok is False
        assert [e.seq for e in evs_ok] == [4, 5, 6, 7, 8]

        # Older than ring -> resync_required=True
        evs_old, resync_old = eb.replay_since(2)
        assert resync_old is True
        assert [e.seq for e in evs_old] == [4, 5, 6, 7, 8]

        # Slow bounded subscriber triggers system.resync_required on overflow
        slow_q = eb.subscribe_queue(("envelope.*",), maxsize=3)
        for i in range(10):
            eb.publish("envelope.rx", {"burst": i})

        assert slow_q.dropped_count > 0
        drained = []
        while not slow_q.empty():
            drained.append(slow_q.get_nowait())
        topics = [ev.topic for ev in drained]
        assert "system.resync_required" in topics
        resync_ev = next(ev for ev in drained if ev.topic == "system.resync_required")
        assert resync_ev.payload["reason"] == "queue_overflow"
        assert drained[-1].payload["burst"] == 9
    finally:
        eb.close()


def test_event_bus_executor_error_isolation() -> None:
    eb = EventBus(ring_size=16, max_workers=2)
    received: list[BusEvent] = []
    done = threading.Event()

    def bad_cb(ev: BusEvent) -> None:
        raise RuntimeError("subscriber crash")

    def good_cb(ev: BusEvent) -> None:
        received.append(ev)
        done.set()

    try:
        eb.subscribe(("test.*",), bad_cb, executor=True)
        eb.subscribe(("test.*",), good_cb, executor=True)
        eb.publish("test.ping", {"ok": True})
        assert done.wait(timeout=3.0)
        assert len(received) == 1
        assert received[0].payload["ok"] is True
    finally:
        eb.close()


# ---------------------------------------------------------------------------
# relay.py
# ---------------------------------------------------------------------------


def _make_adapters_map() -> dict[str, _DummyAdapter]:
    aprs = _DummyAdapter(
        "aprs0",
        AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.TEXT, EnvelopeKind.POSITION}),
            max_text_bytes=67,
            max_file_bytes=0,
            regulatory_domain=RegulatoryDomain.AMATEUR_PART97,
            encryption_active=False,
        ),
        kind="aprs",
    )
    fldigi = _DummyAdapter(
        "fldigi0",
        AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.TEXT, EnvelopeKind.FILE}),
            max_text_bytes=4096,
            max_file_bytes=1024,
            regulatory_domain=RegulatoryDomain.AMATEUR_PART97,
            encryption_active=False,
        ),
        kind="fldigi",
    )
    mesh = _DummyAdapter(
        "mesh0",
        AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.TEXT, EnvelopeKind.POSITION}),
            max_text_bytes=200,
            max_file_bytes=0,
            regulatory_domain=RegulatoryDomain.ISM_UNLICENSED,
            supports_encryption=True,
            encryption_active=True,
        ),
        kind="meshtastic",
    )
    lxmf = _DummyAdapter(
        "lxmf0",
        AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.TEXT, EnvelopeKind.FILE, EnvelopeKind.POSITION}),
            max_text_bytes=None,
            max_file_bytes=1024 * 1024,
            regulatory_domain=RegulatoryDomain.UNKNOWN,
            supports_encryption=True,
            encryption_active=True,
        ),
        kind="lxmf",
    )
    return {"aprs0": aprs, "fldigi0": fldigi, "mesh0": mesh, "lxmf0": lxmf}


def test_forward_planner_limits_utf8_truncation_and_part97(store: Store) -> None:
    adapters = _make_adapters_map()
    planner = ForwardPlanner(store, adapters.get)

    # 1. 50 KB file from unencrypted source -> 67 B APRS rejected (incompatible kind)
    #    and -> 1 KB fldigi rejected (artifact_too_large)
    art_50k = store.save_artifact(b"Z" * (50 * 1024), orig_filename="big.bin", kind=EnvelopeKind.FILE)
    file_env = store.save_envelope(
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
            kind=EnvelopeKind.FILE,
            text="50k payload",
            artifact_id=art_50k.id,
        )
    )
    plan_aprs = planner.plan(file_env, "aprs0", recipient="W1AW")
    assert plan_aprs.ok is False
    assert plan_aprs.blocked_reason == "incompatible_kind"

    plan_fldigi = planner.plan(file_env, "fldigi0", recipient="W1AW")
    assert plan_fldigi.ok is False
    assert plan_fldigi.blocked_reason == "artifact_too_large"

    # 2. UTF-8 truncation preview with loop tag reservation on 67 B APRS
    multi_text = "Alert 🚨 " + ("é" * 50)
    text_env = store.save_envelope(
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
            text=multi_text,
        )
    )
    plan_no_trunc = planner.plan(text_env, "aprs0", recipient="W1AW", truncate_text=False)
    assert plan_no_trunc.ok is False
    assert plan_no_trunc.blocked_reason == "text_too_large"

    plan_trunc = planner.plan(text_env, "aprs0", recipient="W1AW", truncate_text=True)
    assert plan_trunc.ok is True
    assert plan_trunc.truncated is True
    assert plan_trunc.byte_len <= 67
    assert len(plan_trunc.text.encode("utf-8")) <= 67
    assert plan_trunc.text.startswith(f"[{plan_trunc.loop_tag}] ")
    assert plan_trunc.text.endswith("...")

    # 3. Part-97 raw_encrypted hard block (cannot be overridden even with confirm)
    raw_enc_env = store.save_envelope(
        Envelope(
            id=new_id(),
            ts=time.time(),
            direction=Direction.RX,
            contact_id=None,
            sender="!a1b2c3d4",
            recipient="^all",
            link_id="mesh0",
            link_kind="meshtastic",
            mode="ch0",
            kind=EnvelopeKind.TEXT,
            text="<ciphertext>",
            raw_meta={"raw_encrypted": True},
        )
    )
    plan_raw = planner.plan(raw_enc_env, "aprs0", recipient="W1AW", confirm_declassify_to_amateur=True)
    assert plan_raw.ok is False
    assert plan_raw.blocked_reason == "part97_raw_encrypted"

    # 4. Part-97 encryption_active confirm gate
    mesh_env = store.save_envelope(
        Envelope(
            id=new_id(),
            ts=time.time(),
            direction=Direction.RX,
            contact_id=None,
            sender="!a1b2c3d4",
            recipient="^all",
            link_id="mesh0",
            link_kind="meshtastic",
            mode="ch0",
            kind=EnvelopeKind.TEXT,
            text="Plaintext over encrypted mesh",
        )
    )
    plan_gate = planner.plan(mesh_env, "aprs0", recipient="W1AW", confirm_declassify_to_amateur=False)
    assert plan_gate.ok is False
    assert plan_gate.requires_declassify_confirm is True
    assert plan_gate.blocked_reason == "part97_declassify_required"

    plan_confirmed = planner.plan(mesh_env, "aprs0", recipient="W1AW", confirm_declassify_to_amateur=True)
    assert plan_confirmed.ok is True
    assert any("declassified" in w for w in plan_confirmed.warnings)


def test_relay_engine_six_stage_pipeline_dedup_hops_and_ratelimit(
    store: Store, bus: EventBus
) -> None:
    adapters = _make_adapters_map()
    planner = ForwardPlanner(store, adapters.get)
    forwarded_plans: list[Any] = []

    def send_fn(plan, env, rule):
        forwarded_plans.append(plan)
        return new_id()

    # Rule 1: mesh0 -> aprs0 with default allow_encrypted_to_amateur=False
    rule_mesh_to_aprs = store.upsert_relay_rule(
        RelayRule(
            id="rule-mesh-aprs",
            name="Mesh to APRS",
            enabled=True,
            src_link_id="mesh0",
            dst_link_id="aprs0",
            kinds=("text",),
            recipient_override="W1AW",
            rate_limit_per_min=2,
        )
    )
    assert rule_mesh_to_aprs.allow_encrypted_to_amateur is False
    assert rule_mesh_to_aprs.max_hops == 1

    # Rule 2: fldigi0 -> aprs0 (unencrypted -> Part-97, rate_limit_per_min=2)
    rule_fldigi_to_aprs = store.upsert_relay_rule(
        RelayRule(
            id="rule-fldigi-aprs",
            name="Fldigi to APRS",
            enabled=True,
            src_link_id="fldigi0",
            dst_link_id="aprs0",
            kinds=("text",),
            recipient_override="W1AW",
            max_hops=1,
            rate_limit_per_min=2,
        )
    )

    engine = RelayEngine(store, bus, planner, send_fn)
    bus_q = bus.subscribe_queue(("relay.*",), maxsize=64)
    engine.start()
    try:
        # Encrypted-active mesh -> Part-97 blocked by default
        mesh_env = store.save_envelope(
            Envelope(
                id=new_id(),
                ts=time.time(),
                direction=Direction.RX,
                contact_id=None,
                sender="!a1b2c3d4",
                recipient="^all",
                link_id="mesh0",
                link_kind="meshtastic",
                mode="ch0",
                kind=EnvelopeKind.TEXT,
                text="Encrypted source text",
            )
        )
        res_mesh = engine.process_envelope(mesh_env)
        assert len(res_mesh) == 1
        assert res_mesh[0]["action"] == "blocked"
        assert res_mesh[0]["reason"] == "part97_declassify_required"

        # Hop limit check: incoming already at hop 1 -> max_hops=1 blocks hop 2
        hopped_env = store.save_envelope(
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
                text="[hl:deadbeef:1] Already relayed once",
            )
        )
        res_hop = engine.process_envelope(hopped_env)
        assert res_hop[0]["action"] == "blocked"
        assert res_hop[0]["reason"] == "max_hops_exceeded"

        # Fresh message 1 via EventBus envelope.rx -> forwarded
        e1 = store.save_envelope(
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
                text="Net check-in alpha",
            )
        )
        bus.publish("envelope.rx", {"envelope": e1})

        # Wait for executor to finish forwarding
        deadline = time.monotonic() + 3.0
        while len(forwarded_plans) < 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(forwarded_plans) == 1

        # Persistent dedup across a brand-new RelayEngine sharing the same Store
        engine2 = RelayEngine(store, bus, planner, send_fn)
        e1_dup = store.save_envelope(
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
                text="  net   check-in  ALPHA ",
            )
        )
        res_dup = engine2.process_envelope(e1_dup)
        assert res_dup[0]["action"] == "blocked"
        assert res_dup[0]["reason"] == "duplicate_body"

        # Second distinct message consumes 2nd token; third hits rate_limited
        e2 = store.save_envelope(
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
                text="Net check-in bravo",
            )
        )
        e3 = store.save_envelope(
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
                text="Net check-in charlie",
            )
        )
        assert engine.process_envelope(e2)[0]["action"] == "forwarded"
        res_rate = engine.process_envelope(e3)
        assert res_rate[0]["action"] == "blocked"
        assert res_rate[0]["reason"] == "rate_limited"

        # Verify persistent audit trail and bus events
        audits = store.list_relay_audit(rule_id=rule_fldigi_to_aprs.id)
        assert any(a["action"] == "forwarded" for a in audits)
        assert any(a["reason"] == "rate_limited" for a in audits)
        assert MAX_RELAY_HOPS_LIMIT == 3
        assert not bus_q.empty()
    finally:
        engine.stop()


def test_adapter_registry_builtins(registry: AdapterRegistry) -> None:
    avail = registry.available()
    for expected in ("aprs", "crowcall", "fldigi", "js8call", "lxmf", "meshtastic", "pipe", "sstv"):
        assert expected in avail


def test_historical_encryption_active_provenance_survives_toggle(tmp_path: Path) -> None:
    cfg = HowlinkConfig(
        data_dir=str(tmp_path),
        db_path=str(tmp_path / "prov.db"),
        station=StationConfig(
            callsign="W1HOW",
            ssid=7,
            grid="FN31pr",
            latitude=41.71478,
            longitude=-72.72726,
            licensed=True,
        ),
    )
    core = HowlinkCore(
        config=cfg,
        data_dir=tmp_path,
        db_path=tmp_path / "prov.db",
        station_callsign="W1HOW",
    )
    try:
        mesh_caps = AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.TEXT}),
            max_text_bytes=200,
            regulatory_domain=RegulatoryDomain.ISM_UNLICENSED,
            supports_encryption=True,
            encryption_active=True,
        )
        mesh_ctx = core.make_adapter_context("mesh0", "meshtastic")

        class _ToggleAdapter(LinkAdapter):
            kind = "meshtastic"
            display_name = "Toggle Mesh"

            def __init__(self, link_id: str, ctx: AdapterContext, caps: AdapterCapabilities) -> None:
                super().__init__(link_id, {}, ctx)
                self._caps = caps

            def start(self) -> None:
                pass

            def stop(self) -> None:
                pass

            def capabilities(self) -> AdapterCapabilities:
                return self._caps

            def send(self, req: SendRequest) -> SendResult:
                return SendResult(ok=True, transport_id=new_id(), status=EnvelopeStatus.SENT)

        mesh_adapter = _ToggleAdapter("mesh0", mesh_ctx, mesh_caps)
        aprs_adapter = _DummyAdapter(
            "aprs0",
            AdapterCapabilities(
                kinds=frozenset({EnvelopeKind.TEXT}),
                max_text_bytes=67,
                regulatory_domain=RegulatoryDomain.AMATEUR_PART97,
                encryption_active=False,
            ),
            kind="aprs",
        )
        core.register_adapter("mesh0", mesh_adapter)
        core.register_adapter("aprs0", aprs_adapter)

        station_snap = core.snapshot()["station"]
        assert station_snap["ssid"] == 7
        assert station_snap["latitude"] == pytest.approx(41.71478)
        assert station_snap["longitude"] == pytest.approx(-72.72726)

        rx_env = mesh_ctx.emit_rx(
            Envelope(
                id=new_id(),
                ts=time.time(),
                direction=Direction.RX,
                contact_id=None,
                sender="!a1b2c3d4",
                recipient="^all",
                link_id="mesh0",
                link_kind="meshtastic",
                mode="ch0",
                kind=EnvelopeKind.TEXT,
                text="Secret RX message",
                raw_meta={"encryption_active": False},
            )
        )
        tx_env = core.send_message(
            link_id="mesh0",
            recipient="!a1b2c3d4",
            kind=EnvelopeKind.TEXT,
            text="Secret TX message",
            raw_meta={"encryption_active": False},
        )
        assert rx_env.raw_meta["encryption_active"] is True
        assert tx_env.raw_meta["encryption_active"] is True

        # Disable encryption on source adapter; persisted provenance must still gate Part-97.
        mesh_adapter._caps = AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.TEXT}),
            max_text_bytes=200,
            regulatory_domain=RegulatoryDomain.ISM_UNLICENSED,
            supports_encryption=True,
            encryption_active=False,
        )
        for env in (core.store.get_envelope(rx_env.id), core.store.get_envelope(tx_env.id)):
            assert env is not None
            plan = core.planner.plan(env, "aprs0", recipient="W1AW")
            assert plan.ok is False
            assert plan.requires_declassify_confirm is True
            assert plan.blocked_reason == "part97_declassify_required"
    finally:
        core.stop()


def test_relay_rate_limit_and_plan_block_do_not_poison_dedup(
    store: Store, bus: EventBus
) -> None:
    adapters = _make_adapters_map()
    planner = ForwardPlanner(store, adapters.get)
    forwarded: list[str] = []

    def send_fn(plan, env, rule):
        forwarded.append(env.id)
        return new_id()

    rule = store.upsert_relay_rule(
        RelayRule(
            id="rule-rl-dedup",
            name="Rate limit dedup check",
            enabled=True,
            src_link_id="fldigi0",
            dst_link_id="aprs0",
            kinds=("text",),
            recipient_override="W1AW",
            rate_limit_per_min=1,
        )
    )
    engine = RelayEngine(store, bus, planner, send_fn)

    # 1. Plan-blocked message (adapter unhealthy) must not poison relay_dedup.
    adapters["aprs0"]._healthy = False
    e_unhealthy = store.save_envelope(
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
            text="Retry after recovery",
        )
    )
    blk_plan = engine.process_envelope(e_unhealthy)
    assert blk_plan[0]["action"] == "blocked"
    assert blk_plan[0]["reason"] == "adapter_not_ready"

    adapters["aprs0"]._healthy = True
    ok_after_recover = engine.process_envelope(e_unhealthy)
    assert ok_after_recover[0]["action"] == "forwarded"
    assert forwarded == [e_unhealthy.id]

    # 2. Rate-limited message (bucket now empty) must not poison relay_dedup.
    e_limited = store.save_envelope(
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
            text="Retry after rate limit",
        )
    )
    blk_rate = engine.process_envelope(e_limited)
    assert blk_rate[0]["action"] == "blocked"
    assert blk_rate[0]["reason"] == "rate_limited"

    # A fresh engine sharing the same Store simulates token refill while keeping relay_dedup.
    engine_refilled = RelayEngine(store, bus, planner, send_fn)
    ok_after_refill = engine_refilled.process_envelope(e_limited)
    assert ok_after_refill[0]["action"] == "forwarded"
    assert forwarded == [e_unhealthy.id, e_limited.id]

    # Subsequent replay on a refilled engine sharing the Store is still deduplicated.
    engine_dup_check = RelayEngine(store, bus, planner, send_fn)
    dup = engine_dup_check.process_envelope(e_limited)
    assert dup[0]["action"] == "blocked"
    assert dup[0]["reason"] in ("duplicate_orig", "duplicate_body")
    assert rule.id == dup[0]["rule_id"]
