"""Shared pytest fixtures and recording AdapterContext harness for HOWLINK tests."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from howlink.bus import EventBus
from howlink.models import Artifact, Envelope, EnvelopeKind, EnvelopeStatus, PeerInfo
from howlink.plugins import AdapterContext, AdapterRegistry
from howlink.store import ArtifactStore, Store


class RecordingHarness:
    """Thread-safe AdapterContext wrapper recording emitted RX, statuses, peers, and events."""

    def __init__(self, link_id: str, store: Store, radio_manager: Any = None) -> None:
        self.link_id = link_id
        self.store = store
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self.rx: list[Envelope] = []
        self.statuses: list[dict[str, Any]] = []
        self.peers: list[PeerInfo] = []
        self.link_states: list[dict[str, Any]] = []
        self.events: list[dict[str, Any]] = []

        self.ctx = AdapterContext(
            emit_rx=self._emit_rx,
            update_status=self._update_status,
            store_artifact=self._store_artifact,
            emit_peer=self._emit_peer,
            emit_link_state=self._emit_link_state,
            emit_event=self._emit_event,
            radio_manager=radio_manager,
        )

    def _emit_rx(self, env: Envelope) -> None:
        with self._cond:
            self.rx.append(env)
            self._cond.notify_all()

    def _update_status(
        self,
        envelope_id: str,
        status: EnvelopeStatus | str,
        *,
        detail: str = "",
        rf_meta: dict[str, Any] | None = None,
        raw_meta: dict[str, Any] | None = None,
    ) -> None:
        st = status if isinstance(status, EnvelopeStatus) else EnvelopeStatus(status)
        with self._cond:
            self.statuses.append(
                {
                    "envelope_id": envelope_id,
                    "status": st,
                    "detail": detail,
                    "rf_meta": dict(rf_meta or {}),
                    "raw_meta": dict(raw_meta or {}),
                }
            )
            self._cond.notify_all()

    def _store_artifact(
        self,
        data: bytes,
        kind: str = "file",
        mime_type: str = "",
        orig_filename: str = "",
        meta: dict[str, Any] | None = None,
    ) -> Artifact:
        return self.store.save_artifact(
            data,
            orig_filename=orig_filename,
            mime_type=mime_type,
            kind=EnvelopeKind(kind),
            meta=meta,
        )

    def _emit_peer(self, peer: PeerInfo) -> None:
        with self._cond:
            self.peers.append(peer)
            self._cond.notify_all()

    def _emit_link_state(
        self,
        status: str,
        *,
        mode: str = "",
        detail: str = "",
        metrics: dict[str, Any] | None = None,
    ) -> None:
        with self._cond:
            self.link_states.append(
                {
                    "link_id": self.link_id,
                    "status": status,
                    "mode": mode,
                    "detail": detail,
                    "metrics": dict(metrics or {}),
                }
            )
            self._cond.notify_all()

    def _emit_event(self, event_type: str, payload: dict[str, Any] | None = None) -> None:
        with self._cond:
            self.events.append({"type": event_type, "payload": dict(payload or {})})
            self._cond.notify_all()

    def wait_until(self, predicate: Callable[[], bool], timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._cond:
            while not predicate():
                rem = deadline - time.monotonic()
                if rem <= 0.0:
                    return False
                self._cond.wait(timeout=rem)
            return True


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    d = tmp_path / "howlink_data"
    d.mkdir(parents=True, exist_ok=True)
    return d


@pytest.fixture
def artifact_store(data_dir: Path) -> ArtifactStore:
    return ArtifactStore(data_dir / "artifacts")


@pytest.fixture
def store(data_dir: Path, artifact_store: ArtifactStore) -> Iterator[Store]:
    st = Store(data_dir / "howlink.db", artifact_store)
    try:
        yield st
    finally:
        st.close()


@pytest.fixture
def bus() -> Iterator[EventBus]:
    eb = EventBus(ring_size=64, max_workers=2)
    try:
        yield eb
    finally:
        eb.close()


@pytest.fixture
def registry() -> AdapterRegistry:
    return AdapterRegistry()


@pytest.fixture
def make_harness(store: Store) -> Callable[..., RecordingHarness]:
    def _factory(link_id: str = "test-link", radio_manager: Any = None) -> RecordingHarness:
        return RecordingHarness(link_id=link_id, store=store, radio_manager=radio_manager)

    return _factory
