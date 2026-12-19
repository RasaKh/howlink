"""Thread-safe in-process event bus with replay ring buffer and bounded queues."""

from __future__ import annotations

import fnmatch
import logging
import queue
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable

from .models import new_id

logger = logging.getLogger(__name__)


def _topic_matches(patterns: tuple[str, ...], topic: str) -> bool:
    for pat in patterns:
        if pat == "*" or pat == topic or fnmatch.fnmatchcase(topic, pat):
            return True
    return False


@dataclass(slots=True)
class BusEvent:
    seq: int
    ts: float
    topic: str
    payload: dict[str, Any] = field(default_factory=dict)
    source: str = "core"

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "ts": self.ts,
            "topic": self.topic,
            "payload": self.payload,
            "source": self.source,
        }


class EventQueue(queue.Queue[BusEvent]):
    """Bounded subscriber queue with metadata and unsubscribe handle."""

    def __init__(
        self,
        bus: EventBus,
        sub_id: str,
        patterns: tuple[str, ...],
        maxsize: int,
    ) -> None:
        super().__init__(maxsize=maxsize)
        self._bus = bus
        self.id = sub_id
        self.patterns = patterns
        self.dropped_count = 0

    def close(self) -> None:
        self._bus.unsubscribe(self.id)


@dataclass(slots=True)
class _CallbackSub:
    sub_id: str
    patterns: tuple[str, ...]
    callback: Callable[[BusEvent], Any]
    use_executor: bool


class EventBus:
    """Thread-safe pub/sub event bus with monotonic seq and Last-Event-ID replay."""

    def __init__(self, ring_size: int = 512, max_workers: int = 4) -> None:
        self._lock = threading.RLock()
        self._seq = 0
        self._ring: deque[BusEvent] = deque(maxlen=max(1, int(ring_size)))
        self._queues: dict[str, EventQueue] = {}
        self._callbacks: dict[str, _CallbackSub] = {}
        self._executor = ThreadPoolExecutor(
            max_workers=max(1, int(max_workers)),
            thread_name_prefix="howlink-bus",
        )
        self._closed = False

    @property
    def latest_seq(self) -> int:
        with self._lock:
            return self._seq

    @property
    def oldest_seq(self) -> int:
        with self._lock:
            if not self._ring:
                return 0
            return self._ring[0].seq

    def since_seq(self, last_seq: int) -> list[BusEvent]:
        """Return buffered events with seq > last_seq."""
        with self._lock:
            return [ev for ev in self._ring if ev.seq > last_seq]

    def replay_since(self, last_seq: int) -> tuple[list[BusEvent], bool]:
        """Return (events, resync_required) when replaying from an SSE Last-Event-ID."""
        with self._lock:
            if not self._ring:
                return [], False
            oldest = self._ring[0].seq
            resync = last_seq < (oldest - 1)
            events = [ev for ev in self._ring if ev.seq > last_seq]
            return events, resync

    def subscribe_queue(
        self,
        patterns: tuple[str, ...] | list[str] = ("*",),
        maxsize: int = 256,
    ) -> EventQueue:
        pat_tuple = tuple(patterns) if patterns else ("*",)
        sub_id = new_id()
        eq = EventQueue(self, sub_id, pat_tuple, maxsize=max(1, int(maxsize)))
        with self._lock:
            if self._closed:
                raise RuntimeError("EventBus is closed")
            self._queues[sub_id] = eq
        return eq

    def subscribe(
        self,
        patterns: tuple[str, ...] | list[str],
        callback: Callable[[BusEvent], Any],
        executor: bool = True,
    ) -> str:
        pat_tuple = tuple(patterns) if patterns else ("*",)
        sub_id = new_id()
        sub = _CallbackSub(
            sub_id=sub_id,
            patterns=pat_tuple,
            callback=callback,
            use_executor=bool(executor),
        )
        with self._lock:
            if self._closed:
                raise RuntimeError("EventBus is closed")
            self._callbacks[sub_id] = sub
        return sub_id

    def unsubscribe(self, sub_or_id: str | EventQueue) -> bool:
        sub_id = sub_or_id.id if isinstance(sub_or_id, EventQueue) else sub_or_id
        with self._lock:
            removed_q = self._queues.pop(sub_id, None) is not None
            removed_cb = self._callbacks.pop(sub_id, None) is not None
            return removed_q or removed_cb

    @staticmethod
    def _enqueue_event(eq: EventQueue, event: BusEvent) -> None:
        try:
            eq.put_nowait(event)
            return
        except queue.Full:
            pass

        dropped_seq = event.seq
        try:
            dropped = eq.get_nowait()
            dropped_seq = dropped.seq
            eq.dropped_count += 1
        except queue.Empty:
            pass

        if eq.maxsize >= 2:
            # Make room for both the resync hint and the newest event.
            try:
                eq.get_nowait()
                eq.dropped_count += 1
            except queue.Empty:
                pass
            hint = BusEvent(
                seq=event.seq,
                ts=event.ts,
                topic="system.resync_required",
                payload={
                    "reason": "queue_overflow",
                    "dropped_seq": dropped_seq,
                    "current_seq": event.seq,
                    "dropped_count": eq.dropped_count,
                },
                source="bus",
            )
            try:
                eq.put_nowait(hint)
            except queue.Full:
                pass

        try:
            eq.put_nowait(event)
        except queue.Full:
            eq.dropped_count += 1

    @staticmethod
    def _run_callback(cb: Callable[[BusEvent], Any], event: BusEvent) -> None:
        try:
            cb(event)
        except Exception:
            logger.exception(
                "EventBus subscriber raised on topic=%s seq=%d",
                event.topic,
                event.seq,
            )

    def publish(
        self,
        topic: str,
        payload: dict[str, Any] | None = None,
        source: str = "core",
    ) -> BusEvent:
        inline_cbs: list[Callable[[BusEvent], Any]] = []
        with self._lock:
            if self._closed:
                raise RuntimeError("EventBus is closed")
            self._seq += 1
            event = BusEvent(
                seq=self._seq,
                ts=time.time(),
                topic=topic,
                payload=dict(payload) if payload is not None else {},
                source=source,
            )
            self._ring.append(event)

            for eq in list(self._queues.values()):
                if _topic_matches(eq.patterns, topic):
                    self._enqueue_event(eq, event)

            for sub in list(self._callbacks.values()):
                if not _topic_matches(sub.patterns, topic):
                    continue
                if sub.use_executor:
                    self._executor.submit(self._run_callback, sub.callback, event)
                else:
                    inline_cbs.append(sub.callback)

        for cb in inline_cbs:
            self._run_callback(cb, event)
        return event

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._queues.clear()
            self._callbacks.clear()
        self._executor.shutdown(wait=True)
