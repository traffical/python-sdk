"""Bounded, thread-safe in-memory event queue with a drop-oldest policy."""

from __future__ import annotations

import threading
from collections import deque
from collections.abc import Callable, Sequence
from typing import Any

Event = dict[str, Any]
EventLogger = Callable[[Event], None]

DEFAULT_MAX_QUEUE_SIZE = 1000


class EventQueue:
    """FIFO queue bounded at ``max_size``; overflow drops the oldest event."""

    def __init__(self, max_size: int = DEFAULT_MAX_QUEUE_SIZE) -> None:
        if max_size <= 0:
            raise ValueError("max_size must be positive")
        self._max_size = max_size
        self._items: deque[Event] = deque()
        self._lock = threading.Lock()
        self._dropped = 0

    def push(self, event: Event) -> int:
        """Appends an event and returns the new queue length."""
        with self._lock:
            if len(self._items) >= self._max_size:
                self._items.popleft()
                self._dropped += 1
            self._items.append(event)
            return len(self._items)

    def drain(self, max_items: int | None = None) -> list[Event]:
        """Atomically removes and returns up to ``max_items`` events (all if None)."""
        with self._lock:
            count = len(self._items) if max_items is None else min(max_items, len(self._items))
            return [self._items.popleft() for _ in range(count)]

    def requeue_front(self, events: Sequence[Event]) -> None:
        """Puts failed events back at the front; overflow drops the oldest."""
        with self._lock:
            self._items.extendleft(reversed(events))
            while len(self._items) > self._max_size:
                self._items.popleft()
                self._dropped += 1

    def handle_fork(self) -> None:
        """Re-arms the lock in a forked child and empties the queue.

        An inherited lock may be held by a thread that does not exist in the
        child. The queued events belong to the parent process, which still
        delivers them.
        """
        self._lock = threading.Lock()
        self._items = deque()

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)

    @property
    def max_size(self) -> int:
        return self._max_size

    @property
    def dropped_count(self) -> int:
        """Number of events dropped due to the size bound."""
        with self._lock:
            return self._dropped
