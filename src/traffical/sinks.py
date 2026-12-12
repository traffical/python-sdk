"""A batching sink for ``assignment_logger`` and ``event_logger``.

Both loggers run inline on the thread that called ``decide()`` or
``track_exposure()``, so a logger that makes a network call adds that call's
latency to every request. ``BatchingSink`` is a logger that only appends to a
bounded in-memory queue. A background thread hands the queued items to your
handler in batches::

    def send(rows: list[AssignmentLogEntry]) -> None:
        pipeline.write([row.to_row() for row in rows])

    sink = BatchingSink(send, batch_size=200)
    client = TrafficalClient(TrafficalClientOptions(..., assignment_logger=sink))
    ...
    client.close()
    sink.close()

The sink never raises into the caller and never blocks it. When the queue is
full the oldest item is dropped and counted. A handler that raises loses its
batch, which is counted and reported; retrying is the handler's job.
"""

from __future__ import annotations

import atexit
import contextlib
import threading
import time
import weakref
from collections import deque
from collections.abc import Callable
from typing import Generic, TypeVar

from traffical._fork import register_fork_aware
from traffical.diagnostics import ErrorCallback, ErrorReporter

T = TypeVar("T")

DEFAULT_SINK_BATCH_SIZE = 100
DEFAULT_SINK_FLUSH_INTERVAL_SECONDS = 1.0
DEFAULT_SINK_MAX_QUEUE_SIZE = 10_000
DEFAULT_SINK_CLOSE_TIMEOUT_SECONDS = 5.0
ATEXIT_CLOSE_TIMEOUT_SECONDS = 2.0


class BatchingSink(Generic[T]):
    """Queues items and delivers them to ``handler`` in batches from a daemon thread.

    Call the sink like a function to add an item, which makes it usable
    directly as ``assignment_logger`` or ``event_logger``. ``flush()``
    delivers what is queued on the calling thread, ``close()`` flushes and
    stops the thread. The sink is fork-aware: a forked child starts with an
    empty queue and its own thread.
    """

    def __init__(
        self,
        handler: Callable[[list[T]], None],
        *,
        batch_size: int = DEFAULT_SINK_BATCH_SIZE,
        flush_interval_seconds: float = DEFAULT_SINK_FLUSH_INTERVAL_SECONDS,
        max_queue_size: int = DEFAULT_SINK_MAX_QUEUE_SIZE,
        on_error: ErrorCallback | None = None,
        register_atexit: bool = True,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        if max_queue_size < 1:
            raise ValueError("max_queue_size must be positive")
        if not flush_interval_seconds > 0:
            raise ValueError("flush_interval_seconds must be positive")
        self._handler = handler
        self._batch_size = batch_size
        self._flush_interval = flush_interval_seconds
        self._max_queue_size = max_queue_size
        self._reporter = ErrorReporter(on_error)
        self._items: deque[T] = deque()
        self._lock = threading.Lock()
        self._flush_lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._closed = False
        self._dropped = 0
        self._failed = 0
        self._delivered = 0
        self._atexit_hook: Callable[[], None] | None = None
        register_fork_aware(self)
        if register_atexit:
            self_ref: weakref.ref[BatchingSink[T]] = weakref.ref(self)

            def _close_at_exit() -> None:
                sink = self_ref()
                if sink is not None:
                    sink.close(timeout=ATEXIT_CLOSE_TIMEOUT_SECONDS)

            atexit.register(_close_at_exit)
            self._atexit_hook = _close_at_exit

    def __call__(self, item: T) -> None:
        self.put(item)

    def put(self, item: T) -> None:
        """Queues one item. Never blocks and never raises."""
        try:
            if self._closed:
                return
            with self._lock:
                if len(self._items) >= self._max_queue_size:
                    self._items.popleft()
                    self._dropped += 1
                self._items.append(item)
                length = len(self._items)
            self._ensure_thread()
            if length >= self._batch_size:
                self._wake.set()
        except Exception as error:
            self._reporter.side_effect_error("sink.put", error)

    def flush(self, timeout: float | None = None) -> bool:
        """Delivers queued items on the calling thread; True if the queue ended empty."""
        if timeout is None:
            deadline = None
            self._flush_lock.acquire()
        else:
            deadline = time.monotonic() + timeout
            if not self._flush_lock.acquire(timeout=max(0.0, timeout)):
                return False
        try:
            return self._drain_locked(deadline)
        finally:
            self._flush_lock.release()

    def close(self, timeout: float | None = DEFAULT_SINK_CLOSE_TIMEOUT_SECONDS) -> None:
        """Flushes, then stops the background thread (idempotent)."""
        if self._closed:
            return
        self._closed = True
        if self._atexit_hook is not None:
            atexit.unregister(self._atexit_hook)
            self._atexit_hook = None
        deadline = None if timeout is None else time.monotonic() + timeout
        with contextlib.suppress(Exception):
            self.flush(timeout)
        self._stop.set()
        self._wake.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(None if deadline is None else max(0.0, deadline - time.monotonic()))
        self._thread = None

    @property
    def queue_size(self) -> int:
        with self._lock:
            return len(self._items)

    @property
    def dropped_count(self) -> int:
        """Items dropped because the queue was full."""
        with self._lock:
            return self._dropped

    @property
    def failed_count(self) -> int:
        """Items lost because the handler raised for their batch."""
        with self._lock:
            return self._failed

    @property
    def delivered_count(self) -> int:
        """Items the handler accepted."""
        with self._lock:
            return self._delivered

    def handle_fork(self) -> None:
        """Gives a forked child its own locks, an empty queue and no thread.

        Items queued before the fork stay with the parent, which delivers
        them. The thread restarts on the child's next ``put``.
        """
        stopped = self._stop.is_set()
        self._lock = threading.Lock()
        self._flush_lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        if stopped:
            self._stop.set()
        self._items = deque()
        self._thread = None
        self._reporter.handle_fork()

    def _ensure_thread(self) -> None:
        thread = self._thread
        if thread is not None and thread.is_alive():
            return
        with self._lock:
            thread = self._thread
            if (thread is not None and thread.is_alive()) or self._stop.is_set():
                return
            # The thread holds only a weak reference, so a sink that is dropped
            # without close() can be collected and its thread ends.
            self._thread = threading.Thread(
                target=_run,
                args=(weakref.ref(self), self._wake, self._stop, self._flush_interval),
                name="traffical-sink",
                daemon=True,
            )
            self._thread.start()

    def _take_batch(self) -> list[T]:
        with self._lock:
            count = min(self._batch_size, len(self._items))
            return [self._items.popleft() for _ in range(count)]

    def _drain_locked(self, deadline: float | None) -> bool:
        while True:
            if deadline is not None and time.monotonic() >= deadline:
                return self.queue_size == 0
            batch = self._take_batch()
            if not batch:
                return True
            try:
                self._handler(batch)
            except Exception as error:
                with self._lock:
                    self._failed += len(batch)
                self._reporter.side_effect_error("sink.handler", error)
            else:
                with self._lock:
                    self._delivered += len(batch)

    def _drain_in_background(self) -> None:
        with self._flush_lock:
            self._drain_locked(None)


def _run(
    sink_ref: weakref.ref[BatchingSink[T]],
    wake: threading.Event,
    stop: threading.Event,
    interval: float,
) -> None:
    while not stop.is_set():
        wake.wait(timeout=interval)
        wake.clear()
        sink = sink_ref()
        if sink is None:
            return
        # _drain_locked contains handler errors; this keeps the thread alive if
        # the reporting path itself fails.
        with contextlib.suppress(Exception):
            sink._drain_in_background()
        del sink
