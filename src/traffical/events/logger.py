"""Cloud event pipeline facades: queue + flusher lifecycle for both clients.

BYO assignment logging lives in :mod:`traffical.events.assignments` and is
invoked by the clients themselves (per-layer entries on every decide()/
track_exposure()); the pipeline only handles cloud delivery.
``disable_cloud_events=True`` turns off the HTTP pipeline entirely.
"""

from __future__ import annotations

import atexit
import contextlib
import logging
import weakref
from collections.abc import Callable

import httpx

from traffical.diagnostics import ErrorReporter
from traffical.events.flusher import (
    DEFAULT_BACKOFF_BASE,
    DEFAULT_BATCH_SIZE,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_MAX_RETRIES,
    DEFAULT_REQUEST_TIMEOUT,
    AsyncEventFlusher,
    EventFlusher,
)
from traffical.events.queue import DEFAULT_MAX_QUEUE_SIZE, Event, EventQueue

logger = logging.getLogger("traffical.events")

ATEXIT_FLUSH_TIMEOUT = 2.0


class EventPipeline:
    """Sync pipeline: bounded queue + background thread flusher + atexit hook.

    The atexit hook and GC finalizer hold only weak references, so a pipeline
    dropped without ``close()`` stays collectable and its flusher thread is
    stopped by the finalizer instead of leaking for the process lifetime.
    """

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        batch_size: int = DEFAULT_BATCH_SIZE,
        flush_interval: float = DEFAULT_FLUSH_INTERVAL,
        max_queue_size: int = DEFAULT_MAX_QUEUE_SIZE,
        max_retries: int = DEFAULT_MAX_RETRIES,
        backoff_base: float = DEFAULT_BACKOFF_BASE,
        request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
        transport: httpx.BaseTransport | None = None,
        disable_cloud_events: bool = False,
        register_atexit: bool = True,
        reporter: ErrorReporter | None = None,
    ) -> None:
        self._cloud_enabled = not disable_cloud_events
        self._queue = EventQueue(max_queue_size)
        self._flusher: EventFlusher | None = None
        self._finalizer: weakref.finalize[[EventFlusher], EventPipeline] | None = None
        if self._cloud_enabled:
            self._flusher = EventFlusher(
                self._queue,
                base_url=base_url,
                api_key=api_key,
                batch_size=batch_size,
                flush_interval=flush_interval,
                max_retries=max_retries,
                backoff_base=backoff_base,
                request_timeout=request_timeout,
                transport=transport,
                reporter=reporter,
            )
            self._flusher.start()
            self._finalizer = weakref.finalize(self, _shutdown_flusher, self._flusher)
        self._closed = False
        self._atexit_hook: Callable[[], None] | None = None
        if register_atexit:
            self_ref: weakref.ref[EventPipeline] = weakref.ref(self)

            def _atexit_hook() -> None:
                pipeline = self_ref()
                if pipeline is not None:
                    with contextlib.suppress(Exception):
                        pipeline.close(timeout=ATEXIT_FLUSH_TIMEOUT)

            atexit.register(_atexit_hook)
            self._atexit_hook = _atexit_hook

    def emit(self, event: Event) -> None:
        """Enqueues an event for cloud delivery (restarting the flusher if needed)."""
        if self._closed:
            return
        if self._flusher is None or self._flusher.disabled:
            return
        self._flusher.ensure_alive()
        self._flusher.notify(self._queue.push(event))

    def flush(self, timeout: float | None = None) -> bool:
        """Blocking flush; True if the queue ended empty within the timeout."""
        if self._flusher is None:
            return True
        return self._flusher.flush(timeout)

    def close(self, timeout: float | None = None) -> None:
        """Flushes, stops the flusher and unregisters the atexit hook."""
        if self._closed:
            return
        self._closed = True
        if self._atexit_hook is not None:
            atexit.unregister(self._atexit_hook)
            self._atexit_hook = None
        if self._finalizer is not None:
            self._finalizer.detach()
            self._finalizer = None
        if self._flusher is not None:
            self._flusher.close(timeout)

    @property
    def queue_size(self) -> int:
        return len(self._queue)

    @property
    def dropped_count(self) -> int:
        return self._queue.dropped_count

    @property
    def rejected_count(self) -> int:
        """Events dropped because they could not be serialized or were refused."""
        return self._flusher.rejected_count if self._flusher is not None else 0

    @property
    def delivery_disabled(self) -> bool:
        """True when cloud delivery is off (option or 401)."""
        return self._flusher is None or self._flusher.disabled


def _shutdown_flusher(flusher: EventFlusher) -> None:
    """GC finalizer for unclosed pipelines: stop the thread without blocking."""
    with contextlib.suppress(Exception):
        flusher.close(timeout=0.0)


class AsyncEventPipeline:
    """Asyncio pipeline: same seam, asyncio flusher; no atexit (loop is gone then)."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        batch_size: int = DEFAULT_BATCH_SIZE,
        flush_interval: float = DEFAULT_FLUSH_INTERVAL,
        max_queue_size: int = DEFAULT_MAX_QUEUE_SIZE,
        max_retries: int = DEFAULT_MAX_RETRIES,
        backoff_base: float = DEFAULT_BACKOFF_BASE,
        request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
        transport: httpx.AsyncBaseTransport | None = None,
        disable_cloud_events: bool = False,
        reporter: ErrorReporter | None = None,
    ) -> None:
        self._queue = EventQueue(max_queue_size)
        self._flusher: AsyncEventFlusher | None = None
        if not disable_cloud_events:
            self._flusher = AsyncEventFlusher(
                self._queue,
                base_url=base_url,
                api_key=api_key,
                batch_size=batch_size,
                flush_interval=flush_interval,
                max_retries=max_retries,
                backoff_base=backoff_base,
                request_timeout=request_timeout,
                transport=transport,
                reporter=reporter,
            )
        self._closed = False

    def emit(self, event: Event) -> None:
        """Sync emit: enqueue for cloud delivery; (re)starts the flusher task lazily."""
        if self._closed:
            return
        if self._flusher is None or self._flusher.disabled:
            return
        with contextlib.suppress(RuntimeError):
            self._flusher.start()
        self._flusher.notify(self._queue.push(event))

    async def flush(self, timeout: float | None = None) -> bool:
        if self._flusher is None:
            return True
        return await self._flusher.flush(timeout)

    async def close(self, timeout: float | None = None) -> None:
        if self._closed:
            return
        self._closed = True
        if self._flusher is not None:
            await self._flusher.close(timeout)

    @property
    def queue_size(self) -> int:
        return len(self._queue)

    @property
    def dropped_count(self) -> int:
        return self._queue.dropped_count

    @property
    def rejected_count(self) -> int:
        return self._flusher.rejected_count if self._flusher is not None else 0

    @property
    def delivery_disabled(self) -> bool:
        return self._flusher is None or self._flusher.disabled
