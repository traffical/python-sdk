"""Background flushers for the batch ``POST /v1/events/batch`` contract.

Both variants drain the shared :class:`EventQueue` in batches, triggered by
batch size or interval. Batches are plain JSON ``{"events": [...]}`` with
``Content-Type``/``Authorization`` headers, matching the JS and PHP reference
SDKs. Retryable failures (network, 408, 429, 5xx) are retried with exponential
backoff, then re-queued; any other 4xx drops the batch, and a 401 disables
delivery for the lifetime of the flusher with a single loud log. Background
workers never die: flush errors are logged, non-finite numbers are written as
``null``, unserializable properties are coerced via ``str()``, and the thread
flusher is fork-aware (an ``os.register_at_fork`` hook gives the child its own
locks, HTTP client and an empty queue; the thread restarts lazily on the next
emit).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import threading
import time
from collections.abc import Sequence

import httpx

from traffical._fork import register_fork_aware
from traffical.diagnostics import ErrorReporter
from traffical.events.jsonsafe import json_safe
from traffical.events.queue import Event, EventQueue

DEFAULT_BATCH_SIZE = 10
DEFAULT_FLUSH_INTERVAL = 30.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_BASE = 0.5
DEFAULT_REQUEST_TIMEOUT = 10.0

EVENTS_BATCH_PATH = "/v1/events/batch"

logger = logging.getLogger("traffical.events")


def _dumps(payload: object) -> str:
    return json.dumps(payload, separators=(",", ":"), default=str, allow_nan=False)


def encode_batch(events: Sequence[Event]) -> bytes:
    """Plain-JSON batch body.

    Non-finite numbers are written as ``null`` and non-JSON property values
    are coerced via str(), so the body is valid for a strict JSON parser.
    """
    payload = {"events": list(events)}
    try:
        body = _dumps(payload)
    except ValueError:
        # A non-finite float or a circular reference; rewrite, then encode.
        body = _dumps(json_safe(payload))
    return body.encode("utf-8")


def encode_batch_tolerant(events: Sequence[Event]) -> tuple[bytes | None, int]:
    """(body, dropped): encodes the batch, leaving out events that cannot be encoded."""
    try:
        return encode_batch(events), 0
    except Exception:
        kept: list[Event] = []
        for event in events:
            try:
                encode_batch([event])
            except Exception:
                continue
            kept.append(event)
        dropped = len(events) - len(kept)
        if not kept:
            return None, dropped
        return encode_batch(kept), dropped


def batch_headers(api_key: str) -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {api_key}",
    }


def events_batch_url(base_url: str) -> str:
    return base_url.rstrip("/") + EVENTS_BATCH_PATH


def backoff_delay(attempt: int, base: float) -> float:
    """Exponential backoff delay before retry ``attempt`` (1-based)."""
    return base * float(2 ** (attempt - 1))


def _is_retryable(status: int) -> bool:
    return status in (408, 429) or status >= 500


class _DeliveryLog:
    """Counts undeliverable events and rate limits the warnings about them."""

    def __init__(self, reporter: ErrorReporter | None) -> None:
        self._reporter = reporter
        self.rejected_count = 0

    def warn(self, tag: str, message: str) -> None:
        if self._reporter is not None:
            self._reporter.warn(tag, message)
        else:
            logger.warning("Traffical %s: %s", tag, message)

    def unserializable(self, count: int) -> None:
        self.rejected_count += count
        self.warn("events.encode", f"dropped {count} events that could not be serialized")

    def rejected(self, status: int, count: int) -> None:
        self.rejected_count += count
        self.warn("events.delivery", f"batch rejected with HTTP {status}; dropped {count} events")

    def requeued(self, attempts: int, count: int) -> None:
        self.warn(
            "events.delivery", f"batch failed after {attempts} attempts; {count} events re-queued"
        )

    def flush_failed(self, error: Exception) -> None:
        if self._reporter is not None:
            self._reporter.side_effect_error("events.flush", error)
        else:
            logger.warning("Traffical event flush failed; flusher keeps running", exc_info=error)


class EventFlusher:
    """Thread-based flusher; the background thread is a daemon and never raises."""

    def __init__(
        self,
        queue: EventQueue,
        *,
        base_url: str,
        api_key: str,
        batch_size: int = DEFAULT_BATCH_SIZE,
        flush_interval: float = DEFAULT_FLUSH_INTERVAL,
        max_retries: int = DEFAULT_MAX_RETRIES,
        backoff_base: float = DEFAULT_BACKOFF_BASE,
        request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
        transport: httpx.BaseTransport | None = None,
        reporter: ErrorReporter | None = None,
    ) -> None:
        self._queue = queue
        self._url = events_batch_url(base_url)
        self._api_key = api_key
        self._batch_size = batch_size
        self._flush_interval = flush_interval
        self._max_retries = max_retries
        self._backoff_base = backoff_base
        self._transport = transport
        self._request_timeout = request_timeout
        self._log = _DeliveryLog(reporter)
        self._client = httpx.Client(transport=transport, timeout=request_timeout)
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._flush_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._disabled = False

    @property
    def disabled(self) -> bool:
        """True once a 401 permanently disabled delivery."""
        return self._disabled

    @property
    def rejected_count(self) -> int:
        """Events dropped because they could not be serialized or were refused."""
        return self._log.rejected_count

    def start(self) -> None:
        if self._stop.is_set():
            return
        with self._state_lock:
            thread = self._thread
            if thread is not None and thread.is_alive():
                return
            self._thread = threading.Thread(
                target=self._run, name="traffical-event-flusher", daemon=True
            )
            self._thread.start()
        register_fork_aware(self)

    def ensure_alive(self) -> None:
        """Cheap per-emit liveness check: restarts the thread after a fork or crash."""
        thread = self._thread
        if thread is None or not thread.is_alive():
            self.start()

    def handle_fork(self) -> None:
        """Gives a forked child its own locks, HTTP client and an empty queue.

        The inherited client holds connections the parent still uses, so it is
        abandoned without being closed. Events queued before the fork stay with
        the parent, which delivers them; the child starts empty so they are not
        sent twice. The thread restarts lazily on the next emit.
        """
        stopped = self._stop.is_set()
        self._wake = threading.Event()
        self._stop = threading.Event()
        if stopped:
            self._stop.set()
        self._flush_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._thread = None
        self._client = httpx.Client(transport=self._transport, timeout=self._request_timeout)
        self._queue.handle_fork()

    def notify(self, queue_length: int) -> None:
        """Wakes the background thread when the batch-size trigger is reached."""
        if queue_length >= self._batch_size:
            self._wake.set()

    def flush(self, timeout: float | None = None) -> bool:
        """Drains and sends all queued events inline; True if the queue ends empty."""
        deadline = None if timeout is None else time.monotonic() + timeout
        if deadline is None:
            self._flush_lock.acquire()
        elif not self._flush_lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
            return False
        try:
            return self._drain_locked(deadline)
        finally:
            self._flush_lock.release()

    def close(self, timeout: float | None = None) -> bool:
        """Flushes, then stops the background thread and closes the HTTP client."""
        ok = self.flush(timeout)
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0 if timeout is None else timeout)
            self._thread = None
        self._client.close()
        return ok

    def _run(self) -> None:
        while not self._stop.is_set():
            self._wake.wait(timeout=self._flush_interval)
            self._wake.clear()
            if self._stop.is_set():
                break
            try:
                with self._flush_lock:
                    self._drain_locked(None)
            except Exception as error:
                self._log.flush_failed(error)

    def _drain_locked(self, deadline: float | None) -> bool:
        while not self._disabled:
            batch = self._queue.drain(self._batch_size)
            if not batch:
                return True
            if not self._send_batch(batch, deadline):
                return False
        return True

    def _send_batch(self, batch: list[Event], deadline: float | None) -> bool:
        content, unserializable = encode_batch_tolerant(batch)
        if unserializable:
            self._log.unserializable(unserializable)
        if content is None:
            return True
        headers = batch_headers(self._api_key)
        for attempt in range(self._max_retries + 1):
            if attempt > 0:
                delay = backoff_delay(attempt, self._backoff_base)
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    delay = min(delay, remaining)
                if self._stop.wait(timeout=delay):
                    break
            try:
                response = self._client.post(self._url, content=content, headers=headers)
            except httpx.HTTPError as exc:
                logger.debug("Traffical event batch attempt %d failed: %s", attempt + 1, exc)
                continue
            status = response.status_code
            if 200 <= status < 300:
                return True
            if status == 401:
                self._disable(len(batch) - unserializable)
                return True
            if not _is_retryable(status):
                self._log.rejected(status, len(batch) - unserializable)
                return True
            logger.debug("Traffical event batch attempt %d got HTTP %d", attempt + 1, status)
        self._queue.requeue_front(batch)
        self._log.requeued(self._max_retries + 1, len(batch))
        return False

    def _disable(self, in_flight: int) -> None:
        if self._disabled:
            return
        self._disabled = True
        self._log.rejected_count += in_flight + len(self._queue.drain())
        logger.error(
            "Traffical API key rejected (HTTP 401); event delivery disabled for this client"
        )


class AsyncEventFlusher:
    """Asyncio flusher variant; must be started/used from a running event loop."""

    def __init__(
        self,
        queue: EventQueue,
        *,
        base_url: str,
        api_key: str,
        batch_size: int = DEFAULT_BATCH_SIZE,
        flush_interval: float = DEFAULT_FLUSH_INTERVAL,
        max_retries: int = DEFAULT_MAX_RETRIES,
        backoff_base: float = DEFAULT_BACKOFF_BASE,
        request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
        transport: httpx.AsyncBaseTransport | None = None,
        reporter: ErrorReporter | None = None,
    ) -> None:
        self._queue = queue
        self._url = events_batch_url(base_url)
        self._api_key = api_key
        self._batch_size = batch_size
        self._flush_interval = flush_interval
        self._max_retries = max_retries
        self._backoff_base = backoff_base
        self._log = _DeliveryLog(reporter)
        self._client = httpx.AsyncClient(transport=transport, timeout=request_timeout)
        self._wake: asyncio.Event = asyncio.Event()
        self._flush_lock: asyncio.Lock = asyncio.Lock()
        self._task: asyncio.Task[None] | None = None
        self._stopped = False
        self._disabled = False

    @property
    def disabled(self) -> bool:
        return self._disabled

    @property
    def rejected_count(self) -> int:
        return self._log.rejected_count

    def start(self) -> None:
        if self._stopped:
            return
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.get_running_loop().create_task(self._run())

    def notify(self, queue_length: int) -> None:
        if queue_length >= self._batch_size:
            self._wake.set()

    async def flush(self, timeout: float | None = None) -> bool:
        if timeout is None:
            return await self._drain_all()
        try:
            return await asyncio.wait_for(self._drain_all(), timeout)
        except asyncio.TimeoutError:
            return False

    async def close(self, timeout: float | None = None) -> bool:
        ok = await self.flush(timeout)
        self._stopped = True
        self._wake.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await self._client.aclose()
        return ok

    async def _run(self) -> None:
        while not self._stopped:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._wake.wait(), timeout=self._flush_interval)
            self._wake.clear()
            if self._stopped:
                break
            try:
                await self._drain_all()
            except Exception as error:
                self._log.flush_failed(error)

    async def _drain_all(self) -> bool:
        async with self._flush_lock:
            while not self._disabled:
                batch = self._queue.drain(self._batch_size)
                if not batch:
                    return True
                try:
                    sent = await self._send_batch(batch)
                except asyncio.CancelledError:
                    self._queue.requeue_front(batch)
                    raise
                if not sent:
                    return False
            return True

    async def _send_batch(self, batch: list[Event]) -> bool:
        content, unserializable = encode_batch_tolerant(batch)
        if unserializable:
            self._log.unserializable(unserializable)
        if content is None:
            return True
        headers = batch_headers(self._api_key)
        for attempt in range(self._max_retries + 1):
            if attempt > 0:
                if self._stopped:
                    break
                await asyncio.sleep(backoff_delay(attempt, self._backoff_base))
            try:
                response = await self._client.post(self._url, content=content, headers=headers)
            except httpx.HTTPError as exc:
                logger.debug("Traffical event batch attempt %d failed: %s", attempt + 1, exc)
                continue
            status = response.status_code
            if 200 <= status < 300:
                return True
            if status == 401:
                self._disable(len(batch) - unserializable)
                return True
            if not _is_retryable(status):
                self._log.rejected(status, len(batch) - unserializable)
                return True
            logger.debug("Traffical event batch attempt %d got HTTP %d", attempt + 1, status)
        self._queue.requeue_front(batch)
        self._log.requeued(self._max_retries + 1, len(batch))
        return False

    def _disable(self, in_flight: int) -> None:
        if self._disabled:
            return
        self._disabled = True
        self._log.rejected_count += in_flight + len(self._queue.drain())
        logger.error(
            "Traffical API key rejected (HTTP 401); event delivery disabled for this client"
        )
