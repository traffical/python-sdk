"""Background config pollers: a daemon-thread variant and an asyncio variant.

Both poll a ConfigSource on an interval (with jitter), back off exponentially
on errors without ever crashing the loop, and write results into a bundle
store. A failed fetch keeps the last-good bundle and is reported through the
client's error reporter. The thread poller is fork-aware: an
``os.register_at_fork`` hook marks pollers dead in the child so
``ensure_alive()`` restarts them lazily.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import os
import random
import threading
import weakref
from collections.abc import Callable

from traffical.config.readiness import BundleSink, DataAvailability
from traffical.config.source import ConfigSource, FetchResult, InvalidBundleError
from traffical.diagnostics import ErrorReporter
from traffical.engine.limits import MAX_REFRESH_MS, refresh_hint_ms

DEFAULT_INTERVAL_SECONDS = 60.0
DEFAULT_JITTER_RATIO = 0.1
DEFAULT_BACKOFF_INITIAL_SECONDS = 1.0
DEFAULT_BACKOFF_MAX_SECONDS = 60.0
DEFAULT_BACKOFF_MULTIPLIER = 2.0

_live_pollers: weakref.WeakSet[ConfigPoller] = weakref.WeakSet()
_registry_lock = threading.Lock()
_fork_hook_installed = False


def _mark_pollers_dead_after_fork() -> None:
    """``after_in_child`` fork hook: poller threads (and lock state) do not survive fork."""
    global _registry_lock
    _registry_lock = threading.Lock()
    for poller in list(_live_pollers):
        with contextlib.suppress(Exception):
            poller.handle_fork()


def _register_poller(poller: ConfigPoller) -> None:
    global _fork_hook_installed
    with _registry_lock:
        _live_pollers.add(poller)
        if not _fork_hook_installed and hasattr(os, "register_at_fork"):
            os.register_at_fork(after_in_child=_mark_pollers_dead_after_fork)
            _fork_hook_installed = True


def _jittered_interval(interval: float, jitter: float, rng: Callable[[], float]) -> float:
    spread = interval * jitter
    return max(0.0, interval + (rng() * 2.0 - 1.0) * spread)


def _backoff_delay(initial: float, multiplier: float, maximum: float, failures: int) -> float:
    try:
        return min(initial * multiplier ** max(failures - 1, 0), maximum)
    except OverflowError:
        return maximum


def _bounded_delay(delay: float, fallback: float) -> float:
    """A delay a timer can always wait for: finite and within [0, 24 h]."""
    if not math.isfinite(delay):
        delay = fallback if math.isfinite(fallback) else DEFAULT_INTERVAL_SECONDS
    return min(max(delay, 0.0), MAX_REFRESH_MS / 1000.0)


class _PollerCore:
    """Shared fetch-and-store step plus timing math for both poller variants."""

    def __init__(
        self,
        source: ConfigSource,
        store: BundleSink,
        *,
        interval: float,
        jitter: float,
        backoff_initial: float,
        backoff_max: float,
        backoff_multiplier: float,
        rng: Callable[[], float] | None,
        reporter: ErrorReporter | None,
    ) -> None:
        self.source = source
        self.store = store
        self.reporter = reporter
        self.interval = interval
        self.jitter = jitter
        self.backoff_initial = backoff_initial
        self.backoff_max = backoff_max
        self.backoff_multiplier = backoff_multiplier
        self.rng: Callable[[], float] = rng if rng is not None else random.random
        self.consecutive_failures = 0
        self.suggested_interval: float | None = None
        self.stopping = False

    def record_result(self, result: FetchResult) -> None:
        """Applies a successful fetch to the store and captures any refresh hint."""
        self.consecutive_failures = 0
        # Clamped here as well as in the HTTP source, so a custom source
        # cannot drive the loop with an unbounded or non-finite hint (S11).
        hint_ms = refresh_hint_ms(result.suggested_refresh_ms)
        if hint_ms is not None:
            # The server asked us to poll on its cadence, in place of the
            # default interval; sticky until a later response changes it.
            self.suggested_interval = hint_ms / 1000.0
        if result.not_modified:
            self.store.mark_refreshed()
        elif result.bundle is not None:
            self.store.set_bundle(result.bundle, DataAvailability.REFRESHED)
        self.store.mark_attempted()
        if self.reporter is not None:
            self.reporter.config_fetch_succeeded()

    def record_failure(self, error: Exception) -> None:
        """Counts and reports a failed fetch; the store keeps its last-good bundle."""
        self.consecutive_failures += 1
        self.store.mark_attempted()
        # A fetch that fails while the poller is shutting down was interrupted
        # by the shutdown and is not worth a report.
        if self.reporter is not None and not self.stopping:
            self.reporter.config_fetch_failed(
                error, bundle_rejected=isinstance(error, InvalidBundleError)
            )

    def next_delay(self) -> float:
        """Jittered delay until the next poll, honoring any server refresh hint."""
        interval = self.suggested_interval if self.suggested_interval is not None else self.interval
        return _bounded_delay(_jittered_interval(interval, self.jitter, self.rng), self.interval)

    def backoff_delay(self) -> float:
        """Backoff delay after a failed fetch (does not use the server hint)."""
        return _bounded_delay(
            _backoff_delay(
                self.backoff_initial,
                self.backoff_multiplier,
                self.backoff_max,
                self.consecutive_failures,
            ),
            self.backoff_max,
        )

    def poll(self) -> tuple[bool, float]:
        """Performs one fetch: (whether it succeeded, delay until the next poll)."""
        try:
            result = self.source.fetch()
            self.record_result(result)
        except Exception as error:
            self.record_failure(error)
            return False, self.backoff_delay()
        return True, self.next_delay()

    def poll_once(self) -> float:
        """Performs one fetch and returns the delay until the next poll."""
        return self.poll()[1]


class ConfigPoller:
    """Daemon-thread poller. ``stop()`` is idempotent; the loop never raises."""

    def __init__(
        self,
        source: ConfigSource,
        store: BundleSink,
        *,
        interval: float = DEFAULT_INTERVAL_SECONDS,
        jitter: float = DEFAULT_JITTER_RATIO,
        backoff_initial: float = DEFAULT_BACKOFF_INITIAL_SECONDS,
        backoff_max: float = DEFAULT_BACKOFF_MAX_SECONDS,
        backoff_multiplier: float = DEFAULT_BACKOFF_MULTIPLIER,
        rng: Callable[[], float] | None = None,
        reporter: ErrorReporter | None = None,
    ) -> None:
        self._core = _PollerCore(
            source,
            store,
            interval=interval,
            jitter=jitter,
            backoff_initial=backoff_initial,
            backoff_max=backoff_max,
            backoff_multiplier=backoff_multiplier,
            rng=rng,
            reporter=reporter,
        )
        self._stop_event = threading.Event()
        self._state_lock = threading.Lock()
        self._poll_lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._started = False
        self._dead = False

    @property
    def consecutive_failures(self) -> int:
        return self._core.consecutive_failures

    @property
    def is_alive(self) -> bool:
        thread = self._thread
        return not self._dead and thread is not None and thread.is_alive()

    def start(self) -> None:
        with self._state_lock:
            if self._stop_event.is_set():
                return
            self._started = True
            thread = self._thread
            if not self._dead and thread is not None and thread.is_alive():
                return
            self._dead = False
            self._thread = threading.Thread(
                target=self._run, name="traffical-config-poller", daemon=True
            )
            self._thread.start()
        _register_poller(self)

    def stop(self, timeout: float | None = None) -> None:
        self._core.stopping = True
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5.0 if timeout is None else timeout)

    def mark_dead(self) -> None:
        """Marks the poller as not running (fork hook); restarted by ensure_alive()."""
        self._dead = True

    def handle_fork(self) -> None:
        """Fork hook: re-arms inherited locks (which may be held) and marks dead."""
        stopped = self._stop_event.is_set()
        self._state_lock = threading.Lock()
        self._poll_lock = threading.Lock()
        self._stop_event = threading.Event()
        if stopped:
            self._stop_event.set()
        self._dead = True

    def ensure_alive(self) -> None:
        """Cheap per-operation liveness check: lazily restarts a dead poller."""
        if not self._started or self._stop_event.is_set():
            return
        thread = self._thread
        if self._dead or thread is None or not thread.is_alive():
            self.start()

    def poll_once(self) -> float:
        """Runs a single poll step synchronously; returns the next delay."""
        with self._poll_lock:
            return self._core.poll_once()

    def refresh(self) -> bool:
        """Fetches now, on the calling thread; True when the fetch succeeded.

        Serialized with the background loop, so a refresh and a scheduled
        poll never fetch at the same time.
        """
        with self._poll_lock:
            return self._core.poll()[0]

    def _run(self) -> None:
        stop_event = self._stop_event
        while not stop_event.is_set():
            try:
                delay = self.poll_once()
            except Exception:
                # poll_once contains its own failures; this keeps the thread
                # alive if the reporting path itself fails.
                delay = self._core.backoff_max
            if stop_event.wait(_bounded_delay(delay, DEFAULT_INTERVAL_SECONDS)):
                return


class AsyncConfigPoller:
    """asyncio-task poller; the (sync) source fetch runs via asyncio.to_thread."""

    def __init__(
        self,
        source: ConfigSource,
        store: BundleSink,
        *,
        interval: float = DEFAULT_INTERVAL_SECONDS,
        jitter: float = DEFAULT_JITTER_RATIO,
        backoff_initial: float = DEFAULT_BACKOFF_INITIAL_SECONDS,
        backoff_max: float = DEFAULT_BACKOFF_MAX_SECONDS,
        backoff_multiplier: float = DEFAULT_BACKOFF_MULTIPLIER,
        rng: Callable[[], float] | None = None,
        reporter: ErrorReporter | None = None,
    ) -> None:
        self._core = _PollerCore(
            source,
            store,
            interval=interval,
            jitter=jitter,
            backoff_initial=backoff_initial,
            backoff_max=backoff_max,
            backoff_multiplier=backoff_multiplier,
            rng=rng,
            reporter=reporter,
        )
        self._task: asyncio.Task[None] | None = None
        self._poll_lock = asyncio.Lock()
        self._started = False
        self._stopped = False

    @property
    def consecutive_failures(self) -> int:
        return self._core.consecutive_failures

    @property
    def is_alive(self) -> bool:
        task = self._task
        return task is not None and not task.done()

    def start(self) -> None:
        if self._stopped:
            return
        self._started = True
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.get_running_loop().create_task(self._run())

    async def stop(self) -> None:
        self._core.stopping = True
        self._stopped = True
        task = self._task
        self._task = None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    def ensure_alive(self) -> None:
        if not self._started or self._stopped:
            return
        if self._task is None or self._task.done():
            self.start()

    async def poll(self) -> tuple[bool, float]:
        """Runs a single poll step: (whether it succeeded, the next delay)."""
        async with self._poll_lock:
            try:
                result = await asyncio.to_thread(self._core.source.fetch)
                self._core.record_result(result)
            except Exception as error:
                self._core.record_failure(error)
                return False, self._core.backoff_delay()
            return True, self._core.next_delay()

    async def poll_once(self) -> float:
        """Runs a single poll step; returns the next delay."""
        return (await self.poll())[1]

    async def refresh(self) -> bool:
        """Fetches now; True when the fetch succeeded."""
        return (await self.poll())[0]

    async def _run(self) -> None:
        while True:
            try:
                delay = await self.poll_once()
            except Exception:
                delay = self._core.backoff_max
            await asyncio.sleep(_bounded_delay(delay, DEFAULT_INTERVAL_SECONDS))
