"""Background config pollers: a daemon-thread variant and an asyncio variant.

Both poll a ConfigSource on an interval (with jitter), back off exponentially
on errors without ever crashing the loop, and write results into a bundle
store. The thread poller is fork-aware: an ``os.register_at_fork`` hook marks
pollers dead in the child so ``ensure_alive()`` restarts them lazily.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import random
import threading
import weakref
from collections.abc import Callable

from traffical.config.readiness import BundleSink, DataAvailability
from traffical.config.source import ConfigSource, FetchResult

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
    return min(initial * multiplier ** max(failures - 1, 0), maximum)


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
    ) -> None:
        self.source = source
        self.store = store
        self.interval = interval
        self.jitter = jitter
        self.backoff_initial = backoff_initial
        self.backoff_max = backoff_max
        self.backoff_multiplier = backoff_multiplier
        self.rng: Callable[[], float] = rng if rng is not None else random.random
        self.consecutive_failures = 0
        self.suggested_interval: float | None = None

    def record_result(self, result: FetchResult) -> None:
        """Applies a successful fetch to the store and captures any refresh hint."""
        self.consecutive_failures = 0
        if result.suggested_refresh_ms is not None:
            # The server asked us to poll on its cadence, in place of the
            # default interval; sticky until a later response changes it.
            self.suggested_interval = result.suggested_refresh_ms / 1000.0
        if result.not_modified:
            self.store.mark_refreshed()
        elif result.bundle is not None:
            self.store.set_bundle(result.bundle, DataAvailability.REFRESHED)

    def next_delay(self) -> float:
        """Jittered delay until the next poll, honoring any server refresh hint."""
        interval = self.suggested_interval if self.suggested_interval is not None else self.interval
        return _jittered_interval(interval, self.jitter, self.rng)

    def backoff_delay(self) -> float:
        """Backoff delay after a failed fetch (does not use the server hint)."""
        return _backoff_delay(
            self.backoff_initial,
            self.backoff_multiplier,
            self.backoff_max,
            self.consecutive_failures,
        )

    def poll_once(self) -> float:
        """Performs one fetch and returns the delay until the next poll."""
        try:
            result = self.source.fetch()
        except Exception:
            self.consecutive_failures += 1
            return self.backoff_delay()
        self.record_result(result)
        return self.next_delay()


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
        )
        self._stop_event = threading.Event()
        self._state_lock = threading.Lock()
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
        return self._core.poll_once()

    def _run(self) -> None:
        while not self._stop_event.is_set():
            delay = self._core.poll_once()
            if self._stop_event.wait(delay):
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
        )
        self._task: asyncio.Task[None] | None = None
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

    async def poll_once(self) -> float:
        """Runs a single poll step; returns the next delay."""
        try:
            result = await asyncio.to_thread(self._core.source.fetch)
        except Exception:
            self._core.consecutive_failures += 1
            return self._core.backoff_delay()
        self._core.record_result(result)
        return self._core.next_delay()

    async def _run(self) -> None:
        while True:
            delay = await self.poll_once()
            await asyncio.sleep(delay)
