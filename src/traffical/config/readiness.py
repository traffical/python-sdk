"""Bundle availability state: thread-safe store, readiness signaling, ladder enum."""

from __future__ import annotations

import asyncio
import threading
from enum import IntEnum
from typing import Protocol

from traffical.engine.types import ConfigBundle


class DataAvailability(IntEnum):
    """Ladder of config freshness; a store only ever moves up the ladder.

    DEFAULTS: no bundle, evaluation falls back to caller defaults.
    CACHED: a bundle is held but came from a local/bootstrap source.
    REFRESHED: the bundle was fetched (or confirmed fresh) this process.
    """

    DEFAULTS = 0
    CACHED = 1
    REFRESHED = 2


class BundleSink(Protocol):
    """The store surface a poller writes to."""

    def set_bundle(self, bundle: ConfigBundle, availability: DataAvailability) -> None: ...

    def mark_refreshed(self) -> None: ...


class BundleStore:
    """Thread-safe holder for the current bundle and its availability."""

    def __init__(
        self,
        initial: ConfigBundle | None = None,
        initial_availability: DataAvailability = DataAvailability.CACHED,
    ) -> None:
        self._lock = threading.Lock()
        self._ready = threading.Event()
        self._bundle: ConfigBundle | None = None
        self._availability = DataAvailability.DEFAULTS
        if initial is not None:
            self.set_bundle(initial, initial_availability)

    @property
    def bundle(self) -> ConfigBundle | None:
        with self._lock:
            return self._bundle

    @property
    def availability(self) -> DataAvailability:
        with self._lock:
            return self._availability

    @property
    def is_ready(self) -> bool:
        return self._ready.is_set()

    def set_bundle(self, bundle: ConfigBundle, availability: DataAvailability) -> None:
        with self._lock:
            self._bundle = bundle
            if availability > self._availability:
                self._availability = availability
        self._ready.set()

    def mark_refreshed(self) -> None:
        """Upgrades availability after a 304 confirms the held bundle is fresh."""
        with self._lock:
            if self._bundle is not None and self._availability < DataAvailability.REFRESHED:
                self._availability = DataAvailability.REFRESHED

    def wait_for_ready(self, timeout: float | None = None) -> bool:
        return self._ready.wait(timeout)


class AsyncBundleStore:
    """Single-event-loop holder for the current bundle (loop-affine, no locking).

    Mutations must happen on the owning event loop's thread (the async poller
    runs there); ``wait_for_ready`` is awaitable.
    """

    def __init__(
        self,
        initial: ConfigBundle | None = None,
        initial_availability: DataAvailability = DataAvailability.CACHED,
    ) -> None:
        self._ready = asyncio.Event()
        self._bundle: ConfigBundle | None = None
        self._availability = DataAvailability.DEFAULTS
        if initial is not None:
            self.set_bundle(initial, initial_availability)

    @property
    def bundle(self) -> ConfigBundle | None:
        return self._bundle

    @property
    def availability(self) -> DataAvailability:
        return self._availability

    @property
    def is_ready(self) -> bool:
        return self._ready.is_set()

    def set_bundle(self, bundle: ConfigBundle, availability: DataAvailability) -> None:
        self._bundle = bundle
        if availability > self._availability:
            self._availability = availability
        self._ready.set()

    def mark_refreshed(self) -> None:
        if self._bundle is not None and self._availability < DataAvailability.REFRESHED:
            self._availability = DataAvailability.REFRESHED

    async def wait_for_ready(self, timeout: float | None = None) -> bool:
        if timeout is None:
            await self._ready.wait()
            return True
        try:
            await asyncio.wait_for(self._ready.wait(), timeout)
        except asyncio.TimeoutError:
            return False
        return True
