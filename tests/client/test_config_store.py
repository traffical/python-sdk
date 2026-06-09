"""Tests for BundleStore / AsyncBundleStore and the DataAvailability ladder."""

import asyncio
import threading
from collections.abc import Callable
from typing import Any

import pytest

from traffical.config import AsyncBundleStore, BundleStore, DataAvailability
from traffical.engine.types import ConfigBundle


@pytest.fixture(scope="module")
def bundle(fixture_loader: Callable[[str], Any]) -> ConfigBundle:
    return ConfigBundle.from_dict(fixture_loader("bundle_basic"))


def availability_of(store: BundleStore | AsyncBundleStore) -> DataAvailability:
    """Reads availability via a call so mypy does not narrow across mutations."""
    return store.availability


class TestBundleStore:
    def test_starts_at_defaults_and_not_ready(self) -> None:
        store = BundleStore()
        assert store.bundle is None
        assert store.availability is DataAvailability.DEFAULTS
        assert store.is_ready is False
        assert store.wait_for_ready(timeout=0.01) is False

    def test_initial_bundle_is_cached_and_ready(self, bundle: ConfigBundle) -> None:
        store = BundleStore(initial=bundle)
        assert store.bundle is bundle
        assert store.availability is DataAvailability.CACHED
        assert store.wait_for_ready(timeout=0) is True

    def test_set_bundle_upgrades_availability(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        store.set_bundle(bundle, DataAvailability.CACHED)
        assert availability_of(store) is DataAvailability.CACHED
        store.set_bundle(bundle, DataAvailability.REFRESHED)
        assert availability_of(store) is DataAvailability.REFRESHED

    def test_availability_never_downgrades(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        store.set_bundle(bundle, DataAvailability.REFRESHED)
        store.set_bundle(bundle, DataAvailability.CACHED)
        assert store.availability is DataAvailability.REFRESHED

    def test_mark_refreshed_requires_bundle(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        store.mark_refreshed()
        assert availability_of(store) is DataAvailability.DEFAULTS

        store.set_bundle(bundle, DataAvailability.CACHED)
        store.mark_refreshed()
        assert availability_of(store) is DataAvailability.REFRESHED

    def test_wait_for_ready_unblocks_across_threads(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        timer = threading.Timer(0.02, store.set_bundle, args=(bundle, DataAvailability.REFRESHED))
        timer.start()
        try:
            assert store.wait_for_ready(timeout=2.0) is True
        finally:
            timer.cancel()
        assert store.bundle is bundle


class TestAsyncBundleStore:
    def test_wait_for_ready_times_out_then_succeeds(self, bundle: ConfigBundle) -> None:
        async def main() -> None:
            store = AsyncBundleStore()
            assert availability_of(store) is DataAvailability.DEFAULTS
            assert await store.wait_for_ready(timeout=0.01) is False

            store.set_bundle(bundle, DataAvailability.REFRESHED)
            assert store.is_ready is True
            assert await store.wait_for_ready(timeout=0.01) is True
            assert await store.wait_for_ready(timeout=None) is True
            assert availability_of(store) is DataAvailability.REFRESHED

        asyncio.run(main())

    def test_ladder_semantics_match_sync_store(self, bundle: ConfigBundle) -> None:
        async def main() -> None:
            store = AsyncBundleStore(initial=bundle)
            assert availability_of(store) is DataAvailability.CACHED
            store.mark_refreshed()
            assert availability_of(store) is DataAvailability.REFRESHED
            store.set_bundle(bundle, DataAvailability.CACHED)
            assert availability_of(store) is DataAvailability.REFRESHED

        asyncio.run(main())
