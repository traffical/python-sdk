"""Tests for ConfigPoller / AsyncConfigPoller: refresh, 304, backoff, fork hook."""

import asyncio
import threading
import time
from collections.abc import Callable
from typing import Any

import pytest

from traffical.config import (
    AsyncBundleStore,
    AsyncConfigPoller,
    BundleStore,
    CallableConfigSource,
    ConfigPoller,
    ConfigSourceError,
    DataAvailability,
    FetchResult,
)
from traffical.config.poller import _mark_pollers_dead_after_fork
from traffical.engine.types import ConfigBundle


@pytest.fixture(scope="module")
def bundle(fixture_loader: Callable[[str], Any]) -> ConfigBundle:
    return ConfigBundle.from_dict(fixture_loader("bundle_basic"))


class ScriptedSource:
    """Replays a script of FetchResults / exceptions, repeating the last entry."""

    def __init__(self, script: list[FetchResult | Exception]) -> None:
        self._script = script
        self.calls = 0
        self.fetched = threading.Event()

    def fetch(self) -> FetchResult:
        index = min(self.calls, len(self._script) - 1)
        self.calls += 1
        self.fetched.set()
        step = self._script[index]
        if isinstance(step, Exception):
            raise step
        return step


def fixed_rng() -> float:
    return 0.5


def availability_of(store: BundleStore | AsyncBundleStore) -> DataAvailability:
    """Reads availability via a call so mypy does not narrow across mutations."""
    return store.availability


class TestPollOnce:
    def test_success_sets_refreshed(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        source = ScriptedSource([FetchResult(bundle=bundle, version='"v1"')])
        poller = ConfigPoller(source, store, interval=60.0, rng=fixed_rng)

        delay = poller.poll_once()

        assert store.bundle is bundle
        assert store.availability is DataAvailability.REFRESHED
        assert delay == 60.0
        assert poller.consecutive_failures == 0

    def test_not_modified_keeps_bundle_and_upgrades(self, bundle: ConfigBundle) -> None:
        store = BundleStore(initial=bundle)
        source = ScriptedSource([FetchResult(bundle=None, version='"v1"', not_modified=True)])
        poller = ConfigPoller(source, store, interval=60.0, rng=fixed_rng)

        poller.poll_once()

        assert store.bundle is bundle
        assert store.availability is DataAvailability.REFRESHED

    def test_error_keeps_cached_state_and_backs_off(self, bundle: ConfigBundle) -> None:
        store = BundleStore(initial=bundle)
        source = ScriptedSource([ConfigSourceError("down")])
        poller = ConfigPoller(
            source,
            store,
            interval=60.0,
            backoff_initial=1.0,
            backoff_max=4.0,
            backoff_multiplier=2.0,
            rng=fixed_rng,
        )

        delays = [poller.poll_once() for _ in range(4)]

        assert delays == [1.0, 2.0, 4.0, 4.0]
        assert poller.consecutive_failures == 4
        assert store.bundle is bundle
        assert store.availability is DataAvailability.CACHED

    def test_success_resets_backoff(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        source = ScriptedSource(
            [
                ConfigSourceError("down"),
                ConfigSourceError("down"),
                FetchResult(bundle=bundle, version='"v2"'),
            ]
        )
        poller = ConfigPoller(source, store, interval=30.0, rng=fixed_rng)

        assert poller.poll_once() == 1.0
        assert poller.poll_once() == 2.0
        assert poller.poll_once() == 30.0
        assert poller.consecutive_failures == 0
        assert store.availability is DataAvailability.REFRESHED

    def test_suggested_refresh_ms_overrides_interval(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        source = ScriptedSource(
            [FetchResult(bundle=bundle, version='"v1"', suggested_refresh_ms=5000.0)]
        )
        poller = ConfigPoller(source, store, interval=60.0, jitter=0.0, rng=fixed_rng)

        assert poller.poll_once() == pytest.approx(5.0)

    def test_suggested_refresh_ms_is_sticky_across_polls(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        source = ScriptedSource(
            [
                FetchResult(bundle=bundle, version='"v1"', suggested_refresh_ms=5000.0),
                FetchResult(bundle=None, version='"v1"', not_modified=True),
            ]
        )
        poller = ConfigPoller(source, store, interval=60.0, jitter=0.0, rng=fixed_rng)

        assert poller.poll_once() == pytest.approx(5.0)
        # A later response without a hint keeps honoring the last suggested cadence.
        assert poller.poll_once() == pytest.approx(5.0)

    def test_jitter_bounds(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        source = ScriptedSource([FetchResult(bundle=bundle)])
        low = ConfigPoller(source, store, interval=100.0, jitter=0.1, rng=lambda: 0.0)
        high = ConfigPoller(source, store, interval=100.0, jitter=0.1, rng=lambda: 1.0)

        assert low.poll_once() == pytest.approx(90.0)
        assert high.poll_once() == pytest.approx(110.0)


class TestMalformedBundleDiscard:
    """S8: a fetched-but-semantically-malformed bundle is discarded (treated as a
    fetch failure); the last-good cached bundle is kept, never replaced or dropped
    to defaults."""

    @staticmethod
    def _malformed(
        loader: Callable[[str], Any], mutate: Callable[[dict[str, Any]], Any]
    ) -> dict[str, Any]:
        data: dict[str, Any] = loader("bundle_basic")
        data["hashing"] = mutate(dict(data["hashing"]))
        return data

    @pytest.mark.parametrize(
        "mutate",
        [
            pytest.param(lambda h: {**h, "bucketCount": 0}, id="bucketCount=0"),
            pytest.param(lambda h: {**h, "bucketCount": -5}, id="bucketCount=-5"),
            pytest.param(
                lambda h: {k: v for k, v in h.items() if k != "unitKey"}, id="missing-unitKey"
            ),
        ],
    )
    def test_malformed_fetch_keeps_last_good_bundle(
        self,
        bundle: ConfigBundle,
        fixture_loader: Callable[[str], Any],
        mutate: Callable[[dict[str, Any]], Any],
    ) -> None:
        store = BundleStore(initial=bundle)
        assert store.bundle is bundle
        assert store.availability is DataAvailability.CACHED

        malformed = self._malformed(fixture_loader, mutate)
        source = CallableConfigSource(lambda: malformed)
        poller = ConfigPoller(source, store, interval=60.0, backoff_initial=1.0, rng=fixed_rng)

        delay = poller.poll_once()

        # The malformed bundle raises ConfigSourceError inside fetch(), so the
        # poller's error path runs: backoff, no set_bundle().
        assert poller.consecutive_failures == 1
        assert delay == 1.0
        # The good bundle is still served, not replaced and not dropped to defaults.
        assert store.bundle is bundle
        assert store.availability is DataAvailability.CACHED

    def test_malformed_bundle_is_rejected_at_ingest(
        self, fixture_loader: Callable[[str], Any]
    ) -> None:
        malformed = self._malformed(fixture_loader, lambda h: {**h, "bucketCount": 0})
        with pytest.raises(ConfigSourceError, match="bucketCount"):
            CallableConfigSource(lambda: malformed).fetch()


class TestThreadLifecycle:
    def test_polls_in_background_and_stop_is_idempotent(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        source = ScriptedSource([FetchResult(bundle=bundle, version='"v1"')])
        poller = ConfigPoller(source, store, interval=0.005, rng=fixed_rng)

        poller.start()
        poller.start()
        try:
            assert store.wait_for_ready(timeout=2.0) is True
            deadline = time.monotonic() + 2.0
            while source.calls < 2 and time.monotonic() < deadline:
                time.sleep(0.005)
            assert source.calls >= 2
        finally:
            poller.stop()

        assert poller.is_alive is False
        poller.stop()
        calls_after_stop = source.calls
        time.sleep(0.05)
        assert source.calls == calls_after_stop

    def test_start_after_stop_is_a_no_op(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        source = ScriptedSource([FetchResult(bundle=bundle)])
        poller = ConfigPoller(source, store, interval=0.005, rng=fixed_rng)
        poller.start()
        poller.stop()
        poller.start()
        assert poller.is_alive is False

    def test_loop_survives_source_exceptions(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        source = ScriptedSource([RuntimeError("boom"), FetchResult(bundle=bundle, version='"v1"')])
        poller = ConfigPoller(source, store, interval=0.005, backoff_initial=0.005, rng=fixed_rng)
        poller.start()
        try:
            assert store.wait_for_ready(timeout=2.0) is True
        finally:
            poller.stop()
        assert store.availability is DataAvailability.REFRESHED

    def test_wait_for_ready_times_out_when_source_keeps_failing(self) -> None:
        store = BundleStore()
        source = ScriptedSource([ConfigSourceError("down")])
        poller = ConfigPoller(source, store, interval=0.005, backoff_initial=0.005)
        poller.start()
        try:
            assert store.wait_for_ready(timeout=0.05) is False
            assert store.availability is DataAvailability.DEFAULTS
        finally:
            poller.stop()


class TestForkSafety:
    def test_fork_hook_marks_dead_and_ensure_alive_restarts(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        source = ScriptedSource([FetchResult(bundle=bundle, version='"v1"')])
        poller = ConfigPoller(source, store, interval=60.0, rng=fixed_rng)
        poller.start()
        try:
            assert store.wait_for_ready(timeout=2.0) is True
            assert poller.is_alive is True

            _mark_pollers_dead_after_fork()
            assert poller.is_alive is False

            source.fetched.clear()
            calls_before = source.calls
            poller.ensure_alive()
            assert poller.is_alive is True
            assert source.fetched.wait(timeout=2.0) is True
            assert source.calls > calls_before
        finally:
            poller.stop()

    def test_ensure_alive_is_a_no_op_when_never_started_or_stopped(
        self, bundle: ConfigBundle
    ) -> None:
        store = BundleStore()
        source = ScriptedSource([FetchResult(bundle=bundle)])

        never_started = ConfigPoller(source, store, interval=60.0)
        never_started.ensure_alive()
        assert never_started.is_alive is False

        stopped = ConfigPoller(source, store, interval=60.0)
        stopped.start()
        stopped.stop()
        stopped.mark_dead()
        stopped.ensure_alive()
        assert stopped.is_alive is False


class TestAsyncConfigPoller:
    def test_background_refresh_and_idempotent_stop(self, bundle: ConfigBundle) -> None:
        async def main() -> None:
            store = AsyncBundleStore()
            source = ScriptedSource([FetchResult(bundle=bundle, version='"v1"')])
            poller = AsyncConfigPoller(source, store, interval=0.005, rng=fixed_rng)

            poller.start()
            poller.start()
            assert await store.wait_for_ready(timeout=2.0) is True
            assert store.availability is DataAvailability.REFRESHED
            assert poller.is_alive is True

            await poller.stop()
            await poller.stop()
            assert poller.is_alive is False

            poller.start()
            assert poller.is_alive is False

        asyncio.run(main())

    def test_poll_once_backoff_and_recovery(self, bundle: ConfigBundle) -> None:
        async def main() -> None:
            store = AsyncBundleStore(initial=bundle)
            source = ScriptedSource(
                [
                    ConfigSourceError("down"),
                    ConfigSourceError("down"),
                    FetchResult(bundle=None, version='"v1"', not_modified=True),
                ]
            )
            poller = AsyncConfigPoller(
                source,
                store,
                interval=30.0,
                backoff_initial=1.0,
                backoff_max=4.0,
                rng=fixed_rng,
            )

            assert await poller.poll_once() == 1.0
            assert await poller.poll_once() == 2.0
            assert availability_of(store) is DataAvailability.CACHED
            assert await poller.poll_once() == 30.0
            assert store.bundle is bundle
            assert availability_of(store) is DataAvailability.REFRESHED

        asyncio.run(main())

    def test_ensure_alive_restarts_finished_task(self, bundle: ConfigBundle) -> None:
        async def main() -> None:
            store = AsyncBundleStore()
            source = ScriptedSource([FetchResult(bundle=bundle, version='"v1"')])
            poller = AsyncConfigPoller(source, store, interval=60.0, rng=fixed_rng)

            poller.start()
            assert await store.wait_for_ready(timeout=2.0) is True
            task = poller._task
            assert task is not None
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            assert poller.is_alive is False

            poller.ensure_alive()
            assert poller.is_alive is True
            await poller.stop()

        asyncio.run(main())
