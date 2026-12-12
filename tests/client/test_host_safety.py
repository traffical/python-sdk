"""Bounded cost and visible failure in config polling, event delivery and dedup."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterator
from typing import Any

import httpx
import pytest

from traffical.config import (
    AsyncBundleStore,
    AsyncConfigPoller,
    BundleStore,
    ConfigPoller,
    ConfigSourceError,
    FetchResult,
    HTTPConfigSource,
)
from traffical.config.source import InvalidBundleError
from traffical.diagnostics import ErrorReporter
from traffical.engine.types import ConfigBundle
from traffical.events import EventPipeline
from traffical.events.assignments import AssignmentLogEntry
from traffical.events.dedup import DecisionDeduplicator
from traffical.events.flusher import encode_batch, encode_batch_tolerant
from traffical.events.jsonsafe import MAX_DEPTH, json_safe
from traffical.events.queue import EventQueue


@pytest.fixture(scope="module")
def bundle_dict(fixture_loader: Callable[[str], Any]) -> dict[str, Any]:
    bundle = fixture_loader("bundle_basic")
    assert isinstance(bundle, dict)
    return bundle


@pytest.fixture(scope="module")
def bundle(bundle_dict: dict[str, Any]) -> ConfigBundle:
    return ConfigBundle.from_dict(bundle_dict)


class ScriptedSource:
    def __init__(self, script: list[FetchResult | Exception]) -> None:
        self._script = script
        self.calls = 0

    def fetch(self) -> FetchResult:
        step = self._script[min(self.calls, len(self._script) - 1)]
        self.calls += 1
        if isinstance(step, Exception):
            raise step
        return step


def make_source(handler: Callable[[httpx.Request], httpx.Response]) -> HTTPConfigSource:
    return HTTPConfigSource(
        project_id="proj_test",
        env="production",
        api_key="sk_test",
        transport=httpx.MockTransport(handler),
    )


class TestConfigSource:
    def test_refresh_hint_header_is_clamped(self, bundle_dict: dict[str, Any]) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=bundle_dict, headers={"X-Suggested-Refresh-Ms": "1"})

        assert make_source(handler).fetch().suggested_refresh_ms == 1000

    def test_header_wins_over_body_and_bad_hints_are_ignored(
        self, bundle_dict: dict[str, Any]
    ) -> None:
        body = {**bundle_dict, "suggestedRefreshMs": 30_000}

        def with_header(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=body, headers={"X-Suggested-Refresh-Ms": "Infinity"})

        def body_only(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=body)

        assert make_source(with_header).fetch().suggested_refresh_ms is None
        assert make_source(body_only).fetch().suggested_refresh_ms == 30_000

    @pytest.mark.parametrize("hint", ["0", "-5", '"60000"', "true", "null", "1e400"])
    def test_unusable_body_hint_is_none(self, bundle_dict: dict[str, Any], hint: str) -> None:
        text = json.dumps({**bundle_dict, "suggestedRefreshMs": 1}).replace(
            '"suggestedRefreshMs": 1', f'"suggestedRefreshMs": {hint}'
        )

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=text.encode())

        assert make_source(handler).fetch().suggested_refresh_ms is None

    def test_not_modified_response_carries_the_hint(self, bundle_dict: dict[str, Any]) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if "If-None-Match" in request.headers:
                return httpx.Response(304, headers={"X-Suggested-Refresh-Ms": "120000"})
            return httpx.Response(200, json=bundle_dict, headers={"ETag": '"v1"'})

        source = make_source(handler)
        source.fetch()
        result = source.fetch()
        assert result.not_modified is True
        assert result.suggested_refresh_ms == 120_000

    @pytest.mark.parametrize(
        "content",
        [b'{"version": NaN}', b'{"hashing": {"bucketCount": Infinity}}', b"[]", b"{", b"null", b""],
    )
    def test_unusable_payload_is_an_invalid_bundle(self, content: bytes) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=content)

        with pytest.raises(InvalidBundleError):
            make_source(handler).fetch()

    @pytest.mark.parametrize(
        ("status", "hint"), [(401, "API key"), (403, "API key"), (404, "project_id"), (500, "500")]
    )
    def test_status_errors_say_what_to_check(self, status: int, hint: str) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(status)

        with pytest.raises(ConfigSourceError, match=hint):
            make_source(handler).fetch()

    def test_fork_gives_the_source_a_new_client(self, bundle_dict: dict[str, Any]) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=bundle_dict)

        source = make_source(handler)
        before = source._client
        source.handle_fork()
        assert source._client is not before
        assert before.is_closed is False
        assert source.fetch().bundle is not None
        source.close()
        before.close()


class TestPoller:
    def test_failed_fetch_is_reported_and_keeps_the_last_good_bundle(
        self, bundle: ConfigBundle, caplog: pytest.LogCaptureFixture
    ) -> None:
        reporter = ErrorReporter()
        store = BundleStore()
        source = ScriptedSource(
            [
                FetchResult(bundle=bundle, version='"v1"'),
                ConfigSourceError("config fetch returned HTTP 503"),
                InvalidBundleError("invalid config bundle payload"),
                FetchResult(bundle=None, version='"v1"', not_modified=True),
            ]
        )
        poller = ConfigPoller(source, store, reporter=reporter, backoff_initial=0.5)
        with caplog.at_level(logging.INFO, logger="traffical"):
            poller.poll_once()
            assert poller.poll_once() == 0.5
            assert poller.poll_once() == 1.0
            assert store.bundle is bundle
            during = reporter.counters()
            poller.poll_once()
        after = reporter.counters()

        assert during.config_fetch_failures == 2
        assert during.consecutive_config_fetch_failures == 2
        assert during.rejected_bundles == 1
        assert after.consecutive_config_fetch_failures == 0
        messages = [record.getMessage() for record in caplog.records]
        assert any("HTTP 503" in message for message in messages)
        assert any("recovered after 2 failed attempts" in message for message in messages)

    @pytest.mark.parametrize(
        ("hint", "expected"),
        [(math.inf, 60.0), (math.nan, 60.0), (0, 60.0), (-1, 60.0), (5, 1.0), (1e20, 86_400.0)],
    )
    def test_hint_from_a_custom_source_is_clamped(
        self, bundle: ConfigBundle, hint: float, expected: float
    ) -> None:
        source = ScriptedSource([FetchResult(bundle=bundle, suggested_refresh_ms=hint)])
        poller = ConfigPoller(source, BundleStore(), interval=60.0, jitter=0.0)
        assert poller.poll_once() == expected

    @pytest.mark.parametrize("interval", [math.inf, math.nan, -5.0])
    def test_delay_is_always_waitable(self, bundle: ConfigBundle, interval: float) -> None:
        source = ScriptedSource([FetchResult(bundle=bundle)])
        poller = ConfigPoller(source, BundleStore(), interval=interval, jitter=0.0)
        delay = poller.poll_once()
        assert math.isfinite(delay) and 0.0 <= delay <= 86_400.0
        threading.Event().wait(0.0 * delay)

    def test_thread_survives_a_failing_reporter(self, bundle: ConfigBundle) -> None:
        class BrokenReporter(ErrorReporter):
            def config_fetch_failed(
                self, error: Exception, *, bundle_rejected: bool = False
            ) -> None:
                raise RuntimeError("reporter failed")

        fetched = threading.Event()

        class Source:
            calls = 0

            def fetch(self) -> FetchResult:
                Source.calls += 1
                if Source.calls == 1:
                    raise ConfigSourceError("down")
                fetched.set()
                return FetchResult(bundle=bundle)

        store = BundleStore()
        poller = ConfigPoller(
            Source(), store, reporter=BrokenReporter(), backoff_initial=0.01, backoff_max=0.01
        )
        poller.start()
        try:
            assert fetched.wait(5.0)
            assert store.wait_for_ready(5.0)
        finally:
            poller.stop()

    def test_wait_for_ready_returns_after_the_first_failed_attempt(self) -> None:
        store = BundleStore()
        poller = ConfigPoller(
            ScriptedSource([ConfigSourceError("down")]), store, backoff_initial=30.0
        )
        poller.start()
        try:
            done = threading.Event()
            result: list[bool] = []

            def wait() -> None:
                result.append(store.wait_for_ready())
                done.set()

            threading.Thread(target=wait, daemon=True).start()
            assert done.wait(5.0), "wait_for_ready() blocked after a failed fetch"
            assert result == [False]
            assert store.wait_for_ready(timeout=0.01) is False
        finally:
            poller.stop()

    def test_store_fork_handling_keeps_state(self, bundle: ConfigBundle) -> None:
        store = BundleStore()
        store.handle_fork()
        assert store.wait_for_ready(timeout=0.0) is False
        store.set_bundle(bundle, store.availability)
        store.handle_fork()
        assert store.wait_for_ready() is True
        assert store.bundle is bundle

    @pytest.mark.asyncio
    async def test_async_poller_reports_and_settles(self, bundle: ConfigBundle) -> None:
        reporter = ErrorReporter()
        store = AsyncBundleStore()
        source = ScriptedSource([ConfigSourceError("down"), FetchResult(bundle=bundle)])
        poller = AsyncConfigPoller(source, store, reporter=reporter, backoff_initial=0.25)
        assert await poller.poll_once() == 0.25
        assert await asyncio.wait_for(store.wait_for_ready(), 1.0) is False
        assert reporter.counters().consecutive_config_fetch_failures == 1
        await poller.poll_once()
        assert await store.wait_for_ready() is True
        assert reporter.counters().consecutive_config_fetch_failures == 0


def _strict_loads(body: bytes) -> Any:
    def reject(literal: str) -> Any:
        raise AssertionError(f"non-standard JSON literal {literal}")

    return json.loads(body, parse_constant=reject)


class TestEventSerialization:
    def test_non_finite_numbers_become_null(self) -> None:
        event = {
            "type": "track",
            "value": math.nan,
            "values": {"a": math.inf, "b": 1.5},
            "properties": {"nested": [1, -math.inf, {"deep": math.nan}], "ok": "x"},
        }
        decoded = _strict_loads(encode_batch([event]))["events"][0]
        assert decoded["value"] is None
        assert decoded["values"] == {"a": None, "b": 1.5}
        assert decoded["properties"] == {"nested": [1, None, {"deep": None}], "ok": "x"}

    def test_finite_payload_is_unchanged(self) -> None:
        event = {"type": "track", "value": 1.25, "properties": {"n": 3, "s": "x", "t": (1, 2)}}
        decoded = _strict_loads(encode_batch([event]))["events"][0]
        assert decoded == {
            "type": "track",
            "value": 1.25,
            "properties": {"n": 3, "s": "x", "t": [1, 2]},
        }

    def test_circular_reference_is_cut_off(self) -> None:
        loop: dict[str, Any] = {"name": "loop"}
        loop["self"] = loop
        decoded = _strict_loads(encode_batch([{"type": "track", "properties": loop}]))
        assert decoded["events"][0]["properties"]["name"] == "loop"
        assert json_safe(loop, MAX_DEPTH) is None

    def test_one_unserializable_event_does_not_drop_the_batch(self) -> None:
        class Unprintable:
            def __str__(self) -> str:
                raise RuntimeError("cannot print")

        good = {"type": "track", "event": "good"}
        bad = {"type": "track", "event": "bad", "properties": {"x": Unprintable()}}
        body, dropped = encode_batch_tolerant([good, bad, good])
        assert dropped == 1
        assert body is not None
        assert [event["event"] for event in _strict_loads(body)["events"]] == ["good", "good"]
        assert encode_batch_tolerant([bad]) == (None, 1)

    def test_assignment_row_keeps_its_own_columns_and_writes_null(self) -> None:
        entry = AssignmentLogEntry(
            unit_key="user-1",
            policy_id="pol_1",
            allocation_name="treatment",
            timestamp="2026-01-01T00:00:00.000Z",
            layer_id="layer_1",
            org_id="org",
            project_id="proj",
            env="production",
            type="decision",
            properties={"type": "overwritten", "env": "staging", "score": math.nan, "plan": "pro"},
        )
        row = entry.to_row()
        assert row["type"] == "decision"
        assert row["env"] == "production"
        assert row["score"] is None
        assert row["plan"] == "pro"
        json.dumps(row, allow_nan=False)


class Handler:
    def __init__(self, statuses: list[int]) -> None:
        self.statuses = statuses
        self.bodies: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.bodies.append(json.loads(request.content))
        return httpx.Response(self.statuses.pop(0) if self.statuses else 200)


def make_pipeline(handler: Handler, **overrides: Any) -> EventPipeline:
    options: dict[str, Any] = {
        "base_url": "https://events.traffical.test",
        "api_key": "key-1",
        "flush_interval": 60.0,
        "backoff_base": 0.001,
        "register_atexit": False,
        "transport": httpx.MockTransport(handler),
    }
    options.update(overrides)
    return EventPipeline(**options)


class TestEventDelivery:
    @pytest.mark.parametrize("status", [408, 429, 503])
    def test_retryable_status_is_retried(self, status: int) -> None:
        handler = Handler([status, 200])
        pipeline = make_pipeline(handler)
        try:
            pipeline.emit({"type": "track", "event": "a"})
            assert pipeline.flush(timeout=5.0)
        finally:
            pipeline.close(timeout=1.0)
        assert len(handler.bodies) == 2
        assert pipeline.rejected_count == 0

    @pytest.mark.parametrize("status", [400, 403, 404, 413, 422])
    def test_other_client_errors_drop_the_batch_and_are_counted(self, status: int) -> None:
        handler = Handler([status])
        pipeline = make_pipeline(handler)
        try:
            pipeline.emit({"type": "track", "event": "a"})
            pipeline.emit({"type": "track", "event": "b"})
            assert pipeline.flush(timeout=5.0)
        finally:
            pipeline.close(timeout=1.0)
        assert len(handler.bodies) == 1
        assert pipeline.rejected_count == 2
        assert pipeline.queue_size == 0

    def test_delivery_warnings_are_rate_limited(self, caplog: pytest.LogCaptureFixture) -> None:
        handler = Handler([400] * 50)
        pipeline = make_pipeline(handler, batch_size=1, reporter=ErrorReporter())
        try:
            with caplog.at_level(logging.WARNING, logger="traffical"):
                for index in range(50):
                    pipeline.emit({"type": "track", "event": str(index)})
                assert pipeline.flush(timeout=5.0)
        finally:
            pipeline.close(timeout=1.0)
        assert pipeline.rejected_count == 50
        assert len(caplog.records) == 1

    def test_non_finite_value_reaches_the_wire_as_null(self) -> None:
        handler = Handler([])
        pipeline = make_pipeline(handler)
        try:
            pipeline.emit({"type": "track", "event": "a", "value": math.nan})
            assert pipeline.flush(timeout=5.0)
        finally:
            pipeline.close(timeout=1.0)
        assert handler.bodies[0]["events"][0]["value"] is None

    def test_fork_gives_the_child_a_new_client_and_an_empty_queue(self) -> None:
        handler = Handler([])
        pipeline = make_pipeline(handler)
        try:
            flusher = pipeline._flusher
            assert flusher is not None
            pipeline.emit({"type": "track", "event": "queued before fork"})
            before = flusher._client
            flusher.handle_fork()
            assert flusher._client is not before
            assert before.is_closed is False
            assert pipeline.queue_size == 0
            pipeline.emit({"type": "track", "event": "after fork"})
            assert pipeline.flush(timeout=5.0)
            before.close()
        finally:
            pipeline.close(timeout=1.0)
        assert [e["event"] for body in handler.bodies for e in body["events"]] == ["after fork"]

    def test_queue_fork_handling_keeps_the_drop_counter(self) -> None:
        queue = EventQueue(max_size=1)
        queue.push({"n": 1})
        queue.push({"n": 2})
        queue.handle_fork()
        assert len(queue) == 0
        assert queue.dropped_count == 1


class CountingDict(OrderedDict[str, float]):
    """Counts how many keys iteration hands out, to detect a full scan."""

    visited = 0

    def __iter__(self) -> Iterator[str]:
        for key in super().__iter__():
            CountingDict.visited += 1
            yield key


class TestDedupCost:
    def test_insert_into_a_full_cache_does_not_scan_it(self) -> None:
        now = [0.0]
        dedup = DecisionDeduplicator(ttl_seconds=3600.0, max_entries=10_000, clock=lambda: now[0])
        for index in range(10_000):
            assert dedup.check_and_mark(f"key-{index}")

        counting = CountingDict(dedup._seen)
        dedup._seen = counting
        CountingDict.visited = 0
        for index in range(100):
            now[0] += 0.001
            assert dedup.check_and_mark(f"new-{index}")
        assert CountingDict.visited <= 400
        assert len(dedup._seen) == 10_000

    def test_expired_entries_are_evicted_from_the_front(self) -> None:
        now = [0.0]
        dedup = DecisionDeduplicator(ttl_seconds=10.0, max_entries=100, clock=lambda: now[0])
        dedup.check_and_mark("old-1")
        dedup.check_and_mark("old-2")
        now[0] = 6.0
        dedup.check_and_mark("recent")
        # A repeat inside the TTL is a duplicate and does not extend the entry.
        assert dedup.check_and_mark("old-2") is False
        now[0] = 11.0
        assert dedup.check_and_mark("trigger")
        assert list(dedup._seen) == ["recent", "trigger"]
        assert dedup.check_and_mark("old-1")
        assert dedup.check_and_mark("recent") is False
        now[0] = 30.0
        assert dedup.check_and_mark("recent")
        assert list(dedup._seen) == ["recent"]
