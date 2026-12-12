"""Event logger, assignment rows, on-demand refresh, bundle cache and shutdown bounds."""

from __future__ import annotations

import asyncio
import json
import math
import re
import threading
import time
from collections.abc import Callable
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import Any

import httpx
import pytest
from test_client_async import make_async_options
from test_client_sync import CONTEXT, DEFAULTS, EXPECTED_BASIC, EdgeRecorder, make_options

from traffical import (
    AssignmentLogEntry,
    AsyncTrafficalClient,
    BatchingSink,
    Event,
    TrafficalClient,
    TrafficalClientOptions,
)
from traffical.client import plain_context
from traffical.config import BundleFileCache, ConfigSourceError, InlineConfigSource
from traffical.engine.ids import new_ulid, stable_assignment_id
from traffical.events import EventPipeline
from traffical.events.flusher import MAX_BATCH_SIZE, MIN_ATTEMPT_TIMEOUT, encode_batch


@pytest.fixture
def basic_bundle(fixture_loader: Callable[[str], Any]) -> dict[str, Any]:
    bundle = fixture_loader("bundle_basic")
    assert isinstance(bundle, dict)
    return bundle


def _raise(*args: Any, **kwargs: Any) -> Any:
    raise RuntimeError("logger failure")


class TestEventLogger:
    def test_receives_every_event_without_cloud_delivery(
        self, basic_bundle: dict[str, Any]
    ) -> None:
        events: list[Event] = []
        recorder = EdgeRecorder(basic_bundle)
        options = make_options(recorder, event_logger=events.append, disable_cloud_events=True)
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            client.track_exposure(decision)
            client.track("purchase", {"sku": "a"}, decision_id=decision.decision_id, value=9.5)
        assert [event["type"] for event in events] == ["decision", "exposure", "track"]
        assert events[0]["id"] == decision.decision_id
        assert events[0]["unitKey"] == "user-abc"
        assert events[2]["unitKey"] == "user-abc"
        assert events[2]["value"] == 9.5
        assert recorder.batches == []

    def test_cloud_delivery_gets_the_same_events(self, basic_bundle: dict[str, Any]) -> None:
        events: list[Event] = []
        recorder = EdgeRecorder(basic_bundle)
        with TrafficalClient(make_options(recorder, event_logger=events.append)) as client:
            assert client.wait_for_ready(timeout=5.0)
            client.track_exposure(client.decide(CONTEXT, DEFAULTS))
            assert client.flush_events(timeout=5.0)
        assert [event["id"] for event in events] == [event["id"] for event in recorder.events]

    def test_event_is_a_scrubbed_copy(self, basic_bundle: dict[str, Any]) -> None:
        events: list[Event] = []

        def logger(event: Event) -> None:
            events.append(event)
            event["assignments"] = "changed by the logger"

        recorder = EdgeRecorder(basic_bundle)
        with TrafficalClient(make_options(recorder, event_logger=logger)) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            client.track("purchase", {"score": math.nan}, unit_key="user-abc")
            assert client.flush_events(timeout=5.0)
        assert decision.assignments == EXPECTED_BASIC
        assert recorder.events_of_type("decision")[0]["assignments"] == EXPECTED_BASIC
        assert events[1]["properties"] == {"score": None}
        json.dumps(events, allow_nan=False)

    def test_raising_logger_is_counted_and_delivery_continues(
        self, basic_bundle: dict[str, Any]
    ) -> None:
        recorder = EdgeRecorder(basic_bundle)
        with TrafficalClient(make_options(recorder, event_logger=_raise)) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            client.track_exposure(decision)
            assert client.flush_events(timeout=5.0)
            diagnostics = client.get_diagnostics()
        assert decision.assignments == EXPECTED_BASIC
        assert diagnostics.dropped_event_logs == 2
        assert len(recorder.events) == 2

    def test_no_events_are_built_when_nothing_consumes_them(
        self, basic_bundle: dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import traffical.client as client_module

        monkeypatch.setattr(client_module, "build_decision_event", _raise)
        monkeypatch.setattr(client_module, "build_exposure_event", _raise)
        monkeypatch.setattr(client_module, "build_track_event", _raise)
        options = make_options(EdgeRecorder(basic_bundle), disable_cloud_events=True)
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            client.track_exposure(decision)
            client.track("purchase", unit_key="user-abc")
            assert client.get_diagnostics().side_effect_errors == 0

    @pytest.mark.asyncio
    async def test_async_client(self, basic_bundle: dict[str, Any]) -> None:
        events: list[Event] = []
        options = make_async_options(EdgeRecorder(basic_bundle), event_logger=events.append)
        async with AsyncTrafficalClient(options) as client:
            assert await client.wait_for_ready(timeout=5.0)
            decision = await client.decide(CONTEXT, DEFAULTS)
            client.track_exposure(decision)
            client.track("purchase", decision_id=decision.decision_id)
        assert [event["type"] for event in events] == ["decision", "exposure", "track"]
        assert events[2]["unitKey"] == "user-abc"


class TestAssignmentEntries:
    def test_rows_for_a_decision(self, basic_bundle: dict[str, Any]) -> None:
        logged: list[AssignmentLogEntry] = []
        options = make_options(EdgeRecorder(basic_bundle), assignment_logger=logged.append)
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            logged_before = len(logged)
            first = client.assignment_entries(decision)
            second = client.assignment_entries(decision, "exposure")
        matched = [layer for layer in decision.metadata.layers if layer.policy_id]
        assert len(first) == len(second) == len(matched) > 0
        assert len(logged) == logged_before
        assert {entry.type for entry in first} == {"decision"}
        assert {entry.type for entry in second} == {"exposure"}
        for entry, layer, logged_entry in zip(first, matched, logged, strict=False):
            assert entry.unit_key == "user-abc"
            assert entry.decision_id == decision.decision_id
            assert entry.policy_id == layer.policy_id
            assert entry.allocation_name == layer.allocation_name
            assert entry.to_row() == logged_entry.to_row()
            json.dumps(entry.to_row(), allow_nan=False)

    def test_ids_are_stable_per_row(self, basic_bundle: dict[str, Any]) -> None:
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            other = client.decide(CONTEXT, DEFAULTS)
            decisions = client.assignment_entries(decision)
            again = client.assignment_entries(decision)
            exposures = client.assignment_entries(decision, "exposure")
            others = client.assignment_entries(other)
        assert decisions
        assert [entry.id for entry in decisions] == [entry.id for entry in again]
        ids = [entry.id for entry in (*decisions, *exposures, *others)]
        assert len(set(ids)) == len(ids)
        for entry in decisions:
            assert entry.id is not None
            assert re.fullmatch(r"asn_[0-7][0-9A-HJKMNP-TV-Z]{25}", entry.id)
            assert entry.id[4:14] == decision.decision_id[4:14]

    def test_id_for_a_decision_id_of_another_shape(self) -> None:
        first = stable_assignment_id("server-made-id", "layer", "policy", "decision")
        assert first == stable_assignment_id("server-made-id", "layer", "policy", "decision")
        assert first != stable_assignment_id("server-made-id", "layer", "policy", "exposure")
        assert first != stable_assignment_id("server-made-id", "layer2", "policy", "decision")
        assert re.fullmatch(r"asn_[0-7][0-9A-HJKMNP-TV-Z]{25}", first)

    def test_entry_names_the_unit_key_field(self, basic_bundle: dict[str, Any]) -> None:
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            entries = client.assignment_entries(decision)
        assert decision.metadata.unit_key_field == "userId"
        assert {entry.unit_key_field for entry in entries} == {"userId"}
        assert "unit_key_field" not in entries[0].to_row()

    def test_fallback_decision_has_no_rows(self) -> None:
        recorder = EdgeRecorder(config_status=500)
        garbage: Any = None
        with TrafficalClient(make_options(recorder)) as client:
            assert client.assignment_entries(client.decide(CONTEXT, DEFAULTS)) == []
            assert client.assignment_entries(garbage) == []
            assert client.get_diagnostics().side_effect_errors == 1

    @pytest.mark.asyncio
    async def test_async_client(self, basic_bundle: dict[str, Any]) -> None:
        async with AsyncTrafficalClient(make_async_options(EdgeRecorder(basic_bundle))) as client:
            assert await client.wait_for_ready(timeout=5.0)
            decision = await client.decide(CONTEXT, DEFAULTS)
            assert client.assignment_entries(decision)


class TestRefreshConfig:
    def test_refresh_picks_up_a_new_bundle(self, basic_bundle: dict[str, Any]) -> None:
        recorder = EdgeRecorder(basic_bundle)
        options = make_options(recorder, refresh_interval_seconds=3600.0)
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            recorder.bundle = {**basic_bundle, "version": "next"}
            assert client.get_diagnostics().config_version == basic_bundle["version"]
            assert client.refresh_config() is True
            assert client.get_diagnostics().config_version == "next"

    def test_failed_refresh_keeps_the_bundle(self, basic_bundle: dict[str, Any]) -> None:
        recorder = EdgeRecorder(basic_bundle)
        options = make_options(recorder, refresh_interval_seconds=3600.0)
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            recorder.config_status = 503
            assert client.refresh_config() is False
            assert client.get_params(CONTEXT, DEFAULTS) == EXPECTED_BASIC
            assert client.get_diagnostics().consecutive_config_fetch_failures == 1
        assert client.refresh_config() is False

    def test_server_mode(self) -> None:
        options = make_options(EdgeRecorder(), evaluation_mode="server")
        with TrafficalClient(options) as client:
            assert client.refresh_config() is True

    @pytest.mark.asyncio
    async def test_async_client(self, basic_bundle: dict[str, Any]) -> None:
        recorder = EdgeRecorder(basic_bundle)
        options = make_async_options(recorder, refresh_interval_seconds=3600.0)
        async with AsyncTrafficalClient(options) as client:
            assert await client.wait_for_ready(timeout=5.0)
            recorder.bundle = {**basic_bundle, "version": "next"}
            assert await client.refresh_config() is True
            assert client.get_diagnostics().config_version == "next"
            recorder.config_status = 500
            assert await client.refresh_config() is False


class TestBundleCache:
    def test_fetched_bundle_is_cached_and_used_on_the_next_start(
        self, basic_bundle: dict[str, Any], tmp_path: Path
    ) -> None:
        path = tmp_path / "nested" / "bundle.json"
        with TrafficalClient(
            make_options(EdgeRecorder(basic_bundle), config_cache_path=path)
        ) as client:
            assert client.wait_for_ready(timeout=5.0)
        assert json.loads(path.read_bytes())["version"] == basic_bundle["version"]
        assert [entry.name for entry in path.parent.iterdir()] == ["bundle.json"]

        offline = EdgeRecorder(config_status=503)
        with TrafficalClient(make_options(offline, config_cache_path=path)) as client:
            assert client.bundle is not None
            assert client.wait_for_ready() is True
            decision = client.decide(CONTEXT, DEFAULTS)
            diagnostics = client.get_diagnostics()
        assert decision.assignments == EXPECTED_BASIC
        assert decision.metadata.reason == "resolved"
        assert diagnostics.has_bundle is True

    def test_cache_wins_over_local_config(
        self, basic_bundle: dict[str, Any], tmp_path: Path
    ) -> None:
        path = tmp_path / "bundle.json"
        path.write_text(json.dumps({**basic_bundle, "version": "cached"}))
        options = make_options(
            EdgeRecorder(config_status=503), config_cache_path=path, local_config=basic_bundle
        )
        with TrafficalClient(options) as client:
            assert client.get_diagnostics().config_version == "cached"

    @pytest.mark.parametrize("content", ["{", "[]", '{"version": NaN}', '{"version": "v"}'])
    def test_unusable_cache_is_removed_and_reported(
        self, basic_bundle: dict[str, Any], tmp_path: Path, content: str
    ) -> None:
        path = tmp_path / "bundle.json"
        path.write_text(content)
        options = make_options(
            EdgeRecorder(config_status=503), config_cache_path=path, local_config=basic_bundle
        )
        with TrafficalClient(options) as client:
            diagnostics = client.get_diagnostics()
            assert diagnostics.config_version == basic_bundle["version"]
            assert diagnostics.rejected_bundles >= 1
        assert not path.exists()

    def test_write_failure_is_reported_and_the_bundle_is_still_used(
        self, basic_bundle: dict[str, Any], tmp_path: Path
    ) -> None:
        blocker = tmp_path / "not-a-directory"
        blocker.write_text("x")
        options = make_options(
            EdgeRecorder(basic_bundle), config_cache_path=blocker / "bundle.json"
        )
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            assert client.get_params(CONTEXT, DEFAULTS) == EXPECTED_BASIC
            diagnostics = client.get_diagnostics()
        # Both the read at start and the write after the fetch fail on this path.
        assert diagnostics.side_effect_errors == 2
        assert diagnostics.last_error is not None
        assert diagnostics.last_error.tag == "config.cache"

    def test_custom_source_neither_reads_nor_writes_the_cache(
        self, basic_bundle: dict[str, Any], tmp_path: Path
    ) -> None:
        path = tmp_path / "bundle.json"
        path.write_text(json.dumps({**basic_bundle, "version": "cached"}))
        options = make_options(
            EdgeRecorder(),
            config_source=InlineConfigSource(basic_bundle),
            config_cache_path=path,
        )
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            assert client.get_diagnostics().config_version == basic_bundle["version"]
        assert json.loads(path.read_text())["version"] == "cached"

    def test_unreadable_cache_raises_a_source_error(self, tmp_path: Path) -> None:
        assert BundleFileCache(tmp_path / "missing.json").load() is None
        with pytest.raises(ConfigSourceError):
            BundleFileCache(tmp_path).load()

    @pytest.mark.asyncio
    async def test_async_client(self, basic_bundle: dict[str, Any], tmp_path: Path) -> None:
        path = tmp_path / "bundle.json"
        options = make_async_options(EdgeRecorder(basic_bundle), config_cache_path=path)
        async with AsyncTrafficalClient(options) as client:
            assert await client.wait_for_ready(timeout=5.0)
        offline = make_async_options(EdgeRecorder(config_status=500), config_cache_path=path)
        async with AsyncTrafficalClient(offline) as client:
            assert (await client.decide(CONTEXT, DEFAULTS)).assignments == EXPECTED_BASIC


class FixedWidthInt:
    """Stands in for an integer scalar of a numeric library."""

    def __init__(self, value: int) -> None:
        self.value = value

    def __int__(self) -> int:
        return self.value

    def __index__(self) -> int:
        return self.value


class TestNumericScalars:
    def test_plain_context_converts_only_what_it_must(self) -> None:
        untouched = {"userId": "u", "n": 3, "x": 1.5, "flag": True, "tags": ["a"], "none": None}
        assert plain_context(untouched) is untouched

        context = {"userId": "u", "ratio": Fraction(1, 4), "price": Decimal("1.5")}
        converted = plain_context(context)
        assert converted is not context
        assert converted["ratio"] == 0.25 and type(converted["ratio"]) is float
        assert converted["price"] == Decimal("1.5")
        assert context["ratio"] == Fraction(1, 4)

    def test_decide_accepts_a_real_number_as_a_feature(self, basic_bundle: dict[str, Any]) -> None:
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide({"userId": "user-abc", "ratio": Fraction(1, 3)}, DEFAULTS)
            assert client.get_diagnostics().resolution_errors == 0
        assert decision.assignments == EXPECTED_BASIC

    def test_track_value_accepts_real_numbers_and_drops_non_finite(
        self, basic_bundle: dict[str, Any]
    ) -> None:
        recorder = EdgeRecorder(basic_bundle)
        values: Any = {"ratio": Fraction(1, 2), "bad": math.inf, "flag": True, "count": 3}
        ratio: Any = Fraction(3, 4)
        with TrafficalClient(make_options(recorder)) as client:
            client.track("a", unit_key="u", value=ratio, values=values)
            client.track("b", unit_key="u", value=math.nan)
            assert client.flush_events(timeout=5.0)
        first, second = recorder.events_of_type("track")
        assert first["value"] == 0.75
        assert first["values"] == {"ratio": 0.5, "count": 3}
        assert "value" not in second

    def test_event_properties_keep_numbers_as_numbers(self) -> None:
        event = {"properties": {"ratio": Fraction(1, 4), "price": Decimal("9.99")}}
        decoded = json.loads(encode_batch([event]))["events"][0]["properties"]
        assert decoded == {"ratio": 0.25, "price": "9.99"}


class TestTrackUnitKey:
    def test_unit_key_comes_from_the_decision(self, basic_bundle: dict[str, Any]) -> None:
        recorder = EdgeRecorder(basic_bundle)
        with TrafficalClient(make_options(recorder)) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            client.track("derived", decision_id=decision.decision_id)
            client.track("explicit", decision_id=decision.decision_id, unit_key="other")
            client.track("unknown", decision_id="dec_missing")
            assert client.flush_events(timeout=5.0)
        by_name = {event["event"]: event for event in recorder.events_of_type("track")}
        assert by_name["derived"]["unitKey"] == "user-abc"
        assert by_name["explicit"]["unitKey"] == "other"
        assert by_name["unknown"]["unitKey"] == ""

    def test_missing_unit_key_is_warned_about_once(
        self, basic_bundle: dict[str, Any], caplog: pytest.LogCaptureFixture
    ) -> None:
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            for _ in range(20):
                client.track("purchase")
        messages = [r.getMessage() for r in caplog.records if "unit key" in r.getMessage()]
        assert len(messages) == 1


class TestShutdown:
    def test_close_is_bounded_when_delivery_hangs(self, basic_bundle: dict[str, Any]) -> None:
        release = threading.Event()
        timeouts: list[float] = []

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/events/batch":
                timeouts.append(request.extensions["timeout"]["read"])
                release.wait(0.2)
                raise httpx.ReadTimeout("timed out", request=request)
            return httpx.Response(200, json=basic_bundle)

        options = make_options(
            EdgeRecorder(),
            transport=httpx.MockTransport(handler),
            close_timeout_seconds=0.5,
            events_timeout_seconds=30.0,
        )
        client = TrafficalClient(options)
        assert client.wait_for_ready(timeout=5.0)
        client.track("purchase", unit_key="user-abc")
        started = time.monotonic()
        client.close()
        elapsed = time.monotonic() - started
        release.set()
        assert elapsed < 3.0
        assert timeouts and all(timeout <= 0.5 for timeout in timeouts)

    def test_explicit_timeout_wins_over_the_option(self, basic_bundle: dict[str, Any]) -> None:
        seen: list[float] = []

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/events/batch":
                seen.append(request.extensions["timeout"]["read"])
                return httpx.Response(200)
            return httpx.Response(200, json=basic_bundle)

        options = make_options(
            EdgeRecorder(), transport=httpx.MockTransport(handler), close_timeout_seconds=60.0
        )
        client = TrafficalClient(options)
        client.track("purchase", unit_key="user-abc")
        client.close(timeout=2.0)
        assert seen and seen[0] <= 2.0

    def test_attempt_timeout_never_reaches_zero(self) -> None:
        seen: list[float] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.extensions["timeout"]["read"])
            return httpx.Response(200)

        pipeline = EventPipeline(
            base_url="https://events.traffical.test",
            api_key="k",
            flush_interval=60.0,
            register_atexit=False,
            transport=httpx.MockTransport(handler),
        )
        pipeline.emit({"type": "track"})
        pipeline.close(timeout=0.0)
        assert seen == [MIN_ATTEMPT_TIMEOUT]

    def test_shutdown_does_not_report_the_interrupted_fetch(
        self, basic_bundle: dict[str, Any]
    ) -> None:
        entered = threading.Event()
        release = threading.Event()
        calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            if calls > 1:
                entered.set()
                release.wait(5.0)
                raise httpx.ConnectError("closed", request=request)
            return httpx.Response(200, json=basic_bundle)

        options = make_options(
            EdgeRecorder(), transport=httpx.MockTransport(handler), disable_cloud_events=True
        )
        client = TrafficalClient(options)
        assert client.wait_for_ready(timeout=5.0)
        refresher = threading.Thread(target=client.refresh_config, daemon=True)
        refresher.start()
        assert entered.wait(5.0)
        client.close(timeout=0.2)
        release.set()
        refresher.join(5.0)
        assert client.get_diagnostics().config_fetch_failures == 0


class TestAsyncEmitFromAnotherThread:
    @pytest.mark.asyncio
    async def test_events_tracked_off_the_loop_are_delivered(
        self, basic_bundle: dict[str, Any]
    ) -> None:
        recorder = EdgeRecorder(basic_bundle)
        options = make_async_options(recorder, batch_size=2, flush_interval_seconds=3600.0)
        async with AsyncTrafficalClient(options) as client:
            assert await client.wait_for_ready(timeout=5.0)
            client.track("from the loop", unit_key="u")
            await asyncio.to_thread(client.track, "from a thread", None, unit_key="u")
            for _ in range(200):
                if len(recorder.events) >= 2:
                    break
                await asyncio.sleep(0.01)
            assert [event["event"] for event in recorder.events] == [
                "from the loop",
                "from a thread",
            ]

    def test_track_before_any_loop_keeps_the_event_queued(
        self, basic_bundle: dict[str, Any]
    ) -> None:
        recorder = EdgeRecorder(basic_bundle)
        client = AsyncTrafficalClient(make_async_options(recorder))
        client.track("early", unit_key="u")
        assert client.get_diagnostics().event_queue_size == 1

        async def run() -> None:
            assert await client.flush_events(timeout=5.0)
            await client.close()

        asyncio.run(run())
        assert [event["event"] for event in recorder.events] == ["early"]


class TestDedupCapacity:
    def test_option_sizes_every_dedup_cache(self, basic_bundle: dict[str, Any]) -> None:
        logged: list[AssignmentLogEntry] = []
        options = make_options(
            EdgeRecorder(basic_bundle), dedup_max_entries=5, assignment_logger=logged.append
        )
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            for index in range(50):
                client.track_exposure(client.decide({"userId": f"user-{index}"}, DEFAULTS))
            assert client._decision_dedup.size == 5
            assert client._exposure_dedup is not None
            assert client._exposure_dedup.size == 5
            assert client._assignments._dedup is not None
            assert client._assignments._dedup.size == 5

    @pytest.mark.parametrize("value", [0, -1, True])
    def test_invalid_capacity_is_rejected(self, value: Any) -> None:
        with pytest.raises(ValueError):
            TrafficalClientOptions(
                api_key="k", project_id="p", env="e", org_id="o", dedup_max_entries=value
            )


class TestBatchSize:
    def test_a_batch_never_exceeds_what_the_endpoint_accepts(
        self, basic_bundle: dict[str, Any]
    ) -> None:
        recorder = EdgeRecorder(basic_bundle)
        options = make_options(
            recorder,
            batch_size=50_000,
            max_event_queue_size=5_000,
            flush_interval_seconds=3600.0,
            track_decisions=False,
        )
        with TrafficalClient(options) as client:
            for index in range(MAX_BATCH_SIZE * 2 + 5):
                client.track("purchase", unit_key=f"user-{index}")
            assert client.flush_events(timeout=10.0)
        sizes = [len(batch["events"]) for batch in recorder.batches]
        assert sum(sizes) == MAX_BATCH_SIZE * 2 + 5
        assert max(sizes) == MAX_BATCH_SIZE


class TestIds:
    def test_ulid_shape_and_order(self) -> None:
        alphabet = set("0123456789ABCDEFGHJKMNPQRSTVWXYZ")
        ulid = new_ulid()
        assert len(ulid) == 26 and set(ulid) <= alphabet
        assert new_ulid(0)[:10] == "0000000000"
        assert new_ulid(1)[:10] == "0000000001"
        assert new_ulid(32)[:10] == "0000000010"
        assert new_ulid((1 << 48) - 1)[:10] == "7ZZZZZZZZZ"
        assert new_ulid(1_700_000_000_000)[:10] < new_ulid(1_700_000_000_001)[:10]
        assert len({new_ulid(5) for _ in range(1000)}) == 1000


class TestBatchingSink:
    def test_batches_reach_the_handler_in_order(self) -> None:
        batches: list[list[int]] = []
        sink: BatchingSink[int] = BatchingSink(
            batches.append, batch_size=3, flush_interval_seconds=60.0, register_atexit=False
        )
        for index in range(7):
            sink(index)
        assert sink.flush(timeout=5.0)
        sink.close()
        assert [item for batch in batches for item in batch] == list(range(7))
        assert all(len(batch) <= 3 for batch in batches)
        assert sink.delivered_count == 7
        assert sink.queue_size == 0

    def test_background_thread_delivers_at_the_batch_size(self) -> None:
        delivered = threading.Event()
        batches: list[list[int]] = []

        def handler(batch: list[int]) -> None:
            batches.append(batch)
            delivered.set()

        sink: BatchingSink[int] = BatchingSink(
            handler, batch_size=2, flush_interval_seconds=60.0, register_atexit=False
        )
        try:
            sink.put(1)
            sink.put(2)
            assert delivered.wait(5.0)
            assert batches == [[1, 2]]
        finally:
            sink.close()

    def test_steady_load_goes_out_in_full_batches(self) -> None:
        sizes: list[int] = []

        def handler(batch: list[int]) -> None:
            sizes.append(len(batch))
            time.sleep(0.002)

        sink: BatchingSink[int] = BatchingSink(
            handler, batch_size=100, flush_interval_seconds=60.0, register_atexit=False
        )
        try:
            for index in range(1050):
                sink.put(index)
                if index % 10 == 0:
                    time.sleep(0.0005)
            for _ in range(500):
                if sink.delivered_count == 1000:
                    break
                time.sleep(0.01)
            assert sizes == [100] * 10
            assert sink.queue_size == 50
        finally:
            sink.close()
        assert sizes == [100] * 10 + [50]

    def test_interval_flush_under_load_sends_one_partial_batch(self) -> None:
        sizes: list[int] = []

        def handler(batch: list[int]) -> None:
            sizes.append(len(batch))
            time.sleep(0.003)

        sink: BatchingSink[int] = BatchingSink(
            handler, batch_size=100, flush_interval_seconds=0.1, register_atexit=False
        )
        started = time.monotonic()
        count = 0
        while time.monotonic() - started < 0.6:
            sink.put(count)
            count += 1
            time.sleep(0.0003)
        sink.close()
        assert sum(sizes) == count
        partial = [size for size in sizes if size < 100]
        # One partial batch per elapsed interval, plus the one close() sends.
        assert len(partial) <= 8
        assert len(sizes) <= count // 100 + 8

    def test_partial_batch_waits_for_the_interval(self) -> None:
        delivered: list[float] = []
        sink: BatchingSink[int] = BatchingSink(
            lambda batch: delivered.append(time.monotonic()),
            batch_size=100,
            flush_interval_seconds=0.3,
            register_atexit=False,
        )
        try:
            started = time.monotonic()
            sink.put(1)
            time.sleep(0.1)
            assert delivered == []
            for _ in range(500):
                if delivered:
                    break
                time.sleep(0.01)
            assert delivered and delivered[0] - started >= 0.25
        finally:
            sink.close()

    def test_interval_delivers_a_partial_batch(self) -> None:
        delivered = threading.Event()
        sink: BatchingSink[int] = BatchingSink(
            lambda batch: delivered.set(),
            batch_size=100,
            flush_interval_seconds=0.02,
            register_atexit=False,
        )
        try:
            sink.put(1)
            assert delivered.wait(5.0)
        finally:
            sink.close()

    def test_put_does_not_wait_for_a_slow_handler(self) -> None:
        release = threading.Event()

        def slow(batch: list[int]) -> None:
            release.wait(5.0)

        sink: BatchingSink[int] = BatchingSink(
            slow,
            batch_size=1,
            flush_interval_seconds=60.0,
            register_atexit=False,
        )
        try:
            started = time.monotonic()
            for index in range(1000):
                sink.put(index)
            assert time.monotonic() - started < 1.0
        finally:
            release.set()
            sink.close()

    def test_full_queue_drops_the_oldest(self) -> None:
        batches: list[list[int]] = []
        sink: BatchingSink[int] = BatchingSink(
            batches.append,
            batch_size=100,
            flush_interval_seconds=60.0,
            max_queue_size=3,
            register_atexit=False,
        )
        for index in range(5):
            sink.put(index)
        sink.close()
        assert batches == [[2, 3, 4]]
        assert sink.dropped_count == 2

    def test_failing_handler_is_counted_and_later_batches_continue(self) -> None:
        errors: list[tuple[str, Exception]] = []
        seen: list[list[int]] = []

        def handler(batch: list[int]) -> None:
            if batch == [0]:
                raise RuntimeError("downstream unavailable")
            seen.append(batch)

        sink: BatchingSink[int] = BatchingSink(
            handler,
            batch_size=1,
            flush_interval_seconds=60.0,
            on_error=lambda tag, error: errors.append((tag, error)),
            register_atexit=False,
        )
        sink.put(0)
        sink.put(1)
        sink.close()
        assert seen == [[1]]
        assert sink.failed_count == 1
        assert sink.delivered_count == 1
        assert [tag for tag, _ in errors] == ["sink.handler"]

    def test_close_is_idempotent_and_put_after_close_is_ignored(self) -> None:
        batches: list[list[int]] = []
        sink: BatchingSink[int] = BatchingSink(batches.append, register_atexit=False)
        sink.put(1)
        sink.close()
        sink.close()
        sink.put(2)
        assert batches == [[1]]
        assert sink.queue_size == 0

    def test_fork_handling_empties_the_queue_and_restarts(self) -> None:
        batches: list[list[int]] = []
        sink: BatchingSink[int] = BatchingSink(
            batches.append, batch_size=100, flush_interval_seconds=60.0, register_atexit=False
        )
        sink.put(1)
        sink.handle_fork()
        assert sink.queue_size == 0
        sink.put(2)
        sink.close()
        assert batches == [[2]]

    def test_flush_gives_up_when_a_delivery_is_still_running(self) -> None:
        entered = threading.Event()
        release = threading.Event()

        def slow(batch: list[int]) -> None:
            entered.set()
            release.wait(5.0)

        sink: BatchingSink[int] = BatchingSink(
            slow, batch_size=1, flush_interval_seconds=60.0, register_atexit=False
        )
        try:
            sink.put(1)
            assert entered.wait(5.0)
            sink.put(2)
            assert sink.flush(timeout=0.05) is False
            assert sink.queue_size == 1
        finally:
            release.set()
            sink.close()
        assert sink.delivered_count == 2

    def test_flush_stops_at_its_deadline(self) -> None:
        def slow(batch: list[int]) -> None:
            time.sleep(0.05)

        sink: BatchingSink[int] = BatchingSink(
            slow, batch_size=1, flush_interval_seconds=60.0, register_atexit=False
        )
        sink.handle_fork()  # no background thread until the next put
        sink._items.extend(range(50))
        assert sink.flush(timeout=0.08) is False
        assert 0 < sink.queue_size < 50
        sink.close(timeout=0.0)

    def test_exit_hook_delivers_what_is_queued(self) -> None:
        batches: list[list[int]] = []
        sink: BatchingSink[int] = BatchingSink(
            batches.append, batch_size=100, flush_interval_seconds=60.0
        )
        hook = sink._atexit_hook
        assert hook is not None
        sink.put(1)
        hook()
        assert batches == [[1]]
        assert sink._atexit_hook is None

    def test_thread_ends_when_the_sink_is_dropped(self) -> None:
        sink: BatchingSink[int] = BatchingSink(
            lambda batch: None, flush_interval_seconds=0.01, register_atexit=False
        )
        sink.put(1)
        thread = sink._thread
        assert thread is not None
        del sink
        thread.join(5.0)
        assert not thread.is_alive()

    @pytest.mark.parametrize(
        "options",
        [{"batch_size": 0}, {"max_queue_size": 0}, {"flush_interval_seconds": 0}],
    )
    def test_invalid_options_are_rejected(self, options: dict[str, Any]) -> None:
        with pytest.raises(ValueError):
            BatchingSink(lambda batch: None, **options)

    def test_as_assignment_logger(self, basic_bundle: dict[str, Any]) -> None:
        rows: list[dict[str, Any]] = []

        def send(entries: list[AssignmentLogEntry]) -> None:
            rows.extend(entry.to_row() for entry in entries)

        sink: BatchingSink[AssignmentLogEntry] = BatchingSink(send, register_atexit=False)
        options = make_options(
            EdgeRecorder(basic_bundle), assignment_logger=sink, disable_cloud_events=True
        )
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            client.track_exposure(decision)
        sink.close()
        matched = sum(1 for layer in decision.metadata.layers if layer.policy_id)
        assert len(rows) == 2 * matched
        assert {row["type"] for row in rows} == {"decision", "exposure"}
