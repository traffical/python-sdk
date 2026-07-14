"""Parity tests for AsyncTrafficalClient (httpx MockTransport, pytest-asyncio)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx
import pytest
from test_client_sync import (
    CONTEXT,
    DEFAULTS,
    EXPECTED_BASIC,
    EdgeRecorder,
    build_resolve_response,
    resolve_fixture_case,
)

from traffical import AssignmentLogEntry, AsyncTrafficalClient, TrafficalClientOptions


def make_async_options(recorder: EdgeRecorder, **overrides: Any) -> TrafficalClientOptions:
    transport = httpx.MockTransport(recorder.handler)
    base: dict[str, Any] = {
        "api_key": "sk_test",
        "project_id": "proj_test",
        "env": "production",
        "org_id": "org_test",
        "transport": transport,
        "async_transport": transport,
        "event_flush_interval_seconds": 60.0,
        "event_batch_size": 100,
    }
    base.update(overrides)
    return TrafficalClientOptions(**base)


@pytest.fixture
def basic_bundle(fixture_loader: Callable[[str], Any]) -> dict[str, Any]:
    bundle = fixture_loader("bundle_basic")
    assert isinstance(bundle, dict)
    return bundle


@pytest.mark.asyncio
async def test_async_init_wait_ready_get_params(basic_bundle: dict[str, Any]) -> None:
    recorder = EdgeRecorder(basic_bundle)
    async with AsyncTrafficalClient(make_async_options(recorder)) as client:
        assert await client.wait_for_ready(timeout=5.0)
        params = await client.get_params(CONTEXT, DEFAULTS)
        assert params == EXPECTED_BASIC


@pytest.mark.asyncio
async def test_async_decide_track_exposure_and_flush(basic_bundle: dict[str, Any]) -> None:
    recorder = EdgeRecorder(basic_bundle)
    async with AsyncTrafficalClient(make_async_options(recorder)) as client:
        assert await client.wait_for_ready(timeout=5.0)
        decision = await client.decide(CONTEXT, DEFAULTS)
        assert decision.assignments == EXPECTED_BASIC

        client.track_exposure(decision)
        client.track("purchase", value=1.5, decision_id=decision.decision_id)
        assert await client.flush_events(timeout=5.0)

    exposures = recorder.events_of_type("exposure")
    assert len(exposures) == 1
    assert exposures[0]["decisionId"] == decision.decision_id
    assert exposures[0]["unitKey"] == "user-abc"

    decisions = recorder.events_of_type("decision")
    assert len(decisions) == 1

    tracks = recorder.events_of_type("track")
    assert len(tracks) == 1
    assert tracks[0]["value"] == 1.5
    assert tracks[0]["attribution"]


@pytest.mark.asyncio
async def test_async_lazy_start_without_context_manager(basic_bundle: dict[str, Any]) -> None:
    recorder = EdgeRecorder(basic_bundle)
    client = AsyncTrafficalClient(make_async_options(recorder))
    try:
        assert await client.wait_for_ready(timeout=5.0)
        assert (await client.get_params(CONTEXT, DEFAULTS)) == EXPECTED_BASIC
    finally:
        await client.close()
        await client.close()


@pytest.mark.asyncio
async def test_async_fail_open_when_config_unreachable() -> None:
    recorder = EdgeRecorder(None, config_status=500)
    async with AsyncTrafficalClient(make_async_options(recorder)) as client:
        assert not await client.wait_for_ready(timeout=0.05)
        assert (await client.get_params(CONTEXT, DEFAULTS)) == DEFAULTS
        decision = await client.decide(CONTEXT, DEFAULTS)
        assert decision.assignments == DEFAULTS
        client.track_exposure(decision)


@pytest.mark.asyncio
async def test_async_initial_bundle_offline(basic_bundle: dict[str, Any]) -> None:
    captured: list[AssignmentLogEntry] = []
    recorder = EdgeRecorder(None, config_status=500)
    options = make_async_options(
        recorder,
        local_config=basic_bundle,
        poll_interval_seconds=0,
        disable_cloud_events=True,
        track_decisions=False,
        assignment_logger=captured.append,
    )
    async with AsyncTrafficalClient(options) as client:
        assert await client.wait_for_ready(timeout=1.0)
        assert (await client.get_params(CONTEXT, DEFAULTS)) == EXPECTED_BASIC
        decision = await client.decide(CONTEXT, DEFAULTS)

    assert recorder.batches == []
    assert [entry.type for entry in captured] == ["decision"]
    assert captured[0].unit_key == "user-abc"
    assert captured[0].policy_id == "policy_color_test"
    assert captured[0].decision_id == decision.decision_id


@pytest.mark.asyncio
async def test_async_server_mode_round_trip(fixture_loader: Callable[[str], Any]) -> None:
    case = resolve_fixture_case(fixture_loader)
    recorder = EdgeRecorder(resolve_response=build_resolve_response(case))
    defaults: dict[str, Any] = {"ui.color": "#FFFFFF", "pricing.discount": 0, "selected.index": 0}
    options = make_async_options(recorder, evaluation_mode="server")
    async with AsyncTrafficalClient(options) as client:
        assert await client.wait_for_ready(timeout=1.0)
        context = case["request"]["context"]

        params = await client.get_params(context, defaults)
        assert params == case["expectedAssignments"]

        decision = await client.decide(context, defaults)
        assert decision.decision_id == "dec_srv_1"
        assert decision.assignments == case["expectedAssignments"]
        assert decision.metadata.unit_key_value == context["userId"]
        assert decision.metadata.config_version == "v-test"

    body = recorder.resolve_requests[0]
    assert body["context"] == context
    assert body["parameters"] == list(defaults)


@pytest.mark.asyncio
async def test_async_server_mode_fail_open() -> None:
    recorder = EdgeRecorder(resolve_status=503)
    options = make_async_options(recorder, evaluation_mode="server")
    async with AsyncTrafficalClient(options) as client:
        assert (await client.get_params(CONTEXT, DEFAULTS)) == DEFAULTS
        decision = await client.decide(CONTEXT, DEFAULTS)
        assert decision.assignments == DEFAULTS
