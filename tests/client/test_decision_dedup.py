"""Decision events when the config changes under a running client.

A client that is already running when an experiment starts has to report the
decisions of every allocation. A control group usually gets the values it had
before, so the values alone do not tell its new decision from the old one.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from typing import Any

import httpx
import pytest

from traffical import AsyncTrafficalClient, Decision, TrafficalClient, TrafficalClientOptions

USERS = [f"user-{i}" for i in range(1000)]
DEFAULTS: dict[str, Any] = {"ui.color": "red"}

EXPERIMENT: dict[str, Any] = {
    "id": "pol_color",
    "key": "color-test",
    "state": "running",
    "kind": "static",
    "conditions": [],
    "allocations": [
        {
            "id": "a0",
            "name": "Control",
            "key": "control",
            "bucketRange": [0, 499],
            # The same value as the parameter default.
            "overrides": {"ui.color": "blue"},
        },
        {
            "id": "a1",
            "name": "Treatment",
            "key": "treatment",
            "bucketRange": [500, 999],
            "overrides": {"ui.color": "green"},
        },
    ],
}

# Learns from `country`, so that is part of each of its decisions.
CONTEXTUAL: dict[str, Any] = {
    **EXPERIMENT,
    "kind": "adaptive",
    "contextLogging": {"allowedFields": ["country"]},
}


def make_bundle(version: str, *policies: dict[str, Any]) -> dict[str, Any]:
    return {
        "version": version,
        "orgId": "org_test",
        "projectId": "proj_test",
        "env": "production",
        "hashing": {"unitKey": "userId", "bucketCount": 1000},
        "parameters": [
            {
                "key": "ui.color",
                "type": "string",
                "default": "blue",
                "layerId": "layer_ui",
                "namespace": "ui",
            }
        ],
        "layers": [{"id": "layer_ui", "policies": list(policies)}],
    }


def make_options(
    bundles: list[dict[str, Any]], events: list[dict[str, Any]]
) -> TrafficalClientOptions:
    """Serves one config after the other; the last one stays. Collects the decision events."""
    remaining = list(bundles)

    def serve(request: httpx.Request) -> httpx.Response:
        bundle = remaining.pop(0) if len(remaining) > 1 else remaining[0]
        return httpx.Response(200, json=bundle, headers={"ETag": f'"{bundle["version"]}"'})

    def log(event: dict[str, Any]) -> None:
        if event["type"] == "decision":
            events.append(event)

    transport = httpx.MockTransport(serve)
    return TrafficalClientOptions(
        api_key="sk_test",
        project_id="proj_test",
        env="production",
        org_id="org_test",
        transport=transport,
        async_transport=transport,
        refresh_interval_seconds=0,  # Refreshes are triggered by hand.
        disable_cloud_events=True,
        event_logger=log,
    )


def assigned(decisions: Iterable[Decision]) -> Counter[str | None]:
    return Counter(decision.metadata.layers[0].allocation_name for decision in decisions)


def reported(events: list[dict[str, Any]]) -> Counter[str | None]:
    return Counter(event["layers"][0].get("allocationName") for event in events)


def assert_both_groups_reported(
    decisions: Iterable[Decision], events: list[dict[str, Any]]
) -> None:
    groups = assigned(decisions)
    assert groups["Control"] > 400
    assert groups["Treatment"] > 400
    assert reported(events) == groups


def test_experiment_that_starts_reports_its_control_group() -> None:
    events: list[dict[str, Any]] = []
    options = make_options([make_bundle("v1"), make_bundle("v2", EXPERIMENT)], events)
    with TrafficalClient(options) as client:
        assert client.wait_for_ready(timeout=5.0)
        for user in USERS:
            client.decide({"userId": user}, DEFAULTS)
        assert reported(events) == {None: 1000}
        events.clear()

        assert client.refresh_config()
        decisions = [client.decide({"userId": user}, DEFAULTS) for user in USERS]
        assert_both_groups_reported(decisions, events)


@pytest.mark.asyncio
async def test_async_experiment_that_starts_reports_its_control_group() -> None:
    events: list[dict[str, Any]] = []
    options = make_options([make_bundle("v1"), make_bundle("v2", EXPERIMENT)], events)
    async with AsyncTrafficalClient(options) as client:
        assert await client.wait_for_ready(timeout=5.0)
        for user in USERS:
            await client.decide({"userId": user}, DEFAULTS)
        assert reported(events) == {None: 1000}
        events.clear()

        assert await client.refresh_config()
        decisions = [await client.decide({"userId": user}, DEFAULTS) for user in USERS]
        assert_both_groups_reported(decisions, events)


def test_unchanged_outcome_is_reported_once_across_refreshes() -> None:
    events: list[dict[str, Any]] = []
    options = make_options([make_bundle("v1", EXPERIMENT), make_bundle("v2", EXPERIMENT)], events)
    with TrafficalClient(options) as client:
        assert client.wait_for_ready(timeout=5.0)
        for _ in range(2):
            for user in USERS:
                client.decide({"userId": user}, DEFAULTS)
        assert client.refresh_config()
        assert client.bundle is not None
        assert client.bundle.version == "v2"
        for user in USERS:
            client.decide({"userId": user}, DEFAULTS)
    assert len(events) == 1000


@pytest.mark.asyncio
async def test_async_unchanged_outcome_is_reported_once_across_refreshes() -> None:
    events: list[dict[str, Any]] = []
    options = make_options([make_bundle("v1", EXPERIMENT), make_bundle("v2", EXPERIMENT)], events)
    async with AsyncTrafficalClient(options) as client:
        assert await client.wait_for_ready(timeout=5.0)
        for _ in range(2):
            for user in USERS:
                await client.decide({"userId": user}, DEFAULTS)
        assert await client.refresh_config()
        assert client.bundle is not None
        assert client.bundle.version == "v2"
        for user in USERS:
            await client.decide({"userId": user}, DEFAULTS)
    assert len(events) == 1000


def test_context_that_cannot_be_serialized_is_still_reported() -> None:
    circular: dict[str, Any] = {}
    circular["self"] = circular
    events: list[dict[str, Any]] = []
    options = make_options([make_bundle("v1", CONTEXTUAL)], events)
    with TrafficalClient(options) as client:
        assert client.wait_for_ready(timeout=5.0)
        for _ in range(2):
            decision = client.decide({"userId": "user-1", "country": circular}, DEFAULTS)
            assert decision.metadata.reason == "resolved"
        assert client.get_diagnostics().last_error is None
    assert len(events) == 1
