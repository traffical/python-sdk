"""Event payload conformance against sdk-spec/schemas/events.schema.json.

Three layers of coverage:

1. ``events_conformance.json`` — the spec's payload accept/reject vectors,
   validated against the schema (locks the 0.6.0 propensity fields + the
   contextual propensity 0.422379).
2. Real SDK-emitted exposure / decision / track payloads validated against the
   schema, so what the client actually puts on the wire stays schema-valid.
3. ``exposure_shape.json`` (S4) — the canonical trackExposure() shape: exactly
   one event with attributionOnly/already-exposed layers filtered out, or zero
   events, each emitted event schema-valid.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from conftest import load_fixture, sdk_spec_path
from jsonschema import Draft7Validator

from traffical import TrafficalClient, TrafficalClientOptions
from traffical.client import build_exposure_event, surviving_exposure_layers, utc_now_iso
from traffical.engine.types import Decision, DecisionMetadata, LayerMetadata
from traffical.events.dedup import DecisionDeduplicator, exposure_dedup_key


def _spec_available() -> bool:
    fixtures = sdk_spec_path() / "test-vectors" / "fixtures"
    schema = sdk_spec_path() / "schemas" / "events.schema.json"
    return fixtures.is_dir() and schema.is_file()


pytestmark = pytest.mark.skipif(
    not _spec_available(), reason="sdk-spec checkout (schema + fixtures) not available"
)


@pytest.fixture(scope="module")
def events_validator() -> Draft7Validator:
    schema = json.loads((sdk_spec_path() / "schemas" / "events.schema.json").read_text())
    Draft7Validator.check_schema(schema)
    return Draft7Validator(schema)


# --- 1. events_conformance.json accept/reject vectors -----------------------


def _events_cases() -> list[Any]:
    if not _spec_available():
        return [pytest.param({}, marks=pytest.mark.skip(reason="sdk-spec not available"))]
    return [
        pytest.param(case, id=case["name"])
        for case in load_fixture("events_conformance")["testCases"]
    ]


@pytest.mark.parametrize("case", _events_cases())
def test_events_conformance_vectors(
    case: dict[str, Any], events_validator: Draft7Validator
) -> None:
    event = case["event"]
    is_valid = events_validator.is_valid(event)
    assert is_valid == case["valid"], (
        f"{case['name']}: schema validity {is_valid} != expected {case['valid']}"
    )
    if case["name"] == "contextual_exposure_with_propensity":
        assert event["layers"][0]["probability"] == pytest.approx(0.422379, abs=1e-6)


# --- 2. real SDK-emitted payloads validate against the schema ---------------


class _Recorder:
    """Mock edge worker: serves a bundle and captures posted event batches."""

    def __init__(self, bundle: dict[str, Any]) -> None:
        self.bundle = bundle
        self.batches: list[dict[str, Any]] = []

    @property
    def events(self) -> list[dict[str, Any]]:
        return [event for batch in self.batches for event in batch["events"]]

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.startswith("/v1/config/"):
            return httpx.Response(200, json=self.bundle, headers={"ETag": '"v1"'})
        if path == "/v1/events/batch":
            self.batches.append(json.loads(request.content))
            return httpx.Response(200, json={"accepted": True})
        return httpx.Response(404)


def _options(recorder: _Recorder) -> TrafficalClientOptions:
    return TrafficalClientOptions(
        api_key="sk_test",
        project_id="proj_test",
        env="production",
        org_id="org_test",
        transport=httpx.MockTransport(recorder.handler),
        event_flush_interval_seconds=60.0,
        event_batch_size=100,
    )


def test_emitted_payloads_validate_against_schema(
    fixture_loader: Callable[[str], Any], events_validator: Draft7Validator
) -> None:
    bundle = fixture_loader("bundle_contextual")
    bundle["layers"][0]["policies"][0]["contextualModel"]["generatedAt"] = (
        "2024-05-30T12:00:00.000Z"
    )
    recorder = _Recorder(bundle)
    context = {"userId": "user-low-engage", "engagement_score": 1, "device_type": "desktop"}
    with TrafficalClient(_options(recorder)) as client:
        assert client.wait_for_ready(timeout=5.0)
        decision = client.decide(context, {"ui.heroVariant": "default"})
        client.track_exposure(decision)
        client.track("purchase", {"orderId": "o1"}, decision_id=decision.decision_id, value=9.99)
        assert client.flush_events(timeout=5.0)

    by_type = {event["type"]: event for event in recorder.events}
    assert set(by_type) == {"decision", "exposure", "track"}
    for event in recorder.events:
        errors = sorted(events_validator.iter_errors(event), key=str)
        assert not errors, f"{event['type']} payload failed schema: {[e.message for e in errors]}"

    # The real emitted contextual exposure carries the locked propensity.
    exposure = by_type["exposure"]
    assert exposure["layers"][0]["probability"] == pytest.approx(0.422379, abs=1e-6)
    assert exposure["configVersion"] == bundle["version"]


# --- 3. exposure_shape.json canonical S4 shape ------------------------------


# exposure_shape.json does not encode param -> layer ownership; declare it so
# the assignment-narrowing half of S4 is exercised against the fixture.
_LAYER_OWNERSHIP: dict[str, str] = {
    "ui.heroVariant": "layer_hero",
    "checkout.buttonColor": "layer_checkout",
}


def _layer_from_fixture(raw: dict[str, Any], assignments: dict[str, Any]) -> LayerMetadata:
    owned = tuple(key for key, layer_id in _LAYER_OWNERSHIP.items() if layer_id == raw["layerId"])
    return LayerMetadata(
        layer_id=raw["layerId"],
        bucket=raw["bucket"],
        policy_id=raw.get("policyId"),
        policy_key=raw.get("policyKey"),
        allocation_name=raw.get("allocationName"),
        allocation_key=raw.get("allocationKey"),
        probability=raw.get("probability"),
        model_version=raw.get("modelVersion"),
        attribution_only=bool(raw.get("attributionOnly", False)),
        assignment_keys=tuple(key for key in owned if key in assignments),
    )


def _decision_from_fixture(case: dict[str, Any]) -> Decision:
    assignments = dict(case["assignments"])
    layers = tuple(_layer_from_fixture(raw, assignments) for raw in case["resolvedLayers"])
    return Decision(
        decision_id="dec_shape",
        assignments=assignments,
        metadata=DecisionMetadata(
            timestamp=utc_now_iso(),
            unit_key_value=case["unitKey"],
            layers=layers,
            config_version=case.get("configVersion"),
        ),
    )


def _exposure_cases() -> list[Any]:
    if not _spec_available():
        return [pytest.param({}, marks=pytest.mark.skip(reason="sdk-spec not available"))]
    return [
        pytest.param(case, id=case["name"]) for case in load_fixture("exposure_shape")["testCases"]
    ]


@pytest.mark.parametrize("case", _exposure_cases())
def test_exposure_shape(case: dict[str, Any], events_validator: Draft7Validator) -> None:
    decision = _decision_from_fixture(case)

    # Seed the session dedup with the already-exposed (layer, allocation) rows,
    # mapping each to its policyId via the resolved layers (the SDK keys dedup
    # on policyId, the fixture states it as layerId).
    dedup = DecisionDeduplicator(ttl_seconds=1800.0)
    policy_by_layer = {
        layer.layer_id: layer.policy_id for layer in decision.metadata.layers if layer.policy_id
    }
    for seen in case["alreadyExposed"]:
        policy_id = policy_by_layer[seen["layerId"]]
        dedup.check_and_mark(exposure_dedup_key(case["unitKey"], policy_id, seen["allocationName"]))

    options = TrafficalClientOptions(
        api_key="sk_test", project_id="proj_test", env="production", org_id="org_test"
    )
    layers = surviving_exposure_layers(decision, dedup)
    event = build_exposure_event(decision, options, utc_now_iso(), layers)

    expected_events = case["expectedEvents"]
    if not expected_events:
        assert event is None, f"{case['name']}: expected no exposure event"
        return

    assert event is not None, f"{case['name']}: expected one exposure event"
    (expected,) = expected_events
    emitted_layer_ids = [layer["layerId"] for layer in event["layers"]]
    assert emitted_layer_ids == [layer["layerId"] for layer in expected["layers"]]
    assert event["unitKey"] == expected["unitKey"]
    # Assignments narrow to the surviving layers' parameters (S4).
    assert set(event["assignments"]) == set(expected["assignments"])
    assert events_validator.is_valid(event), f"{case['name']}: emitted event not schema-valid"
