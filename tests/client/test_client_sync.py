"""End-to-end tests for the synchronous TrafficalClient (httpx MockTransport only)."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from traffical import AssignmentLogEntry, Decision, TrafficalClient, TrafficalClientOptions

CONTEXT = {"userId": "user-abc"}
DEFAULTS: dict[str, Any] = {
    "ui.primaryColor": "#FFFFFF",
    "ui.buttonText": "Buy",
    "pricing.discount": 99,
}
EXPECTED_BASIC = {
    "ui.primaryColor": "#0000FF",
    "ui.buttonText": "Click Me",
    "pricing.discount": 0,
}


class EdgeRecorder:
    """Mock edge worker: serves config, accepts event batches, replays resolves."""

    def __init__(
        self,
        bundle: dict[str, Any] | None = None,
        *,
        config_status: int = 200,
        resolve_response: dict[str, Any] | None = None,
        resolve_status: int = 200,
    ) -> None:
        self.bundle = bundle
        self.config_status = config_status
        self.resolve_response = resolve_response
        self.resolve_status = resolve_status
        self.config_requests: list[httpx.Request] = []
        self.resolve_requests: list[dict[str, Any]] = []
        self.batches: list[dict[str, Any]] = []

    @property
    def events(self) -> list[dict[str, Any]]:
        return [event for batch in self.batches for event in batch["events"]]

    def events_of_type(self, event_type: str) -> list[dict[str, Any]]:
        return [e for e in self.events if e["type"] == event_type]

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.startswith("/v1/config/"):
            self.config_requests.append(request)
            if self.config_status != 200 or self.bundle is None:
                return httpx.Response(self.config_status if self.config_status != 200 else 500)
            return httpx.Response(200, json=self.bundle, headers={"ETag": '"v1"'})
        if path == "/v1/events/batch":
            self.batches.append(json.loads(request.content))
            return httpx.Response(200, json={"accepted": True})
        if path == "/v1/resolve":
            self.resolve_requests.append(json.loads(request.content))
            if self.resolve_status != 200 or self.resolve_response is None:
                return httpx.Response(self.resolve_status if self.resolve_status != 200 else 500)
            return httpx.Response(200, json=self.resolve_response)
        return httpx.Response(404)


def make_options(recorder: EdgeRecorder, **overrides: Any) -> TrafficalClientOptions:
    transport = httpx.MockTransport(recorder.handler)
    base: dict[str, Any] = {
        "api_key": "sk_test",
        "project_id": "proj_test",
        "env": "production",
        "org_id": "org_test",
        "transport": transport,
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


def resolve_fixture_case(fixture_loader: Callable[[str], Any]) -> dict[str, Any]:
    fixture = fixture_loader("expected_resolve")
    case = fixture["testCases"][0]
    assert isinstance(case, dict)
    return case


def test_init_wait_ready_get_params_matches_fixture(basic_bundle: dict[str, Any]) -> None:
    recorder = EdgeRecorder(basic_bundle)
    with TrafficalClient(make_options(recorder)) as client:
        assert client.wait_for_ready(timeout=5.0)
        params = client.get_params(CONTEXT, DEFAULTS)
        assert params == EXPECTED_BASIC
        assert client.bundle is not None
        assert client.bundle.project_id == "proj_test"


def test_decide_and_track_exposure_enqueue_well_formed_events(
    basic_bundle: dict[str, Any],
) -> None:
    recorder = EdgeRecorder(basic_bundle)
    with TrafficalClient(make_options(recorder)) as client:
        assert client.wait_for_ready(timeout=5.0)
        decision = client.decide(CONTEXT, DEFAULTS)
        assert decision.assignments == EXPECTED_BASIC
        assert decision.metadata.unit_key_value == "user-abc"

        client.track_exposure(decision)
        assert client.flush_events(timeout=5.0)

    exposures = recorder.events_of_type("exposure")
    assert len(exposures) == 1
    exposure = exposures[0]
    assert exposure["decisionId"] == decision.decision_id
    assert exposure["unitKey"] == "user-abc"
    assert exposure["orgId"] == "org_test"
    assert exposure["projectId"] == "proj_test"
    assert exposure["env"] == "production"
    assert exposure["assignments"] == EXPECTED_BASIC
    assert exposure["sdkName"] == "python"
    assert exposure["id"].startswith("exp_")
    assert exposure["configVersion"] == basic_bundle["version"]
    for layer in exposure["layers"]:
        assert isinstance(layer["layerId"], str)
        assert isinstance(layer["bucket"], int)
        assert "probability" not in layer  # static policies carry no propensity
        assert "modelVersion" not in layer
    assert {layer["layerId"] for layer in exposure["layers"]} == {"layer_ui", "layer_pricing"}


def test_decision_events_are_tracked_and_deduplicated(basic_bundle: dict[str, Any]) -> None:
    recorder = EdgeRecorder(basic_bundle)
    with TrafficalClient(make_options(recorder)) as client:
        assert client.wait_for_ready(timeout=5.0)
        first = client.decide(CONTEXT, DEFAULTS)
        second = client.decide(CONTEXT, DEFAULTS)
        assert first.assignments == second.assignments
        assert client.flush_events(timeout=5.0)

    decisions = recorder.events_of_type("decision")
    assert len(decisions) == 1
    assert decisions[0]["id"] == first.decision_id
    assert decisions[0]["requestedParameters"] == list(DEFAULTS)
    assert decisions[0]["configVersion"] == basic_bundle["version"]
    latency = decisions[0]["latencyMs"]
    assert isinstance(latency, int) and not isinstance(latency, bool)


def test_track_with_attribution_from_cached_decision(basic_bundle: dict[str, Any]) -> None:
    recorder = EdgeRecorder(basic_bundle)
    with TrafficalClient(make_options(recorder, track_decisions=False)) as client:
        assert client.wait_for_ready(timeout=5.0)
        decision = client.decide(CONTEXT, DEFAULTS)
        client.track(
            "purchase",
            {"orderId": "ord_1"},
            decision_id=decision.decision_id,
            unit_key="user-abc",
            value=9.99,
        )
        assert client.flush_events(timeout=5.0)

    tracks = recorder.events_of_type("track")
    assert len(tracks) == 1
    track = tracks[0]
    assert track["event"] == "purchase"
    assert track["value"] == 9.99
    assert track["properties"] == {"orderId": "ord_1"}
    assert track["unitKey"] == "user-abc"
    assert track["decisionId"] == decision.decision_id
    assert track["id"].startswith("trk_")
    attribution = track["attribution"]
    assert attribution
    for row in attribution:
        assert set(row) == {"layerId", "policyId", "allocationName"}


def test_fail_open_when_config_unreachable() -> None:
    recorder = EdgeRecorder(None, config_status=500)
    with TrafficalClient(make_options(recorder)) as client:
        assert not client.wait_for_ready(timeout=0.05)
        assert client.get_params(CONTEXT, DEFAULTS) == DEFAULTS
        decision = client.decide(CONTEXT, DEFAULTS)
        assert isinstance(decision, Decision)
        assert decision.assignments == DEFAULTS
        client.track_exposure(decision)
        client.track("noop")


def test_initial_bundle_offline_with_assignment_logger(basic_bundle: dict[str, Any]) -> None:
    captured: list[AssignmentLogEntry] = []
    recorder = EdgeRecorder(None, config_status=500)
    options = make_options(
        recorder,
        local_config=basic_bundle,
        poll_interval_seconds=0,
        disable_cloud_events=True,
        track_decisions=False,
        assignment_logger=captured.append,
    )
    with TrafficalClient(options) as client:
        assert client.wait_for_ready(timeout=1.0)
        assert client.get_params(CONTEXT, DEFAULTS) == EXPECTED_BASIC
        decision = client.decide(CONTEXT, DEFAULTS)
        repeat = client.decide(CONTEXT, DEFAULTS)
        assert repeat.assignments == decision.assignments
        client.track_exposure(decision)
        assert client.flush_events(timeout=1.0)

    assert recorder.batches == []
    assert [entry.type for entry in captured] == ["decision", "exposure"]
    entry = captured[0]
    assert entry.unit_key == "user-abc"
    assert entry.policy_id == "policy_color_test"
    assert entry.allocation_name == "control"
    assert entry.layer_id == "layer_ui"
    assert entry.org_id == "org_test"
    assert entry.project_id == "proj_test"
    assert entry.env == "production"
    assert entry.decision_id == decision.decision_id
    assert entry.sdk_name == "python"
    assert entry.id is not None and entry.id.startswith("asn_")
    assert isinstance(entry.bucket, int) and 0 <= entry.bucket < 1000
    assert entry.probability is None  # static policies carry no propensity
    assert entry.model_version is None
    assert entry.config_version == basic_bundle["version"]


def test_assignment_logger_dedup_can_be_disabled(basic_bundle: dict[str, Any]) -> None:
    captured: list[AssignmentLogEntry] = []
    recorder = EdgeRecorder(basic_bundle)
    options = make_options(
        recorder,
        deduplicate_assignment_logger=False,
        assignment_logger=captured.append,
    )
    with TrafficalClient(options) as client:
        assert client.wait_for_ready(timeout=5.0)
        client.decide(CONTEXT, DEFAULTS)
        client.decide(CONTEXT, DEFAULTS)

    assert [entry.type for entry in captured] == ["decision", "decision"]


def test_exposure_excludes_attribution_only_but_decision_keeps_it(
    basic_bundle: dict[str, Any],
) -> None:
    # S4: the exposure event carries only newly-exposed, non-attributionOnly
    # layers; the decision event still records every resolved layer.
    recorder = EdgeRecorder(basic_bundle)
    ui_defaults: dict[str, Any] = {"ui.primaryColor": "#FFFFFF"}
    with TrafficalClient(make_options(recorder)) as client:
        assert client.wait_for_ready(timeout=5.0)
        decision = client.decide(CONTEXT, ui_defaults)
        client.track_exposure(decision)
        assert client.flush_events(timeout=5.0)

    exposure = recorder.events_of_type("exposure")[0]
    exposure_layers = {layer["layerId"]: layer for layer in exposure["layers"]}
    assert set(exposure_layers) == {"layer_ui"}
    assert "attributionOnly" not in exposure_layers["layer_ui"]
    # The exposure event carries the full decision assignment map (S4); here the
    # decision only requested ui.primaryColor, so that is the whole map.
    assert set(exposure["assignments"]) == {"ui.primaryColor"}

    decision_event = recorder.events_of_type("decision")[0]
    decision_layers = {layer["layerId"]: layer for layer in decision_event["layers"]}
    assert set(decision_layers) == {"layer_ui", "layer_pricing"}
    assert "attributionOnly" not in decision_layers["layer_ui"]
    assert decision_layers["layer_pricing"]["attributionOnly"] is True


def test_contextual_exposure_carries_probability_and_model_version(
    fixture_loader: Callable[[str], Any],
) -> None:
    bundle = fixture_loader("bundle_contextual")
    bundle["layers"][0]["policies"][0]["contextualModel"]["generatedAt"] = (
        "2026-07-01T00:00:00.000Z"
    )
    captured: list[AssignmentLogEntry] = []
    recorder = EdgeRecorder(bundle)
    context = {"userId": "user-abc", "engagement_score": 5, "device_type": "mobile"}
    with TrafficalClient(make_options(recorder, assignment_logger=captured.append)) as client:
        assert client.wait_for_ready(timeout=5.0)
        decision = client.decide(context, {"ui.heroVariant": "default"})
        client.track_exposure(decision)
        assert client.flush_events(timeout=5.0)

    exposure = recorder.events_of_type("exposure")[0]
    (layer,) = exposure["layers"]
    assert layer["layerId"] == "layer_hero"
    assert 0 < layer["probability"] <= 1
    assert layer["modelVersion"] == "2026-07-01T00:00:00.000Z"
    assert exposure["configVersion"] == bundle["version"]

    decision_event = recorder.events_of_type("decision")[0]
    (decision_layer,) = decision_event["layers"]
    assert decision_layer["probability"] == layer["probability"]
    assert decision_layer["modelVersion"] == layer["modelVersion"]

    assert [entry.type for entry in captured] == ["decision", "exposure"]
    for entry in captured:
        assert entry.bucket == layer["bucket"]
        assert entry.probability == layer["probability"]
        assert entry.model_version == "2026-07-01T00:00:00.000Z"
        assert entry.config_version == bundle["version"]

    row = captured[1].to_row()
    assert row["bucket"] == layer["bucket"]
    assert row["propensity"] == layer["probability"]
    assert row["model_version"] == "2026-07-01T00:00:00.000Z"
    assert row["config_version"] == bundle["version"]
    assert row["assignment_id"] == captured[1].id
    assert "probability" not in row  # warehouse rows spell it propensity


def test_layer_wire_round_trips_attribution_only() -> None:
    from traffical.client import layer_from_wire, layer_to_wire

    marked = layer_from_wire({"layerId": "l1", "bucket": 5, "attributionOnly": True})
    assert marked.attribution_only is True
    assert layer_to_wire(marked)["attributionOnly"] is True

    plain = layer_from_wire({"layerId": "l2", "bucket": 1})
    assert plain.attribution_only is False
    assert "attributionOnly" not in layer_to_wire(plain)


def test_layer_wire_round_trips_probability_and_model_version() -> None:
    from traffical.client import layer_from_wire, layer_to_wire

    enriched = layer_from_wire(
        {"layerId": "l1", "bucket": 5, "probability": 0.25, "modelVersion": "2026-07-01T00:00:00Z"}
    )
    assert enriched.probability == 0.25
    assert enriched.model_version == "2026-07-01T00:00:00Z"
    wire = layer_to_wire(enriched)
    assert wire["probability"] == 0.25
    assert wire["modelVersion"] == "2026-07-01T00:00:00Z"

    plain = layer_to_wire(layer_from_wire({"layerId": "l2", "bucket": 1}))
    assert "probability" not in plain
    assert "modelVersion" not in plain


def build_resolve_response(case: dict[str, Any]) -> dict[str, Any]:
    # The control-plane resolve endpoint reports the config version it
    # evaluated against as a top-level stateVersion (never configVersion).
    return {
        "decisionId": "dec_srv_1",
        "assignments": case["expectedAssignments"],
        "metadata": {
            "timestamp": "2026-01-01T00:00:00.000Z",
            "unitKeyValue": case["request"]["context"]["userId"],
            "layers": case["expectedLayers"],
        },
        "stateVersion": "v-test",
    }


def test_server_mode_round_trip(fixture_loader: Callable[[str], Any]) -> None:
    case = resolve_fixture_case(fixture_loader)
    recorder = EdgeRecorder(resolve_response=build_resolve_response(case))
    defaults: dict[str, Any] = {"ui.color": "#FFFFFF", "pricing.discount": 0, "selected.index": 0}
    options = make_options(recorder, evaluation_mode="server")
    with TrafficalClient(options) as client:
        assert client.wait_for_ready(timeout=1.0)
        context = case["request"]["context"]

        params = client.get_params(context, defaults)
        assert params == case["expectedAssignments"]

        decision = client.decide(context, defaults)
        assert decision.decision_id == "dec_srv_1"
        assert decision.assignments == case["expectedAssignments"]
        assert decision.metadata.unit_key_value == context["userId"]
        assert decision.metadata.config_version == "v-test"
        layers = {layer.layer_id: layer for layer in decision.metadata.layers}
        assert layers["layer_standard"].policy_id == "policy_standard"
        assert layers["layer_standard"].allocation_name == "control"
        assert layers["layer_edge_dynamic"].policy_id is None

    body = recorder.resolve_requests[0]
    assert body["context"] == context
    assert body["env"] == "production"
    assert body["parameters"] == list(defaults)


def test_server_mode_events_carry_state_version_as_config_version(
    fixture_loader: Callable[[str], Any],
) -> None:
    case = resolve_fixture_case(fixture_loader)
    recorder = EdgeRecorder(resolve_response=build_resolve_response(case))
    options = make_options(recorder, evaluation_mode="server")
    with TrafficalClient(options) as client:
        decision = client.decide(case["request"]["context"], {"ui.color": "#FFFFFF"})
        client.track_exposure(decision)
        assert client.flush_events(timeout=5.0)

    assert recorder.events_of_type("decision")[0]["configVersion"] == "v-test"
    assert recorder.events_of_type("exposure")[0]["configVersion"] == "v-test"


def test_resolve_response_config_version_falls_back_to_state_version() -> None:
    from traffical.client import decision_from_resolve_response

    meta = {"unitKeyValue": "user-abc", "layers": []}

    explicit = decision_from_resolve_response(
        {"metadata": meta, "configVersion": "cfg-1", "stateVersion": "v-1"}, {}
    )
    assert explicit.metadata.config_version == "cfg-1"

    fallback = decision_from_resolve_response({"metadata": meta, "stateVersion": "v-1"}, {})
    assert fallback.metadata.config_version == "v-1"

    absent = decision_from_resolve_response({"metadata": meta}, {})
    assert absent.metadata.config_version is None


def test_server_mode_fail_open(fixture_loader: Callable[[str], Any]) -> None:
    recorder = EdgeRecorder(resolve_status=503)
    options = make_options(recorder, evaluation_mode="server")
    with TrafficalClient(options) as client:
        assert client.get_params(CONTEXT, DEFAULTS) == DEFAULTS
        decision = client.decide(CONTEXT, DEFAULTS)
        assert decision.assignments == DEFAULTS
        assert decision.metadata.unit_key_value == ""


def test_close_is_idempotent(basic_bundle: dict[str, Any]) -> None:
    recorder = EdgeRecorder(basic_bundle)
    client = TrafficalClient(make_options(recorder))
    assert client.wait_for_ready(timeout=5.0)
    client.close()
    client.close()
    assert client.get_params(CONTEXT, DEFAULTS) == EXPECTED_BASIC


def test_invalid_options_raise() -> None:
    with pytest.raises(ValueError):
        TrafficalClientOptions(api_key="", project_id="p", env="e", org_id="o")
    with pytest.raises(ValueError):
        TrafficalClientOptions(api_key="k", project_id="p", env="e")
    with pytest.raises(ValueError):
        TrafficalClientOptions(
            api_key="k",
            project_id="p",
            env="e",
            org_id="o",
            evaluation_mode="edge",  # type: ignore[arg-type]
        )


def test_exposure_session_dedup_suppresses_repeat(basic_bundle: dict[str, Any]) -> None:
    # S4: exposure dedup is on by default; re-exposing the same decision emits
    # nothing the second time (all layers already seen this session).
    recorder = EdgeRecorder(basic_bundle)
    ui_defaults: dict[str, Any] = {"ui.primaryColor": "#FFFFFF"}
    with TrafficalClient(make_options(recorder)) as client:
        assert client.wait_for_ready(timeout=5.0)
        decision = client.decide(CONTEXT, ui_defaults)
        client.track_exposure(decision)
        client.track_exposure(decision)
        assert client.flush_events(timeout=5.0)

    exposures = recorder.events_of_type("exposure")
    assert len(exposures) == 1
    assert {layer["layerId"] for layer in exposures[0]["layers"]} == {"layer_ui"}


def test_deduplicate_exposures_false_emits_every_call(basic_bundle: dict[str, Any]) -> None:
    recorder = EdgeRecorder(basic_bundle)
    ui_defaults: dict[str, Any] = {"ui.primaryColor": "#FFFFFF"}
    with TrafficalClient(make_options(recorder, deduplicate_exposures=False)) as client:
        assert client.wait_for_ready(timeout=5.0)
        decision = client.decide(CONTEXT, ui_defaults)
        client.track_exposure(decision)
        client.track_exposure(decision)
        assert client.flush_events(timeout=5.0)

    assert len(recorder.events_of_type("exposure")) == 2


def test_track_carries_values_timestamp_and_identity(basic_bundle: dict[str, Any]) -> None:
    recorder = EdgeRecorder(basic_bundle)
    with TrafficalClient(make_options(recorder)) as client:
        assert client.wait_for_ready(timeout=5.0)
        client.track(
            "checkout",
            {"orderId": "ord_9"},
            unit_key="user-abc",
            value=42.0,
            values={"revenue": 42.0, "items": 3, "flag": True},  # bool dropped
            event_timestamp="2024-06-01T00:00:00.000Z",
            user_id="usr_1",
            anonymous_id="anon_1",
            session_id="sess_1",
        )
        assert client.flush_events(timeout=5.0)

    track = recorder.events_of_type("track")[0]
    assert track["value"] == 42.0
    assert track["values"] == {"revenue": 42.0, "items": 3}
    assert track["eventTimestamp"] == "2024-06-01T00:00:00.000Z"
    assert track["userId"] == "usr_1"
    assert track["anonymousId"] == "anon_1"
    assert track["sessionId"] == "sess_1"
    assert track["properties"] == {"orderId": "ord_9"}
