"""sdk-spec conformance harness: every bundle/expected fixture pair.

Mirrors js-sdk conformance-*.test.ts and php-sdk SpecVectorsTest.php: each
test case asserts assignments (decide and resolve_parameters must agree),
expectedHashing buckets, canonical per-layer resolution (doc-only "comment"
keys stripped), and contextual expectedAllocation membership.

expected_resolve.json targets the edge worker /v1/resolve endpoint: the
worker computes edgeResults from KV entity weights (entity_weights.json)
and then calls decide(). We conform to its local half by replicating the
worker's edge-result computation (entity -> _global -> uniform weight
fallback, seed "entityId:unitKeyValue:policyId") and asserting both the
computed edgeResults and the subsequent decide() outputs.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from functools import cache
from typing import Any

import pytest
from conftest import load_fixture, sdk_spec_path

from traffical.engine.hashing import compute_bucket
from traffical.engine.resolution import EdgeResult, decide, resolve_parameters
from traffical.engine.strings import js_string
from traffical.engine.types import (
    ConfigBundle,
    Context,
    LayerMetadata,
    ParameterValue,
    Policy,
)
from traffical.engine.weighted import weighted_selection

FixtureLoader = Callable[[str], Any]

SUITES = (
    "expected_basic",
    "expected_conditions",
    "expected_conditions_omitted",
    "expected_unicode",
    "expected_per_layer_unit_key",
    "expected_empty_unit_key",
    "expected_numeric_unit_key",
    "expected_edge_policies",
    "expected_contextual",
    "expected_contextual_boundary",
    "expected_contextual_gamma_zero",
    "expected_contextual_high_floor",
    "expected_contextual_key_differs",
    "expected_conditions_flat_dotted_key",
)


def _spec_fixtures_available() -> bool:
    """True when the sdk-spec fixtures checkout is present (else conformance skips)."""
    return (sdk_spec_path() / "test-vectors" / "fixtures").is_dir()


DECISION_ID = "dec_00000000000000000000000000"
TIMESTAMP = "2024-01-01T00:00:00.000Z"


@cache
def _bundle(bundle_name: str) -> ConfigBundle:
    return ConfigBundle.from_dict(load_fixture(bundle_name))


def _spec_cases() -> list[Any]:
    if not _spec_fixtures_available():
        return [
            pytest.param("", {}, marks=pytest.mark.skip(reason="sdk-spec fixtures not checked out"))
        ]
    params: list[Any] = []
    for suite in SUITES:
        expected = load_fixture(suite)
        for case in expected["testCases"]:
            params.append(pytest.param(expected["bundle"], case, id=f"{suite}-{case['name']}"))
    return params


def _defaults_from_bundle(bundle: ConfigBundle) -> dict[str, ParameterValue]:
    return {param.key: param.default for param in bundle.parameters}


def _edge_results(case: Mapping[str, Any]) -> dict[str, EdgeResult] | None:
    raw = case.get("edgeResults")
    if not raw:
        return None
    return {
        entry["policyId"]: EdgeResult(
            allocation_index=entry["allocationIndex"], entity_id=entry["entityId"]
        )
        for entry in raw
    }


def _canonical_actual_layer(layer: LayerMetadata) -> dict[str, Any]:
    entry: dict[str, Any] = {"layerId": layer.layer_id, "bucket": layer.bucket}
    if layer.policy_id is not None:
        entry["policyId"] = layer.policy_id
    if layer.policy_key is not None:
        entry["policyKey"] = layer.policy_key
    if layer.allocation_id is not None:
        entry["allocationId"] = layer.allocation_id
    if layer.allocation_name is not None:
        entry["allocationName"] = layer.allocation_name
    if layer.allocation_key is not None:
        entry["allocationKey"] = layer.allocation_key
    if layer.unit_key is not None:
        entry["unitKey"] = layer.unit_key
    if layer.unit_key_value is not None:
        entry["unitKeyValue"] = layer.unit_key_value
    if layer.probability is not None:
        entry["probability"] = layer.probability
    if layer.model_version is not None:
        entry["modelVersion"] = layer.model_version
    if layer.attribution_only:
        entry["attributionOnly"] = True
    return entry


def _canonical_expected_layer(layer: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in layer.items() if key != "comment"}


def _values_match(actual: Any, expected: Any) -> bool:
    """Equality that does not conflate bool with 0/1 (exact JSON types)."""
    if isinstance(actual, bool) or isinstance(expected, bool):
        return isinstance(actual, bool) and isinstance(expected, bool) and actual is expected
    return bool(actual == expected)


def _assert_assignments(
    actual: Mapping[str, ParameterValue], expected: Mapping[str, Any], label: str
) -> None:
    assert set(actual.keys()) == set(expected.keys()), f"{label}: assignment keys mismatch"
    for key, expected_value in expected.items():
        assert _values_match(actual[key], expected_value), (
            f"{label}: assignment mismatch for {key!r}: {actual[key]!r} != {expected_value!r}"
        )


def _run_case(
    bundle: ConfigBundle,
    case: Mapping[str, Any],
    label: str,
    edge_results: Mapping[str, EdgeResult] | None,
    context: Context,
    defaults: Mapping[str, ParameterValue],
) -> None:
    decision = decide(
        bundle,
        context,
        defaults,
        decision_id=DECISION_ID,
        timestamp=TIMESTAMP,
        edge_results=edge_results,
    )

    assert decision.decision_id == DECISION_ID
    assert decision.metadata.timestamp == TIMESTAMP

    if "expectedAssignments" in case:
        _assert_assignments(decision.assignments, case["expectedAssignments"], label)
        params = resolve_parameters(bundle, context, defaults, edge_results=edge_results)
        assert params == decision.assignments, f"{label}: resolve_parameters disagrees with decide"

    layers_by_id = {layer.layer_id: layer for layer in decision.metadata.layers}

    for layer_id, info in case.get("expectedHashing", {}).items():
        layer = layers_by_id.get(layer_id)
        assert layer is not None, f"{label}: missing layer {layer_id}"
        assert layer.bucket == info["bucket"], f"{label}: bucket mismatch for {layer_id}"
        if info["bucket"] >= 0 and layer.unit_key is None:
            raw_unit = context.get(bundle.hashing.unit_key)
            # S2: stringify via the canonical Number::toString path, not str(),
            # so numeric unit keys recompute the same bucket the engine used.
            unit_value = "" if raw_unit is None else js_string(raw_unit)
            assert (
                compute_bucket(unit_value, layer_id, bundle.hashing.bucket_count) == info["bucket"]
            ), f"{label}: compute_bucket mismatch for {layer_id}"
        if "unitKeyValue" in info and layer.unit_key is not None:
            assert layer.unit_key_value == info["unitKeyValue"], (
                f"{label}: unitKeyValue mismatch for {layer_id}"
            )

    if "expectedLayers" in case:
        actual_layers = [_canonical_actual_layer(layer) for layer in decision.metadata.layers]
        expected_layers = [_canonical_expected_layer(layer) for layer in case["expectedLayers"]]
        assert actual_layers == expected_layers, f"{label}: layers mismatch"

    if "expectedAllocation" in case:
        names = [
            layer.allocation_name
            for layer in decision.metadata.layers
            if layer.allocation_name is not None
        ]
        assert case["expectedAllocation"] in names, (
            f"{label}: expected allocation {case['expectedAllocation']} not in {names}"
        )

    # Allocation identity: `key` is the identifier, `name` is display-only.
    # Per-policy expectations, for bundles that resolve more than one policy
    # per decision. `allocationKey` pins the warehouse join column; the
    # propensity pins the whole distribution, so a uniform fallback fails even
    # on a seed where it happens to select the same allocation.
    for policy_id, expected_policy in case.get("expectedPolicies", {}).items():
        layer = next((lyr for lyr in decision.metadata.layers if lyr.policy_id == policy_id), None)
        assert layer is not None, f"{label}: no resolved layer for policy {policy_id}"
        assert layer.allocation_name == expected_policy["allocationName"], (
            f"{label}: allocation for {policy_id}: "
            f"{layer.allocation_name!r} != {expected_policy['allocationName']!r}"
        )
        if "allocationKey" in expected_policy:
            assert layer.allocation_key == expected_policy["allocationKey"], (
                f"{label}: allocationKey for {policy_id}: "
                f"{layer.allocation_key!r} != {expected_policy['allocationKey']!r}"
            )
        if "probabilities" in expected_policy and "selectedIndex" in expected_policy:
            expected_prob = expected_policy["probabilities"][expected_policy["selectedIndex"]]
            assert layer.probability == pytest.approx(expected_prob, abs=1e-6), (
                f"{label}: propensity for {policy_id}: {layer.probability} != {expected_prob}"
            )

    scoring = case.get("expectedScoring")
    if scoring is not None and "selectedIndex" in scoring and "probabilities" in scoring:
        # S6: the matched contextual layer's logged propensity is the chosen
        # allocation's floored-softmax probability. Locks safeGamma/effectiveFloor.
        idx = scoring["selectedIndex"]
        expected_prob = scoring["probabilities"][idx]
        propensity_layers = [
            layer for layer in decision.metadata.layers if layer.probability is not None
        ]
        assert propensity_layers, f"{label}: expected a propensity-bearing layer"
        assert propensity_layers[0].probability == pytest.approx(expected_prob, abs=1e-6), (
            f"{label}: propensity {propensity_layers[0].probability} != {expected_prob}"
        )


@pytest.mark.parametrize(("bundle_name", "case"), _spec_cases())
def test_spec_vector(bundle_name: str, case: Mapping[str, Any]) -> None:
    bundle = _bundle(bundle_name)
    label = f"{bundle_name} :: {case.get('name', 'unnamed')}"
    defaults = case.get("defaults") or _defaults_from_bundle(bundle)
    _run_case(bundle, case, label, _edge_results(case), case.get("context", {}), defaults)


def _worker_edge_results(
    bundle: ConfigBundle,
    entity_weights: Mapping[str, Any],
    context: Context,
) -> list[dict[str, Any]]:
    """Replicates the edge worker's KV-backed edge-result computation."""
    results: list[dict[str, Any]] = []
    unit_key_value = str(context.get(bundle.hashing.unit_key) or "")
    for layer in bundle.layers:
        for policy in layer.policies:
            if policy.state != "running":
                continue
            config = policy.entity_config
            if config is None or config.resolution_mode != "edge":
                continue
            entity_id = _build_entity_id(policy, context)
            if entity_id is None:
                continue
            count = _allocation_count(policy, context)
            if count is None:
                continue
            weights = _kv_entity_weights(entity_weights, policy.id, entity_id, count)
            seed = f"{entity_id}:{unit_key_value}:{policy.id}"
            results.append(
                {
                    "policyId": policy.id,
                    "allocationIndex": weighted_selection(weights, seed),
                    "entityId": entity_id,
                }
            )
    return results


def _build_entity_id(policy: Policy, context: Context) -> str | None:
    assert policy.entity_config is not None
    parts: list[str] = []
    for key in policy.entity_config.entity_keys:
        value = context.get(key)
        if value is None:
            return None
        parts.append(str(value))
    return "_".join(parts)


def _allocation_count(policy: Policy, context: Context) -> int | None:
    assert policy.entity_config is not None
    dynamic = policy.entity_config.dynamic_allocations
    if dynamic is not None:
        count = context.get(dynamic.count_key)
        if isinstance(count, bool) or not isinstance(count, int | float) or count <= 0:
            return None
        return math.floor(count)
    return len(policy.allocations) or None


def _kv_entity_weights(
    entity_weights: Mapping[str, Any], policy_id: str, entity_id: str, count: int
) -> list[float]:
    state = entity_weights.get(policy_id)
    if state is None:
        return [1 / count] * count
    entity = (state.get("entities") or {}).get(entity_id)
    if entity is not None and len(entity["weights"]) == count:
        return [float(w) for w in entity["weights"]]
    global_state = state.get("_global")
    if global_state is not None and len(global_state["weights"]) == count:
        return [float(w) for w in global_state["weights"]]
    return [1 / count] * count


def _resolve_cases() -> list[Any]:
    if not _spec_fixtures_available():
        return [
            pytest.param({}, {}, marks=pytest.mark.skip(reason="sdk-spec fixtures not checked out"))
        ]
    expected = load_fixture("expected_resolve")
    return [
        pytest.param(expected, case, id=f"expected_resolve-{case['name']}")
        for case in expected["testCases"]
    ]


@pytest.mark.parametrize(("expected", "case"), _resolve_cases())
def test_resolve_endpoint_vector(expected: Mapping[str, Any], case: Mapping[str, Any]) -> None:
    bundle = _bundle(expected["bundle"])
    entity_weights = load_fixture(expected["entityWeights"])
    label = f"expected_resolve :: {case['name']}"

    request = case["request"]
    context: Context = request["context"]
    requested = request.get("parameters")
    all_defaults = _defaults_from_bundle(bundle)
    defaults = (
        {key: all_defaults[key] for key in requested} if requested is not None else all_defaults
    )

    computed = _worker_edge_results(bundle, entity_weights, context)
    assert computed == case["expectedEdgeResults"], f"{label}: edgeResults mismatch"

    edge_results = {
        entry["policyId"]: EdgeResult(
            allocation_index=entry["allocationIndex"], entity_id=entry["entityId"]
        )
        for entry in computed
    } or None

    _run_case(bundle, case, label, edge_results, context, defaults)
