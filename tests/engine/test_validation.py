"""Whole-bundle validation and tolerant parsing of optional blocks (S8, S11)."""

from __future__ import annotations

import copy
import math
from typing import Any

import pytest

from traffical.engine.resolution import decide
from traffical.engine.types import ConfigBundle
from traffical.engine.validation import BundleValidationError, validate_bundle

CONTEXT = {"userId": "user-1", "score": 0.4}
DEFAULTS: dict[str, Any] = {"ui.color": "#FFFFFF", "reco.slot": 0}


def base_bundle() -> dict[str, Any]:
    return {
        "version": "v1",
        "orgId": "org",
        "projectId": "proj",
        "env": "production",
        "hashing": {"unitKey": "userId", "bucketCount": 1000},
        "parameters": [
            {"key": "ui.color", "type": "string", "default": "#000000", "layerId": "layer_a"},
            {"key": "reco.slot", "type": "number", "default": 0, "layerId": "layer_model"},
        ],
        "layers": [
            {
                "id": "layer_a",
                "policies": [
                    {
                        "id": "pol_a",
                        "state": "running",
                        "kind": "static",
                        "conditions": [{"field": "userId", "op": "exists"}],
                        "allocations": [
                            {
                                "name": "all",
                                "bucketRange": [0, 999],
                                "overrides": {"ui.color": "red"},
                            }
                        ],
                    }
                ],
            },
            {
                "id": "layer_model",
                "policies": [
                    {
                        "id": "pol_model",
                        "state": "running",
                        "kind": "adaptive",
                        "conditions": [],
                        "allocations": [
                            {"name": "a", "bucketRange": [0, 499], "overrides": {"reco.slot": 1}},
                            {"name": "b", "bucketRange": [500, 999], "overrides": {"reco.slot": 2}},
                        ],
                        "contextualModel": {
                            "gamma": 1.0,
                            "actionProbabilityFloor": 0.05,
                            "defaultAllocationScore": 0.0,
                            "coefficients": {
                                "a": {
                                    "intercept": 0.1,
                                    "numeric": [{"key": "score", "coef": 0.5, "missing": 0}],
                                    "categorical": [],
                                },
                                "b": {
                                    "intercept": 0.2,
                                    "numeric": [{"key": "score", "coef": -0.5, "missing": 0}],
                                    "categorical": [],
                                },
                            },
                        },
                    }
                ],
            },
        ],
    }


def mutate(path: list[Any], value: Any) -> dict[str, Any]:
    bundle = base_bundle()
    node: Any = bundle
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = value
    return bundle


ALLOCATION = ["layers", 0, "policies", 0, "allocations", 0]
POLICY = ["layers", 0, "policies", 0]

REJECTED = [
    ("bundle_not_object", [], "", None),
    ("hashing_missing", mutate(["hashing"], None), "hashing", None),
    ("unit_key_blank", mutate(["hashing", "unitKey"], "  "), "hashing.unitKey", None),
    ("bucket_count_bool", mutate(["hashing", "bucketCount"], True), "hashing.bucketCount", None),
    ("bucket_count_cap", mutate(["hashing", "bucketCount"], 2**31), "hashing.bucketCount", None),
    ("bucket_count_nan", mutate(["hashing", "bucketCount"], math.nan), "hashing.bucketCount", None),
    ("parameters_not_array", mutate(["parameters"], {}), "parameters", None),
    ("parameter_not_object", mutate(["parameters", 0], "x"), "parameters[0]", None),
    ("parameter_key_empty", mutate(["parameters", 0, "key"], ""), "parameters[0].key", None),
    (
        "parameter_layer_missing",
        mutate(["parameters", 0, "layerId"], None),
        "parameters[0].layerId",
        None,
    ),
    ("layers_not_array", mutate(["layers"], "x"), "layers", None),
    ("layer_id_empty", mutate(["layers", 0, "id"], ""), "layers[0].id", None),
    ("layer_unit_key_number", mutate(["layers", 0, "unitKey"], 5), "layers[0].unitKey", None),
    ("policies_not_array", mutate(["layers", 0, "policies"], {}), "layers[0].policies", None),
    ("policy_id_missing", mutate([*POLICY, "id"], None), "layers[0].policies[0].id", None),
    ("policy_state_number", mutate([*POLICY, "state"], 1), "layers[0].policies[0].state", None),
    (
        "conditions_not_array",
        mutate([*POLICY, "conditions"], {}),
        "layers[0].policies[0].conditions",
        None,
    ),
    (
        "condition_op_empty",
        mutate([*POLICY, "conditions", 0, "op"], ""),
        "layers[0].policies[0].conditions[0].op",
        None,
    ),
    (
        "condition_field_missing",
        mutate([*POLICY, "conditions", 0, "field"], None),
        "layers[0].policies[0].conditions[0].field",
        None,
    ),
    (
        "allocations_not_array",
        mutate([*POLICY, "allocations"], 3),
        "layers[0].policies[0].allocations",
        None,
    ),
    ("allocation_name_empty", mutate([*ALLOCATION, "name"], ""), "name", None),
    ("range_missing", mutate([*ALLOCATION, "bucketRange"], None), "bucketRange", None),
    ("range_three_items", mutate([*ALLOCATION, "bucketRange"], [0, 1, 2]), "bucketRange", None),
    ("range_inverted", mutate([*ALLOCATION, "bucketRange"], [500, 10]), "bucketRange", None),
    ("range_negative", mutate([*ALLOCATION, "bucketRange"], [-1, 10]), "bucketRange", None),
    ("range_fractional", mutate([*ALLOCATION, "bucketRange"], [0, 10.5]), "bucketRange", None),
    ("range_string", mutate([*ALLOCATION, "bucketRange"], ["0", "10"]), "bucketRange", None),
    ("range_unsafe", mutate([*ALLOCATION, "bucketRange"], [0, 2**53]), "bucketRange", None),
    ("overrides_not_object", mutate([*ALLOCATION, "overrides"], [1]), "overrides", None),
    (
        "eligible_range_non_finite",
        mutate([*POLICY, "eligibleBucketRange"], {"start": 0, "end": math.inf}),
        "eligibleBucketRange",
        None,
    ),
]


@pytest.mark.parametrize(
    ("bundle", "path"), [(case[1], case[2]) for case in REJECTED], ids=[c[0] for c in REJECTED]
)
def test_malformed_bundle_is_rejected_with_its_path(bundle: Any, path: str) -> None:
    with pytest.raises(BundleValidationError) as raised:
        validate_bundle(bundle)
    assert raised.value.path.endswith(path)
    with pytest.raises(ValueError):
        ConfigBundle.from_dict(bundle)


def test_error_message_names_the_path_and_not_the_value() -> None:
    bundle = mutate([*ALLOCATION, "name"], "")
    bundle["layers"][0]["policies"][0]["allocations"][0]["overrides"] = {"secret": "s3cr3t"}
    with pytest.raises(BundleValidationError) as raised:
        validate_bundle(bundle)
    assert "layers[0].policies[0].allocations[0].name" in str(raised.value)
    assert "s3cr3t" not in str(raised.value)


def test_valid_bundle_parses_and_resolves() -> None:
    bundle = ConfigBundle.from_dict(base_bundle())
    decision = decide(bundle, CONTEXT, DEFAULTS, decision_id="d", timestamp="t")
    assert decision.assignments["ui.color"] == "red"
    assert decision.metadata.reason == "resolved"


def test_integral_floats_are_accepted_as_integers() -> None:
    raw = base_bundle()
    raw["hashing"]["bucketCount"] = 1000.0
    raw["layers"][0]["policies"][0]["allocations"][0]["bucketRange"] = [0.0, 999.0]
    bundle = ConfigBundle.from_dict(raw)
    assert bundle.hashing.bucket_count == 1000
    assert bundle.layers[0].policies[0].allocations[0].bucket_range == (0, 999)


def test_absent_optional_lists_are_empty() -> None:
    raw = base_bundle()
    del raw["parameters"]
    del raw["layers"][0]["policies"][0]["conditions"]
    bundle = ConfigBundle.from_dict(raw)
    assert bundle.parameters == ()
    assert bundle.layers[0].policies[0].conditions == ()


MODEL = ["layers", 1, "policies", 0, "contextualModel"]


@pytest.mark.parametrize(
    "bundle",
    [
        mutate([*MODEL, "gamma"], "NaN"),
        mutate([*MODEL, "gamma"], math.nan),
        mutate([*MODEL, "actionProbabilityFloor"], math.inf),
        mutate([*MODEL, "defaultAllocationScore"], None),
        mutate([*MODEL, "coefficients"], [1, 2]),
        mutate([*MODEL, "coefficients", "a", "intercept"], -math.inf),
        mutate([*MODEL, "coefficients", "a", "numeric"], "x"),
        mutate([*MODEL, "coefficients", "a", "numeric", 0, "coef"], "0.5"),
        mutate(MODEL, "not a model"),
    ],
)
def test_malformed_contextual_model_is_dropped_and_buckets_decide(bundle: dict[str, Any]) -> None:
    parsed = ConfigBundle.from_dict(bundle)
    policy = parsed.layers[1].policies[0]
    assert policy.contextual_model is None

    decision = decide(parsed, CONTEXT, DEFAULTS, decision_id="d", timestamp="t")
    assert decision.assignments["reco.slot"] in (1, 2)
    layer = decision.metadata.layers[1]
    assert layer.policy_id == "pol_model"
    assert layer.model_version is None


@pytest.mark.parametrize(
    "entity_config",
    [
        "x",
        {"entityKeys": "productId", "resolutionMode": "bundle"},
        {"entityKeys": ["productId"], "resolutionMode": "elsewhere"},
        {"entityKeys": ["productId"], "resolutionMode": "bundle", "dynamicAllocations": {}},
    ],
)
def test_malformed_entity_config_is_dropped(entity_config: Any) -> None:
    parsed = ConfigBundle.from_dict(mutate([*POLICY, "entityConfig"], entity_config))
    assert parsed.layers[0].policies[0].entity_config is None


def test_malformed_entity_state_is_dropped_per_entry() -> None:
    raw = base_bundle()
    raw["entityState"] = {
        "pol_a": {
            "_global": {"entityId": "_global", "weights": [0.5, "x"]},
            "entities": {
                "good": {"entityId": "good", "weights": [0.25, 0.75]},
                "bad": {"entityId": "bad", "weights": [math.nan, 1]},
            },
        },
        "pol_b": "nonsense",
    }
    parsed = ConfigBundle.from_dict(raw)
    state = parsed.entity_state["pol_a"]
    assert state.global_weights is None
    assert set(state.entities) == {"good"}
    assert "pol_b" not in parsed.entity_state


HOSTILE_CONTEXT_VALUES = [
    math.nan,
    math.inf,
    -math.inf,
    10**400,
    -(10**400),
    "",
    None,
    [],
    {},
    True,
]


@pytest.mark.parametrize("value", HOSTILE_CONTEXT_VALUES)
def test_resolution_never_raises_on_hostile_context_values(value: Any) -> None:
    raw = base_bundle()
    raw["layers"][0]["policies"][0]["conditions"] = [
        {"field": "score", "op": "gt", "value": 1},
        {"field": "score", "op": "eq", "value": 10**400},
        {"field": "score", "op": "regex", "value": "("},
    ]
    bundle = ConfigBundle.from_dict(raw)
    context = {"userId": "user-1", "score": value}
    decision = decide(bundle, context, DEFAULTS, decision_id="d", timestamp="t")
    slot = decision.assignments["reco.slot"]
    assert slot in (1, 2)
    for layer in decision.metadata.layers:
        if layer.probability is not None:
            assert math.isfinite(layer.probability)


def test_non_finite_feature_counts_as_missing() -> None:
    bundle = ConfigBundle.from_dict(base_bundle())
    missing = decide(bundle, {"userId": "user-1"}, DEFAULTS, decision_id="d", timestamp="t")
    for value in (math.nan, math.inf, 10**400):
        context = {"userId": "user-1", "score": value}
        decision = decide(bundle, context, DEFAULTS, decision_id="d", timestamp="t")
        assert decision.assignments == missing.assignments
        assert decision.metadata.layers[1].probability == missing.metadata.layers[1].probability


def test_dynamic_allocation_count_is_capped() -> None:
    raw = base_bundle()
    raw["layers"][0]["policies"][0]["entityConfig"] = {
        "entityKeys": ["productId"],
        "resolutionMode": "bundle",
        "dynamicAllocations": {"countKey": "candidateCount"},
    }
    bundle = ConfigBundle.from_dict(copy.deepcopy(raw))

    def allocation_for(count: Any) -> str | None:
        context = {"userId": "user-1", "productId": "p1", "candidateCount": count}
        decision = decide(bundle, context, DEFAULTS, decision_id="d", timestamp="t")
        return decision.metadata.layers[0].allocation_name

    assert allocation_for(10_000) is not None
    assert allocation_for(3.7) in ("0", "1", "2")
    for skipped in (0, -1, 10_001, 10**9, math.nan, math.inf, "3", True, None):
        assert allocation_for(skipped) is None
