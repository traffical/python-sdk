"""Unit tests for the resolution engine (ports js resolution/engine.test.ts +
edge-results.test.ts behaviors not already covered by the conformance suite)."""

from __future__ import annotations

from typing import Any

import pytest

from traffical.engine.resolution import (
    EdgeResult,
    decide,
    get_unit_key_value,
    resolve_parameters,
)
from traffical.engine.types import ConfigBundle, ParameterValue
from traffical.engine.weighted import weighted_selection

DECISION_ID = "dec_test"
TIMESTAMP = "2024-01-01T00:00:00.000Z"


def _decide(
    bundle: ConfigBundle | None,
    context: dict[str, Any],
    defaults: dict[str, ParameterValue],
    edge_results: dict[str, EdgeResult] | None = None,
) -> Any:
    return decide(
        bundle,
        context,
        defaults,
        decision_id=DECISION_ID,
        timestamp=TIMESTAMP,
        edge_results=edge_results,
    )


def _bundle(**overrides: Any) -> ConfigBundle:
    data: dict[str, Any] = {
        "version": "2024-01-01T00:00:00.000Z",
        "orgId": "org_test",
        "projectId": "proj_test",
        "env": "production",
        "hashing": {"unitKey": "userId", "bucketCount": 1000},
        "parameters": [
            {
                "key": "ui.color",
                "type": "string",
                "default": "#000000",
                "layerId": "layer_ui",
                "namespace": "ui",
            },
            {
                "key": "pricing.discount",
                "type": "number",
                "default": 0,
                "layerId": "layer_pricing",
                "namespace": "pricing",
            },
        ],
        "layers": [
            {
                "id": "layer_ui",
                "policies": [
                    {
                        "id": "policy_ui",
                        "state": "running",
                        "kind": "static",
                        "allocations": [
                            {
                                "id": "alloc_blue",
                                "name": "blue",
                                "bucketRange": [0, 499],
                                "overrides": {"ui.color": "#0000FF"},
                            },
                            {
                                "id": "alloc_red",
                                "name": "red",
                                "bucketRange": [500, 999],
                                "overrides": {"ui.color": "#FF0000"},
                            },
                        ],
                        "conditions": [],
                    }
                ],
            },
            {
                "id": "layer_pricing",
                "policies": [
                    {
                        "id": "policy_pricing",
                        "state": "running",
                        "kind": "static",
                        "allocations": [
                            {
                                "id": "alloc_discount",
                                "name": "discount",
                                "bucketRange": [0, 999],
                                "overrides": {"pricing.discount": 15},
                            }
                        ],
                        "conditions": [],
                    }
                ],
            },
        ],
    }
    data.update(overrides)
    return ConfigBundle.from_dict(data)


DEFAULTS: dict[str, ParameterValue] = {"ui.color": "#FFFFFF", "pricing.discount": -1}


class TestGetUnitKeyValue:
    def test_returns_string_value(self) -> None:
        assert get_unit_key_value(_bundle(), {"userId": "user-abc"}) == "user-abc"

    def test_stringifies_numbers_like_js(self) -> None:
        assert get_unit_key_value(_bundle(), {"userId": 42}) == "42"
        assert get_unit_key_value(_bundle(), {"userId": 42.0}) == "42"
        assert get_unit_key_value(_bundle(), {"userId": 42.5}) == "42.5"
        assert get_unit_key_value(_bundle(), {"userId": True}) == "true"

    def test_missing_or_null_returns_none(self) -> None:
        assert get_unit_key_value(_bundle(), {}) is None
        assert get_unit_key_value(_bundle(), {"userId": None}) is None


class TestResolveParameters:
    def test_returns_defaults_when_bundle_is_none(self) -> None:
        assert resolve_parameters(None, {"userId": "u"}, DEFAULTS) == DEFAULTS

    def test_defaults_mapping_is_not_mutated(self) -> None:
        defaults = dict(DEFAULTS)
        resolve_parameters(_bundle(), {"userId": "user-abc"}, defaults)
        assert defaults == DEFAULTS

    def test_policy_overrides_win(self) -> None:
        result = resolve_parameters(_bundle(), {"userId": "user-abc"}, DEFAULTS)
        assert result == {"ui.color": "#0000FF", "pricing.discount": 15}

    def test_bundle_defaults_apply_when_unit_key_missing(self) -> None:
        result = resolve_parameters(_bundle(), {}, DEFAULTS)
        assert result == {"ui.color": "#000000", "pricing.discount": 0}

    def test_only_requested_parameters_are_resolved(self) -> None:
        result = resolve_parameters(_bundle(), {"userId": "user-abc"}, {"ui.color": "#FFFFFF"})
        assert result == {"ui.color": "#0000FF"}

    def test_unknown_requested_key_keeps_caller_default(self) -> None:
        result = resolve_parameters(_bundle(), {"userId": "user-abc"}, {"other.key": "x"})
        assert result == {"other.key": "x"}

    def test_non_running_policies_are_skipped(self) -> None:
        bundle = _bundle()
        paused = {
            "id": "layer_ui",
            "policies": [
                {
                    "id": "policy_ui",
                    "state": "paused",
                    "kind": "static",
                    "allocations": [
                        {
                            "name": "blue",
                            "bucketRange": [0, 999],
                            "overrides": {"ui.color": "#0000FF"},
                        }
                    ],
                    "conditions": [],
                }
            ],
        }
        data = {
            "version": bundle.version,
            "orgId": bundle.org_id,
            "projectId": bundle.project_id,
            "env": bundle.env,
            "hashing": {"unitKey": "userId", "bucketCount": 1000},
            "parameters": [
                {
                    "key": "ui.color",
                    "type": "string",
                    "default": "#000000",
                    "layerId": "layer_ui",
                    "namespace": "ui",
                }
            ],
            "layers": [paused],
        }
        result = resolve_parameters(
            ConfigBundle.from_dict(data), {"userId": "user-abc"}, {"ui.color": "#FFFFFF"}
        )
        assert result == {"ui.color": "#000000"}

    def test_eligible_bucket_range_gates_policy(self) -> None:
        # user-abc buckets to 177 in layer_ui; a policy eligible only for
        # [500, 999] must not match even though its allocation covers all buckets.
        data: dict[str, Any] = {
            "version": "v",
            "orgId": "o",
            "projectId": "p",
            "env": "production",
            "hashing": {"unitKey": "userId", "bucketCount": 1000},
            "parameters": [
                {
                    "key": "ui.color",
                    "type": "string",
                    "default": "#000000",
                    "layerId": "layer_ui",
                    "namespace": "ui",
                }
            ],
            "layers": [
                {
                    "id": "layer_ui",
                    "policies": [
                        {
                            "id": "policy_ineligible",
                            "state": "running",
                            "kind": "static",
                            "eligibleBucketRange": {"start": 500, "end": 999},
                            "allocations": [
                                {
                                    "name": "blue",
                                    "bucketRange": [0, 999],
                                    "overrides": {"ui.color": "#0000FF"},
                                }
                            ],
                            "conditions": [],
                        },
                        {
                            "id": "policy_eligible",
                            "state": "running",
                            "kind": "static",
                            "eligibleBucketRange": {"start": 0, "end": 499},
                            "allocations": [
                                {
                                    "name": "green",
                                    "bucketRange": [0, 999],
                                    "overrides": {"ui.color": "#00FF00"},
                                }
                            ],
                            "conditions": [],
                        },
                    ],
                }
            ],
        }
        bundle = ConfigBundle.from_dict(data)
        decision = _decide(bundle, {"userId": "user-abc"}, {"ui.color": "#FFFFFF"})
        assert decision.assignments == {"ui.color": "#00FF00"}
        assert decision.metadata.layers[0].policy_id == "policy_eligible"


class TestDecide:
    def test_decision_id_and_timestamp_pass_through(self) -> None:
        decision = _decide(_bundle(), {"userId": "user-abc"}, DEFAULTS)
        assert decision.decision_id == DECISION_ID
        assert decision.metadata.timestamp == TIMESTAMP
        assert decision.metadata.unit_key_value == "user-abc"

    def test_none_bundle_returns_defaults_with_empty_metadata(self) -> None:
        decision = _decide(None, {"userId": "u"}, DEFAULTS)
        assert decision.assignments == DEFAULTS
        assert decision.metadata.unit_key_value == ""
        assert decision.metadata.layers == ()
        assert decision.metadata.filtered_context is None

    def test_layer_metadata_for_matched_layers(self) -> None:
        decision = _decide(_bundle(), {"userId": "user-abc"}, DEFAULTS)
        ui = decision.metadata.layers[0]
        assert ui.layer_id == "layer_ui"
        assert ui.bucket == 177
        assert ui.policy_id == "policy_ui"
        assert ui.allocation_id == "alloc_blue"
        assert ui.allocation_name == "blue"
        assert ui.unit_key is None
        assert ui.unit_key_value is None
        assert ui.attribution_only is False

    def test_missing_unit_key_emits_bucket_minus_one(self) -> None:
        decision = _decide(_bundle(), {}, DEFAULTS)
        assert [layer.bucket for layer in decision.metadata.layers] == [-1, -1]
        assert all(layer.policy_id is None for layer in decision.metadata.layers)

    def test_attribution_only_for_unrequested_layers(self) -> None:
        decision = _decide(_bundle(), {"userId": "user-abc"}, {"ui.color": "#FFFFFF"})
        ui, pricing = decision.metadata.layers
        assert ui.attribution_only is False
        assert pricing.attribution_only is True
        assert pricing.policy_id == "policy_pricing"
        assert decision.assignments == {"ui.color": "#0000FF"}

    def test_empty_defaults_resolves_all_layers_attribution_only(self) -> None:
        decision = _decide(_bundle(), {"userId": "user-abc"}, {})
        assert decision.assignments == {}
        assert all(layer.attribution_only for layer in decision.metadata.layers)
        assert all(layer.policy_id is not None for layer in decision.metadata.layers)

    def test_filtered_context_uses_allowed_fields_union(self) -> None:
        data: dict[str, Any] = {
            "version": "v",
            "orgId": "o",
            "projectId": "p",
            "env": "production",
            "hashing": {"unitKey": "userId", "bucketCount": 1000},
            "parameters": [
                {
                    "key": "ui.color",
                    "type": "string",
                    "default": "#000000",
                    "layerId": "layer_ui",
                    "namespace": "ui",
                }
            ],
            "layers": [
                {
                    "id": "layer_ui",
                    "policies": [
                        {
                            "id": "policy_ui",
                            "state": "running",
                            "kind": "static",
                            "contextLogging": {"allowedFields": ["plan", "country"]},
                            "allocations": [
                                {
                                    "name": "blue",
                                    "bucketRange": [0, 999],
                                    "overrides": {"ui.color": "#0000FF"},
                                }
                            ],
                            "conditions": [],
                        }
                    ],
                }
            ],
        }
        bundle = ConfigBundle.from_dict(data)
        context = {"userId": "user-abc", "plan": "pro", "secret": "hidden"}
        decision = _decide(bundle, context, {"ui.color": "#FFFFFF"})
        assert decision.metadata.filtered_context == {"plan": "pro"}

    def test_filtered_context_dotted_allowed_field_flat_first_then_nested(self) -> None:
        data: dict[str, Any] = {
            "version": "v",
            "orgId": "o",
            "projectId": "p",
            "env": "production",
            "hashing": {"unitKey": "userId", "bucketCount": 1000},
            "parameters": [
                {
                    "key": "ui.color",
                    "type": "string",
                    "default": "#000000",
                    "layerId": "layer_ui",
                    "namespace": "ui",
                }
            ],
            "layers": [
                {
                    "id": "layer_ui",
                    "policies": [
                        {
                            "id": "policy_ui",
                            "state": "running",
                            "kind": "static",
                            "contextLogging": {"allowedFields": ["user.device_type"]},
                            "allocations": [
                                {
                                    "name": "blue",
                                    "bucketRange": [0, 999],
                                    "overrides": {"ui.color": "#0000FF"},
                                }
                            ],
                            "conditions": [],
                        }
                    ],
                }
            ],
        }
        bundle = ConfigBundle.from_dict(data)
        defaults: dict[str, ParameterValue] = {"ui.color": "#FFFFFF"}

        nested = _decide(bundle, {"userId": "u", "user": {"device_type": "tablet"}}, defaults)
        assert nested.metadata.filtered_context == {"user.device_type": "tablet"}

        both = _decide(
            bundle,
            {"userId": "u", "user.device_type": "phone", "user": {"device_type": "tablet"}},
            defaults,
        )
        assert both.metadata.filtered_context == {"user.device_type": "phone"}

        none = _decide(bundle, {"userId": "u"}, defaults)
        assert none.metadata.filtered_context is None

    def test_filtered_context_none_without_context_logging(self) -> None:
        decision = _decide(_bundle(), {"userId": "user-abc", "plan": "pro"}, DEFAULTS)
        assert decision.metadata.filtered_context is None


def _per_entity_bundle(
    entity_state: dict[str, Any] | None = None,
    dynamic: bool = False,
) -> ConfigBundle:
    policy: dict[str, Any] = {
        "id": "policy_entity",
        "state": "running",
        "kind": "adaptive",
        "allocations": (
            []
            if dynamic
            else [
                {
                    "id": "alloc_a",
                    "name": "variant_a",
                    "bucketRange": [0, 499],
                    "overrides": {"pricing.discount": 10},
                },
                {
                    "id": "alloc_b",
                    "name": "variant_b",
                    "bucketRange": [500, 999],
                    "overrides": {"pricing.discount": 20},
                },
            ]
        ),
        "conditions": [],
        "entityConfig": {
            "entityKeys": ["productId"],
            "resolutionMode": "bundle",
            **({"dynamicAllocations": {"countKey": "numVariants"}} if dynamic else {}),
        },
    }
    data: dict[str, Any] = {
        "version": "v",
        "orgId": "o",
        "projectId": "p",
        "env": "production",
        "hashing": {"unitKey": "userId", "bucketCount": 1000},
        "parameters": [
            {
                "key": "pricing.discount",
                "type": "number",
                "default": 0,
                "layerId": "layer_entity",
                "namespace": "pricing",
            }
        ],
        "layers": [{"id": "layer_entity", "policies": [policy]}],
    }
    if entity_state is not None:
        data["entityState"] = entity_state
    return ConfigBundle.from_dict(data)


class TestPerEntityBundleMode:
    def test_degenerate_entity_weights_select_deterministically(self) -> None:
        entity_state = {
            "policy_entity": {
                "_global": {
                    "entityId": "_global",
                    "weights": [1.0, 0.0],
                    "computedAt": "2024-01-01T00:00:00.000Z",
                },
                "entities": {
                    "prod-b": {
                        "entityId": "prod-b",
                        "weights": [0.0, 1.0],
                        "computedAt": "2024-01-01T00:00:00.000Z",
                    }
                },
            }
        }
        bundle = _per_entity_bundle(entity_state)
        defaults: dict[str, ParameterValue] = {"pricing.discount": -1}

        entity_specific = _decide(bundle, {"userId": "user-abc", "productId": "prod-b"}, defaults)
        assert entity_specific.assignments == {"pricing.discount": 20}
        assert entity_specific.metadata.layers[0].allocation_name == "variant_b"

        global_fallback = _decide(
            bundle, {"userId": "user-abc", "productId": "prod-other"}, defaults
        )
        assert global_fallback.assignments == {"pricing.discount": 10}
        assert global_fallback.metadata.layers[0].allocation_name == "variant_a"

    def test_uniform_weights_match_weighted_selection(self) -> None:
        bundle = _per_entity_bundle()
        context = {"userId": "user-abc", "productId": "prod-42"}
        expected_index = weighted_selection([0.5, 0.5], "prod-42:user-abc:policy_entity")
        decision = _decide(bundle, context, {"pricing.discount": -1})
        expected = ["variant_a", "variant_b"][expected_index]
        assert decision.metadata.layers[0].allocation_name == expected

    def test_missing_entity_key_skips_policy(self) -> None:
        bundle = _per_entity_bundle()
        decision = _decide(bundle, {"userId": "user-abc"}, {"pricing.discount": -1})
        assert decision.assignments == {"pricing.discount": 0}
        assert decision.metadata.layers[0].policy_id is None

    def test_dynamic_allocations_select_index_without_overrides(self) -> None:
        bundle = _per_entity_bundle(dynamic=True)
        context = {"userId": "user-abc", "productId": "prod-42", "numVariants": 3}
        expected_index = weighted_selection([1 / 3, 1 / 3, 1 / 3], "prod-42:user-abc:policy_entity")
        decision = _decide(bundle, context, {"pricing.discount": -1})
        layer = decision.metadata.layers[0]
        assert layer.policy_id == "policy_entity"
        assert layer.allocation_name == str(expected_index)
        assert layer.allocation_id == f"policy_entity_dynamic_{expected_index}"
        assert decision.assignments == {"pricing.discount": 0}

    def test_dynamic_allocations_require_positive_numeric_count(self) -> None:
        bundle = _per_entity_bundle(dynamic=True)
        for bad_count in (None, 0, -2, "3", True):
            context = {"userId": "user-abc", "productId": "prod-42", "numVariants": bad_count}
            decision = _decide(bundle, context, {"pricing.discount": -1})
            assert decision.metadata.layers[0].policy_id is None


def _edge_bundle() -> ConfigBundle:
    data: dict[str, Any] = {
        "version": "v",
        "orgId": "o",
        "projectId": "p",
        "env": "production",
        "hashing": {"unitKey": "userId", "bucketCount": 1000},
        "parameters": [
            {
                "key": "pricing.discount",
                "type": "number",
                "default": 0,
                "layerId": "layer_entity",
                "namespace": "pricing",
            }
        ],
        "layers": [
            {
                "id": "layer_entity",
                "policies": [
                    {
                        "id": "policy_entity",
                        "state": "running",
                        "kind": "adaptive",
                        "allocations": [
                            {
                                "id": "alloc_a",
                                "name": "variant_a",
                                "bucketRange": [0, 499],
                                "overrides": {"pricing.discount": 10},
                            },
                            {
                                "id": "alloc_b",
                                "name": "variant_b",
                                "bucketRange": [500, 999],
                                "overrides": {"pricing.discount": 20},
                            },
                        ],
                        "conditions": [],
                        "entityConfig": {
                            "entityKeys": ["productId"],
                            "resolutionMode": "edge",
                        },
                    }
                ],
            }
        ],
    }
    return ConfigBundle.from_dict(data)


class TestEdgeResults:
    def test_edge_result_applies_fixed_allocation(self) -> None:
        decision = _decide(
            _edge_bundle(),
            {"userId": "user-abc", "productId": "prod-42"},
            {"pricing.discount": -1},
            edge_results={"policy_entity": EdgeResult(allocation_index=1, entity_id="prod-42")},
        )
        assert decision.assignments == {"pricing.discount": 20}
        assert decision.metadata.layers[0].allocation_name == "variant_b"

    def test_missing_edge_result_skips_policy(self) -> None:
        decision = _decide(
            _edge_bundle(),
            {"userId": "user-abc", "productId": "prod-42"},
            {"pricing.discount": -1},
        )
        assert decision.assignments == {"pricing.discount": 0}
        assert decision.metadata.layers[0].policy_id is None
        assert decision.metadata.layers[0].bucket >= 0

    def test_out_of_range_edge_index_matches_policy_without_allocation(self) -> None:
        decision = _decide(
            _edge_bundle(),
            {"userId": "user-abc", "productId": "prod-42"},
            {"pricing.discount": -1},
            edge_results={"policy_entity": EdgeResult(allocation_index=9, entity_id="prod-42")},
        )
        assert decision.assignments == {"pricing.discount": 0}
        layer = decision.metadata.layers[0]
        assert layer.policy_id == "policy_entity"
        assert layer.allocation_name is None


class TestPerLayerUnitKey:
    @pytest.fixture()
    def bundle(self) -> ConfigBundle:
        data: dict[str, Any] = {
            "version": "v",
            "orgId": "o",
            "projectId": "p",
            "env": "production",
            "hashing": {"unitKey": "userId", "bucketCount": 1000},
            "parameters": [
                {
                    "key": "pricing.discount",
                    "type": "number",
                    "default": 0,
                    "layerId": "layer_merchant",
                    "namespace": "pricing",
                }
            ],
            "layers": [
                {
                    "id": "layer_merchant",
                    "unitKey": "merchantId",
                    "policies": [
                        {
                            "id": "policy_merchant",
                            "state": "running",
                            "kind": "static",
                            "allocations": [
                                {
                                    "name": "all",
                                    "bucketRange": [0, 999],
                                    "overrides": {"pricing.discount": 5},
                                }
                            ],
                            "conditions": [],
                        }
                    ],
                }
            ],
        }
        return ConfigBundle.from_dict(data)

    def test_layer_unit_key_override_surfaces_in_metadata(self, bundle: ConfigBundle) -> None:
        decision = _decide(
            bundle,
            {"userId": "user-abc", "merchantId": "merchant-1"},
            {"pricing.discount": -1},
        )
        layer = decision.metadata.layers[0]
        assert layer.unit_key == "merchantId"
        assert layer.unit_key_value == "merchant-1"
        assert decision.assignments == {"pricing.discount": 5}

    def test_layer_resolves_even_without_project_unit_key(self, bundle: ConfigBundle) -> None:
        decision = _decide(bundle, {"merchantId": "merchant-1"}, {"pricing.discount": -1})
        assert decision.metadata.unit_key_value == ""
        assert decision.metadata.layers[0].bucket >= 0
        assert decision.assignments == {"pricing.discount": 5}

    def test_missing_layer_unit_key_skips_with_empty_value(self, bundle: ConfigBundle) -> None:
        decision = _decide(bundle, {"userId": "user-abc"}, {"pricing.discount": -1})
        layer = decision.metadata.layers[0]
        assert layer.bucket == -1
        assert layer.unit_key == "merchantId"
        assert layer.unit_key_value == ""
        assert decision.assignments == {"pricing.discount": 0}


def _adaptive_bucket_bundle(bucket_ranges: tuple[tuple[int, int], ...]) -> ConfigBundle:
    data: dict[str, Any] = {
        "version": "v",
        "orgId": "o",
        "projectId": "p",
        "env": "production",
        "hashing": {"unitKey": "userId", "bucketCount": 1000},
        "parameters": [
            {
                "key": "ui.color",
                "type": "string",
                "default": "#000000",
                "layerId": "layer_ui",
                "namespace": "ui",
            }
        ],
        "layers": [
            {
                "id": "layer_ui",
                "policies": [
                    {
                        "id": "policy_adaptive",
                        "state": "running",
                        "kind": "adaptive",
                        "allocations": [
                            {
                                "name": f"variant_{i}",
                                "bucketRange": list(bucket_range),
                                "overrides": {"ui.color": f"#{i}{i}{i}"},
                            }
                            for i, bucket_range in enumerate(bucket_ranges)
                        ],
                        "conditions": [],
                    }
                ],
            }
        ],
    }
    return ConfigBundle.from_dict(data)


def _contextual_bundle(
    model_version: str | None = None,
    generated_at: str | None = None,
    state_version: str | None = None,
) -> ConfigBundle:
    contextual_model: dict[str, Any] = {
        "gamma": 1.0,
        "actionProbabilityFloor": 0.1,
        "defaultAllocationScore": 0.0,
        "coefficients": {"variant_a": {"intercept": 3.0, "numeric": [], "categorical": []}},
    }
    if model_version is not None:
        contextual_model["modelVersion"] = model_version
    if generated_at is not None:
        contextual_model["generatedAt"] = generated_at
    data: dict[str, Any] = {
        "version": "v",
        "orgId": "o",
        "projectId": "p",
        "env": "production",
        "hashing": {"unitKey": "userId", "bucketCount": 1000},
        "parameters": [
            {
                "key": "ui.color",
                "type": "string",
                "default": "#000000",
                "layerId": "layer_ui",
                "namespace": "ui",
            }
        ],
        "layers": [
            {
                "id": "layer_ui",
                "policies": [
                    {
                        "id": "policy_ctx",
                        "state": "running",
                        "kind": "adaptive",
                        **({"stateVersion": state_version} if state_version is not None else {}),
                        "contextualModel": contextual_model,
                        "allocations": [
                            {
                                "name": "variant_a",
                                "bucketRange": [0, 499],
                                "overrides": {"ui.color": "#AAA"},
                            },
                            {
                                "name": "variant_b",
                                "bucketRange": [500, 999],
                                "overrides": {"ui.color": "#BBB"},
                            },
                        ],
                        "conditions": [],
                    }
                ],
            }
        ],
    }
    return ConfigBundle.from_dict(data)


class TestPropensity:
    def test_static_policy_omits_probability(self) -> None:
        decision = _decide(_bundle(), {"userId": "user-abc"}, DEFAULTS)
        assert all(layer.probability is None for layer in decision.metadata.layers)
        assert all(layer.model_version is None for layer in decision.metadata.layers)

    def test_adaptive_bucket_policy_logs_bucket_range_share(self) -> None:
        bundle = _adaptive_bucket_bundle(((0, 249), (250, 999)))
        decision = _decide(bundle, {"userId": "user-abc"}, {"ui.color": "#FFFFFF"})
        layer = decision.metadata.layers[0]
        assert layer.policy_id == "policy_adaptive"
        expected_share = {"variant_0": 250 / 1000, "variant_1": 750 / 1000}
        assert layer.allocation_name is not None
        assert layer.probability == pytest.approx(expected_share[layer.allocation_name])
        assert layer.model_version is None

    def test_adaptive_full_range_allocation_logs_probability_one(self) -> None:
        bundle = _adaptive_bucket_bundle(((0, 999),))
        decision = _decide(bundle, {"userId": "user-abc"}, {"ui.color": "#FFFFFF"})
        assert decision.metadata.layers[0].probability == pytest.approx(1.0)

    def test_contextual_policy_logs_floored_softmax_and_model_version(self) -> None:
        from traffical.engine.contextual import (
            apply_probability_floor,
            softmax_probabilities,
        )

        bundle = _contextual_bundle(model_version="2026-07-01T00:00:00.000Z")
        floored = apply_probability_floor(softmax_probabilities([3.0, 0.0], 1.0), 0.1)
        expected = dict(zip(("variant_a", "variant_b"), floored, strict=True))
        for user in ("user-1", "user-2", "user-3"):
            decision = _decide(bundle, {"userId": user}, {"ui.color": "#FFFFFF"})
            layer = decision.metadata.layers[0]
            assert layer.policy_id == "policy_ctx"
            assert layer.allocation_name is not None
            assert layer.probability == pytest.approx(expected[layer.allocation_name], abs=1e-12)
            assert layer.model_version == "2026-07-01T00:00:00.000Z"

    def test_contextual_policy_without_model_version_omits_it(self) -> None:
        decision = _decide(_contextual_bundle(), {"userId": "user-1"}, {"ui.color": "#FFFFFF"})
        layer = decision.metadata.layers[0]
        assert layer.probability is not None
        assert layer.model_version is None

    def test_contextual_generated_at_preferred_over_model_version_alias(self) -> None:
        bundle = _contextual_bundle(
            model_version="2026-06-01T00:00:00.000Z",
            generated_at="2026-07-01T00:00:00.000Z",
            state_version="2026-05-01T00:00:00.000Z",
        )
        decision = _decide(bundle, {"userId": "user-1"}, {"ui.color": "#FFFFFF"})
        assert decision.metadata.layers[0].model_version == "2026-07-01T00:00:00.000Z"

    def test_contextual_model_version_never_falls_back_to_state_version(self) -> None:
        # S7: when generatedAt and modelVersion are both absent, modelVersion is
        # OMITTED (None). There is NO fallback to the policy's stateVersion.
        bundle = _contextual_bundle(state_version="2026-05-01T00:00:00.000Z")
        decision = _decide(bundle, {"userId": "user-1"}, {"ui.color": "#FFFFFF"})
        layer = decision.metadata.layers[0]
        assert layer.policy_id == "policy_ctx"
        assert layer.model_version is None

    def test_per_entity_bundle_mode_logs_weight_actually_used(self) -> None:
        entity_state = {
            "policy_entity": {
                "_global": {
                    "entityId": "_global",
                    "weights": [0.25, 0.75],
                    "computedAt": "2024-01-01T00:00:00.000Z",
                },
                "entities": {},
            }
        }
        bundle = _per_entity_bundle(entity_state)
        context = {"userId": "user-abc", "productId": "prod-42"}
        expected_index = weighted_selection([0.25, 0.75], "prod-42:user-abc:policy_entity")
        decision = _decide(bundle, context, {"pricing.discount": -1})
        layer = decision.metadata.layers[0]
        assert layer.probability == pytest.approx([0.25, 0.75][expected_index])

    def test_per_entity_dynamic_allocations_log_uniform_weight(self) -> None:
        bundle = _per_entity_bundle(dynamic=True)
        context = {"userId": "user-abc", "productId": "prod-42", "numVariants": 4}
        decision = _decide(bundle, context, {"pricing.discount": -1})
        assert decision.metadata.layers[0].probability == pytest.approx(0.25)

    def test_per_entity_degenerate_zero_weight_is_omitted(self) -> None:
        entity_state = {
            "policy_entity": {
                "_global": {
                    "entityId": "_global",
                    "weights": [0.0, 0.0],
                    "computedAt": "2024-01-01T00:00:00.000Z",
                },
                "entities": {},
            }
        }
        bundle = _per_entity_bundle(entity_state)
        decision = _decide(
            bundle, {"userId": "user-abc", "productId": "prod-42"}, {"pricing.discount": -1}
        )
        layer = decision.metadata.layers[0]
        assert layer.policy_id == "policy_entity"
        assert layer.probability is None

    def test_per_entity_out_of_domain_weight_is_omitted_not_clamped(self) -> None:
        entity_state = {
            "policy_entity": {
                "_global": {
                    "entityId": "_global",
                    "weights": [2.0, 0.0],
                    "computedAt": "2024-01-01T00:00:00.000Z",
                },
                "entities": {},
            }
        }
        bundle = _per_entity_bundle(entity_state)
        decision = _decide(
            bundle, {"userId": "user-abc", "productId": "prod-42"}, {"pricing.discount": -1}
        )
        layer = decision.metadata.layers[0]
        assert layer.policy_id == "policy_entity"
        assert layer.allocation_name == "variant_a"  # cumulative weight 2.0 always wins
        assert layer.probability is None  # 2.0 is outside (0, 1]: omitted, never clamped

    def test_edge_mode_omits_probability(self) -> None:
        decision = _decide(
            _edge_bundle(),
            {"userId": "user-abc", "productId": "prod-42"},
            {"pricing.discount": -1},
            edge_results={"policy_entity": EdgeResult(allocation_index=1, entity_id="prod-42")},
        )
        layer = decision.metadata.layers[0]
        assert layer.policy_id == "policy_entity"
        assert layer.probability is None


class TestConfigVersion:
    def test_decision_carries_bundle_version(self) -> None:
        decision = _decide(_bundle(), {"userId": "user-abc"}, DEFAULTS)
        assert decision.metadata.config_version == "2024-01-01T00:00:00.000Z"

    def test_none_bundle_has_no_config_version(self) -> None:
        decision = _decide(None, {"userId": "user-abc"}, DEFAULTS)
        assert decision.metadata.config_version is None
