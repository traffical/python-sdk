"""What counts as the same decision.

Decisions come from the real engine, so these tests also cover what it tells
the deduplicator.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

import pytest

from traffical.client import decision_from_resolve_response
from traffical.engine.resolution import EdgeResult, decide
from traffical.engine.types import ConfigBundle, Decision
from traffical.events import hash_decision


def make_policy(policy_id: str, **changes: Any) -> dict[str, Any]:
    return {
        "id": policy_id,
        "state": "running",
        "kind": "static",
        "conditions": [],
        "allocations": [make_allocation("control", 0, 999)],
        **changes,
    }


def make_allocation(key: str, start: int, end: int, **overrides: Any) -> dict[str, Any]:
    return {
        "id": f"alloc_{key}",
        "name": key.title(),
        "key": key,
        "bucketRange": [start, end],
        "overrides": overrides,
    }


def make_layer(layer_id: str, *policies: dict[str, Any], **changes: Any) -> dict[str, Any]:
    return {"id": layer_id, "policies": list(policies), **changes}


def make_bundle(*layers: dict[str, Any], version: str = "v1") -> ConfigBundle:
    """Every layer ``x`` has one parameter, ``x.value``, with the default 0."""
    return ConfigBundle.from_dict(
        {
            "version": version,
            "orgId": "org",
            "projectId": "proj",
            "env": "test",
            "hashing": {"unitKey": "userId", "bucketCount": 1000},
            "parameters": [
                {
                    "key": f"{layer['id']}.value",
                    "type": "number",
                    "default": 0,
                    "layerId": layer["id"],
                    "namespace": layer["id"],
                }
                for layer in layers
            ],
            "layers": list(layers),
        }
    )


def decide_for(
    bundle: ConfigBundle,
    context: Mapping[str, Any] | None = None,
    *,
    requested: tuple[str, ...] = ("a",),
    edge_results: Mapping[str, EdgeResult] | None = None,
) -> Decision:
    """A new decision of the same unit for the parameter of each requested layer."""
    return decide(
        bundle,
        {"userId": "user-1", **(context or {})},
        {f"{layer_id}.value": 0 for layer_id in requested},
        decision_id="dec_1",
        timestamp="2026-01-01T00:00:00.000Z",
        edge_results=edge_results,
    )


def hash_for(bundle: ConfigBundle, context: Mapping[str, Any] | None = None, **kwargs: Any) -> str:
    return hash_decision(decide_for(bundle, context, **kwargs))


def contextual(generated_at: str = "m1") -> dict[str, Any]:
    """Learns from ``country``. ``price`` changes the probabilities, but is not logged."""
    return make_policy(
        "pol_ctx",
        kind="adaptive",
        contextLogging={"allowedFields": ["country"]},
        contextualModel={
            "gamma": 1,
            "actionProbabilityFloor": 0.05,
            "defaultAllocationScore": 0,
            "generatedAt": generated_at,
            "coefficients": {
                "control": {
                    "intercept": 1,
                    "numeric": [{"key": "price", "coef": 0.001, "missing": 0}],
                    "categorical": [],
                }
            },
        },
        allocations=[make_allocation("control", 0, 499), make_allocation("treatment", 500, 999)],
    )


def per_product(resolution_mode: str) -> dict[str, Any]:
    return make_policy(
        "pol_entity",
        kind="adaptive",
        contextLogging={"allowedFields": ["productId", "position"]},
        entityConfig={"entityKeys": ["productId"], "resolutionMode": resolution_mode},
    )


def test_changes_when_an_experiment_starts_or_ends_even_if_the_values_do_not() -> None:
    before = hash_for(make_bundle(make_layer("a")))
    during = hash_for(make_bundle(make_layer("a", make_policy("p1"))))
    following = hash_for(make_bundle(make_layer("a", make_policy("p2"))))
    assert len({before, during, following}) == 3
    ended = make_bundle(make_layer("a", make_policy("p1", state="completed")))
    assert hash_for(ended) == before


def test_changes_when_the_unit_becomes_eligible_even_if_the_values_do_not() -> None:
    conditions = [{"field": "page", "op": "eq", "value": "checkout"}]
    bundle = make_bundle(make_layer("a", make_policy("p1", conditions=conditions)))
    assert hash_for(bundle, {"page": "checkout"}) != hash_for(bundle, {"page": "home"})


def test_changes_with_the_allocation_even_if_the_values_do_not() -> None:
    other = make_policy("p1", allocations=[make_allocation("other", 0, 999)])
    assert hash_for(make_bundle(make_layer("a", other))) != hash_for(
        make_bundle(make_layer("a", make_policy("p1")))
    )


def test_changes_with_the_allocation_name_if_there_is_no_key() -> None:
    def named(name: str) -> ConfigBundle:
        allocation = {**make_allocation("x", 0, 999), "name": name}
        del allocation["key"]
        return make_bundle(make_layer("a", make_policy("p1", allocations=[allocation])))

    assert hash_for(named("Control")) != hash_for(named("Other"))


def test_changes_with_the_values() -> None:
    edited = make_policy("p1", allocations=[make_allocation("control", 0, 999, **{"a.value": 1})])
    assert hash_for(make_bundle(make_layer("a", edited))) != hash_for(
        make_bundle(make_layer("a", make_policy("p1")))
    )


def test_changes_with_the_unit_of_a_layer_that_has_its_own() -> None:
    bundle = make_bundle(make_layer("a", make_policy("p1"), unitKey="storeId"))
    assert hash_for(bundle, {"storeId": "s1"}) == hash_for(bundle, {"storeId": "s1"})
    assert hash_for(bundle, {"storeId": "s1"}) != hash_for(bundle, {"storeId": "s2"})


def test_same_for_a_new_config_version_and_another_order_of_the_layers() -> None:
    layers = [make_layer("a", make_policy("p1")), make_layer("b", make_policy("p2"))]
    refreshed = make_bundle(*reversed(layers), version="v2")
    assert hash_for(refreshed, requested=("a", "b")) == hash_for(
        make_bundle(*layers), requested=("b", "a")
    )


def test_ignores_layers_that_were_not_requested() -> None:
    a = make_layer("a", make_policy("p1"))
    alone = hash_for(make_bundle(a))
    assert hash_for(make_bundle(a, make_layer("b", make_policy("p2")))) == alone
    assert hash_for(make_bundle(a, make_layer("b", contextual())), {"country": "DE"}) == alone


def test_ignores_the_context_of_a_policy_without_probabilities() -> None:
    policy = make_policy("p1", contextLogging={"allowedFields": ["country"]})
    bundle = make_bundle(make_layer("a", policy))
    assert hash_for(bundle, {"country": "DE"}) == hash_for(bundle, {"country": "FR"})


def test_contextual_policy_changes_with_logged_context_probability_and_model() -> None:
    bundle = make_bundle(make_layer("a", contextual()))
    base = {"country": "DE", "price": 1}
    contexts = [base, {**base, "country": "FR"}, {**base, "price": 2}]
    decisions = [decide_for(bundle, context) for context in contexts]
    # Always the same allocation.
    assert len({decision.metadata.layers[0].allocation_key for decision in decisions}) == 1
    assert len({hash_decision(decision) for decision in decisions}) == 3

    assert hash_for(bundle, base) == hash_for(bundle, base)
    # Neither logged nor used.
    assert hash_for(bundle, {**base, "scrollY": 300}) == hash_for(bundle, base)
    retrained = make_bundle(make_layer("a", contextual(generated_at="m2")))
    assert hash_for(retrained, base) != hash_for(bundle, base)


def test_contextual_policy_ignores_what_policies_in_other_layers_log() -> None:
    bundle = make_bundle(make_layer("a", contextual()), make_layer("b", per_product("bundle")))
    first = decide_for(bundle, {"country": "DE", "productId": "p1"})
    assert first.metadata.filtered_context == {"country": "DE", "productId": "p1"}
    assert first.metadata.outcome_context_fields == ("country",)
    assert hash_decision(first) == hash_for(bundle, {"country": "DE", "productId": "p2"})


def test_per_entity_policy_changes_with_the_entity() -> None:
    bundle = make_bundle(make_layer("a", per_product("bundle")))
    assert hash_for(bundle, {"productId": "p1"}) != hash_for(bundle, {"productId": "p2"})


def test_per_entity_policy_resolved_by_the_edge_changes_only_with_the_entity() -> None:
    bundle = make_bundle(make_layer("a", per_product("edge")))

    def edge(entity_id: str, position: int) -> str:
        decision = decide_for(
            bundle,
            {"productId": entity_id, "position": position},
            edge_results={"pol_entity": EdgeResult(allocation_index=0, entity_id=entity_id)},
        )
        assert decision.metadata.layers[0].policy_id == "pol_entity"
        assert decision.metadata.layers[0].probability is None
        return hash_decision(decision)

    assert edge("p1", 1) != edge("p2", 1)
    assert edge("p1", 1) == edge("p1", 2)


def test_decision_of_the_server_uses_all_of_the_logged_context_if_there_is_a_probability() -> None:
    def from_server(country: str, **layer: Any) -> str:
        decision = decision_from_resolve_response(
            {
                "assignments": {"a.value": 0},
                "metadata": {
                    "unitKeyValue": "user-1",
                    "layers": [{"layerId": "a", "bucket": 1, "policyId": "p1", **layer}],
                    "filteredContext": {"country": country},
                },
            },
            {"a.value": 0},
        )
        return hash_decision(decision)

    assert from_server("DE", probability=0.5) == from_server("DE", probability=0.5)
    assert from_server("DE", probability=0.5) != from_server("FR", probability=0.5)
    assert from_server("DE") == from_server("FR")


class _Unprintable:
    def __repr__(self) -> str:
        raise RuntimeError("no text")


def _nested(depth: int) -> list[Any]:
    value: list[Any] = []
    for _ in range(depth):
        value = [value]
    return value


CIRCULAR: dict[str, Any] = {}
CIRCULAR["self"] = CIRCULAR


@pytest.mark.parametrize(
    "value",
    [
        CIRCULAR,
        _Unprintable(),
        {("a", 1): "tuple key"},
        {1, 2},
        b"\xff",
        "\ud800",
        10**5000,
        math.nan,
        _nested(100_000),
        None,
    ],
    ids=lambda value: type(value).__name__,
)
def test_accepts_a_context_that_cannot_be_serialized(value: Any) -> None:
    bundle = make_bundle(make_layer("a", contextual()))
    assert hash_for(bundle, {"country": value}) == hash_for(bundle, {"country": value})


def test_tells_context_values_of_different_types_apart() -> None:
    bundle = make_bundle(make_layer("a", contextual()))
    hashes = {hash_for(bundle, {"country": value}) for value in ("1", 1, True, None)}
    assert len(hashes | {hash_for(bundle)}) == 5
