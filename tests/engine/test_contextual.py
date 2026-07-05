"""Contextual bandit scoring tests.

Unit cases ported from js-sdk scoring/contextual.test.ts plus conformance
cases from sdk-spec expected_contextual.json and
expected_contextual_boundary.json (near-gridline softmax/selection parity).

Note: expected_contextual_boundary.json's ``expectedScoring.selectedIndex``
values contradict the fixture's own ``expectedAllocation`` (e.g. near_tie_gold
has selectedIndex 2 but expectedAllocation variant_a); the PHP reference
conformance suite ignores selectedIndex as well, so these tests assert
against expectedAllocation, scores, seed, and probabilities only.
"""

import math
from collections.abc import Callable
from typing import Any

import pytest

from traffical.engine.contextual import (
    apply_probability_floor,
    compute_allocation_score,
    compute_contextual_scores,
    resolve_contextual_policy,
    softmax_probabilities,
)
from traffical.engine.types import (
    Allocation,
    AllocationCoefficients,
    CategoricalCoefficient,
    ConfigBundle,
    ContextualModel,
    NumericCoefficient,
    Policy,
)


def coeffs(
    intercept: float = 0.0,
    numeric: tuple[NumericCoefficient, ...] = (),
    categorical: tuple[CategoricalCoefficient, ...] = (),
) -> AllocationCoefficients:
    return AllocationCoefficients(intercept=intercept, numeric=numeric, categorical=categorical)


class TestComputeAllocationScore:
    def test_returns_intercept_when_no_features(self) -> None:
        assert compute_allocation_score(coeffs(intercept=1.5), {}) == 1.5

    def test_numeric_feature_contribution(self) -> None:
        c = coeffs(
            intercept=0.5,
            numeric=(NumericCoefficient(key="score", coef=0.3, missing=0.0),),
        )
        assert compute_allocation_score(c, {"score": 10}) == pytest.approx(3.5, abs=1e-10)

    def test_missing_value_for_absent_numeric_feature(self) -> None:
        c = coeffs(numeric=(NumericCoefficient(key="score", coef=0.3, missing=-0.5),))
        assert compute_allocation_score(c, {}) == pytest.approx(-0.5, abs=1e-10)

    def test_missing_value_for_non_numeric_context_value(self) -> None:
        c = coeffs(numeric=(NumericCoefficient(key="score", coef=0.3, missing=-0.5),))
        assert compute_allocation_score(c, {"score": "not_a_number"}) == pytest.approx(
            -0.5, abs=1e-10
        )

    def test_bool_context_value_is_not_numeric(self) -> None:
        c = coeffs(numeric=(NumericCoefficient(key="flag", coef=10.0, missing=-0.5),))
        assert compute_allocation_score(c, {"flag": True}) == pytest.approx(-0.5, abs=1e-10)

    def test_categorical_feature_contribution(self) -> None:
        c = coeffs(
            categorical=(
                CategoricalCoefficient(
                    key="device", values={"mobile": 0.8, "desktop": -0.2}, missing=0.0
                ),
            )
        )
        assert compute_allocation_score(c, {"device": "mobile"}) == pytest.approx(0.8, abs=1e-10)
        assert compute_allocation_score(c, {"device": "desktop"}) == pytest.approx(-0.2, abs=1e-10)

    def test_missing_value_for_unknown_categorical_value(self) -> None:
        c = coeffs(
            categorical=(
                CategoricalCoefficient(
                    key="device", values={"mobile": 0.8, "desktop": -0.2}, missing=0.1
                ),
            )
        )
        assert compute_allocation_score(c, {"device": "smartwatch"}) == pytest.approx(
            0.1, abs=1e-10
        )

    def test_missing_value_for_absent_categorical_feature(self) -> None:
        c = coeffs(
            categorical=(
                CategoricalCoefficient(
                    key="device", values={"mobile": 0.8, "desktop": -0.2}, missing=0.1
                ),
            )
        )
        assert compute_allocation_score(c, {}) == pytest.approx(0.1, abs=1e-10)

    def test_categorical_values_stringified_like_js(self) -> None:
        c = coeffs(
            categorical=(
                CategoricalCoefficient(key="tier", values={"5": 0.4, "true": 0.2}, missing=-1.0),
            )
        )
        assert compute_allocation_score(c, {"tier": 5}) == pytest.approx(0.4, abs=1e-10)
        assert compute_allocation_score(c, {"tier": 5.0}) == pytest.approx(0.4, abs=1e-10)
        assert compute_allocation_score(c, {"tier": True}) == pytest.approx(0.2, abs=1e-10)
        assert compute_allocation_score(c, {"tier": None}) == pytest.approx(-1.0, abs=1e-10)

    def test_combined_score_with_multiple_features(self) -> None:
        c = coeffs(
            intercept=0.5,
            numeric=(NumericCoefficient(key="engagement_score", coef=0.3, missing=0.0),),
            categorical=(
                CategoricalCoefficient(
                    key="device_type", values={"mobile": 0.8, "desktop": -0.2}, missing=0.0
                ),
            ),
        )
        score = compute_allocation_score(c, {"engagement_score": 8, "device_type": "mobile"})
        assert score == pytest.approx(3.7, abs=1e-10)


class TestSoftmaxProbabilities:
    def test_single_score_returns_one(self) -> None:
        assert softmax_probabilities([5.0], 1.0) == [1.0]

    def test_empty_input_returns_empty(self) -> None:
        assert softmax_probabilities([], 1.0) == []

    def test_equal_scores_uniform(self) -> None:
        result = softmax_probabilities([1.0, 1.0, 1.0], 1.0)
        for p in result:
            assert p == pytest.approx(1 / 3, abs=1e-12)

    def test_dominant_score_near_one(self) -> None:
        result = softmax_probabilities([0.0, 10.0, 0.0], 1.0)
        assert result[1] > 0.99
        assert result[0] < 0.005
        assert result[2] < 0.005

    def test_probabilities_sum_to_one(self) -> None:
        result = softmax_probabilities([0.0, 3.7, 0.0], 1.0)
        assert math.fsum(result) == pytest.approx(1.0, abs=1e-10)

    def test_lower_gamma_more_peaked(self) -> None:
        high_gamma = softmax_probabilities([0.0, 1.0, 0.0], 2.0)
        low_gamma = softmax_probabilities([0.0, 1.0, 0.0], 0.5)
        assert low_gamma[1] > high_gamma[1]

    def test_very_small_gamma_is_finite(self) -> None:
        result = softmax_probabilities([0.0, 1.0, 0.0], 0.0001)
        for p in result:
            assert math.isfinite(p)
        assert result[1] == pytest.approx(1.0, abs=1e-9)

    def test_zero_gamma_clamped_not_nan(self) -> None:
        result = softmax_probabilities([0.0, 1.0], 0.0)
        assert all(math.isfinite(p) for p in result)
        assert result[1] == pytest.approx(1.0, abs=1e-9)

    def test_huge_gamma_near_uniform(self) -> None:
        result = softmax_probabilities([0.0, 1.0, 2.0], 1e9)
        for p in result:
            assert p == pytest.approx(1 / 3, abs=1e-6)

    def test_exact_two_score_values(self) -> None:
        result = softmax_probabilities([0.0, 1.0], 1.0)
        expected_hi = math.exp(0.0) / (math.exp(-1.0) + math.exp(0.0))
        assert result[1] == pytest.approx(expected_hi, abs=1e-15)
        assert result[0] == pytest.approx(1.0 - expected_hi, abs=1e-12)


class TestApplyProbabilityFloor:
    def test_empty_input_returns_empty(self) -> None:
        assert apply_probability_floor([], 0.05) == []

    def test_above_floor_unchanged(self) -> None:
        result = apply_probability_floor([0.3, 0.4, 0.3], 0.05)
        assert math.fsum(result) == pytest.approx(1.0, abs=1e-10)
        assert result[0] == pytest.approx(0.3, abs=1e-9)
        assert result[1] == pytest.approx(0.4, abs=1e-9)
        assert result[2] == pytest.approx(0.3, abs=1e-9)

    def test_below_floor_raised_and_renormalized(self) -> None:
        result = apply_probability_floor([0.01, 0.98, 0.01], 0.05)
        assert result[0] == pytest.approx(0.05 / 1.08, abs=1e-12)
        assert result[2] == pytest.approx(0.05 / 1.08, abs=1e-12)
        assert result[1] == pytest.approx(0.98 / 1.08, abs=1e-12)
        assert math.fsum(result) == pytest.approx(1.0, abs=1e-10)

    def test_floor_zero_is_noop(self) -> None:
        probs = [0.01, 0.98, 0.01]
        assert apply_probability_floor(probs, 0.0) == probs

    def test_negative_floor_is_noop(self) -> None:
        probs = [0.2, 0.8]
        assert apply_probability_floor(probs, -0.5) == probs

    def test_floor_clamped_to_one_over_n(self) -> None:
        result = apply_probability_floor([0.1, 0.8, 0.1], 0.5)
        assert math.fsum(result) == pytest.approx(1.0, abs=1e-10)
        assert result[0] > 0.1
        assert result[2] > 0.1
        assert result[1] > result[0]
        assert result[0] == pytest.approx((1 / 3) / (1 / 3 + 0.8 + 1 / 3), abs=1e-12)

    def test_all_below_floor_becomes_uniform(self) -> None:
        result = apply_probability_floor([0.0, 0.0, 0.0], 0.05)
        for p in result:
            assert p == pytest.approx(1 / 3, abs=1e-12)


class TestComputeContextualScores:
    def test_default_score_for_untrained_allocation(self) -> None:
        model = ContextualModel(
            gamma=1.0,
            action_probability_floor=0.0,
            default_allocation_score=-0.7,
            coefficients={"trained": coeffs(intercept=2.0)},
        )
        allocations = (
            Allocation(name="trained", bucket_range=(0, 499), overrides={}),
            Allocation(name="untrained", bucket_range=(500, 999), overrides={}),
        )
        assert compute_contextual_scores(model, allocations, {}) == [2.0, -0.7]


class TestResolveContextualPolicy:
    def _policy(
        self,
        model: ContextualModel | None,
        allocations: tuple[Allocation, ...],
    ) -> Policy:
        return Policy(
            id="policy_x",
            state="running",
            kind="adaptive",
            allocations=allocations,
            conditions=(),
            contextual_model=model,
        )

    def test_none_without_model(self) -> None:
        policy = self._policy(None, (Allocation(name="a", bucket_range=(0, 999), overrides={}),))
        assert resolve_contextual_policy(policy, {}, "user-1") is None

    def test_none_without_allocations(self) -> None:
        model = ContextualModel(
            gamma=1.0, action_probability_floor=0.0, default_allocation_score=0.0, coefficients={}
        )
        policy = self._policy(model, ())
        assert resolve_contextual_policy(policy, {}, "user-1") is None

    def test_overwhelming_score_selects_dominant_allocation(self) -> None:
        model = ContextualModel(
            gamma=1.0,
            action_probability_floor=0.0,
            default_allocation_score=0.0,
            coefficients={"winner": coeffs(intercept=1000.0)},
        )
        allocations = (
            Allocation(name="loser", bucket_range=(0, 499), overrides={}),
            Allocation(name="winner", bucket_range=(500, 999), overrides={}),
        )
        policy = self._policy(model, allocations)
        for unit in ("user-1", "user-2", "user-3", "user-4", "user-5"):
            selected = resolve_contextual_policy(policy, {}, unit)
            assert selected is not None and selected.allocation.name == "winner"
            assert selected.probability == pytest.approx(1.0, abs=1e-9)

    def test_probability_is_floored_softmax_of_chosen_allocation(self) -> None:
        model = ContextualModel(
            gamma=1.0,
            action_probability_floor=0.1,
            default_allocation_score=0.0,
            coefficients={"a": coeffs(intercept=3.0), "b": coeffs(intercept=0.0)},
        )
        allocations = (
            Allocation(name="a", bucket_range=(0, 499), overrides={}),
            Allocation(name="b", bucket_range=(500, 999), overrides={}),
        )
        policy = self._policy(model, allocations)
        floored = apply_probability_floor(softmax_probabilities([3.0, 0.0], 1.0), 0.1)
        by_name = dict(zip(("a", "b"), floored, strict=True))
        for unit in ("user-1", "user-2", "user-3", "user-4", "user-5"):
            selected = resolve_contextual_policy(policy, {}, unit)
            assert selected is not None
            assert 0 < selected.probability <= 1
            assert selected.probability == pytest.approx(
                by_name[selected.allocation.name], abs=1e-12
            )

    def test_single_allocation_probability_is_one(self) -> None:
        model = ContextualModel(
            gamma=1.0, action_probability_floor=0.0, default_allocation_score=0.0, coefficients={}
        )
        only = Allocation(name="only", bucket_range=(0, 999), overrides={})
        policy = self._policy(model, (only,))
        selected = resolve_contextual_policy(policy, {}, "user-1")
        assert selected is not None
        assert selected.probability == 1.0


def _conformance_cases(
    fixture_loader: Callable[[str], Any], expected_name: str
) -> tuple[ConfigBundle, list[dict[str, Any]]]:
    expected = fixture_loader(expected_name)
    bundle = ConfigBundle.from_dict(fixture_loader(expected["bundle"]))
    cases: list[dict[str, Any]] = expected["testCases"]
    return bundle, cases


@pytest.mark.parametrize(
    "expected_name", ["expected_contextual.json", "expected_contextual_boundary.json"]
)
class TestSpecVectors:
    def test_scores_seed_and_probabilities(
        self, fixture_loader: Callable[[str], Any], expected_name: str
    ) -> None:
        bundle, cases = _conformance_cases(fixture_loader, expected_name)
        policy = bundle.layers[0].policies[0]
        model = policy.contextual_model
        assert model is not None
        for tc in cases:
            label = f"{expected_name}::{tc['name']}"
            context = tc["context"]
            scoring = tc["expectedScoring"]

            scores = compute_contextual_scores(model, policy.allocations, context)
            assert scores == pytest.approx(scoring["scores"], abs=1e-12), label

            unit_value = str(context[bundle.hashing.unit_key])
            assert f"ctx:{unit_value}:{policy.id}" == scoring["seed"], label

            if "probabilities" in scoring:
                probs = apply_probability_floor(
                    softmax_probabilities(scores, model.gamma),
                    model.action_probability_floor,
                )
                assert probs == pytest.approx(scoring["probabilities"], abs=1e-6), label

    def test_selected_allocation(
        self, fixture_loader: Callable[[str], Any], expected_name: str
    ) -> None:
        bundle, cases = _conformance_cases(fixture_loader, expected_name)
        policy = bundle.layers[0].policies[0]
        model = policy.contextual_model
        assert model is not None
        for tc in cases:
            label = f"{expected_name}::{tc['name']}"
            context = tc["context"]
            unit_value = str(context[bundle.hashing.unit_key])

            selected = resolve_contextual_policy(policy, context, unit_value)
            assert selected is not None, label
            assert selected.allocation.name == tc["expectedAllocation"], label
            for key, value in tc["expectedAssignments"].items():
                assert selected.allocation.overrides[key] == value, label

            scoring = tc["expectedScoring"]
            if "probabilities" in scoring:
                floored = apply_probability_floor(
                    softmax_probabilities(
                        compute_contextual_scores(model, policy.allocations, context), model.gamma
                    ),
                    model.action_probability_floor,
                )
                chosen_index = [a.name for a in policy.allocations].index(selected.allocation.name)
                assert selected.probability == pytest.approx(floored[chosen_index], abs=1e-12), (
                    label
                )
