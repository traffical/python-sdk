"""Contextual bandit scoring (mirrors js scoring/contextual.ts).

Pipeline: per-allocation linear score (intercept + numeric + categorical
coefficients, defaultAllocationScore when untrained) -> numerically stable
softmax with gamma temperature (gamma clamped to >= 1e-10) -> probability
floor (floor capped at 1/n, surplus renormalized) -> deterministic
weighted_selection with seed "ctx:<unitKeyValue>:<policyId>".

Float operation order matches the JS reference exactly for cross-SDK parity.
"""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from traffical.engine.limits import finite_number, to_double
from traffical.engine.strings import js_string
from traffical.engine.types import (
    Allocation,
    AllocationCoefficients,
    Context,
    ContextualModel,
    Policy,
)
from traffical.engine.weighted import weighted_selection

_MIN_GAMMA = 1e-10


@dataclass(frozen=True)
class ContextualResolution:
    """Chosen allocation plus its floored-softmax probability (the propensity)."""

    allocation: Allocation
    probability: float


def _stringify(value: Any) -> str:
    """Mirrors JS String() for scalar context values used as categorical keys."""
    return js_string(value)


def compute_allocation_score(coefficients: AllocationCoefficients, context: Context) -> float:
    """Linear score: intercept + sum(numeric coef*value or missing) + sum(categorical)."""
    score = float(coefficients.intercept)

    for numeric in coefficients.numeric:
        # A non-finite context value (NaN, +/-Infinity, an integer beyond the
        # double range) counts as missing, so it never reaches the softmax.
        value = finite_number(context.get(numeric.key))
        if value is not None:
            score += numeric.coef * to_double(value)
        else:
            score += numeric.missing

    for categorical in coefficients.categorical:
        raw = context.get(categorical.key)
        str_value = _stringify(raw) if raw is not None else None
        if str_value is not None and str_value in categorical.values:
            score += categorical.values[str_value]
        else:
            score += categorical.missing

    return score


def softmax_probabilities(scores: Sequence[float], gamma: float) -> list[float]:
    """Softmax with temperature gamma; stable (max-subtracted); [] -> [], [x] -> [1.0]."""
    if len(scores) == 0:
        return []
    if len(scores) == 1:
        return [1.0]

    safe_gamma = max(gamma, _MIN_GAMMA)
    scaled = [s / safe_gamma for s in scores]
    max_scaled = max(scaled)
    if not math.isfinite(max_scaled):
        # Scores overflowed the double range; no ordering can be trusted.
        return [1 / len(scores)] * len(scores)
    exps = [math.exp(s - max_scaled) for s in scaled]
    sum_exp = 0.0
    for e in exps:
        sum_exp += e
    if not sum_exp > 0:
        return [1 / len(scores)] * len(scores)
    return [e / sum_exp for e in exps]


def apply_probability_floor(probs: Sequence[float], floor: float) -> list[float]:
    """Raises each probability to min(floor, 1/n) and renormalizes; floor <= 0 is a no-op."""
    if len(probs) == 0:
        return []
    if floor <= 0:
        return list(probs)

    n = len(probs)
    max_floor = 1.0 / n
    effective_floor = min(floor, max_floor)

    floored = [max(p, effective_floor) for p in probs]
    total = 0.0
    for p in floored:
        total += p

    if total == 0:
        return [1 / n] * n
    return [p / total for p in floored]


def compute_contextual_scores(
    model: ContextualModel, allocations: Sequence[Allocation], context: Context
) -> list[float]:
    """Raw score per allocation, using model.default_allocation_score when untrained.

    Coefficients are keyed by allocation ``key`` -- the stable identifier -- with
    ``name`` as the fallback for bundles produced before ``key`` existed. Keying by
    ``name`` alone is the silent-failure mode this indirection exists to prevent: the
    lookup misses for every allocation whose display name differs from its key
    ("Treatment A" vs "treatment-a"), those allocations score ``default_allocation_score``,
    and the trained model degrades to a uniform softmax with nothing raised anywhere.
    Locked by the sdk-spec ``bundle_contextual_key_differs`` vector.
    """
    scores: list[float] = []
    for alloc in allocations:
        coefficients = model.coefficients.get(alloc.key or alloc.name)
        if coefficients is None:
            scores.append(float(model.default_allocation_score))
        else:
            scores.append(compute_allocation_score(coefficients, context))
    return scores


def resolve_contextual_policy(
    policy: Policy, context: Context, unit_key_value: str
) -> ContextualResolution | None:
    """Selects an allocation via the trained model; None when no model or no allocations.

    The returned probability is the chosen allocation's floored-softmax
    probability — the propensity logged on exposure/decision events.
    """
    model = policy.contextual_model
    if model is None:
        return None
    if len(policy.allocations) == 0:
        return None

    scores = compute_contextual_scores(model, policy.allocations, context)
    probs = softmax_probabilities(scores, model.gamma)
    floored = apply_probability_floor(probs, model.action_probability_floor)

    seed = f"ctx:{unit_key_value}:{policy.id}"
    selected_index = weighted_selection(floored, seed)

    return ContextualResolution(
        allocation=policy.allocations[selected_index],
        probability=floored[selected_index],
    )
