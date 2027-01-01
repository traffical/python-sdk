"""Resolution engine (mirrors js resolution/engine.ts).

Pure parameter resolution over a layered config bundle. Resolution priority
(highest wins): policy allocation overrides > bundle parameter defaults >
caller defaults. Every layer is processed (bucket/policy/allocation matched)
even without requested parameters; such layers are marked attribution_only.
Layers whose unit key value cannot be resolved emit bucket=-1 and match no
policy. Policy matching order within a layer: running state -> eligible
bucket range -> conditions -> contextual model | per-entity (bundle/edge
mode) | standard bucket allocation; first match wins.

Purity: no I/O, no clocks. ``decide`` therefore takes decision_id and
timestamp as required keyword arguments (callers use ids.new_decision_id()
and their own clock; the JS reference generates both internally).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from traffical.engine.conditions import UNDEFINED, evaluate_conditions, lookup_field
from traffical.engine.contextual import resolve_contextual_policy
from traffical.engine.hashing import compute_bucket, is_in_bucket_range
from traffical.engine.limits import dynamic_allocation_count
from traffical.engine.strings import js_string
from traffical.engine.types import (
    Allocation,
    ConfigBundle,
    Context,
    Decision,
    DecisionMetadata,
    DecisionReason,
    LayerMetadata,
    ParameterDef,
    ParameterValue,
    Policy,
)
from traffical.engine.weighted import weighted_selection


@dataclass(frozen=True)
class EdgeResult:
    """Pre-fetched edge resolution for one per-entity policy (server-evaluated mode)."""

    allocation_index: int
    entity_id: str


def _js_string(value: Any) -> str:
    """Mirrors JS String() for the scalar context values used as unit/entity keys."""
    return js_string(value)


def get_unit_key_value(bundle: ConfigBundle, context: Context) -> str | None:
    """str(context[bundle.hashing.unit_key]) or None when missing/None."""
    value = context.get(bundle.hashing.unit_key)
    if value is None:
        return None
    return _js_string(value)


def _build_entity_id(entity_keys: tuple[str, ...], context: Context) -> str | None:
    parts: list[str] = []
    for key in entity_keys:
        value = context.get(key)
        if value is None:
            return None
        parts.append(_js_string(value))
    return "_".join(parts)


def _uniform_weights(count: int) -> list[float]:
    if count <= 0:
        return []
    return [1 / count] * count


def _get_entity_weights(
    bundle: ConfigBundle, policy_id: str, entity_id: str, allocation_count: int
) -> list[float]:
    policy_state = bundle.entity_state.get(policy_id)
    if policy_state is None:
        return _uniform_weights(allocation_count)

    entity_weights = policy_state.entities.get(entity_id)
    if entity_weights is not None and len(entity_weights.weights) == allocation_count:
        return list(entity_weights.weights)

    global_weights = policy_state.global_weights
    if global_weights is not None and len(global_weights.weights) == allocation_count:
        return list(global_weights.weights)

    return _uniform_weights(allocation_count)


def _dynamic_allocation(policy_id: str, index: int) -> Allocation:
    return Allocation(
        id=f"{policy_id}_dynamic_{index}",
        name=str(index),
        bucket_range=(0, 0),
        overrides={},
    )


def _resolve_per_entity_policy(
    bundle: ConfigBundle, policy: Policy, context: Context, unit_key_value: str
) -> tuple[Allocation, str, float] | None:
    """(allocation, entity_id, weight the SDK actually used) or None when unresolvable."""
    entity_config = policy.entity_config
    if entity_config is None:
        return None

    entity_id = _build_entity_id(entity_config.entity_keys, context)
    if not entity_id:
        return None

    dynamic = entity_config.dynamic_allocations
    if dynamic is not None:
        # S11: the count must be number-typed, finite and, floored, within
        # [1, 10 000]; otherwise the policy is skipped.
        count = dynamic_allocation_count(context.get(dynamic.count_key))
        if count is None:
            return None
        allocation_count = count
    else:
        allocation_count = len(policy.allocations)
    if allocation_count == 0:
        return None

    weights = _get_entity_weights(bundle, policy.id, entity_id, allocation_count)
    seed = f"{entity_id}:{unit_key_value}:{policy.id}"
    selected_index = weighted_selection(weights, seed)
    # A dynamic allocation exists only as its index, so just the selected one is built.
    allocation = (
        _dynamic_allocation(policy.id, selected_index)
        if dynamic is not None
        else policy.allocations[selected_index]
    )
    return allocation, entity_id, weights[selected_index]


def _find_matching_allocation(
    bucket: int, allocations: tuple[Allocation, ...]
) -> Allocation | None:
    for allocation in allocations:
        if is_in_bucket_range(bucket, allocation.bucket_range):
            return allocation
    return None


def _valid_probability(probability: float) -> float | None:
    """The propensity when within the event contract's (0, 1] domain; else None.

    Out-of-domain values are omitted, never clamped — a clamped value would
    fabricate a propensity that was not the one used for selection.
    """
    if 0 < probability <= 1:
        return probability
    return None


def _bucket_range_share(allocation: Allocation, bucket_count: int) -> float | None:
    """Bucket-based adaptive propensity: the allocation's share of all buckets."""
    if bucket_count <= 0:
        return None
    start, end = allocation.bucket_range
    return _valid_probability((end - start + 1) / bucket_count)


def _apply_overrides(
    assignments: dict[str, ParameterValue], overrides: Mapping[str, ParameterValue]
) -> None:
    for key, value in overrides.items():
        if key in assignments:
            assignments[key] = value


def _outcome_context_fields(policy: Policy, has_probability: bool) -> tuple[str, ...]:
    """See ``DecisionMetadata.outcome_context_fields``."""
    entity_keys = policy.entity_config.entity_keys if policy.entity_config is not None else ()
    if not has_probability or policy.context_logging is None:
        return entity_keys
    return entity_keys + policy.context_logging.allowed_fields


@dataclass(frozen=True)
class _ResolutionResult:
    assignments: dict[str, ParameterValue]
    unit_key_value: str
    layers: tuple[LayerMetadata, ...]
    matched_policies: tuple[Policy, ...]
    outcome_context_fields: tuple[str, ...] = ()


def _resolve_internal(
    bundle: ConfigBundle | None,
    context: Context,
    defaults: Mapping[str, ParameterValue],
    edge_results: Mapping[str, EdgeResult] | None,
) -> _ResolutionResult:
    assignments: dict[str, ParameterValue] = dict(defaults)

    if bundle is None:
        return _ResolutionResult(assignments, "", (), ())

    project_unit_key_value = get_unit_key_value(bundle, context) or ""

    requested_keys = set(defaults.keys())
    params = [p for p in bundle.parameters if p.key in requested_keys]

    for param in params:
        if param.key in assignments:
            assignments[param.key] = param.default

    params_by_layer: dict[str, list[ParameterDef]] = {}
    for param in params:
        params_by_layer.setdefault(param.layer_id, []).append(param)

    layers: list[LayerMetadata] = []
    matched_policies: list[Policy] = []
    outcome_context_fields: set[str] = set()

    for layer in bundle.layers:
        layer_params = params_by_layer.get(layer.id) or []
        has_params = bool(layer_params)

        if layer.unit_key_invalid:
            # S1: an empty/whitespace-only unitKey override is invalid. Skip the
            # layer with bucket -1 and NO unitKey/unitKeyValue metadata; never
            # fall back to the project-level hashing.unitKey for this layer.
            layers.append(
                LayerMetadata(
                    layer_id=layer.id,
                    bucket=-1,
                    attribution_only=not has_params,
                )
            )
            continue

        layer_unit_key = layer.unit_key
        if layer_unit_key is not None:
            raw = context.get(layer_unit_key)
            layer_unit_value = "" if raw is None else _js_string(raw)
        else:
            layer_unit_value = project_unit_key_value

        if not layer_unit_value:
            # A valid override naming a field absent from context (or a missing
            # project unit key) also skips the layer, for the missing-value
            # reason (distinct from the S1 invalid-override case above).
            layers.append(
                LayerMetadata(
                    layer_id=layer.id,
                    bucket=-1,
                    unit_key=layer_unit_key,
                    unit_key_value="" if layer_unit_key is not None else None,
                    attribution_only=not has_params,
                )
            )
            continue

        bucket = compute_bucket(layer_unit_value, layer.id, bundle.hashing.bucket_count)

        matched_policy: Policy | None = None
        matched_allocation: Allocation | None = None
        matched_probability: float | None = None
        matched_model_version: str | None = None

        for policy in layer.policies:
            if policy.state != "running":
                continue

            if policy.eligible_bucket_range is not None and not (
                policy.eligible_bucket_range.start <= bucket <= policy.eligible_bucket_range.end
            ):
                continue

            if not evaluate_conditions(policy.conditions, context):
                continue

            if policy.contextual_model is not None:
                ctx_resolution = resolve_contextual_policy(policy, context, layer_unit_value)
                if ctx_resolution is not None:
                    matched_policy = policy
                    matched_allocation = ctx_resolution.allocation
                    matched_probability = _valid_probability(ctx_resolution.probability)
                    # S7: model timestamp of the coefficients used is
                    # generatedAt ?? modelVersion. No fallback to the policy's
                    # stateVersion — if both are absent the field is omitted.
                    matched_model_version = policy.contextual_model.model_version
                    matched_policies.append(policy)
                    if has_params:
                        _apply_overrides(assignments, ctx_resolution.allocation.overrides)
                    break

            entity_config = policy.entity_config
            if entity_config is not None and entity_config.resolution_mode == "bundle":
                result = _resolve_per_entity_policy(bundle, policy, context, layer_unit_value)
                if result is not None:
                    allocation, _entity_id, weight = result
                    matched_policy = policy
                    matched_allocation = allocation
                    matched_probability = _valid_probability(weight)
                    matched_policies.append(policy)
                    if has_params and entity_config.dynamic_allocations is None:
                        _apply_overrides(assignments, allocation.overrides)
                    break
            elif entity_config is not None and entity_config.resolution_mode == "edge":
                # The edge worker selected the allocation; the weight it used is
                # not visible here, so no propensity is recorded.
                edge_result = edge_results.get(policy.id) if edge_results is not None else None
                if edge_result is not None:
                    matched_policy = policy
                    matched_policies.append(policy)
                    if entity_config.dynamic_allocations is not None:
                        matched_allocation = _dynamic_allocation(
                            policy.id, edge_result.allocation_index
                        )
                    elif 0 <= edge_result.allocation_index < len(policy.allocations):
                        matched_allocation = policy.allocations[edge_result.allocation_index]
                        if has_params:
                            _apply_overrides(assignments, matched_allocation.overrides)
                    break
                continue
            else:
                allocation_match = _find_matching_allocation(bucket, policy.allocations)
                if allocation_match is not None:
                    matched_policy = policy
                    matched_allocation = allocation_match
                    if policy.kind == "adaptive":
                        matched_probability = _bucket_range_share(
                            allocation_match, bundle.hashing.bucket_count
                        )
                    matched_policies.append(policy)
                    if has_params:
                        _apply_overrides(assignments, allocation_match.overrides)
                    break

        if has_params and matched_policy is not None:
            outcome_context_fields.update(
                _outcome_context_fields(matched_policy, matched_probability is not None)
            )

        layers.append(
            LayerMetadata(
                layer_id=layer.id,
                bucket=bucket,
                policy_id=matched_policy.id if matched_policy is not None else None,
                policy_key=matched_policy.key if matched_policy is not None else None,
                allocation_id=matched_allocation.id if matched_allocation is not None else None,
                allocation_name=matched_allocation.name if matched_allocation is not None else None,
                allocation_key=matched_allocation.key if matched_allocation is not None else None,
                unit_key=layer_unit_key,
                unit_key_value=layer_unit_value if layer_unit_key is not None else None,
                probability=matched_probability,
                model_version=matched_model_version,
                attribution_only=not has_params,
            )
        )

    return _ResolutionResult(
        assignments=assignments,
        unit_key_value=project_unit_key_value,
        layers=tuple(layers),
        matched_policies=tuple(matched_policies),
        outcome_context_fields=tuple(sorted(outcome_context_fields)),
    )


def _filter_context(context: Context, policies: tuple[Policy, ...]) -> dict[str, Any] | None:
    allowed_fields: dict[str, None] = {}
    for policy in policies:
        if policy.context_logging is not None:
            for field in policy.context_logging.allowed_fields:
                allowed_fields[field] = None

    if not allowed_fields:
        return None

    # Same lookup as condition evaluation (flat key first, then dot path), so a
    # dotted allowed field such as "user.device_type" captures the nested value
    # when the context nests and the literal key when it is flat.
    filtered: dict[str, Any] = {}
    for field in allowed_fields:
        value = lookup_field(context, field)
        if value is not UNDEFINED:
            filtered[field] = value
    return filtered if filtered else None


def resolve_parameters(
    bundle: ConfigBundle | None,
    context: Context,
    defaults: Mapping[str, ParameterValue],
    *,
    edge_results: Mapping[str, EdgeResult] | None = None,
) -> dict[str, ParameterValue]:
    """Resolved assignments for exactly the keys in ``defaults`` (always safe fallback).

    A None bundle returns dict(defaults) unchanged. ``edge_results`` maps
    policy id -> EdgeResult for edge-mode per-entity policies; without an
    entry such policies are skipped gracefully.
    """
    return _resolve_internal(bundle, context, defaults, edge_results).assignments


def decide(
    bundle: ConfigBundle | None,
    context: Context,
    defaults: Mapping[str, ParameterValue],
    *,
    decision_id: str,
    timestamp: str,
    edge_results: Mapping[str, EdgeResult] | None = None,
) -> Decision:
    """Full decision with per-layer metadata and context filtered by matched
    policies' context_logging allowlists (filtered_context is None when no
    allowed fields match). ``decision_id`` is caller-generated (e.g.
    ids.new_decision_id()); ``timestamp`` is an ISO 8601 string.
    """
    result = _resolve_internal(bundle, context, defaults, edge_results)
    return Decision(
        decision_id=decision_id,
        assignments=result.assignments,
        metadata=DecisionMetadata(
            timestamp=timestamp,
            unit_key_value=result.unit_key_value,
            layers=result.layers,
            filtered_context=_filter_context(context, result.matched_policies),
            config_version=bundle.version if bundle is not None else None,
            reason=decision_reason(bundle is not None, result.layers),
            unit_key_field=bundle.hashing.unit_key if bundle is not None else None,
            outcome_context_fields=result.outcome_context_fields,
        ),
    )


def decision_reason(has_bundle: bool, layers: tuple[LayerMetadata, ...]) -> DecisionReason:
    """``no-bundle`` without a bundle, ``resolved`` when any layer matched a policy,
    otherwise ``default``."""
    if not has_bundle:
        return "no-bundle"
    if any(layer.policy_id for layer in layers):
        return "resolved"
    return "default"
