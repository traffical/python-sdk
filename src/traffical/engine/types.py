"""Config-bundle and decision models for the Traffical engine.

Frozen dataclasses mirroring sdk-spec/schemas/config-bundle.schema.json and the
JS reference types (js-sdk/packages/core/src/types). Wire JSON is camelCase;
each bundle-side type exposes ``from_dict`` which parses defensively: unknown
keys are ignored, optional keys default to ``None``/empty.

``ConfigBundle.from_dict`` validates the whole bundle first (see
``validation``) and raises ``ValueError`` for one that is not safely
resolvable. The optional ``contextualModel``, ``entityConfig`` and
``entityState`` blocks are parsed strictly but dropped when malformed, which
degrades the affected policy to bucket-based resolution instead of rejecting
the bundle. Numbers read from the wire must be finite to be used (S11).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal, TypeVar

from traffical.engine.limits import MAX_BUCKET_COUNT, exact_int, finite_number
from traffical.engine.validation import validate_bundle

_T = TypeVar("_T")

ParameterType = Literal["string", "number", "boolean", "json"]
ParameterValue = str | int | float | bool | dict[str, Any] | list[Any] | None
Context = Mapping[str, Any]

PolicyState = Literal["draft", "running", "paused", "completed"]
PolicyKind = Literal["static", "adaptive"]
ResolutionMode = Literal["bundle", "edge"]
DecisionReason = Literal["resolved", "default", "no-bundle", "error"]
ConditionOperator = Literal[
    "eq",
    "neq",
    "in",
    "nin",
    "gt",
    "gte",
    "lt",
    "lte",
    "contains",
    "startsWith",
    "endsWith",
    "regex",
    "exists",
    "notExists",
]


def _finite(data: Mapping[str, Any], key: str) -> float | int:
    value = finite_number(data.get(key))
    if value is None:
        raise ValueError(f"{key} is not a finite number")
    return value


def _string(data: Mapping[str, Any], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(f"{key} is not a non-empty string")
    return value


def _optional_string(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def _mapping(value: Any, name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{name} is not an object")
    return value


def _items(value: Any) -> list[Any]:
    """A list value as-is; an absent or null one as empty."""
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValueError("expected an array")
    return value


def _optional_block(parse: Callable[[Any], _T], raw: Any) -> _T | None:
    """Parses an optional block, dropping it (None) when it is malformed."""
    if raw is None:
        return None
    try:
        return parse(raw)
    except Exception:
        return None


@dataclass(frozen=True)
class HashingConfig:
    """Project-level hashing config: which context field to hash and into how many buckets."""

    unit_key: str
    bucket_count: int
    algorithm: str = "sha256-v2"

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> HashingConfig:
        # S8 (malformed-bundle DISCARD): a bundle whose hashing config is
        # semantically unusable must be rejected at ingest, not silently
        # accepted and served. ``bucketCount`` must be a real int >= 1 (bool is
        # not an int here) and ``unitKey`` must be a present, non-empty string.
        # Callers wrap the resulting ValueError into a fetch failure so the
        # last-good cached bundle is kept instead of being replaced.
        unit_key = data.get("unitKey")
        if not isinstance(unit_key, str) or not unit_key.strip():
            raise ValueError("hashing.unitKey must be a non-empty string")
        bucket_count = exact_int(data.get("bucketCount"))
        if bucket_count is None or not 1 <= bucket_count <= MAX_BUCKET_COUNT:
            raise ValueError(f"hashing.bucketCount must be an integer in [1, {MAX_BUCKET_COUNT}]")
        return cls(
            unit_key=unit_key,
            bucket_count=bucket_count,
            algorithm=_optional_string(data.get("algorithm")) or "sha256-v2",
        )


@dataclass(frozen=True)
class ParameterDef:
    """Parameter definition: default value plus the single layer it belongs to."""

    key: str
    type: ParameterType
    default: ParameterValue
    layer_id: str
    namespace: str

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ParameterDef:
        return cls(
            key=data["key"],
            type=data.get("type") or "string",
            default=data.get("default"),
            layer_id=data["layerId"],
            namespace=_optional_string(data.get("namespace")) or "",
        )


@dataclass(frozen=True)
class Condition:
    """Context predicate; a policy's conditions are AND-ed together."""

    field: str
    op: ConditionOperator
    value: Any = None
    values: tuple[Any, ...] | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Condition:
        raw_values = data.get("values")
        return cls(
            field=data["field"],
            op=data["op"],
            value=data.get("value"),
            values=tuple(raw_values) if isinstance(raw_values, list) else None,
        )


@dataclass(frozen=True)
class NumericCoefficient:
    """Numeric feature: score += coef * context[key], or `missing` when absent."""

    key: str
    coef: float
    missing: float

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> NumericCoefficient:
        return cls(
            key=_string(data, "key"), coef=_finite(data, "coef"), missing=_finite(data, "missing")
        )


@dataclass(frozen=True)
class CategoricalCoefficient:
    """Categorical feature: score += values[str(context[key])], or `missing` if absent/unknown."""

    key: str
    values: dict[str, float]
    missing: float

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CategoricalCoefficient:
        values: dict[str, float] = {}
        raw_values = data.get("values")
        if raw_values is not None:
            for name in _mapping(raw_values, "values"):
                values[str(name)] = _finite(raw_values, name)
        return cls(key=_string(data, "key"), values=values, missing=_finite(data, "missing"))


@dataclass(frozen=True)
class AllocationCoefficients:
    """Trained linear coefficients for a single allocation."""

    intercept: float
    numeric: tuple[NumericCoefficient, ...]
    categorical: tuple[CategoricalCoefficient, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> AllocationCoefficients:
        return cls(
            intercept=_finite(data, "intercept"),
            numeric=tuple(
                NumericCoefficient.from_dict(_mapping(n, "numeric"))
                for n in _items(data.get("numeric"))
            ),
            categorical=tuple(
                CategoricalCoefficient.from_dict(_mapping(c, "categorical"))
                for c in _items(data.get("categorical"))
            ),
        )


@dataclass(frozen=True)
class ContextualModel:
    """Contextual bandit model for SDK-side scoring (linear_contextual policies).

    ``model_version`` is the training timestamp of the coefficients
    (S7): ``generatedAt ?? modelVersion``. When both are absent it stays
    ``None`` and the exposure/decision event OMITS ``modelVersion`` entirely
    — there is NO fallback to the policy's ``stateVersion`` (spec 0.7.0).
    """

    gamma: float
    action_probability_floor: float
    default_allocation_score: float
    coefficients: dict[str, AllocationCoefficients]
    model_version: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ContextualModel:
        data = _mapping(data, "contextualModel")
        raw_coefficients = data.get("coefficients")
        coefficients: dict[str, AllocationCoefficients] = {}
        if raw_coefficients is not None:
            for name, coefs in _mapping(raw_coefficients, "coefficients").items():
                coefficients[str(name)] = AllocationCoefficients.from_dict(
                    _mapping(coefs, "coefficients")
                )
        return cls(
            gamma=_finite(data, "gamma"),
            action_probability_floor=_finite(data, "actionProbabilityFloor"),
            default_allocation_score=_finite(data, "defaultAllocationScore"),
            coefficients=coefficients,
            model_version=_optional_string(data.get("generatedAt"))
            or _optional_string(data.get("modelVersion")),
        )


@dataclass(frozen=True)
class Allocation:
    """Allocation: bucket range [start, end] inclusive mapped to parameter overrides."""

    name: str
    bucket_range: tuple[int, int]
    overrides: dict[str, ParameterValue]
    id: str | None = None
    key: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Allocation:
        raw_range = data.get("bucketRange")
        if not isinstance(raw_range, list) or len(raw_range) != 2:
            raise ValueError("bucketRange is not a 2-element array")
        start, end = exact_int(raw_range[0]), exact_int(raw_range[1])
        if start is None or end is None:
            raise ValueError("bucketRange bounds are not integers")
        return cls(
            name=data["name"],
            bucket_range=(start, end),
            overrides=dict(data.get("overrides") or {}),
            id=_optional_string(data.get("id")),
            key=_optional_string(data.get("key")),
        )


@dataclass(frozen=True)
class ContextLogging:
    """Allowlist of context fields to include in exposure events."""

    allowed_fields: tuple[str, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ContextLogging:
        fields = _mapping(data, "contextLogging").get("allowedFields")
        if not isinstance(fields, list):
            return cls(allowed_fields=())
        return cls(allowed_fields=tuple(field for field in fields if isinstance(field, str)))


@dataclass(frozen=True)
class DynamicAllocations:
    """Dynamic allocation config: allocation count comes from a context key."""

    count_key: str

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> DynamicAllocations:
        return cls(count_key=_string(_mapping(data, "dynamicAllocations"), "countKey"))


@dataclass(frozen=True)
class EntityConfig:
    """Per-entity adaptive policy config: entity identity keys and state resolution mode."""

    entity_keys: tuple[str, ...]
    resolution_mode: ResolutionMode
    edge_timeout_ms: int | None = None
    dynamic_allocations: DynamicAllocations | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EntityConfig:
        data = _mapping(data, "entityConfig")
        entity_keys = _items(data.get("entityKeys"))
        if not all(isinstance(key, str) and key for key in entity_keys):
            raise ValueError("entityKeys must be non-empty strings")
        resolution_mode = data.get("resolutionMode")
        if resolution_mode not in ("bundle", "edge"):
            raise ValueError("resolutionMode must be 'bundle' or 'edge'")
        raw_dynamic = data.get("dynamicAllocations")
        return cls(
            entity_keys=tuple(entity_keys),
            resolution_mode=resolution_mode,
            edge_timeout_ms=exact_int(data.get("edgeTimeoutMs")),
            dynamic_allocations=(
                DynamicAllocations.from_dict(raw_dynamic) if raw_dynamic is not None else None
            ),
        )


@dataclass(frozen=True)
class EligibleBucketRange:
    """Bucket eligibility window [start, end] inclusive for non-overlapping policies."""

    start: float
    end: float

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EligibleBucketRange:
        start, end = finite_number(data.get("start")), finite_number(data.get("end"))
        if start is None or end is None:
            raise ValueError("eligibleBucketRange bounds are not finite numbers")
        return cls(start=start, end=end)


@dataclass(frozen=True)
class EntityWeights:
    """Selection weights per allocation for one entity (weights sum to 1.0)."""

    entity_id: str
    weights: tuple[float, ...]
    computed_at: str

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EntityWeights:
        data = _mapping(data, "entity weights")
        weights: list[float] = []
        for raw in _items(data.get("weights")):
            weight = finite_number(raw)
            if weight is None:
                raise ValueError("weights must be finite numbers")
            weights.append(weight)
        return cls(
            entity_id=_optional_string(data.get("entityId")) or "",
            weights=tuple(weights),
            computed_at=_optional_string(data.get("computedAt")) or "",
        )


@dataclass(frozen=True)
class EntityPolicyState:
    """Per-entity state for one policy: global prior plus learned per-entity weights."""

    global_weights: EntityWeights | None
    entities: dict[str, EntityWeights]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EntityPolicyState:
        data = _mapping(data, "entityState")
        entities: dict[str, EntityWeights] = {}
        raw_entities = data.get("entities")
        if isinstance(raw_entities, Mapping):
            for entity_id, raw_weights in raw_entities.items():
                parsed = _optional_block(EntityWeights.from_dict, raw_weights)
                if parsed is not None:
                    entities[str(entity_id)] = parsed
        return cls(
            global_weights=_optional_block(EntityWeights.from_dict, data.get("_global")),
            entities=entities,
        )


@dataclass(frozen=True)
class Policy:
    """Policy within a layer; policies are evaluated in order, first match wins."""

    id: str
    state: PolicyState
    kind: PolicyKind
    allocations: tuple[Allocation, ...]
    conditions: tuple[Condition, ...]
    key: str | None = None
    state_version: str | None = None
    context_logging: ContextLogging | None = None
    contextual_model: ContextualModel | None = None
    entity_config: EntityConfig | None = None
    eligible_bucket_range: EligibleBucketRange | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Policy:
        raw_range = data.get("eligibleBucketRange")
        return cls(
            id=data["id"],
            state=data["state"],
            kind=data.get("kind") or "static",
            allocations=tuple(Allocation.from_dict(a) for a in data.get("allocations") or []),
            conditions=tuple(Condition.from_dict(c) for c in data.get("conditions") or []),
            key=_optional_string(data.get("key")),
            state_version=_optional_string(data.get("stateVersion")),
            context_logging=_optional_block(ContextLogging.from_dict, data.get("contextLogging")),
            contextual_model=_optional_block(
                ContextualModel.from_dict, data.get("contextualModel")
            ),
            entity_config=_optional_block(EntityConfig.from_dict, data.get("entityConfig")),
            eligible_bucket_range=(
                EligibleBucketRange.from_dict(raw_range) if raw_range is not None else None
            ),
        )


@dataclass(frozen=True)
class Layer:
    """Layer: a partition of parameters in which at most one policy applies per unit.

    ``unit_key`` is an optional per-layer override naming a different context
    field to bucket on (multi-entity randomization). ``unit_key_invalid`` is
    set (S1) when the wire carried an empty/whitespace-only override string:
    that override is rejected at parse time — the layer is skipped at
    resolution (bucket -1, no fallback to the project unit key) rather than
    crashing or rejecting the whole bundle.
    """

    id: str
    policies: tuple[Policy, ...]
    unit_key: str | None = None
    unit_key_invalid: bool = False

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Layer:
        raw_unit_key = data.get("unitKey")
        unit_key = raw_unit_key
        unit_key_invalid = False
        if isinstance(raw_unit_key, str) and raw_unit_key.strip() == "":
            # S1: an empty or whitespace-only override is invalid. Reject it at
            # parse (degrade, don't throw): drop it to None + flag so the layer
            # is skipped, never bucketed on the project key nor on a context
            # field literally named "" / "   ".
            unit_key = None
            unit_key_invalid = True
        return cls(
            id=data["id"],
            policies=tuple(Policy.from_dict(p) for p in data.get("policies") or []),
            unit_key=unit_key,
            unit_key_invalid=unit_key_invalid,
        )


@dataclass(frozen=True)
class DomBinding:
    """DOM binding linking a parameter to an element property (browser SDKs)."""

    parameter_key: str
    selector: str
    property: str
    url_pattern: str

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> DomBinding:
        data = _mapping(data, "domBinding")
        return cls(
            parameter_key=_string(data, "parameterKey"),
            selector=_string(data, "selector"),
            property=_string(data, "property"),
            url_pattern=_optional_string(data.get("urlPattern")) or "",
        )


@dataclass(frozen=True)
class ConfigBundle:
    """The complete configuration bundle for a project/environment."""

    version: str
    org_id: str
    project_id: str
    env: str
    hashing: HashingConfig
    parameters: tuple[ParameterDef, ...]
    layers: tuple[Layer, ...]
    dom_bindings: tuple[DomBinding, ...] = ()
    entity_state: dict[str, EntityPolicyState] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ConfigBundle:
        validate_bundle(data)
        raw_bindings = data.get("domBindings")
        bindings = [
            _optional_block(DomBinding.from_dict, raw)
            for raw in (raw_bindings if isinstance(raw_bindings, list) else [])
        ]
        entity_state: dict[str, EntityPolicyState] = {}
        raw_entity_state = data.get("entityState")
        if isinstance(raw_entity_state, Mapping):
            for policy_id, raw_state in raw_entity_state.items():
                parsed = _optional_block(EntityPolicyState.from_dict, raw_state)
                if parsed is not None:
                    entity_state[str(policy_id)] = parsed
        return cls(
            version=data["version"],
            org_id=_optional_string(data.get("orgId")) or "",
            project_id=_optional_string(data.get("projectId")) or "",
            env=_optional_string(data.get("env")) or "",
            hashing=HashingConfig.from_dict(data["hashing"]),
            parameters=tuple(ParameterDef.from_dict(p) for p in data.get("parameters") or []),
            layers=tuple(Layer.from_dict(layer) for layer in data.get("layers") or []),
            dom_bindings=tuple(binding for binding in bindings if binding is not None),
            entity_state=entity_state,
        )


@dataclass(frozen=True)
class LayerMetadata:
    """Per-layer resolution info for tracking (JS: LayerResolution).

    ``bucket`` is -1 when the layer's unit key value could not be resolved.
    ``unit_key``/``unit_key_value`` are set only when the layer overrides the
    project default unit key. ``probability`` is the propensity of the chosen
    allocation at decision time (floored-softmax probability for contextual
    policies, bucket-range share for other adaptive policies, the weight
    actually used for bundle-mode per-entity policies; None for static
    policies and edge-mode per-entity results). ``model_version`` is set only
    for contextual matches: the training timestamp of the model used
    (``generatedAt ?? modelVersion``, S7 — no ``stateVersion`` fallback).
    ``attribution_only`` marks layers resolved for attribution without any
    requested parameters (skipped by track_exposure). The exposure event's
    ``layers[]`` is filtered to newly-exposed, non-attributionOnly layers, but
    its ``assignments`` carry the FULL decision assignment map unchanged (S4 —
    canonical 0.7.0 shape), so no per-layer parameter ownership is tracked here.
    """

    layer_id: str
    bucket: int
    policy_id: str | None = None
    policy_key: str | None = None
    allocation_id: str | None = None
    allocation_name: str | None = None
    allocation_key: str | None = None
    unit_key: str | None = None
    unit_key_value: str | None = None
    probability: float | None = None
    model_version: str | None = None
    attribution_only: bool = False


@dataclass(frozen=True)
class DecisionMetadata:
    """Metadata about a decision: timestamp, unit key, per-layer resolution, filtered context.

    ``config_version`` is the ``version`` of the config bundle the decision
    was evaluated against (None when no bundle was available). ``reason`` says
    why the decision carries the values it does: ``"resolved"`` (a policy
    matched), ``"default"`` (resolution succeeded, no policy matched),
    ``"no-bundle"`` (no usable bundle) or ``"error"`` (resolution failed and
    was contained; the values are the caller's defaults). ``unit_key_field``
    is the name of the context field ``unit_key_value`` was read from (the
    bundle's ``hashing.unitKey``), or None when it is not known.
    ``outcome_context_fields`` names the fields of ``filtered_context`` that
    make this a different decision even if the unit gets the same allocation
    again: the fields logged by requested policies that decide with a
    probability, and the entity keys of requested per-entity policies.
    ``filtered_context`` itself also has the fields of policies in layers that
    were not requested. Only used to deduplicate decision events, never sent;
    None when the decision was not resolved by this SDK.
    """

    timestamp: str
    unit_key_value: str
    layers: tuple[LayerMetadata, ...]
    filtered_context: dict[str, Any] | None = None
    config_version: str | None = None
    reason: DecisionReason | None = None
    unit_key_field: str | None = None
    outcome_context_fields: tuple[str, ...] | None = None


@dataclass(frozen=True)
class Decision:
    """Decision result: unique id, resolved assignments, and tracking metadata."""

    decision_id: str
    assignments: dict[str, ParameterValue]
    metadata: DecisionMetadata
