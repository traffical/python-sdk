"""Config-bundle and decision models for the Traffical engine.

Frozen dataclasses mirroring sdk-spec/schemas/config-bundle.schema.json and the
JS reference types (js-sdk/packages/core/src/types). Wire JSON is camelCase;
each bundle-side type exposes ``from_dict`` which parses defensively: unknown
keys are ignored, optional keys default to ``None``/empty.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

ParameterType = Literal["string", "number", "boolean", "json"]
ParameterValue = str | int | float | bool | dict[str, Any] | list[Any] | None
Context = Mapping[str, Any]

PolicyState = Literal["draft", "running", "paused", "completed"]
PolicyKind = Literal["static", "adaptive"]
ResolutionMode = Literal["bundle", "edge"]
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
        bucket_count = data.get("bucketCount")
        if isinstance(bucket_count, bool) or not isinstance(bucket_count, int) or bucket_count < 1:
            raise ValueError(f"hashing.bucketCount must be an int >= 1, got {bucket_count!r}")
        return cls(
            unit_key=unit_key,
            bucket_count=bucket_count,
            algorithm=data.get("algorithm") or "sha256-v2",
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
            type=data["type"],
            default=data.get("default"),
            layer_id=data["layerId"],
            namespace=data.get("namespace") or "",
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
        return cls(key=data["key"], coef=data["coef"], missing=data["missing"])


@dataclass(frozen=True)
class CategoricalCoefficient:
    """Categorical feature: score += values[str(context[key])], or `missing` if absent/unknown."""

    key: str
    values: dict[str, float]
    missing: float

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CategoricalCoefficient:
        return cls(
            key=data["key"],
            values=dict(data.get("values") or {}),
            missing=data["missing"],
        )


@dataclass(frozen=True)
class AllocationCoefficients:
    """Trained linear coefficients for a single allocation."""

    intercept: float
    numeric: tuple[NumericCoefficient, ...]
    categorical: tuple[CategoricalCoefficient, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> AllocationCoefficients:
        return cls(
            intercept=data["intercept"],
            numeric=tuple(NumericCoefficient.from_dict(n) for n in data.get("numeric") or []),
            categorical=tuple(
                CategoricalCoefficient.from_dict(c) for c in data.get("categorical") or []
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
        return cls(
            gamma=data["gamma"],
            action_probability_floor=data["actionProbabilityFloor"],
            default_allocation_score=data["defaultAllocationScore"],
            coefficients={
                name: AllocationCoefficients.from_dict(coefs)
                for name, coefs in (data.get("coefficients") or {}).items()
            },
            model_version=data.get("generatedAt") or data.get("modelVersion"),
        )


@dataclass(frozen=True)
class Allocation:
    """Variant: bucket range [start, end] inclusive mapped to parameter overrides."""

    name: str
    bucket_range: tuple[int, int]
    overrides: dict[str, ParameterValue]
    id: str | None = None
    key: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Allocation:
        raw_range = data.get("bucketRange") or [0, 0]
        return cls(
            name=data["name"],
            bucket_range=(raw_range[0], raw_range[1]),
            overrides=dict(data.get("overrides") or {}),
            id=data.get("id"),
            key=data.get("key"),
        )


@dataclass(frozen=True)
class ContextLogging:
    """Allowlist of context fields to include in exposure events."""

    allowed_fields: tuple[str, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ContextLogging:
        return cls(allowed_fields=tuple(data.get("allowedFields") or ()))


@dataclass(frozen=True)
class DynamicAllocations:
    """Dynamic allocation config: allocation count comes from a context key."""

    count_key: str

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> DynamicAllocations:
        return cls(count_key=data["countKey"])


@dataclass(frozen=True)
class EntityConfig:
    """Per-entity adaptive policy config: entity identity keys and state resolution mode."""

    entity_keys: tuple[str, ...]
    resolution_mode: ResolutionMode
    edge_timeout_ms: int | None = None
    dynamic_allocations: DynamicAllocations | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EntityConfig:
        raw_dynamic = data.get("dynamicAllocations")
        return cls(
            entity_keys=tuple(data.get("entityKeys") or ()),
            resolution_mode=data["resolutionMode"],
            edge_timeout_ms=data.get("edgeTimeoutMs"),
            dynamic_allocations=(
                DynamicAllocations.from_dict(raw_dynamic) if raw_dynamic is not None else None
            ),
        )


@dataclass(frozen=True)
class EligibleBucketRange:
    """Bucket eligibility window [start, end] inclusive for non-overlapping experiments."""

    start: int
    end: int

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EligibleBucketRange:
        return cls(start=data["start"], end=data["end"])


@dataclass(frozen=True)
class EntityWeights:
    """Selection weights per allocation for one entity (weights sum to 1.0)."""

    entity_id: str
    weights: tuple[float, ...]
    computed_at: str

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EntityWeights:
        return cls(
            entity_id=data["entityId"],
            weights=tuple(data.get("weights") or ()),
            computed_at=data.get("computedAt") or "",
        )


@dataclass(frozen=True)
class EntityPolicyState:
    """Per-entity state for one policy: global prior plus learned per-entity weights."""

    global_weights: EntityWeights | None
    entities: dict[str, EntityWeights]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EntityPolicyState:
        raw_global = data.get("_global")
        return cls(
            global_weights=EntityWeights.from_dict(raw_global) if raw_global is not None else None,
            entities={
                entity_id: EntityWeights.from_dict(weights)
                for entity_id, weights in (data.get("entities") or {}).items()
            },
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
        raw_logging = data.get("contextLogging")
        raw_model = data.get("contextualModel")
        raw_entity = data.get("entityConfig")
        raw_range = data.get("eligibleBucketRange")
        return cls(
            id=data["id"],
            state=data["state"],
            kind=data["kind"],
            allocations=tuple(Allocation.from_dict(a) for a in data.get("allocations") or []),
            conditions=tuple(Condition.from_dict(c) for c in data.get("conditions") or []),
            key=data.get("key"),
            state_version=data.get("stateVersion"),
            context_logging=(
                ContextLogging.from_dict(raw_logging) if raw_logging is not None else None
            ),
            contextual_model=(
                ContextualModel.from_dict(raw_model) if raw_model is not None else None
            ),
            entity_config=EntityConfig.from_dict(raw_entity) if raw_entity is not None else None,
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
        return cls(
            parameter_key=data["parameterKey"],
            selector=data["selector"],
            property=data["property"],
            url_pattern=data.get("urlPattern") or "",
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
        return cls(
            version=data["version"],
            org_id=data["orgId"],
            project_id=data["projectId"],
            env=data["env"],
            hashing=HashingConfig.from_dict(data["hashing"]),
            parameters=tuple(ParameterDef.from_dict(p) for p in data.get("parameters") or []),
            layers=tuple(Layer.from_dict(layer) for layer in data.get("layers") or []),
            dom_bindings=tuple(DomBinding.from_dict(b) for b in data.get("domBindings") or []),
            entity_state={
                policy_id: EntityPolicyState.from_dict(state)
                for policy_id, state in (data.get("entityState") or {}).items()
            },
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
    was evaluated against (None when no bundle was available).
    """

    timestamp: str
    unit_key_value: str
    layers: tuple[LayerMetadata, ...]
    filtered_context: dict[str, Any] | None = None
    config_version: str | None = None


@dataclass(frozen=True)
class Decision:
    """Decision result: unique id, resolved assignments, and tracking metadata."""

    decision_id: str
    assignments: dict[str, ParameterValue]
    metadata: DecisionMetadata
