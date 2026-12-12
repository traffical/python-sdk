"""Whole-bundle validation at ingest (spec S8 and S11).

``validate_bundle`` checks every field the resolver dereferences
unconditionally. The answer is yes or no: a bundle that fails is rejected
whole, so the caller keeps its last-good bundle instead of resolving a
half-parsed one.

Deliberately not validated here: parameter ``default`` values, allocation
``overrides`` values and condition operands (any JSON value is legal), and
the optional ``contextualModel`` / ``entityConfig`` / ``entityState`` blocks.
A malformed optional block is dropped at parse time (see ``types``), which
degrades that one policy instead of rejecting the bundle.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from traffical.engine.limits import (
    MAX_BUCKET_COUNT,
    MAX_SAFE_INTEGER,
    exact_int,
    finite_number,
)


class BundleValidationError(ValueError):
    """A bundle failed validation. ``path`` and ``reason`` never contain bundle values."""

    def __init__(self, path: str, reason: str) -> None:
        self.path = path
        self.reason = reason
        super().__init__(f"{path}: {reason}" if path else reason)


def _fail(path: str, reason: str) -> BundleValidationError:
    return BundleValidationError(path, reason)


def _non_empty_string(value: Any) -> bool:
    return isinstance(value, str) and len(value) > 0


def _optional_list(owner: Mapping[str, Any], key: str, path: str) -> list[Any]:
    """An absent or null list is empty; a present value of another type is malformed."""
    value = owner.get(key)
    if value is None:
        return []
    if not isinstance(value, list):
        raise _fail(path, "not an array")
    return value


def _validate_range(value: Any, path: str) -> None:
    if not isinstance(value, list) or len(value) != 2:
        raise _fail(path, "not a 2-element array")
    start, end = exact_int(value[0]), exact_int(value[1])
    if start is None or end is None:
        raise _fail(path, "bounds are not integers")
    if start < 0 or end < start:
        raise _fail(path, "bounds are negative or inverted")
    if end > MAX_SAFE_INTEGER:
        raise _fail(path, "bounds are not safe integers")


def _validate_eligible_range(value: Any, path: str) -> None:
    if not isinstance(value, Mapping):
        raise _fail(path, "not an object")
    # The window is only compared against a bucket, so any finite number is usable.
    if finite_number(value.get("start")) is None or finite_number(value.get("end")) is None:
        raise _fail(path, "bounds are not finite numbers")


def _validate_policy(policy: Any, path: str) -> None:
    if not isinstance(policy, Mapping):
        raise _fail(path, "not an object")
    if not _non_empty_string(policy.get("id")):
        raise _fail(f"{path}.id", "missing or not a non-empty string")
    if not _non_empty_string(policy.get("state")):
        raise _fail(f"{path}.state", "missing or not a non-empty string")

    for ci, condition in enumerate(_optional_list(policy, "conditions", f"{path}.conditions")):
        at = f"{path}.conditions[{ci}]"
        if not isinstance(condition, Mapping):
            raise _fail(at, "not an object")
        if not _non_empty_string(condition.get("field")):
            raise _fail(f"{at}.field", "missing or not a non-empty string")
        if not _non_empty_string(condition.get("op")):
            raise _fail(f"{at}.op", "missing or not a non-empty string")

    for ai, allocation in enumerate(_optional_list(policy, "allocations", f"{path}.allocations")):
        at = f"{path}.allocations[{ai}]"
        if not isinstance(allocation, Mapping):
            raise _fail(at, "not an object")
        if not _non_empty_string(allocation.get("name")):
            raise _fail(f"{at}.name", "missing or not a non-empty string")
        _validate_range(allocation.get("bucketRange"), f"{at}.bucketRange")
        overrides = allocation.get("overrides")
        if overrides is not None and not isinstance(overrides, Mapping):
            raise _fail(f"{at}.overrides", "present but not an object")

    eligible = policy.get("eligibleBucketRange")
    if eligible is not None:
        _validate_eligible_range(eligible, f"{path}.eligibleBucketRange")


def validate_bundle(bundle: Any) -> None:
    """Raises :class:`BundleValidationError` when ``bundle`` is not safely resolvable."""
    if not isinstance(bundle, Mapping):
        raise _fail("", "bundle is not an object")

    if not isinstance(bundle.get("version"), str):
        raise _fail("version", "missing or not a string")

    hashing = bundle.get("hashing")
    if not isinstance(hashing, Mapping):
        raise _fail("hashing", "missing or not an object")
    unit_key = hashing.get("unitKey")
    if not isinstance(unit_key, str) or not unit_key.strip():
        raise _fail("hashing.unitKey", "missing or not a non-empty string")
    bucket_count = exact_int(hashing.get("bucketCount"))
    if bucket_count is None or not 1 <= bucket_count <= MAX_BUCKET_COUNT:
        raise _fail("hashing.bucketCount", f"not an integer in [1, {MAX_BUCKET_COUNT}]")

    for i, parameter in enumerate(_optional_list(bundle, "parameters", "parameters")):
        at = f"parameters[{i}]"
        if not isinstance(parameter, Mapping):
            raise _fail(at, "not an object")
        if not _non_empty_string(parameter.get("key")):
            raise _fail(f"{at}.key", "missing or not a non-empty string")
        if not _non_empty_string(parameter.get("layerId")):
            raise _fail(f"{at}.layerId", "missing or not a non-empty string")

    for li, layer in enumerate(_optional_list(bundle, "layers", "layers")):
        at = f"layers[{li}]"
        if not isinstance(layer, Mapping):
            raise _fail(at, "not an object")
        if not _non_empty_string(layer.get("id")):
            raise _fail(f"{at}.id", "missing or not a non-empty string")
        layer_unit_key = layer.get("unitKey")
        if layer_unit_key is not None and not isinstance(layer_unit_key, str):
            raise _fail(f"{at}.unitKey", "present but not a string")
        for pi, policy in enumerate(_optional_list(layer, "policies", f"{at}.policies")):
            _validate_policy(policy, f"{at}.policies[{pi}]")
