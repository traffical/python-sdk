"""Condition evaluation: context predicates for policy eligibility.

A policy's conditions are AND-ed; an empty condition list always matches.
Field lookup uses dot-path notation into nested mappings/sequences
(e.g. "user.name", "tags.0"). Unknown operators fail safe (no match).
Operators: eq, neq, in, nin, gt, gte, lt, lte, contains, startsWith,
endsWith, regex (re.search semantics of JS RegExp.test; invalid pattern ->
False), exists, notExists (None and missing are both "not existing").

Semantics mirror the JS reference engine exactly:
- eq/neq/in/nin use JS strict equality: numbers compare by value
  (1 == 1.0), bools are not numbers (True != 1), strings never equal
  numbers, and dicts/lists compare by identity (reference semantics).
  A missing field (JS undefined) is distinct from an explicit None
  (JS null): `eq None` matches a null field but not a missing one.
- gt/gte/lt/lte require a numeric context value (bool excluded); the
  condition value is coerced with JS ToNumber rules (None -> 0,
  True -> 1, numeric strings parsed, otherwise NaN -> no match).
- contains/startsWith/endsWith/regex require string context and
  condition values.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from typing import Any, Final

from traffical.engine.types import Condition, Context


class _Undefined:
    """Sentinel for a missing context field (JS undefined), distinct from None (JS null)."""

    __slots__ = ()

    def __repr__(self) -> str:
        return "<undefined>"


_UNDEFINED: Final = _Undefined()

_CANONICAL_INDEX: Final = re.compile(r"0|[1-9][0-9]*")
_DECIMAL_NUMBER: Final = re.compile(r"[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
_HEX_NUMBER: Final = re.compile(r"0[xX][0-9a-fA-F]+")
_OCTAL_NUMBER: Final = re.compile(r"0[oO][0-7]+")
_BINARY_NUMBER: Final = re.compile(r"0[bB][01]+")


def get_nested_value(obj: Context, path: str) -> Any:
    """Resolves a dot-separated path into nested mappings; returns None when missing."""
    value = _lookup(obj, path)
    return None if value is _UNDEFINED else value


def evaluate_condition(condition: Condition, context: Context) -> bool:
    """Evaluates a single condition against the context."""
    op = condition.op
    value = condition.value
    values = condition.values
    context_value = _lookup(context, condition.field)

    if op == "eq":
        return _strict_equals(context_value, value)
    if op == "neq":
        return not _strict_equals(context_value, value)
    if op == "in":
        return values is not None and _includes(values, context_value)
    if op == "nin":
        return values is None or not _includes(values, context_value)
    if op in ("gt", "gte", "lt", "lte"):
        if not _is_number(context_value):
            return False
        bound = _to_number(value)
        if bound is None:
            return False
        left = float(context_value)
        if op == "gt":
            return left > bound
        if op == "gte":
            return left >= bound
        if op == "lt":
            return left < bound
        return left <= bound
    if op == "contains":
        return isinstance(context_value, str) and isinstance(value, str) and value in context_value
    if op == "startsWith":
        return (
            isinstance(context_value, str)
            and isinstance(value, str)
            and context_value.startswith(value)
        )
    if op == "endsWith":
        return (
            isinstance(context_value, str)
            and isinstance(value, str)
            and context_value.endswith(value)
        )
    if op == "regex":
        if not isinstance(context_value, str) or not isinstance(value, str):
            return False
        try:
            return re.search(value, context_value) is not None
        except re.error:
            return False
    if op == "exists":
        return context_value is not _UNDEFINED and context_value is not None
    if op == "notExists":
        return context_value is _UNDEFINED or context_value is None
    return False


def evaluate_conditions(conditions: Sequence[Condition], context: Context) -> bool:
    """True when ALL conditions match (AND logic); empty conditions always match."""
    return all(evaluate_condition(condition, context) for condition in conditions)


def _lookup(obj: Context, path: str) -> Any:
    """Dot-path lookup returning the _UNDEFINED sentinel for missing segments."""
    current: Any = obj
    for part in path.split("."):
        if current is None or current is _UNDEFINED:
            return _UNDEFINED
        if isinstance(current, Mapping):
            current = current.get(part, _UNDEFINED)
        elif isinstance(current, Sequence) and not isinstance(current, (str, bytes)):
            if _CANONICAL_INDEX.fullmatch(part) and int(part) < len(current):
                current = current[int(part)]
            else:
                return _UNDEFINED
        else:
            return _UNDEFINED
    return current


def _strict_equals(a: Any, b: Any) -> bool:
    """JS `===` for JSON-representable values plus the missing-field sentinel."""
    if a is _UNDEFINED or b is _UNDEFINED:
        return a is b
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if _is_number(a) and _is_number(b):
        return float(a) == float(b)
    if isinstance(a, str) and isinstance(b, str):
        return a == b
    if a is None or b is None:
        return a is None and b is None
    return a is b


def _includes(haystack: Sequence[Any], needle: Any) -> bool:
    return any(_strict_equals(needle, candidate) for candidate in haystack)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _to_number(value: Any) -> float | None:
    """JS ToNumber for JSON-representable values; None stands in for NaN."""
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        return float(value)
    if value is None:
        return 0.0
    if isinstance(value, str):
        return _string_to_number(value)
    return None


def _string_to_number(value: str) -> float | None:
    text = value.strip()
    if text == "":
        return 0.0
    if _HEX_NUMBER.fullmatch(text):
        return float(int(text, 16))
    if _OCTAL_NUMBER.fullmatch(text):
        return float(int(text, 8))
    if _BINARY_NUMBER.fullmatch(text):
        return float(int(text, 2))
    body = text[1:] if text[0] in "+-" else text
    if body == "Infinity":
        return -math.inf if text[0] == "-" else math.inf
    if _DECIMAL_NUMBER.fullmatch(text):
        return float(text)
    return None
