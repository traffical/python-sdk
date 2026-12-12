"""Condition evaluation: context predicates for policy eligibility.

A policy's conditions are AND-ed; an empty condition list always matches.
Field lookup (spec "Field lookup") is two-step: the literal flat key is tried
first (a context entry named exactly "url.pathname", dots included), and only
when no such key exists is the field split on "." and traversed into nested
mappings/sequences (e.g. "user.name", "tags.0", "tags.length"). When both
shapes are present the flat key wins. Unknown operators fail safe (no match).
Operators: eq, neq, in, nin, gt, gte, lt, lte, contains, startsWith,
endsWith, regex (re.search semantics of JS RegExp.test; invalid
pattern -> False), exists, notExists (None and missing are both "not
existing").

Semantics are STRICTLY typed (spec 0.7.0 S3), mirroring the reference engine:
- eq/neq/in/nin use JS strict equality: numbers compare by value
  (1 == 1.0), bools are not numbers (True != 1), strings never equal
  numbers, and dicts/lists compare by identity (reference semantics).
  A missing field (JS undefined) is distinct from an explicit None
  (JS null): `eq None` matches a null field but not a missing one.
- gt/gte/lt/lte require the context value AND the condition threshold to
  BOTH be numbers (bool excluded). No coercion: a string threshold, a null
  threshold, or an omitted `value` never matches (S5).
- contains/startsWith/endsWith/regex require string context and
  condition values.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any, Final

from traffical.engine.limits import to_double
from traffical.engine.types import Condition, Context


class _Undefined:
    """Sentinel for a missing context field (JS undefined), distinct from None (JS null)."""

    __slots__ = ()

    def __repr__(self) -> str:
        return "<undefined>"


_UNDEFINED: Final = _Undefined()
UNDEFINED: Final = _UNDEFINED

_CANONICAL_INDEX: Final = re.compile(r"0|[1-9][0-9]*")


def lookup_field(context: Context, field: str) -> Any:
    """Field lookup shared with the resolution engine's context-logging filter.

    Returns the resolved value, or the ``UNDEFINED`` sentinel when the field is
    absent under both the flat-key and the dot-path step (an explicit ``None``
    is returned as ``None``). See ``_lookup`` for the rule.
    """
    return _lookup(context, field)


def get_nested_value(obj: Context, path: str) -> Any:
    """Resolves a field flat-key-first, then as a dot path; returns None when missing."""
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
        # S3 strict typing: a relational op matches only when BOTH the context
        # value and the condition's threshold are numbers. No coercion.
        # S5: an omitted `value` (or any non-numeric one) never matches — a
        # missing threshold MUST NOT be coerced to 0.
        if not _is_number(context_value) or not _is_number(value):
            return False
        bound = to_double(value)
        left = to_double(context_value)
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
        except (re.error, RecursionError, OverflowError, MemoryError):
            # An invalid or pathological pattern never matches and never raises.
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
    """Field lookup returning the _UNDEFINED sentinel when the field is missing.

    1. Flat key: if ``obj`` carries a key equal to the full ``path`` (dots
       included) its value is returned as-is — an explicit ``None`` is still a
       hit (JS ``null``), and no traversal runs.
    2. Nested: otherwise ``path`` is split on "." and walked; any segment
       reached on ``None``, a primitive, or an out-of-range index yields
       ``_UNDEFINED``.

    Never raises on a missing path.
    """
    if isinstance(obj, Mapping) and path in obj:
        return obj[path]
    current: Any = obj
    for part in path.split("."):
        if current is None or current is _UNDEFINED:
            return _UNDEFINED
        if isinstance(current, Mapping):
            current = current.get(part, _UNDEFINED)
        elif isinstance(current, Sequence) and not isinstance(current, (str, bytes)):
            # S3: arrays expose `.length` (mirrors the JS reference
            # getNestedValue) in addition to numeric-string indexing.
            if part == "length":
                current = len(current)
            elif _CANONICAL_INDEX.fullmatch(part) and int(part) < len(current):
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
        return to_double(a) == to_double(b)
    if isinstance(a, str) and isinstance(b, str):
        return a == b
    if a is None or b is None:
        return a is None and b is None
    return a is b


def _includes(haystack: Sequence[Any], needle: Any) -> bool:
    return any(_strict_equals(needle, candidate) for candidate in haystack)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)
