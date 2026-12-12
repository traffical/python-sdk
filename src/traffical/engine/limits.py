"""Numeric bounds and total conversions (spec S11, host safety).

Values read from a bundle, a response, a header or the application's context
go through these helpers before they reach arithmetic. A value that is not a
finite number of the expected shape is reported as ``None`` ("absent"); it is
never truncated, saturated or wrapped into a different plausible value.
"""

from __future__ import annotations

import math
from typing import Any, Final

MAX_BUCKET_COUNT: Final = 2_147_483_647
"""Largest accepted ``hashing.bucketCount`` (2^31 - 1)."""

MAX_SAFE_INTEGER: Final = 9_007_199_254_740_991
"""Largest integer every SDK represents exactly (2^53 - 1)."""

MAX_DYNAMIC_ALLOCATIONS: Final = 10_000
"""Upper bound for a per-entity dynamic allocation count."""

MIN_REFRESH_MS: Final = 1_000
MAX_REFRESH_MS: Final = 86_400_000


def finite_number(value: Any) -> int | float | None:
    """``value`` when it is a number-typed, finite JSON number; else None.

    Booleans are not numbers, and numbers carried as strings ("NaN", "1.5")
    are not numbers either. Integers too large for a double are not finite.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        try:
            float(value)
        except OverflowError:
            return None
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    return None


def exact_int(value: Any) -> int | None:
    """``value`` as an int when it is an integer-valued finite number; else None.

    Accepts an integral float (``1000.0``), because a JSON producer may write an
    integer either way. Never rounds a fractional value.
    """
    number = finite_number(value)
    if number is None:
        return None
    if isinstance(number, int):
        return number
    return int(number) if number.is_integer() else None


def to_double(value: int | float) -> float:
    """``float(value)`` that saturates to +/-inf for integers beyond double range."""
    try:
        return float(value)
    except OverflowError:
        return math.inf if value > 0 else -math.inf


def refresh_hint_ms(value: Any) -> int | None:
    """A server-suggested refresh cadence clamped to [1 s, 24 h]; None when unusable.

    Accepts a number or a numeric string (the header form). Non-finite, zero and
    negative hints are ignored rather than clamped, so a bad hint can never
    produce a refresh loop without delay.
    """
    if isinstance(value, str):
        try:
            value = float(value.strip())
        except ValueError:
            return None
    number = finite_number(value)
    if number is None or number <= 0:
        return None
    return int(min(max(number, MIN_REFRESH_MS), MAX_REFRESH_MS))


def dynamic_allocation_count(value: Any) -> int | None:
    """A per-entity dynamic allocation count, floored, within [1, 10 000]; else None."""
    number = finite_number(value)
    if number is None or number < 1:
        return None
    count = math.floor(number)
    return count if count <= MAX_DYNAMIC_ALLOCATIONS else None
