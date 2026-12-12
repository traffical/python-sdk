"""Numeric bounds and total conversions (spec S11)."""

from __future__ import annotations

import math
from typing import Any

import pytest

from traffical.engine.limits import (
    dynamic_allocation_count,
    exact_int,
    finite_number,
    refresh_hint_ms,
    to_double,
)

HUGE_INT = 10**400


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf, True, False, "1", None, HUGE_INT])
def test_finite_number_rejects(value: Any) -> None:
    assert finite_number(value) is None


@pytest.mark.parametrize("value", [0, -3, 2**53, 1.5, -0.0])
def test_finite_number_accepts(value: Any) -> None:
    assert finite_number(value) == value


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (7, 7),
        (1000.0, 1000),
        (2.5, None),
        (math.nan, None),
        (True, None),
        ("7", None),
        (1e20, 10**20),
    ],
)
def test_exact_int(value: Any, expected: int | None) -> None:
    assert exact_int(value) == expected


def test_to_double_saturates_instead_of_raising() -> None:
    assert to_double(HUGE_INT) == math.inf
    assert to_double(-HUGE_INT) == -math.inf
    assert to_double(3) == 3.0


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (0, None),
        (-1, None),
        (math.nan, None),
        (math.inf, None),
        ("soon", None),
        (True, None),
        (None, None),
        (500, 1000),
        ("500", 1000),
        (60_000, 60_000),
        (1500.7, 1500),
        (1e20, 86_400_000),
        (HUGE_INT, None),
    ],
)
def test_refresh_hint_ms(value: Any, expected: int | None) -> None:
    assert refresh_hint_ms(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [(0.5, None), (1, 1), (2.9, 2), (10_000, 10_000), (10_000.9, 10_000), (10_001, None)],
)
def test_dynamic_allocation_count(value: Any, expected: int | None) -> None:
    assert dynamic_allocation_count(value) == expected
