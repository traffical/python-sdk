"""js_string parity with ECMAScript String(value) (verified against Node)."""

import math

import pytest

from traffical.engine.strings import js_number_to_string, js_string


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1e-7, "1e-7"),
        (2e-7, "2e-7"),
        (1e-6, "0.000001"),
        (1e-5, "0.00001"),
        (1e21, "1e+21"),
        (1.5e21, "1.5e+21"),
        (1e20, "100000000000000000000"),
        (5e-324, "5e-324"),
        (1.7976931348623157e308, "1.7976931348623157e+308"),
        (1234567890123456789.0, "1234567890123456800"),
        (123.456, "123.456"),
        (0.5, "0.5"),
        (0.1, "0.1"),
        (123.0, "123"),
        (-123.0, "-123"),
        (-1e-7, "-1e-7"),
        (0.0, "0"),
        (-0.0, "0"),
        (math.inf, "Infinity"),
        (-math.inf, "-Infinity"),
    ],
)
def test_js_number_to_string_matches_node(value: float, expected: str) -> None:
    assert js_number_to_string(value) == expected


def test_js_number_to_string_nan() -> None:
    assert js_number_to_string(math.nan) == "NaN"


def test_js_string_scalars() -> None:
    assert js_string(True) == "true"
    assert js_string(False) == "false"
    assert js_string("abc") == "abc"
    assert js_string(42) == "42"
    assert js_string(1e-7) == "1e-7"
