"""ECMAScript ``String(value)`` formatting for scalar context values.

The JS reference engine stringifies unit-key values, entity-id parts and
categorical lookup keys with the Number::toString algorithm (ECMA-262
6.1.6.1.20). Python's ``str(float)`` diverges at the exponent boundaries
(e.g. ``1e-07`` vs JS ``1e-7``, ``1e-06`` vs JS ``0.000001``), which would
silently change buckets and scores, so this module reimplements the JS
formatting on top of ``repr``'s shortest round-trip digits.
"""

from __future__ import annotations

import math
from typing import Any

_EXP_UPPER = 21
_EXP_LOWER = -6


def _shortest_digits(value: float) -> tuple[str, int]:
    """Shortest round-trip digits ``d`` and exponent ``n`` with value = 0.d * 10**n."""
    text = repr(value)
    mantissa, _, exp_text = text.lower().partition("e")
    exp = int(exp_text) if exp_text else 0
    int_part, _, frac_part = mantissa.partition(".")
    int_digits = int_part.lstrip("0")
    if int_digits:
        n = len(int_digits) + exp
        digits = int_digits + frac_part
    else:
        leading_zeros = len(frac_part) - len(frac_part.lstrip("0"))
        n = exp - leading_zeros
        digits = frac_part.lstrip("0")
    return digits.rstrip("0") or "0", n


def js_number_to_string(value: float) -> str:
    """Mirrors ECMAScript Number::toString(10) for a finite or special double."""
    if math.isnan(value):
        return "NaN"
    if value == math.inf:
        return "Infinity"
    if value == -math.inf:
        return "-Infinity"
    if value == 0.0:
        return "0"
    sign = "-" if value < 0 else ""
    digits, n = _shortest_digits(abs(value))
    k = len(digits)
    if k <= n <= _EXP_UPPER:
        return sign + digits + "0" * (n - k)
    if 0 < n <= _EXP_UPPER:
        return sign + digits[:n] + "." + digits[n:]
    if _EXP_LOWER < n <= 0:
        return sign + "0." + "0" * (-n) + digits
    mantissa = digits if k == 1 else digits[0] + "." + digits[1:]
    exponent = n - 1
    exp_sign = "+" if exponent >= 0 else "-"
    return sign + mantissa + "e" + exp_sign + str(abs(exponent))


def _int_to_double(value: int) -> float:
    """``float(value)`` guarded against OverflowError for out-of-range integers.

    JS has a single Number type, so an integer unit-key value is the IEEE-754
    double it parses to. A Python ``int`` can exceed the double range (and even
    the float64 range); rather than crash the host we saturate to +/-Infinity,
    exactly as ``Number(hugeInt)`` would.
    """
    try:
        return float(value)
    except OverflowError:
        return math.inf if value > 0 else -math.inf


def js_string(value: Any) -> str:
    """Mirrors JS ``String()`` for the scalar context values used by the engine.

    S2: both integers and floats are routed through the double-based
    ``Number::toString`` path, so a numeric unit key (e.g. an integer beyond
    2^53) produces the same string — and therefore the same bucket — on every
    SDK, regardless of how the host parsed the JSON number.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return js_number_to_string(_int_to_double(value))
    if isinstance(value, float):
        return js_number_to_string(value)
    return str(value)
