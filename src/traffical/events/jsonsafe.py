"""JSON output that is valid for every parser (spec S11).

Python's ``json`` module writes the non-standard literals ``NaN`` and
``Infinity`` by default, which strict parsers reject along with the whole
document. Event payloads and assignment rows carry application-supplied
values, so a non-finite number is written as ``null`` instead.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

MAX_DEPTH = 64


def json_safe(value: Any, _depth: int = 0) -> Any:
    """``value`` with non-finite floats replaced by None, recursively.

    Containers nested deeper than ``MAX_DEPTH`` (which includes circular
    references) are cut off with None. Other values are returned unchanged.
    """
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Mapping):
        if _depth >= MAX_DEPTH:
            return None
        return {key: json_safe(item, _depth + 1) for key, item in value.items()}
    if isinstance(value, list | tuple):
        if _depth >= MAX_DEPTH:
            return None
        return [json_safe(item, _depth + 1) for item in value]
    return value
