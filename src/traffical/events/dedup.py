"""Decision/exposure deduplication: size- and TTL-bounded LRU.

Keys follow the JS dedup module (``packages/core/src/dedup``):
decisions are keyed ``{unitKey}:{outcomeHash}``, exposures
``{unitKey}:{policyId}:{allocation}``.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping
from typing import Any

from traffical.engine.types import Decision, DecisionMetadata

DEFAULT_TTL_SECONDS = 3600.0
DEFAULT_MAX_ENTRIES = 10_000


def _stable_str(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return "null"
    if isinstance(value, dict | list):
        return json.dumps(value, separators=(",", ":"))
    return str(value)


def hash_assignments(assignments: Mapping[str, Any]) -> str:
    """Stable string hash of assignments: sorted ``key=value`` pairs joined by ``|``.

    This does not identify a decision, see :func:`hash_decision`.
    """
    return "|".join(f"{key}={_stable_str(assignments[key])}" for key in sorted(assignments))


def _describe(value: Any) -> str:
    """Text that differs for different values. Never raises: the context can hold anything."""
    try:
        return json.dumps(value, separators=(",", ":"), default=str)
    except Exception:
        return type(value).__name__


def _describe_context(metadata: DecisionMetadata, has_probability: bool) -> list[str]:
    """What the policies that decide by context saw, apart from the probability itself."""
    context = metadata.filtered_context or {}
    fields = metadata.outcome_context_fields
    if fields is None:
        # A decision that was resolved by the server does not say which fields count.
        fields = tuple(context) if has_probability else ()
    return [f"{field}={_describe(context[field])}" for field in sorted(fields) if field in context]


def hash_decision(decision: Decision) -> str:
    """Stable hash of a decision's outcome: the values, and which policy and allocation
    they came from.

    The values alone are not enough. A control group usually has the values that
    applied before the experiment, so its first decision would look like a repeat
    and never be sent, while the other groups are counted.

    For a policy that decides with a probability, the probability and the context
    it logs are part of the outcome, because that is what it learns from. Layers
    that were not requested are not: the decision is not about them.
    """
    layers = [
        layer
        for layer in decision.metadata.layers
        if layer.policy_id and not layer.attribution_only
    ]
    allocations = sorted(
        json.dumps(
            [
                layer.layer_id,
                # Only set if the layer has a unit of its own.
                layer.unit_key_value,
                layer.policy_id,
                layer.allocation_key if layer.allocation_key is not None else layer.allocation_name,
                layer.probability,
                layer.model_version,
            ]
        )
        for layer in layers
    )
    has_probability = any(layer.probability is not None for layer in layers)
    outcome = [
        hash_assignments(decision.assignments),
        allocations,
        _describe_context(decision.metadata, has_probability),
    ]
    # A digest, so that an entry stays small with many layers or a large context.
    return hashlib.sha256(json.dumps(outcome).encode()).hexdigest()


def decision_dedup_key(unit_key: str, decision_hash: str) -> str:
    return f"{unit_key}:{decision_hash}"


def exposure_dedup_key(unit_key: str, policy_id: str, variant: str) -> str:
    return f"{unit_key}:{policy_id}:{variant}"


class DecisionDeduplicator:
    """Thread-safe in-memory dedup cache: a key is "new" once per TTL, capped at max_entries."""

    def __init__(
        self,
        *,
        ttl_seconds: float = DEFAULT_TTL_SECONDS,
        max_entries: int = DEFAULT_MAX_ENTRIES,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self._ttl = ttl_seconds
        self._max_entries = max_entries
        self._clock: Callable[[], float] = clock if clock is not None else time.monotonic
        self._lock = threading.Lock()
        self._seen: OrderedDict[str, float] = OrderedDict()

    def check_and_mark(self, key: str) -> bool:
        """Returns True (and marks the key seen) if new within TTL, else False."""
        now = self._clock()
        with self._lock:
            last = self._seen.get(key)
            if last is not None and now - last < self._ttl:
                return False
            self._seen[key] = now
            self._seen.move_to_end(key)
            self._evict_locked(now)
            return True

    def would_be_new(self, key: str) -> bool:
        """Like check_and_mark but without marking."""
        with self._lock:
            last = self._seen.get(key)
        return last is None or self._clock() - last >= self._ttl

    def clear(self) -> None:
        with self._lock:
            self._seen.clear()

    def handle_fork(self) -> None:
        """Re-arms the lock in a forked child (an inherited lock may be held)."""
        self._lock = threading.Lock()

    @property
    def size(self) -> int:
        with self._lock:
            return len(self._seen)

    def _evict_locked(self, now: float) -> None:
        # A key is stamped and moved to the end together, so entries are in
        # timestamp order: expired ones sit at the front and eviction stops at
        # the first live entry.
        while self._seen:
            oldest = next(iter(self._seen))
            if now - self._seen[oldest] < self._ttl:
                break
            del self._seen[oldest]
        while len(self._seen) > self._max_entries:
            self._seen.popitem(last=False)
