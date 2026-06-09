"""Warehouse-native BYO assignment logging (mirrors the JS AssignmentLogger).

The ``assignment_logger`` callback receives one flat per-layer
:class:`AssignmentLogEntry` for every matched layer on every ``decide()``
(type ``"decision"``) and ``track_exposure()`` (type ``"exposure"``),
independent of ``track_decisions``, decision deduplication and
``disable_cloud_events``. Entries are deduplicated per
``unit:policy:allocation:type`` with a 1h-TTL LRU, toggleable via
``deduplicate_assignment_logger``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

from traffical.engine.ids import new_assignment_id
from traffical.engine.types import Decision
from traffical.events.dedup import DecisionDeduplicator

AssignmentType = Literal["decision", "exposure"]

ASSIGNMENT_LOGGER_DEDUP_MAX_ENTRIES = 10_000
ASSIGNMENT_LOGGER_DEDUP_TTL_SECONDS = 3600.0

logger = logging.getLogger("traffical.events")


@dataclass(frozen=True)
class AssignmentLogEntry:
    """One per-layer assignment row for a customer-managed pipeline (JS parity)."""

    unit_key: str
    policy_id: str
    allocation_name: str
    timestamp: str
    layer_id: str
    org_id: str
    project_id: str
    env: str
    type: AssignmentType
    policy_key: str | None = None
    allocation_key: str | None = None
    allocation_id: str | None = None
    sdk_name: str | None = None
    sdk_version: str | None = None
    properties: dict[str, Any] | None = None
    decision_id: str | None = None
    anonymous_id: str | None = None
    id: str | None = None


AssignmentLogger = Callable[[AssignmentLogEntry], None]


class AssignmentLogEmitter:
    """Emits per-layer entries on every decide()/track_exposure(); errors are guarded."""

    def __init__(
        self,
        callback: AssignmentLogger | None,
        *,
        deduplicate: bool = True,
        org_id: str,
        project_id: str,
        env: str,
        sdk_name: str,
        sdk_version: str,
    ) -> None:
        self._callback = callback
        self._org_id = org_id
        self._project_id = project_id
        self._env = env
        self._sdk_name = sdk_name
        self._sdk_version = sdk_version
        self._dedup: DecisionDeduplicator | None = None
        if callback is not None and deduplicate:
            self._dedup = DecisionDeduplicator(
                ttl_seconds=ASSIGNMENT_LOGGER_DEDUP_TTL_SECONDS,
                max_entries=ASSIGNMENT_LOGGER_DEDUP_MAX_ENTRIES,
            )

    @property
    def enabled(self) -> bool:
        return self._callback is not None

    def emit(self, decision: Decision, entry_type: AssignmentType) -> None:
        """One entry per matched layer (skips layers without policy/allocation)."""
        callback = self._callback
        if callback is None:
            return
        unit_key = decision.metadata.unit_key_value
        if not unit_key:
            return
        for layer in decision.metadata.layers:
            if not layer.policy_id or not layer.allocation_name:
                continue
            if self._dedup is not None:
                key = f"{unit_key}:{layer.policy_id}:{layer.allocation_name}:{entry_type}"
                if not self._dedup.check_and_mark(key):
                    continue
            entry = AssignmentLogEntry(
                unit_key=unit_key,
                policy_id=layer.policy_id,
                allocation_name=layer.allocation_name,
                timestamp=decision.metadata.timestamp,
                layer_id=layer.layer_id,
                org_id=self._org_id,
                project_id=self._project_id,
                env=self._env,
                type=entry_type,
                policy_key=layer.policy_key,
                allocation_key=layer.allocation_key,
                allocation_id=layer.allocation_id,
                sdk_name=self._sdk_name,
                sdk_version=self._sdk_version,
                properties=decision.metadata.filtered_context,
                decision_id=decision.decision_id,
                anonymous_id=None,
                id=new_assignment_id(),
            )
            try:
                callback(entry)
            except Exception:
                logger.exception("Traffical assignment_logger callback raised; ignoring")

    def handle_fork(self) -> None:
        if self._dedup is not None:
            self._dedup.handle_fork()
