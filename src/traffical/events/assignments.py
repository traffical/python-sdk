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

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

from traffical.diagnostics import ErrorReporter
from traffical.engine.ids import stable_assignment_id
from traffical.engine.types import Decision, LayerMetadata
from traffical.events.dedup import DecisionDeduplicator
from traffical.events.jsonsafe import json_safe

AssignmentType = Literal["decision", "exposure"]

ASSIGNMENT_LOGGER_DEDUP_MAX_ENTRIES = 10_000
ASSIGNMENT_LOGGER_DEDUP_TTL_SECONDS = 3600.0


@dataclass(frozen=True)
class AssignmentLogEntry:
    """One per-layer assignment row for a customer-managed pipeline (JS parity).

    ``bucket``/``probability``/``model_version``/``config_version`` carry the
    propensity-logging fields of the layer resolution for off-policy training
    (all None when not applicable). ``to_row()`` maps the entry onto the
    warehouse-friendly snake_case row shape.

    ``id`` is derived from the decision, layer, policy and type, so the same
    row always carries the same id. ``unit_key_field`` names the context field
    ``unit_key`` was read from (for example ``"userId"``); it is not part of
    ``to_row()``.
    """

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
    bucket: int | None = None
    probability: float | None = None
    model_version: str | None = None
    config_version: str | None = None
    unit_key_field: str | None = None

    def to_row(self) -> dict[str, Any]:
        """Warehouse-friendly snake_case row (mirrors the PHP WarehouseNativeLogger).

        ``probability`` is emitted as ``propensity`` and ``id`` as
        ``assignment_id``; ``properties`` (filtered context) are spread into
        the top level as CUPED covariates. A property never replaces one of
        the row's own columns, and a non-finite number is written as None so
        the row serializes to valid JSON.
        """
        row: dict[str, Any] = {
            "unit_key": self.unit_key,
            "policy_id": self.policy_id,
            "policy_key": self.policy_key,
            "allocation_name": self.allocation_name,
            "allocation_key": self.allocation_key,
            "timestamp": self.timestamp,
            "layer_id": self.layer_id,
            "allocation_id": self.allocation_id,
            "org_id": self.org_id,
            "project_id": self.project_id,
            "env": self.env,
            "type": self.type,
            "decision_id": self.decision_id,
            "anonymous_id": self.anonymous_id,
            "assignment_id": self.id,
            "bucket": self.bucket,
            "propensity": self.probability,
            "model_version": self.model_version,
            "config_version": self.config_version,
        }
        if self.properties is not None:
            for name, value in self.properties.items():
                if name not in row:
                    row[name] = json_safe(value)
        return row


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
        reporter: ErrorReporter | None = None,
        dedup_max_entries: int = ASSIGNMENT_LOGGER_DEDUP_MAX_ENTRIES,
    ) -> None:
        self._callback = callback
        self._reporter = reporter if reporter is not None else ErrorReporter()
        self._org_id = org_id
        self._project_id = project_id
        self._env = env
        self._sdk_name = sdk_name
        self._sdk_version = sdk_version
        self._dedup: DecisionDeduplicator | None = None
        if callback is not None and deduplicate:
            self._dedup = DecisionDeduplicator(
                ttl_seconds=ASSIGNMENT_LOGGER_DEDUP_TTL_SECONDS,
                max_entries=dedup_max_entries,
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
            entry = self._entry(decision, layer, entry_type)
            try:
                callback(entry)
            except Exception as error:
                self._reporter.side_effect_error("assignment_logger", error, "assignment_log")

    def entries(self, decision: Decision, entry_type: AssignmentType) -> list[AssignmentLogEntry]:
        """The entries ``emit`` would produce, without deduplication or the callback."""
        if not decision.metadata.unit_key_value:
            return []
        return [
            self._entry(decision, layer, entry_type)
            for layer in decision.metadata.layers
            if layer.policy_id and layer.allocation_name
        ]

    def _entry(
        self, decision: Decision, layer: LayerMetadata, entry_type: AssignmentType
    ) -> AssignmentLogEntry:
        return AssignmentLogEntry(
            unit_key=decision.metadata.unit_key_value,
            policy_id=layer.policy_id or "",
            allocation_name=layer.allocation_name or "",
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
            id=stable_assignment_id(
                decision.decision_id, layer.layer_id, layer.policy_id or "", entry_type
            ),
            bucket=layer.bucket if layer.bucket >= 0 else None,
            probability=layer.probability,
            model_version=layer.model_version,
            config_version=decision.metadata.config_version,
            unit_key_field=decision.metadata.unit_key_field,
        )

    def handle_fork(self) -> None:
        if self._dedup is not None:
            self._dedup.handle_fork()
