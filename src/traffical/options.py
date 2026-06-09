"""Public client options shared by the sync and async Traffical clients."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

import httpx

from traffical.config.source import DEFAULT_BASE_URL, ConfigSource
from traffical.engine.types import ConfigBundle
from traffical.events.assignments import AssignmentLogger
from traffical.events.flusher import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_MAX_RETRIES,
)
from traffical.events.queue import DEFAULT_MAX_QUEUE_SIZE

SDK_NAME = "python"
SDK_VERSION = "0.1.0"  # x-release-please-version

DEFAULT_POLL_INTERVAL_SECONDS = 60.0
DEFAULT_REQUEST_TIMEOUT_SECONDS = 10.0
DEFAULT_RESOLVE_TIMEOUT_SECONDS = 5.0
DEFAULT_DECISION_DEDUP_TTL_SECONDS = 3600.0

EvaluationMode = Literal["bundle", "server"]


@dataclass(frozen=True)
class TrafficalOptions:
    """Immutable configuration for TrafficalClient / AsyncTrafficalClient.

    ``evaluation_mode="bundle"`` fetches the config bundle and resolves
    locally; ``"server"`` delegates each evaluation to POST /v1/resolve.
    ``poll_interval <= 0`` disables background refresh (a single initial
    fetch is still attempted). ``transport``/``async_transport`` are test
    seams for httpx (e.g. MockTransport).
    """

    api_key: str
    project_id: str
    env: str
    org_id: str = ""
    base_url: str = DEFAULT_BASE_URL
    evaluation_mode: EvaluationMode = "bundle"
    poll_interval: float = DEFAULT_POLL_INTERVAL_SECONDS
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT_SECONDS
    resolve_timeout: float = DEFAULT_RESOLVE_TIMEOUT_SECONDS
    track_decisions: bool = True
    decision_dedup_ttl: float = DEFAULT_DECISION_DEDUP_TTL_SECONDS
    event_batch_size: int = DEFAULT_BATCH_SIZE
    event_flush_interval: float = DEFAULT_FLUSH_INTERVAL
    event_max_queue_size: int = DEFAULT_MAX_QUEUE_SIZE
    event_max_retries: int = DEFAULT_MAX_RETRIES
    assignment_logger: AssignmentLogger | None = None
    deduplicate_assignment_logger: bool = True
    disable_cloud_events: bool = False
    initial_bundle: ConfigBundle | Mapping[str, Any] | None = None
    config_source: ConfigSource | None = None
    transport: httpx.BaseTransport | None = None
    async_transport: httpx.AsyncBaseTransport | None = None

    def __post_init__(self) -> None:
        if self.evaluation_mode not in ("bundle", "server"):
            raise ValueError(
                f'evaluation_mode must be "bundle" or "server", got {self.evaluation_mode!r}'
            )
        if not self.api_key:
            raise ValueError("api_key is required")
        if not self.project_id:
            raise ValueError("project_id is required")
        if not self.env:
            raise ValueError("env is required")
        if not self.org_id:
            raise ValueError("org_id is required")
