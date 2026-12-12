"""Public client options shared by the sync and async Traffical clients."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

import httpx

from traffical.config.source import DEFAULT_BASE_URL, ConfigSource
from traffical.diagnostics import ErrorCallback
from traffical.engine.types import ConfigBundle
from traffical.events.assignments import AssignmentLogger
from traffical.events.flusher import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_MAX_RETRIES,
)
from traffical.events.queue import DEFAULT_MAX_QUEUE_SIZE

SDK_NAME = "python"
SDK_VERSION = "0.3.2"  # x-release-please-version

DEFAULT_REFRESH_INTERVAL_SECONDS = 60.0
DEFAULT_CONFIG_TIMEOUT_SECONDS = 10.0
DEFAULT_EVENTS_TIMEOUT_SECONDS = 10.0
DEFAULT_RESOLVE_TIMEOUT_SECONDS = 5.0
DEFAULT_DECISION_DEDUP_TTL_SECONDS = 3600.0
DEFAULT_EXPOSURE_SESSION_TTL_SECONDS = 1800.0  # 30-minute session window (spec S4)

EvaluationMode = Literal["bundle", "server"]


@dataclass(frozen=True)
class TrafficalClientOptions:
    """Immutable configuration for TrafficalClient / AsyncTrafficalClient.

    ``evaluation_mode="bundle"`` fetches the config bundle and resolves
    locally; ``"server"`` delegates each evaluation to POST /v1/resolve.
    ``refresh_interval_seconds <= 0`` disables background refresh (a single
    initial fetch is still attempted). ``transport``/``async_transport`` are
    test seams for httpx (e.g. MockTransport).

    Duration options carry an explicit ``_seconds`` suffix (spec 0.7.0 A1);
    ``local_config`` is the build-time baked fallback bundle. It is validated
    like a fetched bundle; an invalid one is dropped and reported, and the
    client serves caller defaults until a valid bundle arrives. Exposure
    session deduplication is on by default (``deduplicate_exposures``) with a
    30-minute TTL (``exposure_session_ttl_seconds``).

    ``on_error(tag, error)`` is called for every error the SDK contains, at
    most once per interval for each distinct failure. Use it to forward
    contained errors to your own error tracking. It runs on the thread where
    the failure happened, so it must be fast and must not block.
    """

    api_key: str
    project_id: str
    env: str
    org_id: str = ""
    base_url: str = DEFAULT_BASE_URL
    evaluation_mode: EvaluationMode = "bundle"
    refresh_interval_seconds: float = DEFAULT_REFRESH_INTERVAL_SECONDS
    config_timeout_seconds: float = DEFAULT_CONFIG_TIMEOUT_SECONDS
    events_timeout_seconds: float = DEFAULT_EVENTS_TIMEOUT_SECONDS
    resolve_timeout_seconds: float = DEFAULT_RESOLVE_TIMEOUT_SECONDS
    track_decisions: bool = True
    decision_dedup_ttl_seconds: float = DEFAULT_DECISION_DEDUP_TTL_SECONDS
    deduplicate_exposures: bool = True
    exposure_session_ttl_seconds: float = DEFAULT_EXPOSURE_SESSION_TTL_SECONDS
    batch_size: int = DEFAULT_BATCH_SIZE
    flush_interval_seconds: float = DEFAULT_FLUSH_INTERVAL
    max_event_queue_size: int = DEFAULT_MAX_QUEUE_SIZE
    event_max_retries: int = DEFAULT_MAX_RETRIES
    assignment_logger: AssignmentLogger | None = None
    deduplicate_assignment_logger: bool = True
    disable_cloud_events: bool = False
    local_config: ConfigBundle | Mapping[str, Any] | None = None
    config_source: ConfigSource | None = None
    transport: httpx.BaseTransport | None = None
    async_transport: httpx.AsyncBaseTransport | None = None
    on_error: ErrorCallback | None = None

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
