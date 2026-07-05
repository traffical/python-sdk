"""Synchronous Traffical client: config delivery + pure engine + event pipeline.

Every public method is fail-open: errors are logged to the "traffical"
logger and the caller-provided defaults win; user code paths never raise.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import OrderedDict
from collections.abc import Mapping
from datetime import datetime, timezone
from types import TracebackType
from typing import Any

import httpx

from traffical._fork import register_fork_aware
from traffical.config.poller import DEFAULT_INTERVAL_SECONDS, ConfigPoller
from traffical.config.readiness import BundleStore
from traffical.config.source import ConfigSource, HTTPConfigSource, coerce_bundle
from traffical.engine.ids import new_decision_id, new_exposure_id, new_track_event_id
from traffical.engine.resolution import decide as engine_decide
from traffical.engine.resolution import resolve_parameters
from traffical.engine.types import (
    ConfigBundle,
    Context,
    Decision,
    DecisionMetadata,
    LayerMetadata,
    ParameterValue,
)
from traffical.events.assignments import AssignmentLogEmitter
from traffical.events.dedup import (
    DecisionDeduplicator,
    decision_dedup_key,
    hash_assignments,
)
from traffical.events.logger import EventPipeline
from traffical.events.queue import Event
from traffical.options import SDK_NAME, SDK_VERSION, TrafficalOptions

logger = logging.getLogger("traffical")

RESOLVE_PATH = "/v1/resolve"
DECISION_CACHE_MAX_SIZE = 1000


def utc_now_iso() -> str:
    """Current UTC time as an ISO 8601 string with a Z suffix (JS toISOString)."""
    now = datetime.now(timezone.utc)
    return now.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def layer_to_wire(layer: LayerMetadata) -> dict[str, Any]:
    wire: dict[str, Any] = {"layerId": layer.layer_id, "bucket": layer.bucket}
    optional = {
        "policyId": layer.policy_id,
        "policyKey": layer.policy_key,
        "allocationId": layer.allocation_id,
        "allocationName": layer.allocation_name,
        "allocationKey": layer.allocation_key,
        "unitKey": layer.unit_key,
        "unitKeyValue": layer.unit_key_value,
        "probability": layer.probability,
        "modelVersion": layer.model_version,
    }
    wire.update({key: value for key, value in optional.items() if value is not None})
    if layer.attribution_only:
        wire["attributionOnly"] = True
    return wire


def layer_from_wire(data: Mapping[str, Any]) -> LayerMetadata:
    return LayerMetadata(
        layer_id=data["layerId"],
        bucket=int(data.get("bucket", -1)),
        policy_id=data.get("policyId"),
        policy_key=data.get("policyKey"),
        allocation_id=data.get("allocationId"),
        allocation_name=data.get("allocationName"),
        allocation_key=data.get("allocationKey"),
        unit_key=data.get("unitKey"),
        unit_key_value=data.get("unitKeyValue"),
        probability=data.get("probability"),
        model_version=data.get("modelVersion"),
        attribution_only=bool(data.get("attributionOnly", False)),
    )


def overlay_assignments(
    defaults: Mapping[str, ParameterValue], assignments: Mapping[str, Any]
) -> dict[str, ParameterValue]:
    """Server assignments win, but only for keys the caller asked for."""
    result: dict[str, ParameterValue] = dict(defaults)
    for key, value in assignments.items():
        if key in result:
            result[key] = value
    return result


def decision_from_resolve_response(
    data: Mapping[str, Any], defaults: Mapping[str, ParameterValue]
) -> Decision:
    """Maps a ServerResolveResponse payload onto an engine Decision.

    The resolve endpoint reports the config version it evaluated against as a
    top-level ``stateVersion``; explicit ``configVersion`` keys win when
    present (JS/PHP/iOS parity).
    """
    meta = data.get("metadata") or {}
    return Decision(
        decision_id=data.get("decisionId") or new_decision_id(),
        assignments=overlay_assignments(defaults, data.get("assignments") or {}),
        metadata=DecisionMetadata(
            timestamp=meta.get("timestamp") or utc_now_iso(),
            unit_key_value=meta.get("unitKeyValue") or "",
            layers=tuple(layer_from_wire(item) for item in meta.get("layers") or ()),
            filtered_context=meta.get("filteredContext"),
            config_version=data.get("configVersion")
            or meta.get("configVersion")
            or data.get("stateVersion"),
        ),
    )


def fallback_decision(defaults: Mapping[str, ParameterValue], timestamp: str) -> Decision:
    return Decision(
        decision_id=new_decision_id(),
        assignments=dict(defaults),
        metadata=DecisionMetadata(timestamp=timestamp, unit_key_value="", layers=()),
    )


def resolve_request_body(
    context: Context, env: str, defaults: Mapping[str, ParameterValue]
) -> dict[str, Any]:
    body: dict[str, Any] = {"context": dict(context), "env": env}
    if defaults:
        body["parameters"] = list(defaults)
    return body


def resolve_headers(options: TrafficalOptions) -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {options.api_key}",
        "X-Org-Id": options.org_id,
        "X-Project-Id": options.project_id,
        "X-Env": options.env,
    }


def build_exposure_event(
    decision: Decision, options: TrafficalOptions, timestamp: str
) -> Event | None:
    unit_key = decision.metadata.unit_key_value
    if not unit_key:
        return None
    event: Event = {
        "type": "exposure",
        "id": new_exposure_id(),
        "decisionId": decision.decision_id,
        "orgId": options.org_id,
        "projectId": options.project_id,
        "env": options.env,
        "unitKey": unit_key,
        "timestamp": timestamp,
        "assignments": decision.assignments,
        "layers": [layer_to_wire(layer) for layer in decision.metadata.layers],
        "sdkName": SDK_NAME,
        "sdkVersion": SDK_VERSION,
    }
    if decision.metadata.config_version is not None:
        event["configVersion"] = decision.metadata.config_version
    if decision.metadata.filtered_context is not None:
        event["context"] = decision.metadata.filtered_context
    return event


def build_decision_event(
    decision: Decision,
    options: TrafficalOptions,
    requested_parameters: list[str],
    latency_ms: int,
) -> Event | None:
    unit_key = decision.metadata.unit_key_value
    if not unit_key:
        return None
    event: Event = {
        "type": "decision",
        "id": decision.decision_id,
        "orgId": options.org_id,
        "projectId": options.project_id,
        "env": options.env,
        "unitKey": unit_key,
        "timestamp": decision.metadata.timestamp,
        "requestedParameters": requested_parameters,
        "assignments": decision.assignments,
        "layers": [layer_to_wire(layer) for layer in decision.metadata.layers],
        "latencyMs": latency_ms,
        "sdkName": SDK_NAME,
        "sdkVersion": SDK_VERSION,
    }
    if decision.metadata.config_version is not None:
        event["configVersion"] = decision.metadata.config_version
    if decision.metadata.filtered_context is not None:
        event["context"] = decision.metadata.filtered_context
    return event


def build_track_event(
    event_name: str,
    options: TrafficalOptions,
    timestamp: str,
    properties: Mapping[str, Any] | None,
    decision_id: str | None,
    unit_key: str | None,
    attribution: list[dict[str, str]] | None,
) -> Event:
    raw_value = properties.get("value") if properties else None
    value = (
        raw_value
        if isinstance(raw_value, (int, float)) and not isinstance(raw_value, bool)
        else None
    )
    event: Event = {
        "type": "track",
        "id": new_track_event_id(),
        "orgId": options.org_id,
        "projectId": options.project_id,
        "env": options.env,
        "unitKey": unit_key or "",
        "timestamp": timestamp,
        "event": event_name,
        "sdkName": SDK_NAME,
        "sdkVersion": SDK_VERSION,
    }
    if value is not None:
        event["value"] = value
    if properties is not None:
        event["properties"] = dict(properties)
    if decision_id is not None:
        event["decisionId"] = decision_id
    if attribution:
        event["attribution"] = attribution
    return event


class DecisionCache:
    """Bounded thread-safe cache of recent decisions for track() attribution."""

    def __init__(self, max_size: int = DECISION_CACHE_MAX_SIZE) -> None:
        self._lock = threading.Lock()
        self._max_size = max_size
        self._decisions: OrderedDict[str, Decision] = OrderedDict()

    def put(self, decision: Decision) -> None:
        with self._lock:
            while len(self._decisions) >= self._max_size:
                self._decisions.popitem(last=False)
            self._decisions[decision.decision_id] = decision

    def attribution(self, decision_id: str | None) -> list[dict[str, str]] | None:
        if not decision_id:
            return None
        with self._lock:
            decision = self._decisions.get(decision_id)
        if decision is None:
            return None
        rows = [
            {
                "layerId": layer.layer_id,
                "policyId": layer.policy_id,
                "allocationName": layer.allocation_name,
            }
            for layer in decision.metadata.layers
            if layer.policy_id and layer.allocation_name
        ]
        return rows or None

    def handle_fork(self) -> None:
        """Re-arms the lock in a forked child (an inherited lock may be held)."""
        self._lock = threading.Lock()


class TrafficalClient:
    """Synchronous Traffical SDK client (bundle or server evaluation mode)."""

    def __init__(self, options: TrafficalOptions) -> None:
        self._options = options
        self._closed = False

        initial: ConfigBundle | None = (
            coerce_bundle(options.initial_bundle) if options.initial_bundle is not None else None
        )
        self._store = BundleStore(initial=initial)

        self._source: ConfigSource | None = None
        self._owns_source = False
        self._poller: ConfigPoller | None = None
        self._oneshot_thread: threading.Thread | None = None
        self._resolve_client: httpx.Client | None = None

        if options.evaluation_mode == "bundle":
            source = options.config_source
            if source is None:
                source = HTTPConfigSource(
                    project_id=options.project_id,
                    env=options.env,
                    api_key=options.api_key,
                    base_url=options.base_url,
                    timeout=options.request_timeout,
                    transport=options.transport,
                )
                self._owns_source = True
            self._source = source
            interval = (
                options.poll_interval if options.poll_interval > 0 else DEFAULT_INTERVAL_SECONDS
            )
            self._poller = ConfigPoller(source, self._store, interval=interval)
            if options.poll_interval > 0:
                self._poller.start()
            else:
                self._oneshot_thread = threading.Thread(
                    target=self._poller.poll_once,
                    name="traffical-config-once",
                    daemon=True,
                )
                self._oneshot_thread.start()
        else:
            self._resolve_client = httpx.Client(
                timeout=options.resolve_timeout, transport=options.transport
            )

        self._pipeline = EventPipeline(
            base_url=options.base_url,
            api_key=options.api_key,
            batch_size=options.event_batch_size,
            flush_interval=options.event_flush_interval,
            max_queue_size=options.event_max_queue_size,
            max_retries=options.event_max_retries,
            request_timeout=options.request_timeout,
            transport=options.transport,
            disable_cloud_events=options.disable_cloud_events,
        )
        self._decision_dedup = DecisionDeduplicator(ttl_seconds=options.decision_dedup_ttl)
        self._decision_cache = DecisionCache()
        self._assignments = AssignmentLogEmitter(
            options.assignment_logger,
            deduplicate=options.deduplicate_assignment_logger,
            org_id=options.org_id,
            project_id=options.project_id,
            env=options.env,
            sdk_name=SDK_NAME,
            sdk_version=SDK_VERSION,
        )
        register_fork_aware(self._decision_dedup)
        register_fork_aware(self._decision_cache)
        register_fork_aware(self._assignments)

    @property
    def options(self) -> TrafficalOptions:
        return self._options

    @property
    def bundle(self) -> ConfigBundle | None:
        return self._store.bundle

    def wait_for_ready(self, timeout: float | None = None) -> bool:
        """Blocks until a config bundle is available (always True in server mode)."""
        if self._options.evaluation_mode == "server":
            return True
        self._ensure_alive()
        return self._store.wait_for_ready(timeout)

    def get_params(
        self, context: Context, defaults: Mapping[str, ParameterValue]
    ) -> dict[str, ParameterValue]:
        """Resolved values for exactly the keys in ``defaults`` (fail-open)."""
        try:
            self._ensure_alive()
            if self._options.evaluation_mode == "server":
                data = self._post_resolve(context, defaults)
                if data is None:
                    return dict(defaults)
                return overlay_assignments(defaults, data.get("assignments") or {})
            return resolve_parameters(self._store.bundle, context, defaults)
        except Exception:
            logger.exception("Traffical get_params failed; returning defaults")
            return dict(defaults)

    def decide(self, context: Context, defaults: Mapping[str, ParameterValue]) -> Decision:
        """Full decision with tracking metadata (fail-open to defaults)."""
        timestamp = utc_now_iso()
        try:
            self._ensure_alive()
            start = time.monotonic()
            if self._options.evaluation_mode == "server":
                data = self._post_resolve(context, defaults)
                decision = (
                    decision_from_resolve_response(data, defaults)
                    if data is not None
                    else fallback_decision(defaults, timestamp)
                )
            else:
                decision = engine_decide(
                    self._store.bundle,
                    context,
                    defaults,
                    decision_id=new_decision_id(),
                    timestamp=timestamp,
                )
            latency_ms = round((time.monotonic() - start) * 1000.0)
            self._decision_cache.put(decision)
        except Exception:
            logger.exception("Traffical decide failed; returning defaults")
            return fallback_decision(defaults, timestamp)
        try:
            if self._options.track_decisions:
                self._track_decision(decision, list(defaults), latency_ms)
            self._assignments.emit(decision, "decision")
        except Exception:
            logger.exception("Traffical decision tracking failed; decision still returned")
        return decision

    def track_exposure(self, decision: Decision) -> None:
        """Emits an exposure event for a previously made decision (fail-open)."""
        try:
            self._assignments.emit(decision, "exposure")
            event = build_exposure_event(decision, self._options, utc_now_iso())
            if event is not None:
                self._pipeline.emit(event)
        except Exception:
            logger.exception("Traffical track_exposure failed; event dropped")

    def track(
        self,
        event_name: str,
        properties: Mapping[str, Any] | None = None,
        *,
        decision_id: str | None = None,
        unit_key: str | None = None,
    ) -> None:
        """Tracks a user event, auto-attributing from a cached decision (fail-open)."""
        try:
            event = build_track_event(
                event_name,
                self._options,
                utc_now_iso(),
                properties,
                decision_id,
                unit_key,
                self._decision_cache.attribution(decision_id),
            )
            self._pipeline.emit(event)
        except Exception:
            logger.exception("Traffical track failed; event dropped")

    def flush_events(self, timeout: float | None = None) -> bool:
        """Blocking flush; True if the event queue drained within the timeout."""
        try:
            return self._pipeline.flush(timeout)
        except Exception:
            logger.exception("Traffical flush_events failed")
            return False

    def close(self, timeout: float | None = None) -> None:
        """Flushes events and releases all background resources (idempotent)."""
        if self._closed:
            return
        self._closed = True
        try:
            if self._poller is not None:
                self._poller.stop(timeout=self._options.request_timeout)
            if self._oneshot_thread is not None:
                self._oneshot_thread.join(timeout=self._options.request_timeout)
                self._oneshot_thread = None
            if self._owns_source and isinstance(self._source, HTTPConfigSource):
                self._source.close()
            if self._resolve_client is not None:
                self._resolve_client.close()
            self._pipeline.close(timeout)
        except Exception:
            logger.exception("Traffical close failed")

    def __enter__(self) -> TrafficalClient:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def _ensure_alive(self) -> None:
        if self._poller is not None:
            self._poller.ensure_alive()

    def _post_resolve(
        self, context: Context, defaults: Mapping[str, ParameterValue]
    ) -> Mapping[str, Any] | None:
        assert self._resolve_client is not None
        url = f"{self._options.base_url.rstrip('/')}{RESOLVE_PATH}"
        try:
            response = self._resolve_client.post(
                url,
                json=resolve_request_body(context, self._options.env, defaults),
                headers=resolve_headers(self._options),
            )
        except httpx.HTTPError as exc:
            logger.warning("Traffical resolve request failed: %s", exc)
            return None
        if not response.is_success:
            logger.warning("Traffical resolve returned HTTP %s", response.status_code)
            return None
        data = response.json()
        if not isinstance(data, Mapping):
            logger.warning("Traffical resolve returned a non-object payload")
            return None
        return data

    def _track_decision(
        self, decision: Decision, requested_parameters: list[str], latency_ms: int
    ) -> None:
        unit_key = decision.metadata.unit_key_value
        if not unit_key:
            return
        key = decision_dedup_key(unit_key, hash_assignments(decision.assignments))
        if not self._decision_dedup.check_and_mark(key):
            return
        event = build_decision_event(decision, self._options, requested_parameters, latency_ms)
        if event is not None:
            self._pipeline.emit(event)
