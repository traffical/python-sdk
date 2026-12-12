"""Synchronous Traffical client: config delivery + pure engine + event pipeline.

Every public method is fail-open: the caller-provided defaults win and user
code paths never raise. A contained error is counted, reported at a bounded
rate to the "traffical" logger and to ``on_error``, and visible through
``get_diagnostics()`` and ``decision.metadata.reason``.
"""

from __future__ import annotations

import dataclasses
import math
import numbers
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
from traffical.config.source import (
    BundleFileCache,
    ConfigSource,
    HTTPConfigSource,
    InvalidBundleError,
    coerce_bundle,
)
from traffical.diagnostics import Diagnostics, ErrorReporter
from traffical.engine.ids import new_decision_id, new_exposure_id, new_track_event_id
from traffical.engine.limits import exact_int, finite_number
from traffical.engine.resolution import decide as engine_decide
from traffical.engine.resolution import decision_reason, resolve_parameters
from traffical.engine.types import (
    ConfigBundle,
    Context,
    Decision,
    DecisionMetadata,
    DecisionReason,
    LayerMetadata,
    ParameterValue,
)
from traffical.events.assignments import AssignmentLogEmitter, AssignmentLogEntry, AssignmentType
from traffical.events.dedup import (
    DecisionDeduplicator,
    decision_dedup_key,
    exposure_dedup_key,
    hash_assignments,
)
from traffical.events.jsonsafe import json_safe
from traffical.events.logger import AsyncEventPipeline, EventPipeline
from traffical.events.queue import Event
from traffical.options import SDK_NAME, SDK_VERSION, TrafficalClientOptions

RESOLVE_PATH = "/v1/resolve"
DECISION_CACHE_MAX_SIZE = 1000
POLLER_JOIN_SECONDS = 1.0


class ResolveRequestError(Exception):
    """The resolve endpoint was unreachable or returned an unusable response."""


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


def _wire_string(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def layer_from_wire(data: Mapping[str, Any]) -> LayerMetadata:
    """One layer of a resolve response. A field of the wrong type is read as absent."""
    bucket = exact_int(data.get("bucket"))
    probability = finite_number(data.get("probability"))
    return LayerMetadata(
        layer_id=data["layerId"],
        bucket=bucket if bucket is not None else -1,
        policy_id=_wire_string(data.get("policyId")),
        policy_key=_wire_string(data.get("policyKey")),
        allocation_id=_wire_string(data.get("allocationId")),
        allocation_name=_wire_string(data.get("allocationName")),
        allocation_key=_wire_string(data.get("allocationKey")),
        unit_key=_wire_string(data.get("unitKey")),
        unit_key_value=_wire_string(data.get("unitKeyValue")),
        probability=float(probability) if probability is not None else None,
        model_version=_wire_string(data.get("modelVersion")),
        attribution_only=data.get("attributionOnly") is True,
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
    layers = tuple(layer_from_wire(item) for item in meta.get("layers") or ())
    filtered_context = meta.get("filteredContext")
    return Decision(
        decision_id=_wire_string(data.get("decisionId")) or new_decision_id(),
        assignments=overlay_assignments(defaults, data.get("assignments") or {}),
        metadata=DecisionMetadata(
            timestamp=_wire_string(meta.get("timestamp")) or utc_now_iso(),
            unit_key_value=_wire_string(meta.get("unitKeyValue")) or "",
            layers=layers,
            filtered_context=(
                dict(filtered_context) if isinstance(filtered_context, Mapping) else None
            ),
            config_version=_wire_string(data.get("configVersion"))
            or _wire_string(meta.get("configVersion"))
            or _wire_string(data.get("stateVersion")),
            reason=decision_reason(True, layers),
        ),
    )


def safe_defaults(defaults: Any) -> dict[str, ParameterValue]:
    """A copy of the caller's defaults; empty when they are not a mapping."""
    try:
        return dict(defaults)
    except Exception:
        return {}


def fallback_decision(
    defaults: Mapping[str, ParameterValue], timestamp: str, reason: DecisionReason = "error"
) -> Decision:
    """The decision returned when resolution could not run: the caller's defaults."""
    return Decision(
        decision_id=new_decision_id(),
        assignments=safe_defaults(defaults),
        metadata=DecisionMetadata(timestamp=timestamp, unit_key_value="", layers=(), reason=reason),
    )


def parse_resolve_response(response: httpx.Response) -> Mapping[str, Any]:
    """The JSON object of a successful resolve response; raises otherwise."""
    if not response.is_success:
        raise ResolveRequestError(f"resolve returned HTTP {response.status_code}")
    try:
        data = response.json()
    except ValueError as exc:
        raise ResolveRequestError("resolve response was not valid JSON") from exc
    if not isinstance(data, Mapping):
        raise ResolveRequestError("resolve returned a non-object payload")
    return data


def bundle_cache(options: TrafficalClientOptions) -> BundleFileCache | None:
    """The file cache for fetched bundles, when one applies.

    It applies in bundle mode with the built-in HTTP source. A custom
    ``config_source`` decides for itself where bundles come from, so the
    cache is neither read nor written then.
    """
    if (
        options.config_cache_path is None
        or options.evaluation_mode != "bundle"
        or options.config_source is not None
    ):
        return None
    return BundleFileCache(options.config_cache_path)


def initial_bundle(
    options: TrafficalClientOptions, reporter: ErrorReporter, cache: BundleFileCache | None
) -> ConfigBundle | None:
    """The bundle a client starts with: the cached one, else ``local_config``.

    The cache holds the last bundle this deployment fetched, which is newer
    than a bundle baked in at build time.
    """
    local = load_local_config(options, reporter)
    if cache is None:
        return local
    try:
        cached = cache.load()
    except InvalidBundleError as error:
        reporter.bundle_rejected("config.cache", error)
        return local
    except Exception as error:
        reporter.side_effect_error("config.cache", error)
        return local
    return cached if cached is not None else local


def plain_context(context: Context) -> Context:
    """``context`` with numeric scalars from numeric libraries as plain int/float.

    Resolution compares and hashes plain Python values. A value such as a
    fixed-width integer or a 32-bit float is not one, so it is converted here.
    The mapping is copied only when something has to change.
    """
    converted: dict[str, Any] | None = None
    for key, value in context.items():
        if value is None or isinstance(value, str | int | float | list | dict | tuple):
            continue
        if isinstance(value, numbers.Integral):
            plain: Any = int(value)
        elif isinstance(value, numbers.Real):
            plain = float(value)
        else:
            continue
        if converted is None:
            converted = dict(context)
        converted[key] = plain
    return context if converted is None else converted


def load_local_config(
    options: TrafficalClientOptions, reporter: ErrorReporter
) -> ConfigBundle | None:
    """The validated ``local_config`` bundle; None (and a report) when it is invalid."""
    if options.local_config is None:
        return None
    try:
        return coerce_bundle(options.local_config)
    except Exception as error:
        reporter.bundle_rejected("local_config", error)
        return None


def build_diagnostics(
    reporter: ErrorReporter,
    bundle: ConfigBundle | None,
    pipeline: EventPipeline | AsyncEventPipeline,
    options: TrafficalClientOptions,
) -> Diagnostics:
    return dataclasses.replace(
        reporter.counters(),
        has_bundle=bundle is not None,
        config_version=bundle.version if bundle is not None else None,
        events_dropped=pipeline.dropped_count,
        events_rejected=pipeline.rejected_count,
        event_queue_size=pipeline.queue_size,
        event_delivery_disabled=(not options.disable_cloud_events and pipeline.delivery_disabled),
    )


def resolve_request_body(
    context: Context, env: str, defaults: Mapping[str, ParameterValue]
) -> dict[str, Any]:
    body: dict[str, Any] = {"context": dict(context), "env": env}
    if defaults:
        body["parameters"] = list(defaults)
    return body


def resolve_headers(options: TrafficalClientOptions) -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {options.api_key}",
        "X-Org-Id": options.org_id,
        "X-Project-Id": options.project_id,
        "X-Env": options.env,
    }


def surviving_exposure_layers(
    decision: Decision, dedup: DecisionDeduplicator | None
) -> list[LayerMetadata]:
    """Newly-exposed, non-attributionOnly layers for an exposure event (S4).

    Filters out attributionOnly layers and skipped layers (bucket < 0, e.g. an
    S1 invalid override or a missing unit key — "record no exposure"). When
    ``dedup`` is provided, also drops matched-allocation layers already exposed for
    this unit in the current session and marks the survivors seen.
    """
    unit_key = decision.metadata.unit_key_value
    survivors: list[LayerMetadata] = []
    for layer in decision.metadata.layers:
        if layer.attribution_only:
            continue
        if layer.bucket < 0:
            # Skipped layer (S1 invalid override / missing unit key): record no
            # exposure for it.
            continue
        if dedup is not None and layer.policy_id and layer.allocation_name:
            key = exposure_dedup_key(unit_key, layer.policy_id, layer.allocation_name)
            if not dedup.check_and_mark(key):
                continue
        survivors.append(layer)
    return survivors


def build_exposure_event(
    decision: Decision,
    options: TrafficalClientOptions,
    timestamp: str,
    layers: list[LayerMetadata],
) -> Event | None:
    """One exposure event carrying only the surviving layers (S4); None if empty.

    ``layers`` is the pre-filtered set from :func:`surviving_exposure_layers`;
    when it is empty (all layers attributionOnly or already exposed) no event
    is emitted. Only ``layers[]`` is filtered: the event's ``assignments`` carry
    the FULL decision assignment map unchanged (matching the canonical 0.7.0
    shape / Node reference), NOT narrowed to the surviving layers' parameters.
    """
    unit_key = decision.metadata.unit_key_value
    if not unit_key or not layers:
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
        "assignments": dict(decision.assignments),
        "layers": [layer_to_wire(layer) for layer in layers],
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
    options: TrafficalClientOptions,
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


def _numeric(value: Any) -> float | int | None:
    """A finite number as int/float, else None.

    Accepts numeric scalars from numeric libraries as well as int and float.
    Booleans and non-finite values are not metric values.
    """
    number = finite_number(value)
    if number is not None:
        return number
    if isinstance(value, bool) or not isinstance(value, numbers.Real):
        return None
    if isinstance(value, numbers.Integral):
        return int(value)
    converted = float(value)
    return converted if math.isfinite(converted) else None


def _numeric_map(values: Mapping[str, Any] | None) -> dict[str, float | int] | None:
    """Keep only numeric entries of a values map; None when nothing numeric remains."""
    if not values:
        return None
    cleaned = {key: num for key, raw in values.items() if (num := _numeric(raw)) is not None}
    return cleaned or None


def build_track_event(
    event_name: str,
    options: TrafficalClientOptions,
    timestamp: str,
    properties: Mapping[str, Any] | None,
    decision_id: str | None,
    unit_key: str | None,
    attribution: list[dict[str, str]] | None,
    *,
    value: float | None = None,
    values: Mapping[str, float] | None = None,
    event_timestamp: str | None = None,
    user_id: str | None = None,
    anonymous_id: str | None = None,
    session_id: str | None = None,
) -> Event:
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
    numeric_value = _numeric(value)
    if numeric_value is not None:
        event["value"] = numeric_value
    numeric_values = _numeric_map(values)
    if numeric_values is not None:
        event["values"] = numeric_values
    if properties is not None:
        event["properties"] = dict(properties)
    if decision_id is not None:
        event["decisionId"] = decision_id
    if attribution:
        event["attribution"] = attribution
    if event_timestamp is not None:
        event["eventTimestamp"] = event_timestamp
    if user_id is not None:
        event["userId"] = user_id
    if anonymous_id is not None:
        event["anonymousId"] = anonymous_id
    if session_id is not None:
        event["sessionId"] = session_id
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

    def unit_key(self, decision_id: str | None) -> str | None:
        """The unit a cached decision was made for, or None."""
        if not decision_id:
            return None
        with self._lock:
            decision = self._decisions.get(decision_id)
        return decision.metadata.unit_key_value or None if decision is not None else None

    def handle_fork(self) -> None:
        """Re-arms the lock in a forked child (an inherited lock may be held)."""
        self._lock = threading.Lock()


class TrafficalClient:
    """Synchronous Traffical SDK client (bundle or server evaluation mode)."""

    def __init__(self, options: TrafficalClientOptions) -> None:
        self._options = options
        self._closed = False
        self._reporter = ErrorReporter(options.on_error)

        cache = bundle_cache(options)
        self._store = BundleStore(initial=initial_bundle(options, self._reporter, cache))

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
                    timeout=options.config_timeout_seconds,
                    transport=options.transport,
                    cache=cache,
                    on_cache_error=self._report_cache_error,
                )
                self._owns_source = True
            self._source = source
            interval = (
                options.refresh_interval_seconds
                if options.refresh_interval_seconds > 0
                else DEFAULT_INTERVAL_SECONDS
            )
            self._poller = ConfigPoller(
                source, self._store, interval=interval, reporter=self._reporter
            )
            if options.refresh_interval_seconds > 0:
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
                timeout=options.resolve_timeout_seconds, transport=options.transport
            )

        self._pipeline = EventPipeline(
            base_url=options.base_url,
            api_key=options.api_key,
            batch_size=options.batch_size,
            flush_interval=options.flush_interval_seconds,
            max_queue_size=options.max_event_queue_size,
            max_retries=options.event_max_retries,
            request_timeout=options.events_timeout_seconds,
            transport=options.transport,
            disable_cloud_events=options.disable_cloud_events,
            reporter=self._reporter,
        )
        self._decision_dedup = DecisionDeduplicator(
            ttl_seconds=options.decision_dedup_ttl_seconds,
            max_entries=options.dedup_max_entries,
        )
        self._exposure_dedup = (
            DecisionDeduplicator(
                ttl_seconds=options.exposure_session_ttl_seconds,
                max_entries=options.dedup_max_entries,
            )
            if options.deduplicate_exposures
            else None
        )
        self._decision_cache = DecisionCache()
        self._assignments = AssignmentLogEmitter(
            options.assignment_logger,
            deduplicate=options.deduplicate_assignment_logger,
            org_id=options.org_id,
            project_id=options.project_id,
            env=options.env,
            sdk_name=SDK_NAME,
            sdk_version=SDK_VERSION,
            reporter=self._reporter,
            dedup_max_entries=options.dedup_max_entries,
        )
        # Building an event is wasted work when nothing consumes it.
        self._events_wanted = not options.disable_cloud_events or options.event_logger is not None
        register_fork_aware(self._reporter)
        register_fork_aware(self._store)
        register_fork_aware(self._decision_dedup)
        if self._exposure_dedup is not None:
            register_fork_aware(self._exposure_dedup)
        register_fork_aware(self._decision_cache)
        register_fork_aware(self._assignments)
        register_fork_aware(self)

    @property
    def options(self) -> TrafficalClientOptions:
        return self._options

    @property
    def bundle(self) -> ConfigBundle | None:
        return self._store.bundle

    def get_diagnostics(self) -> Diagnostics:
        """Counters for contained errors, config refresh health and event delivery.

        Cheap enough to call from a health check or a metrics scrape. A
        non-zero ``consecutive_config_fetch_failures`` or ``has_bundle ==
        False`` means the client is serving stale values or caller defaults.
        """
        try:
            return build_diagnostics(
                self._reporter, self._store.bundle, self._pipeline, self._options
            )
        except Exception:
            return Diagnostics()

    def wait_for_ready(self, timeout: float | None = None) -> bool:
        """Waits for the first config bundle; True when one is available.

        Without a timeout this returns as soon as the first fetch attempt has
        finished, so it returns False instead of blocking when the config
        cannot be fetched (the client then serves caller defaults and keeps
        retrying in the background). With a timeout it waits for a bundle
        until the timeout elapses. Always True in server mode.
        """
        try:
            if self._options.evaluation_mode == "server":
                return True
            self._ensure_alive()
            return self._store.wait_for_ready(timeout)
        except Exception as error:
            self._reporter.side_effect_error("wait_for_ready", error)
            return False

    def refresh_config(self) -> bool:
        """Fetches the config now, on the calling thread; True when the fetch succeeded.

        A successful fetch either replaced the bundle or confirmed that the
        held one is current. On failure the held bundle stays in use and the
        background refresh carries on. Always True in server mode, which
        holds no bundle.
        """
        try:
            if self._closed:
                return False
            if self._poller is None:
                return True
            return self._poller.refresh()
        except Exception as error:
            self._reporter.side_effect_error("refresh_config", error)
            return False

    def get_params(
        self, context: Context, defaults: Mapping[str, ParameterValue]
    ) -> dict[str, ParameterValue]:
        """Resolved values for exactly the keys in ``defaults`` (fail-open)."""
        try:
            self._ensure_alive()
            context = plain_context(context)
            if self._options.evaluation_mode == "server":
                data = self._post_resolve(context, defaults)
                return overlay_assignments(defaults, data.get("assignments") or {})
            return resolve_parameters(self._store.bundle, context, defaults)
        except Exception as error:
            self._contain("get_params", error)
            return safe_defaults(defaults)

    def decide(self, context: Context, defaults: Mapping[str, ParameterValue]) -> Decision:
        """Full decision with tracking metadata (fail-open to defaults)."""
        timestamp = utc_now_iso()
        try:
            self._ensure_alive()
            start = time.monotonic()
            context = plain_context(context)
            if self._options.evaluation_mode == "server":
                decision = decision_from_resolve_response(
                    self._post_resolve(context, defaults), defaults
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
        except Exception as error:
            self._contain("decide", error)
            return fallback_decision(defaults, timestamp)
        if self._options.track_decisions and self._events_wanted:
            try:
                self._track_decision(decision, list(defaults), latency_ms)
            except Exception as error:
                self._reporter.side_effect_error("decide.track", error)
        try:
            self._assignments.emit(decision, "decision")
        except Exception as error:
            self._reporter.side_effect_error("decide.assignment_log", error, "assignment_log")
        return decision

    def track_exposure(self, decision: Decision) -> None:
        """Emits at most one exposure event for a decision (S4; fail-open).

        The event carries only newly-exposed, non-attributionOnly layers;
        session-deduped layers are suppressed and no event is emitted when
        nothing survives filtering.
        """
        try:
            self._assignments.emit(decision, "exposure")
        except Exception as error:
            self._reporter.side_effect_error(
                "track_exposure.assignment_log", error, "assignment_log"
            )
        if not self._events_wanted:
            return
        try:
            layers = surviving_exposure_layers(decision, self._exposure_dedup)
            event = build_exposure_event(decision, self._options, utc_now_iso(), layers)
            if event is not None:
                self._dispatch(event)
        except Exception as error:
            self._reporter.side_effect_error("track_exposure", error)

    def assignment_entries(
        self, decision: Decision, entry_type: AssignmentType = "decision"
    ) -> list[AssignmentLogEntry]:
        """The assignment rows of a decision, one per matched layer.

        Use this to carry the rows out of the process yourself, for example in
        an API response whose receiver logs them. Nothing is deduplicated and
        ``assignment_logger`` is not called. ``entry.to_row()`` gives the flat
        row. Returns an empty list when the decision has no unit key or no
        matched layer.
        """
        try:
            return self._assignments.entries(decision, entry_type)
        except Exception as error:
            self._reporter.side_effect_error("assignment_entries", error)
            return []

    def track(
        self,
        event_name: str,
        properties: Mapping[str, Any] | None = None,
        *,
        decision_id: str | None = None,
        unit_key: str | None = None,
        value: float | None = None,
        values: Mapping[str, float] | None = None,
        event_timestamp: str | None = None,
        user_id: str | None = None,
        anonymous_id: str | None = None,
        session_id: str | None = None,
    ) -> None:
        """Tracks a user event, auto-attributing from a cached decision (fail-open).

        ``value``/``values`` carry primary and multi-objective numeric metrics;
        ``event_timestamp`` records the original time for delayed events;
        ``user_id``/``anonymous_id``/``session_id`` are optional identity fields.
        Without ``unit_key`` the unit of the decision named by ``decision_id``
        is used, when that decision is still cached.
        """
        if not self._events_wanted:
            return
        try:
            unit_key = unit_key or self._decision_cache.unit_key(decision_id)
            if not unit_key:
                self._reporter.warn(
                    "track",
                    "event has no unit key and cannot be attributed; pass unit_key "
                    "or the decision_id of a recent decision",
                )
            event = build_track_event(
                event_name,
                self._options,
                utc_now_iso(),
                properties,
                decision_id,
                unit_key,
                self._decision_cache.attribution(decision_id),
                value=value,
                values=values,
                event_timestamp=event_timestamp,
                user_id=user_id,
                anonymous_id=anonymous_id,
                session_id=session_id,
            )
            self._dispatch(event)
        except Exception as error:
            self._reporter.side_effect_error("track", error)

    def flush_events(self, timeout: float | None = None) -> bool:
        """Blocking flush; True if the event queue drained within the timeout."""
        try:
            return self._pipeline.flush(timeout)
        except Exception as error:
            self._reporter.side_effect_error("flush_events", error)
            return False

    def close(self, timeout: float | None = None) -> None:
        """Flushes events and releases all background resources (idempotent).

        The whole call takes at most ``timeout`` seconds, or
        ``close_timeout_seconds`` from the options when no timeout is given.
        Events that could not be delivered in that time are dropped.
        """
        if self._closed:
            return
        self._closed = True
        budget = self._options.close_timeout_seconds if timeout is None else timeout
        deadline = time.monotonic() + max(budget, 0.0)
        try:
            # Stop the refresh loop without waiting for it, then spend the
            # budget on delivering events.
            if self._poller is not None:
                self._poller.stop(timeout=0.0)
            self._pipeline.close(max(0.0, deadline - time.monotonic()))
            join_seconds = min(POLLER_JOIN_SECONDS, max(0.0, deadline - time.monotonic()))
            if self._poller is not None:
                self._poller.stop(timeout=join_seconds)
            if self._oneshot_thread is not None:
                self._oneshot_thread.join(timeout=join_seconds)
                self._oneshot_thread = None
            if self._owns_source and isinstance(self._source, HTTPConfigSource):
                self._source.close()
            if self._resolve_client is not None:
                self._resolve_client.close()
        except Exception as error:
            self._reporter.side_effect_error("close", error)

    def handle_fork(self) -> None:
        """Opens a fresh resolve client in a forked child (server mode).

        The inherited client shares its connections with the parent process,
        so it is abandoned without being closed.
        """
        if self._resolve_client is not None:
            self._resolve_client = httpx.Client(
                timeout=self._options.resolve_timeout_seconds, transport=self._options.transport
            )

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

    def _report_cache_error(self, error: Exception) -> None:
        self._reporter.side_effect_error("config.cache", error)

    def _contain(self, tag: str, error: Exception) -> None:
        self._reporter.resolution_error(tag, error, expected=isinstance(error, ResolveRequestError))

    def _post_resolve(
        self, context: Context, defaults: Mapping[str, ParameterValue]
    ) -> Mapping[str, Any]:
        client = self._resolve_client
        if client is None:
            raise ResolveRequestError("resolve client is not available")
        url = f"{self._options.base_url.rstrip('/')}{RESOLVE_PATH}"
        try:
            response = client.post(
                url,
                json=resolve_request_body(context, self._options.env, defaults),
                headers=resolve_headers(self._options),
            )
        except httpx.HTTPError as exc:
            raise ResolveRequestError(f"resolve request failed: {type(exc).__name__}") from exc
        return parse_resolve_response(response)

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
            self._dispatch(event)

    def _dispatch(self, event: Event) -> None:
        """Hands a built event to ``event_logger`` and to cloud delivery."""
        event_logger = self._options.event_logger
        if event_logger is not None:
            try:
                # A scrubbed copy: safe to serialize and safe for the logger to change.
                event_logger(json_safe(event))
            except Exception as error:
                self._reporter.side_effect_error("event_logger", error, "event_log")
        self._pipeline.emit(event)
