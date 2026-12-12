"""Asyncio Traffical client: same surface as TrafficalClient with async methods.

Evaluation is pure CPU, so there is no global evaluation lock; only config
delivery and event flushing run as asyncio tasks. The background poller is
started lazily on the first async call (or via ``async with`` / ``start()``)
because task creation needs a running event loop.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping
from types import TracebackType
from typing import Any

import httpx

from traffical._fork import register_fork_aware
from traffical.client import (
    RESOLVE_PATH,
    DecisionCache,
    ResolveRequestError,
    build_decision_event,
    build_diagnostics,
    build_exposure_event,
    build_track_event,
    bundle_cache,
    decision_from_resolve_response,
    fallback_decision,
    initial_bundle,
    overlay_assignments,
    parse_resolve_response,
    plain_context,
    resolve_headers,
    resolve_request_body,
    safe_defaults,
    surviving_exposure_layers,
    utc_now_iso,
)
from traffical.config.poller import DEFAULT_INTERVAL_SECONDS, AsyncConfigPoller
from traffical.config.readiness import AsyncBundleStore
from traffical.config.source import ConfigSource, HTTPConfigSource
from traffical.diagnostics import Diagnostics, ErrorReporter
from traffical.engine.ids import new_decision_id
from traffical.engine.resolution import decide as engine_decide
from traffical.engine.resolution import resolve_parameters
from traffical.engine.types import ConfigBundle, Context, Decision, ParameterValue
from traffical.events.assignments import AssignmentLogEmitter, AssignmentLogEntry, AssignmentType
from traffical.events.dedup import (
    DecisionDeduplicator,
    decision_dedup_key,
    hash_assignments,
)
from traffical.events.jsonsafe import json_safe
from traffical.events.logger import AsyncEventPipeline
from traffical.events.queue import Event
from traffical.options import SDK_NAME, SDK_VERSION, TrafficalClientOptions


class AsyncTrafficalClient:
    """Asyncio Traffical SDK client (bundle or server evaluation mode)."""

    def __init__(self, options: TrafficalClientOptions) -> None:
        self._options = options
        self._closed = False
        self._started = False
        self._reporter = ErrorReporter(options.on_error)

        cache = bundle_cache(options)
        self._store = AsyncBundleStore(initial=initial_bundle(options, self._reporter, cache))

        self._source: ConfigSource | None = None
        self._owns_source = False
        self._poller: AsyncConfigPoller | None = None
        self._oneshot_task: asyncio.Task[float] | None = None
        self._resolve_client: httpx.AsyncClient | None = None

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
            self._poller = AsyncConfigPoller(
                source, self._store, interval=interval, reporter=self._reporter
            )
        else:
            self._resolve_client = httpx.AsyncClient(
                timeout=options.resolve_timeout_seconds, transport=options.async_transport
            )

        self._pipeline = AsyncEventPipeline(
            base_url=options.base_url,
            api_key=options.api_key,
            batch_size=options.batch_size,
            flush_interval=options.flush_interval_seconds,
            max_queue_size=options.max_event_queue_size,
            max_retries=options.event_max_retries,
            request_timeout=options.events_timeout_seconds,
            transport=options.async_transport,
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
        # Locks held by another thread at fork time would never be released in
        # the child, so they are re-armed there.
        register_fork_aware(self._reporter)
        register_fork_aware(self._decision_dedup)
        if self._exposure_dedup is not None:
            register_fork_aware(self._exposure_dedup)
        register_fork_aware(self._decision_cache)
        register_fork_aware(self._assignments)

    @property
    def options(self) -> TrafficalClientOptions:
        return self._options

    @property
    def bundle(self) -> ConfigBundle | None:
        return self._store.bundle

    def start(self) -> None:
        """Starts background config delivery; requires a running event loop."""
        if self._closed or self._poller is None:
            return
        self._started = True
        if self._options.refresh_interval_seconds > 0:
            self._poller.start()
        elif self._oneshot_task is None:
            self._oneshot_task = asyncio.get_running_loop().create_task(self._poller.poll_once())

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

    async def wait_for_ready(self, timeout: float | None = None) -> bool:
        """Waits for the first config bundle; True when one is available.

        Without a timeout this returns as soon as the first fetch attempt has
        finished, so it returns False instead of waiting forever when the
        config cannot be fetched (the client then serves caller defaults and
        keeps retrying in the background). With a timeout it waits for a
        bundle until the timeout elapses. Always True in server mode.
        """
        try:
            if self._options.evaluation_mode == "server":
                return True
            self._ensure_alive()
            return await self._store.wait_for_ready(timeout)
        except Exception as error:
            self._reporter.side_effect_error("wait_for_ready", error)
            return False

    async def refresh_config(self) -> bool:
        """Fetches the config now; True when the fetch succeeded.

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
            self._ensure_alive()
            return await self._poller.refresh()
        except Exception as error:
            self._reporter.side_effect_error("refresh_config", error)
            return False

    async def get_params(
        self, context: Context, defaults: Mapping[str, ParameterValue]
    ) -> dict[str, ParameterValue]:
        """Resolved values for exactly the keys in ``defaults`` (fail-open)."""
        try:
            self._ensure_alive()
            context = plain_context(context)
            if self._options.evaluation_mode == "server":
                data = await self._post_resolve(context, defaults)
                return overlay_assignments(defaults, data.get("assignments") or {})
            return resolve_parameters(self._store.bundle, context, defaults)
        except Exception as error:
            self._contain("get_params", error)
            return safe_defaults(defaults)

    async def decide(self, context: Context, defaults: Mapping[str, ParameterValue]) -> Decision:
        """Full decision with tracking metadata (fail-open to defaults)."""
        timestamp = utc_now_iso()
        try:
            self._ensure_alive()
            start = time.monotonic()
            context = plain_context(context)
            if self._options.evaluation_mode == "server":
                decision = decision_from_resolve_response(
                    await self._post_resolve(context, defaults), defaults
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

    async def flush_events(self, timeout: float | None = None) -> bool:
        """Flushes pending events; True if the queue drained within the timeout."""
        try:
            return await self._pipeline.flush(timeout)
        except Exception as error:
            self._reporter.side_effect_error("flush_events", error)
            return False

    async def close(self, timeout: float | None = None) -> None:
        """Flushes events and releases all background resources (idempotent).

        The flush takes at most ``timeout`` seconds, or
        ``close_timeout_seconds`` from the options when no timeout is given.
        Events that could not be delivered in that time are dropped.
        """
        if self._closed:
            return
        self._closed = True
        budget = self._options.close_timeout_seconds if timeout is None else timeout
        try:
            if self._poller is not None:
                await self._poller.stop()
            if self._oneshot_task is not None and not self._oneshot_task.done():
                self._oneshot_task.cancel()
            if self._owns_source and isinstance(self._source, HTTPConfigSource):
                self._source.close()
            if self._resolve_client is not None:
                await self._resolve_client.aclose()
            await self._pipeline.close(max(budget, 0.0))
        except Exception as error:
            self._reporter.side_effect_error("close", error)

    async def __aenter__(self) -> AsyncTrafficalClient:
        self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    def _ensure_alive(self) -> None:
        if self._poller is None or self._closed:
            return
        if not self._started:
            self.start()
            return
        self._poller.ensure_alive()

    def _report_cache_error(self, error: Exception) -> None:
        self._reporter.side_effect_error("config.cache", error)

    def _contain(self, tag: str, error: Exception) -> None:
        self._reporter.resolution_error(tag, error, expected=isinstance(error, ResolveRequestError))

    async def _post_resolve(
        self, context: Context, defaults: Mapping[str, ParameterValue]
    ) -> Mapping[str, Any]:
        client = self._resolve_client
        if client is None:
            raise ResolveRequestError("resolve client is not available")
        url = f"{self._options.base_url.rstrip('/')}{RESOLVE_PATH}"
        try:
            response = await client.post(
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
