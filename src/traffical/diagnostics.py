"""Contained-error reporting and diagnostics counters.

The SDK never raises into application code, so every failure it contains is
recorded here instead: counted, kept as ``last_error``, logged, and passed to
the optional ``on_error`` callback. Logging and the callback are rate limited
per ``tag`` and exception type, so a failure on a hot path produces one report
per interval rather than one per call.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

logger = logging.getLogger("traffical")

ErrorCallback = Callable[[str, Exception], None]
SideEffectKind = Literal["assignment_log", "event_log", "other"]

DEFAULT_REPEAT_INTERVAL_SECONDS = 300.0
MAX_TRACKED_ERROR_KEYS = 256


@dataclass(frozen=True)
class ErrorInfo:
    """The most recent contained error: where it happened and what it was."""

    tag: str
    name: str
    message: str


@dataclass(frozen=True)
class Diagnostics:
    """Point-in-time counters for degradation that is otherwise invisible.

    Counters are monotonic for the lifetime of the client. ``has_bundle`` and
    ``config_version`` describe the bundle currently used for resolution;
    ``consecutive_config_fetch_failures`` is non-zero while config refresh is
    failing. ``events_dropped`` counts events evicted from the bounded queue,
    ``events_rejected`` those the endpoint refused permanently or that could
    not be serialized.
    """

    resolution_errors: int = 0
    dropped_assignment_logs: int = 0
    dropped_event_logs: int = 0
    rejected_bundles: int = 0
    side_effect_errors: int = 0
    config_fetch_failures: int = 0
    consecutive_config_fetch_failures: int = 0
    has_bundle: bool = False
    config_version: str | None = None
    events_dropped: int = 0
    events_rejected: int = 0
    event_queue_size: int = 0
    event_delivery_disabled: bool = False
    last_error: ErrorInfo | None = None


@dataclass
class _Counters:
    resolution_errors: int = 0
    dropped_assignment_logs: int = 0
    dropped_event_logs: int = 0
    rejected_bundles: int = 0
    side_effect_errors: int = 0
    config_fetch_failures: int = 0
    consecutive_config_fetch_failures: int = 0
    last_error: ErrorInfo | None = None


class ErrorReporter:
    """Thread-safe sink for every error the SDK contains."""

    def __init__(
        self,
        on_error: ErrorCallback | None = None,
        *,
        repeat_interval_seconds: float = DEFAULT_REPEAT_INTERVAL_SECONDS,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._on_error = on_error
        self._repeat_interval = repeat_interval_seconds
        self._clock: Callable[[], float] = clock if clock is not None else time.monotonic
        self._lock = threading.Lock()
        self._counters = _Counters()
        # key -> (time of the last report, occurrences suppressed since then)
        self._reported: OrderedDict[str, tuple[float, int]] = OrderedDict()
        self._in_callback = threading.local()

    def resolution_error(self, tag: str, error: Exception, *, expected: bool = False) -> None:
        """A decide/get_params call failed and returned the caller's defaults.

        ``expected`` marks an operational failure (the resolve endpoint is
        unreachable) rather than a defect; it is reported without a traceback.
        """
        with self._lock:
            self._counters.resolution_errors += 1
        self._report(tag, error, with_traceback=not expected, key_on_message=expected)

    def side_effect_error(self, tag: str, error: Exception, kind: SideEffectKind = "other") -> None:
        """A side effect (customer callback, delivery, shutdown) failed."""
        with self._lock:
            if kind == "assignment_log":
                self._counters.dropped_assignment_logs += 1
            elif kind == "event_log":
                self._counters.dropped_event_logs += 1
            else:
                self._counters.side_effect_errors += 1
        self._report(tag, error, with_traceback=True)

    def bundle_rejected(self, tag: str, error: Exception) -> None:
        """A config bundle failed validation at an ingestion point."""
        with self._lock:
            self._counters.rejected_bundles += 1
        self._report(tag, error, with_traceback=False)

    def config_fetch_failed(self, error: Exception, *, bundle_rejected: bool = False) -> None:
        """A config fetch failed; the last-good bundle (if any) stays in use.

        ``bundle_rejected`` marks a fetch that returned a payload which failed
        validation, as opposed to one that returned nothing usable at all.
        """
        with self._lock:
            self._counters.config_fetch_failures += 1
            self._counters.consecutive_config_fetch_failures += 1
            if bundle_rejected:
                self._counters.rejected_bundles += 1
        # Fetch errors have few distinct messages (a status code, a transport
        # error), so a change of cause is reported without waiting out the
        # interval of the previous one.
        self._report("config.fetch", error, with_traceback=False, key_on_message=True)

    def config_fetch_succeeded(self) -> None:
        with self._lock:
            failures = self._counters.consecutive_config_fetch_failures
            self._counters.consecutive_config_fetch_failures = 0
        if failures:
            logger.info("Traffical config refresh recovered after %d failed attempts", failures)

    def warn(self, tag: str, message: str) -> None:
        """A rate-limited warning that is not tied to an exception."""
        suppressed = self._should_report(f"{tag}:{message}")
        if suppressed is not None:
            logger.warning("Traffical %s: %s%s", tag, message, _repeat_suffix(suppressed))

    def counters(self) -> Diagnostics:
        """Snapshot of the error counters (the client adds bundle and event state)."""
        with self._lock:
            c = self._counters
            return Diagnostics(
                resolution_errors=c.resolution_errors,
                dropped_assignment_logs=c.dropped_assignment_logs,
                dropped_event_logs=c.dropped_event_logs,
                rejected_bundles=c.rejected_bundles,
                side_effect_errors=c.side_effect_errors,
                config_fetch_failures=c.config_fetch_failures,
                consecutive_config_fetch_failures=c.consecutive_config_fetch_failures,
                last_error=c.last_error,
            )

    def handle_fork(self) -> None:
        """Re-arms the lock in a forked child (an inherited lock may be held)."""
        self._lock = threading.Lock()
        self._in_callback = threading.local()

    def _should_report(self, key: str) -> int | None:
        """Occurrences suppressed since the last report when ``key`` is due; else None."""
        now = self._clock()
        with self._lock:
            entry = self._reported.get(key)
            if entry is not None and now - entry[0] < self._repeat_interval:
                self._reported[key] = (entry[0], entry[1] + 1)
                return None
            self._reported[key] = (now, 0)
            self._reported.move_to_end(key)
            while len(self._reported) > MAX_TRACKED_ERROR_KEYS:
                self._reported.popitem(last=False)
            return entry[1] if entry is not None else 0

    def _report(
        self, tag: str, error: Exception, *, with_traceback: bool, key_on_message: bool = False
    ) -> None:
        name = type(error).__name__
        info = ErrorInfo(tag=tag, name=name, message=_safe_message(error))
        with self._lock:
            self._counters.last_error = info
        # Keyed on the exception type by default: messages on the resolution
        # path can embed request values, which would defeat the rate limit.
        key = f"{tag}:{name}:{info.message}" if key_on_message else f"{tag}:{name}"
        suppressed = self._should_report(key)
        if suppressed is None:
            return
        logger.warning(
            "Traffical contained an error in %s: %s: %s%s",
            tag,
            name,
            info.message,
            _repeat_suffix(suppressed),
            exc_info=error if with_traceback else None,
        )
        callback = self._on_error
        if callback is None or getattr(self._in_callback, "active", False):
            return
        self._in_callback.active = True
        try:
            callback(tag, error)
        except Exception:
            # The error callback is itself a side effect; it must not raise.
            with self._lock:
                self._counters.side_effect_errors += 1
        finally:
            self._in_callback.active = False


def _repeat_suffix(suppressed: int) -> str:
    return f" ({suppressed} more since the last report)" if suppressed else ""


def _safe_message(error: Exception) -> str:
    try:
        return str(error)
    except Exception:
        return "<unprintable error>"
