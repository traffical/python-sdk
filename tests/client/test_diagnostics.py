"""ErrorReporter: counters, rate-limited reporting and the on_error callback."""

from __future__ import annotations

import logging

import pytest

from traffical.diagnostics import MAX_TRACKED_ERROR_KEYS, ErrorReporter


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_counters_start_at_zero() -> None:
    diagnostics = ErrorReporter().counters()
    assert diagnostics.resolution_errors == 0
    assert diagnostics.dropped_assignment_logs == 0
    assert diagnostics.rejected_bundles == 0
    assert diagnostics.side_effect_errors == 0
    assert diagnostics.config_fetch_failures == 0
    assert diagnostics.last_error is None


def test_each_kind_of_error_has_its_own_counter() -> None:
    reporter = ErrorReporter()
    reporter.resolution_error("decide", ValueError("a"))
    reporter.side_effect_error("track", ValueError("b"))
    reporter.side_effect_error("assignment_logger", ValueError("c"), "assignment_log")
    reporter.bundle_rejected("local_config", ValueError("d"))
    reporter.config_fetch_failed(RuntimeError("e"))
    reporter.config_fetch_failed(RuntimeError("f"), bundle_rejected=True)

    diagnostics = reporter.counters()
    assert diagnostics.resolution_errors == 1
    assert diagnostics.side_effect_errors == 1
    assert diagnostics.dropped_assignment_logs == 1
    assert diagnostics.rejected_bundles == 2
    assert diagnostics.config_fetch_failures == 2
    assert diagnostics.consecutive_config_fetch_failures == 2
    assert diagnostics.last_error is not None
    assert (diagnostics.last_error.tag, diagnostics.last_error.name) == (
        "config.fetch",
        "RuntimeError",
    )
    assert diagnostics.last_error.message == "f"


def test_fetch_success_resets_only_the_consecutive_counter() -> None:
    reporter = ErrorReporter()
    reporter.config_fetch_failed(RuntimeError("down"))
    reporter.config_fetch_succeeded()
    diagnostics = reporter.counters()
    assert diagnostics.config_fetch_failures == 1
    assert diagnostics.consecutive_config_fetch_failures == 0


def test_repeated_errors_are_logged_once_per_interval(caplog: pytest.LogCaptureFixture) -> None:
    clock = Clock()
    reporter = ErrorReporter(repeat_interval_seconds=60.0, clock=clock)
    with caplog.at_level(logging.WARNING, logger="traffical"):
        for index in range(1000):
            reporter.resolution_error("decide", KeyError(f"user-{index}"))
        assert len(caplog.records) == 1

        clock.now = 61.0
        reporter.resolution_error("decide", KeyError("later"))
        assert len(caplog.records) == 2
        assert "999 more since the last report" in caplog.records[1].getMessage()

    assert reporter.counters().resolution_errors == 1001


def test_distinct_failures_are_reported_separately(caplog: pytest.LogCaptureFixture) -> None:
    reporter = ErrorReporter()
    with caplog.at_level(logging.WARNING, logger="traffical"):
        reporter.resolution_error("decide", KeyError("x"))
        reporter.resolution_error("decide", TypeError("x"))
        reporter.resolution_error("get_params", KeyError("x"))
        reporter.config_fetch_failed(RuntimeError("HTTP 500"))
        reporter.config_fetch_failed(RuntimeError("HTTP 401"))
    assert len(caplog.records) == 5


def test_on_error_receives_tag_and_exception_at_the_same_rate() -> None:
    seen: list[tuple[str, Exception]] = []
    reporter = ErrorReporter(lambda tag, error: seen.append((tag, error)))
    error = ValueError("boom")
    for _ in range(50):
        reporter.side_effect_error("track", error)
    assert seen == [("track", error)]


def test_a_raising_on_error_callback_is_contained() -> None:
    def callback(tag: str, error: Exception) -> None:
        raise RuntimeError("callback failed")

    reporter = ErrorReporter(callback)
    reporter.resolution_error("decide", ValueError("boom"))
    diagnostics = reporter.counters()
    assert diagnostics.resolution_errors == 1
    assert diagnostics.side_effect_errors == 1


def test_on_error_that_reports_again_does_not_recurse() -> None:
    calls = 0
    reporter: ErrorReporter

    def callback(tag: str, error: Exception) -> None:
        nonlocal calls
        calls += 1
        reporter.side_effect_error(f"nested-{calls}", RuntimeError("again"))

    reporter = ErrorReporter(callback)
    reporter.resolution_error("decide", ValueError("boom"))
    assert calls == 1


def test_unprintable_error_is_still_reported() -> None:
    class Unprintable(Exception):
        def __str__(self) -> str:
            raise RuntimeError("no message")

    reporter = ErrorReporter()
    reporter.resolution_error("decide", Unprintable())
    last_error = reporter.counters().last_error
    assert last_error is not None
    assert last_error.message == "<unprintable error>"


def test_tracked_keys_are_bounded() -> None:
    reporter = ErrorReporter()
    for index in range(MAX_TRACKED_ERROR_KEYS * 3):
        reporter.config_fetch_failed(RuntimeError(f"failure {index}"))
    assert len(reporter._reported) == MAX_TRACKED_ERROR_KEYS


def test_warn_is_rate_limited(caplog: pytest.LogCaptureFixture) -> None:
    reporter = ErrorReporter()
    with caplog.at_level(logging.WARNING, logger="traffical"):
        for _ in range(20):
            reporter.warn("events.delivery", "batch failed")
    assert len(caplog.records) == 1


def test_handle_fork_keeps_counters() -> None:
    reporter = ErrorReporter()
    reporter.resolution_error("decide", ValueError("boom"))
    reporter.handle_fork()
    reporter.resolution_error("decide", ValueError("boom"))
    assert reporter.counters().resolution_errors == 2
