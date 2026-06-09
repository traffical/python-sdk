"""EventFlusher/EventPipeline HTTP behavior against an httpx MockTransport."""

import datetime
import json
import logging
import threading
import time
from typing import Any

import httpx

from traffical.events import EventPipeline


class RecordingHandler:
    def __init__(self, statuses: list[int] | None = None) -> None:
        self.requests: list[httpx.Request] = []
        self.bodies: list[dict[str, Any]] = []
        self.received = threading.Event()
        self._statuses = list(statuses or [])

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        self.bodies.append(json.loads(request.content))
        status = self._statuses.pop(0) if self._statuses else 200
        self.received.set()
        return httpx.Response(status, json={"accepted": True})


def make_pipeline(handler: RecordingHandler, **overrides: Any) -> EventPipeline:
    options: dict[str, Any] = {
        "base_url": "https://events.traffical.test",
        "api_key": "key-1",
        "flush_interval": 60.0,
        "backoff_base": 0.01,
        "register_atexit": False,
        "transport": httpx.MockTransport(handler),
    }
    options.update(overrides)
    return EventPipeline(**options)


def track_event(name: str) -> dict[str, Any]:
    return {"type": "track", "event": name, "unitKey": "user-1"}


def test_batch_size_triggers_background_flush() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler, batch_size=3)
    try:
        for i in range(3):
            pipeline.emit(track_event(f"e{i}"))
        assert handler.received.wait(2.0)
    finally:
        pipeline.close()
    assert [e["event"] for e in handler.bodies[0]["events"]] == ["e0", "e1", "e2"]


def test_interval_triggers_background_flush() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler, batch_size=100, flush_interval=0.05)
    try:
        pipeline.emit(track_event("solo"))
        assert handler.received.wait(2.0)
    finally:
        pipeline.close()
    assert handler.bodies[0]["events"][0]["event"] == "solo"


def test_flush_sends_plain_json_body_matching_reference_sdks() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler, batch_size=100)
    pipeline.emit(track_event("purchase"))
    assert pipeline.flush(timeout=2.0) is True
    pipeline.close()

    request = handler.requests[0]
    assert request.url.path == "/v1/events/batch"
    assert request.headers["content-type"] == "application/json"
    assert request.headers["authorization"] == "Bearer key-1"
    assert "content-encoding" not in request.headers
    assert "idempotency-key" not in request.headers

    assert json.loads(request.content) == {"events": [track_event("purchase")]}
    assert handler.bodies[0] == {"events": [track_event("purchase")]}


def test_retry_with_backoff_resends_same_body() -> None:
    handler = RecordingHandler(statuses=[500, 503, 200])
    pipeline = make_pipeline(handler, batch_size=100, max_retries=3)
    pipeline.emit(track_event("retry-me"))
    assert pipeline.flush(timeout=5.0) is True
    pipeline.close()

    assert len(handler.requests) == 3
    assert all(body == {"events": [track_event("retry-me")]} for body in handler.bodies)


def test_unserializable_event_does_not_kill_flusher_thread() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler, batch_size=1, flush_interval=0.05)
    try:
        pipeline.emit(
            {
                "type": "track",
                "event": "with-datetime",
                "unitKey": "user-1",
                "properties": {"when": datetime.datetime(2026, 6, 9, 12, 0, 0)},
            }
        )
        assert handler.received.wait(2.0)
        handler.received.clear()
        pipeline.emit(track_event("after-bad-event"))
        assert handler.received.wait(2.0)
        assert pipeline.flush(timeout=2.0) is True
    finally:
        pipeline.close()

    sent = [e for body in handler.bodies for e in body["events"]]
    assert [e["event"] for e in sent] == ["with-datetime", "after-bad-event"]
    assert sent[0]["properties"]["when"] == "2026-06-09 12:00:00"


def test_flusher_thread_survives_unexpected_drain_errors() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler, batch_size=1, flush_interval=0.01)
    flusher = pipeline._flusher
    assert flusher is not None
    original = flusher._drain_locked
    calls = {"n": 0}

    def explode_once(deadline: float | None) -> bool:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("boom")
        return original(deadline)

    flusher._drain_locked = explode_once  # type: ignore[method-assign]
    try:
        deadline = time.monotonic() + 2.0
        while calls["n"] < 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert calls["n"] >= 1
        assert flusher._thread is not None and flusher._thread.is_alive()
        pipeline.emit(track_event("after-crash"))
        assert handler.received.wait(2.0)
    finally:
        pipeline.close()
    assert handler.bodies[-1]["events"][0]["event"] == "after-crash"


def test_emit_restarts_flusher_after_fork() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler, batch_size=1)
    flusher = pipeline._flusher
    assert flusher is not None
    try:
        flusher.handle_fork()
        assert flusher._thread is None
        pipeline.emit(track_event("post-fork"))
        assert flusher._thread is not None and flusher._thread.is_alive()
        assert handler.received.wait(2.0)
    finally:
        pipeline.close()
    assert handler.bodies[0]["events"][0]["event"] == "post-fork"


def test_retries_exhausted_requeues_events() -> None:
    handler = RecordingHandler(statuses=[500] * 10)
    pipeline = make_pipeline(handler, batch_size=100, max_retries=1)
    pipeline.emit(track_event("a"))
    pipeline.emit(track_event("b"))
    assert pipeline.flush(timeout=5.0) is False
    assert len(handler.requests) == 2
    assert pipeline.queue_size == 2


def test_401_disables_delivery_with_one_loud_log(caplog: Any) -> None:
    handler = RecordingHandler(statuses=[401])
    pipeline = make_pipeline(handler, batch_size=100)
    pipeline.emit(track_event("first"))
    with caplog.at_level(logging.ERROR, logger="traffical.events"):
        assert pipeline.flush(timeout=2.0) is True
        pipeline.emit(track_event("after-disable"))
        assert pipeline.flush(timeout=2.0) is True
    pipeline.close()

    assert pipeline.delivery_disabled is True
    assert pipeline.queue_size == 0
    assert len(handler.requests) == 1
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert "401" in errors[0].getMessage()


def test_non_retryable_4xx_drops_batch() -> None:
    handler = RecordingHandler(statuses=[400])
    pipeline = make_pipeline(handler, batch_size=100)
    pipeline.emit(track_event("bad"))
    assert pipeline.flush(timeout=2.0) is True
    pipeline.close()
    assert len(handler.requests) == 1
    assert pipeline.queue_size == 0
    assert pipeline.delivery_disabled is False


def test_queue_bounding_drops_oldest_and_counts() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler, batch_size=100, max_queue_size=2)
    for i in range(5):
        pipeline.emit(track_event(f"e{i}"))
    assert pipeline.queue_size == 2
    assert pipeline.dropped_count == 3
    assert pipeline.flush(timeout=2.0) is True
    pipeline.close()
    assert [e["event"] for e in handler.bodies[0]["events"]] == ["e3", "e4"]


def test_flush_timeout_returns_false_when_server_keeps_failing() -> None:
    handler = RecordingHandler(statuses=[500] * 20)
    pipeline = make_pipeline(handler, batch_size=100, max_retries=10, backoff_base=0.2)
    pipeline.emit(track_event("stuck"))
    assert pipeline.flush(timeout=0.05) is False
    assert pipeline.queue_size == 1
    pipeline.close(timeout=0.05)


def test_close_flushes_pending_events() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler, batch_size=100)
    pipeline.emit(track_event("pending"))
    pipeline.close(timeout=2.0)
    assert len(handler.requests) == 1
    assert handler.bodies[0]["events"][0]["event"] == "pending"
