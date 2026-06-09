"""EventPipeline seam behavior: disable_cloud_events, atexit, GC collectability."""

import atexit
import gc
import json
import threading
import time
import weakref
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from traffical.events import EventPipeline


class RecordingHandler:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.bodies: list[dict[str, Any]] = []
        self.received = threading.Event()

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        self.bodies.append(json.loads(request.content))
        self.received.set()
        return httpx.Response(200, json={"accepted": True})


def make_pipeline(handler: RecordingHandler, **overrides: Any) -> EventPipeline:
    options: dict[str, Any] = {
        "base_url": "https://events.traffical.test",
        "api_key": "key-1",
        "flush_interval": 60.0,
        "batch_size": 100,
        "register_atexit": False,
        "transport": httpx.MockTransport(handler),
    }
    options.update(overrides)
    return EventPipeline(**options)


def exposure_event() -> dict[str, Any]:
    return {"type": "exposure", "unitKey": "user-1", "assignments": {"p": 1}, "layers": []}


def test_disable_cloud_events_short_circuits_http() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler, disable_cloud_events=True)
    pipeline.emit(exposure_event())
    assert pipeline.flush(timeout=1.0) is True
    pipeline.close()

    assert handler.requests == []
    assert pipeline.queue_size == 0
    assert pipeline.delivery_disabled is True


def test_all_event_types_are_delivered() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler)
    pipeline.emit(exposure_event())
    pipeline.emit({"type": "decision", "unitKey": "user-1", "assignments": {}, "layers": []})
    pipeline.emit({"type": "track", "event": "purchase", "unitKey": "user-1"})
    pipeline.close()

    sent = [e for body in handler.bodies for e in body["events"]]
    assert [e["type"] for e in sent] == ["exposure", "decision", "track"]


def test_atexit_hook_flushes_queued_events(monkeypatch: pytest.MonkeyPatch) -> None:
    registered: list[Callable[[], None]] = []
    unregistered: list[Callable[[], None]] = []

    def fake_register(func: Callable[[], None]) -> Callable[[], None]:
        registered.append(func)
        return func

    monkeypatch.setattr(atexit, "register", fake_register)
    monkeypatch.setattr(atexit, "unregister", unregistered.append)

    handler = RecordingHandler()
    pipeline = make_pipeline(handler, register_atexit=True)
    pipeline.emit({"type": "track", "event": "purchase", "unitKey": "user-1"})
    assert len(registered) == 1

    registered[0]()

    assert [e["event"] for e in handler.bodies[0]["events"]] == ["purchase"]
    assert unregistered == registered


def test_close_unregisters_atexit_hook(monkeypatch: pytest.MonkeyPatch) -> None:
    registered: list[Callable[[], None]] = []
    unregistered: list[Callable[[], None]] = []

    def fake_register(func: Callable[[], None]) -> Callable[[], None]:
        registered.append(func)
        return func

    monkeypatch.setattr(atexit, "register", fake_register)
    monkeypatch.setattr(atexit, "unregister", unregistered.append)

    handler = RecordingHandler()
    pipeline = make_pipeline(handler, register_atexit=True)
    pipeline.close()
    assert unregistered == registered

    pipeline.close()
    assert len(unregistered) == 1


def test_emit_after_close_is_ignored() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler)
    pipeline.close()
    pipeline.emit(exposure_event())
    assert handler.requests == []


def test_unclosed_pipeline_is_collectable_and_stops_its_thread() -> None:
    handler = RecordingHandler()
    pipeline = make_pipeline(handler, register_atexit=True)
    flusher = pipeline._flusher
    assert flusher is not None
    thread = flusher._thread
    assert thread is not None and thread.is_alive()

    ref = weakref.ref(pipeline)
    del pipeline
    gc.collect()
    assert ref() is None

    deadline = time.monotonic() + 2.0
    while thread.is_alive() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert not thread.is_alive()
