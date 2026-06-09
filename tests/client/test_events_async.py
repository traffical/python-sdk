"""AsyncEventFlusher / AsyncEventPipeline behavior on an asyncio loop."""

import asyncio
import datetime
import json
from typing import Any

import httpx

from traffical.events import (
    AsyncEventFlusher,
    AsyncEventPipeline,
    EventQueue,
)

BASE_URL = "https://events.traffical.test"


class RecordingHandler:
    def __init__(self, statuses: list[int] | None = None) -> None:
        self.requests: list[httpx.Request] = []
        self.bodies: list[dict[str, Any]] = []
        self._statuses = list(statuses or [])

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        self.bodies.append(json.loads(request.content))
        status = self._statuses.pop(0) if self._statuses else 200
        return httpx.Response(status, json={"accepted": True})


def make_flusher(
    handler: RecordingHandler, queue: EventQueue, **overrides: Any
) -> AsyncEventFlusher:
    options: dict[str, Any] = {
        "base_url": BASE_URL,
        "api_key": "key-1",
        "flush_interval": 60.0,
        "backoff_base": 0.01,
        "transport": httpx.MockTransport(handler),
    }
    options.update(overrides)
    return AsyncEventFlusher(queue, **options)


def make_pipeline(handler: RecordingHandler, **overrides: Any) -> AsyncEventPipeline:
    options: dict[str, Any] = {
        "base_url": BASE_URL,
        "api_key": "key-1",
        "flush_interval": 60.0,
        "batch_size": 100,
        "backoff_base": 0.01,
        "transport": httpx.MockTransport(handler),
    }
    options.update(overrides)
    return AsyncEventPipeline(**options)


def track_event(name: str) -> dict[str, Any]:
    return {"type": "track", "event": name, "unitKey": "user-1"}


async def wait_for(condition: Any, timeout: float = 2.0) -> None:
    async def poll() -> None:
        while not condition():
            await asyncio.sleep(0.005)

    await asyncio.wait_for(poll(), timeout)


def test_async_flush_sends_plain_json_batch() -> None:
    async def run() -> None:
        handler = RecordingHandler()
        queue = EventQueue(100)
        flusher = make_flusher(handler, queue)
        queue.push(track_event("a"))
        queue.push(track_event("b"))
        assert await flusher.flush() is True
        await flusher.close()

        request = handler.requests[0]
        assert request.url.path == "/v1/events/batch"
        assert request.headers["content-type"] == "application/json"
        assert request.headers["authorization"] == "Bearer key-1"
        assert "content-encoding" not in request.headers
        assert "idempotency-key" not in request.headers
        body = handler.bodies[0]
        assert body == {"events": [track_event("a"), track_event("b")]}

    asyncio.run(run())


def test_async_batch_size_triggers_background_flush() -> None:
    async def run() -> None:
        handler = RecordingHandler()
        pipeline = make_pipeline(handler, batch_size=2)
        pipeline.emit(track_event("e0"))
        pipeline.emit(track_event("e1"))
        await wait_for(lambda: len(handler.requests) >= 1)
        await pipeline.close()
        assert [e["event"] for e in handler.bodies[0]["events"]] == ["e0", "e1"]

    asyncio.run(run())


def test_async_interval_triggers_background_flush() -> None:
    async def run() -> None:
        handler = RecordingHandler()
        pipeline = make_pipeline(handler, flush_interval=0.05)
        pipeline.emit(track_event("solo"))
        await wait_for(lambda: len(handler.requests) >= 1)
        await pipeline.close()
        assert handler.bodies[0]["events"][0]["event"] == "solo"

    asyncio.run(run())


def test_async_retry_then_success_resends_same_body() -> None:
    async def run() -> None:
        handler = RecordingHandler(statuses=[500, 200])
        queue = EventQueue(100)
        flusher = make_flusher(handler, queue, max_retries=2)
        queue.push(track_event("retry-me"))
        assert await flusher.flush() is True
        await flusher.close()
        assert len(handler.requests) == 2
        assert all(body == {"events": [track_event("retry-me")]} for body in handler.bodies)

    asyncio.run(run())


def test_async_retries_exhausted_requeues_events() -> None:
    async def run() -> None:
        handler = RecordingHandler(statuses=[500] * 10)
        queue = EventQueue(100)
        flusher = make_flusher(handler, queue, max_retries=1)
        queue.push(track_event("stuck"))
        assert await flusher.flush() is False
        assert len(handler.requests) == 2
        assert len(queue) == 1
        await flusher.close(timeout=0.05)
        assert len(queue) == 1

    asyncio.run(run())


def test_async_401_disables_delivery() -> None:
    async def run() -> None:
        handler = RecordingHandler(statuses=[401])
        pipeline = make_pipeline(handler)
        pipeline.emit(track_event("first"))
        assert await pipeline.flush() is True
        pipeline.emit(track_event("after-disable"))
        assert await pipeline.flush() is True
        await pipeline.close()
        assert pipeline.delivery_disabled is True
        assert pipeline.queue_size == 0
        assert len(handler.requests) == 1

    asyncio.run(run())


def test_async_close_flushes_pending_events() -> None:
    async def run() -> None:
        handler = RecordingHandler()
        pipeline = make_pipeline(handler)
        pipeline.emit(track_event("pending"))
        await pipeline.close()
        assert handler.bodies[0]["events"][0]["event"] == "pending"

    asyncio.run(run())


def test_async_disable_cloud_events_short_circuits_http() -> None:
    async def run() -> None:
        handler = RecordingHandler()
        pipeline = make_pipeline(handler, disable_cloud_events=True)
        event = {"type": "exposure", "unitKey": "u", "assignments": {}, "layers": []}
        pipeline.emit(event)
        assert await pipeline.flush() is True
        await pipeline.close()
        assert handler.requests == []
        assert pipeline.delivery_disabled is True

    asyncio.run(run())


def test_async_unserializable_event_does_not_kill_flusher_task() -> None:
    async def run() -> None:
        handler = RecordingHandler()
        pipeline = make_pipeline(handler, batch_size=1, flush_interval=0.01)
        pipeline.emit(
            {
                "type": "track",
                "event": "with-datetime",
                "unitKey": "u",
                "properties": {"when": datetime.datetime(2026, 6, 9)},
            }
        )
        await wait_for(lambda: len(handler.requests) >= 1)
        pipeline.emit(track_event("after-bad-event"))
        await wait_for(lambda: len(handler.requests) >= 2)
        await pipeline.close()
        sent = [e for body in handler.bodies for e in body["events"]]
        assert [e["event"] for e in sent] == ["with-datetime", "after-bad-event"]

    asyncio.run(run())


def test_async_emit_restarts_dead_flusher_task() -> None:
    async def run() -> None:
        handler = RecordingHandler()
        pipeline = make_pipeline(handler, batch_size=1)
        pipeline.emit(track_event("first"))
        await wait_for(lambda: len(handler.requests) >= 1)
        flusher = pipeline._flusher
        assert flusher is not None and flusher._task is not None
        task = flusher._task
        task.cancel()
        await wait_for(task.done)
        pipeline.emit(track_event("second"))
        assert flusher._task is not None and not flusher._task.done()
        await wait_for(lambda: len(handler.requests) >= 2)
        await pipeline.close()

    asyncio.run(run())


def test_async_flush_timeout_returns_false() -> None:
    async def run() -> None:
        handler = RecordingHandler(statuses=[500] * 20)
        queue = EventQueue(100)
        flusher = make_flusher(handler, queue, max_retries=10, backoff_base=0.2)
        queue.push(track_event("slow"))
        assert await flusher.flush(timeout=0.05) is False
        assert len(queue) == 1
        await flusher.close(timeout=0.05)
        assert len(queue) == 1

    asyncio.run(run())
