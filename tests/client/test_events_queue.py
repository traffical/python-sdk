"""EventQueue: bounding, drop-oldest accounting, drain/requeue ordering."""

import pytest

from traffical.events import Event, EventQueue


def _events(count: int) -> list[Event]:
    return [{"type": "track", "event": f"e{i}"} for i in range(count)]


def test_push_returns_length_and_preserves_fifo_order() -> None:
    queue = EventQueue(max_size=10)
    events = _events(3)
    lengths = [queue.push(e) for e in events]
    assert lengths == [1, 2, 3]
    assert queue.drain() == events
    assert len(queue) == 0


def test_overflow_drops_oldest_and_counts_drops() -> None:
    queue = EventQueue(max_size=3)
    for event in _events(5):
        queue.push(event)
    assert queue.dropped_count == 2
    assert len(queue) == 3
    assert [e["event"] for e in queue.drain()] == ["e2", "e3", "e4"]


def test_drain_respects_max_items() -> None:
    queue = EventQueue(max_size=10)
    for event in _events(5):
        queue.push(event)
    first = queue.drain(2)
    assert [e["event"] for e in first] == ["e0", "e1"]
    assert len(queue) == 3
    assert [e["event"] for e in queue.drain(99)] == ["e2", "e3", "e4"]


def test_requeue_front_preserves_order() -> None:
    queue = EventQueue(max_size=10)
    for event in _events(4):
        queue.push(event)
    batch = queue.drain(2)
    queue.requeue_front(batch)
    assert [e["event"] for e in queue.drain()] == ["e0", "e1", "e2", "e3"]


def test_requeue_front_honors_bound_dropping_oldest() -> None:
    queue = EventQueue(max_size=3)
    for event in _events(3):
        queue.push(event)
    queue.requeue_front(_events(2))
    assert len(queue) == 3
    assert queue.dropped_count == 2
    assert [e["event"] for e in queue.drain()] == ["e0", "e1", "e2"]


def test_invalid_max_size_rejected() -> None:
    with pytest.raises(ValueError):
        EventQueue(max_size=0)
