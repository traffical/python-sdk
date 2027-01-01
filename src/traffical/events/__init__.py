"""Traffical event pipeline: queue, flushers, dedup and the BYO assignment logger."""

from traffical.events.assignments import (
    AssignmentLogEmitter,
    AssignmentLogEntry,
    AssignmentLogger,
    AssignmentType,
)
from traffical.events.dedup import (
    DecisionDeduplicator,
    decision_dedup_key,
    exposure_dedup_key,
    hash_assignments,
    hash_decision,
)
from traffical.events.flusher import (
    EVENTS_BATCH_PATH,
    AsyncEventFlusher,
    EventFlusher,
    batch_headers,
    encode_batch,
    events_batch_url,
)
from traffical.events.logger import AsyncEventPipeline, EventPipeline
from traffical.events.queue import Event, EventLogger, EventQueue

__all__ = [
    "EVENTS_BATCH_PATH",
    "AssignmentLogEmitter",
    "AssignmentLogEntry",
    "AssignmentLogger",
    "AssignmentType",
    "AsyncEventFlusher",
    "AsyncEventPipeline",
    "DecisionDeduplicator",
    "Event",
    "EventFlusher",
    "EventLogger",
    "EventPipeline",
    "EventQueue",
    "batch_headers",
    "decision_dedup_key",
    "encode_batch",
    "events_batch_url",
    "exposure_dedup_key",
    "hash_assignments",
    "hash_decision",
]
