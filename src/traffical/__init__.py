"""Traffical Python SDK.

Public surface: TrafficalClient / AsyncTrafficalClient / TrafficalClientOptions
plus the engine result types, the BYO assignment-logger types, the diagnostics
types and the config-source exception. The pure engine lives in
traffical.engine.
"""

from traffical.async_client import AsyncTrafficalClient
from traffical.client import TrafficalClient
from traffical.config.source import ConfigSourceError
from traffical.diagnostics import Diagnostics, ErrorCallback, ErrorInfo
from traffical.engine.types import (
    ConfigBundle,
    Context,
    Decision,
    DecisionMetadata,
    DecisionReason,
    LayerMetadata,
    ParameterValue,
)
from traffical.events.assignments import (
    AssignmentLogEntry,
    AssignmentLogger,
    AssignmentType,
)
from traffical.events.queue import Event, EventLogger
from traffical.options import SDK_VERSION, EvaluationMode, TrafficalClientOptions
from traffical.sinks import BatchingSink

__version__ = SDK_VERSION

__all__ = [
    "AssignmentLogEntry",
    "AssignmentLogger",
    "AssignmentType",
    "AsyncTrafficalClient",
    "BatchingSink",
    "ConfigBundle",
    "ConfigSourceError",
    "Context",
    "Decision",
    "DecisionMetadata",
    "DecisionReason",
    "Diagnostics",
    "ErrorCallback",
    "ErrorInfo",
    "EvaluationMode",
    "Event",
    "EventLogger",
    "LayerMetadata",
    "ParameterValue",
    "TrafficalClient",
    "TrafficalClientOptions",
    "__version__",
]
