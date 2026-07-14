"""Traffical Python SDK.

Public surface: TrafficalClient / AsyncTrafficalClient / TrafficalClientOptions
plus the engine result types, the BYO assignment-logger types and the
exceptions raised by the public constructors. The pure engine lives in
traffical.engine.
"""

from traffical.async_client import AsyncTrafficalClient
from traffical.client import TrafficalClient
from traffical.config.source import ConfigSourceError
from traffical.engine.types import (
    ConfigBundle,
    Context,
    Decision,
    DecisionMetadata,
    LayerMetadata,
    ParameterValue,
)
from traffical.events.assignments import (
    AssignmentLogEntry,
    AssignmentLogger,
    AssignmentType,
)
from traffical.options import SDK_VERSION, EvaluationMode, TrafficalClientOptions

__version__ = SDK_VERSION

__all__ = [
    "AssignmentLogEntry",
    "AssignmentLogger",
    "AssignmentType",
    "AsyncTrafficalClient",
    "ConfigBundle",
    "ConfigSourceError",
    "Context",
    "Decision",
    "DecisionMetadata",
    "EvaluationMode",
    "LayerMetadata",
    "ParameterValue",
    "TrafficalClient",
    "TrafficalClientOptions",
    "__version__",
]
