"""Top-level package surface: constructor-raised exceptions and option types."""

import pytest

import traffical
from traffical import (
    AssignmentLogEntry,
    AssignmentLogger,
    AssignmentType,
    ConfigSourceError,
    EvaluationMode,
    TrafficalClient,
    TrafficalClientOptions,
)


def test_all_names_resolve() -> None:
    for name in traffical.__all__:
        assert getattr(traffical, name) is not None


def test_constructor_error_is_catchable_via_top_level_import() -> None:
    options = TrafficalClientOptions(
        api_key="k",
        project_id="p",
        env="e",
        org_id="o",
        local_config={"bad": "payload"},
    )
    with pytest.raises(ConfigSourceError):
        TrafficalClient(options)


def test_assignment_logger_types_are_exported() -> None:
    entries: list[AssignmentLogEntry] = []
    logger: AssignmentLogger = entries.append
    assert callable(logger)
    mode: EvaluationMode = "bundle"
    assignment_type: AssignmentType = "decision"
    assert (mode, assignment_type) == ("bundle", "decision")
