"""Top-level package surface: exported names, exceptions and option types."""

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
from traffical.config import FetchResult


class _FailingSource:
    def fetch(self) -> FetchResult:
        raise ConfigSourceError("unavailable")


def test_all_names_resolve() -> None:
    for name in traffical.__all__:
        assert getattr(traffical, name) is not None


def test_invalid_local_config_is_dropped_not_raised() -> None:
    options = TrafficalClientOptions(
        api_key="k",
        project_id="p",
        env="e",
        org_id="o",
        local_config={"bad": "payload"},
        refresh_interval_seconds=0,
        config_source=_FailingSource(),
        disable_cloud_events=True,
    )
    with TrafficalClient(options) as client:
        assert client.bundle is None
        diagnostics = client.get_diagnostics()
        assert diagnostics.rejected_bundles == 1
        assert diagnostics.last_error is not None
        assert diagnostics.last_error.tag in ("local_config", "config.fetch")
        assert client.get_params({"userId": "u"}, {"a": 1}) == {"a": 1}


def test_config_source_error_is_exported() -> None:
    with pytest.raises(ConfigSourceError):
        _FailingSource().fetch()


def test_assignment_logger_types_are_exported() -> None:
    entries: list[AssignmentLogEntry] = []
    logger: AssignmentLogger = entries.append
    assert callable(logger)
    mode: EvaluationMode = "bundle"
    assignment_type: AssignmentType = "decision"
    assert (mode, assignment_type) == ("bundle", "decision")
