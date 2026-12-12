"""Host-safety conformance (spec S11): the shared hostile-bundle vectors.

Every case is fed through the same path a fetched bundle takes: strict JSON
parsing, then validation and parsing into a ConfigBundle. A ``reject`` case
must fail there with a ConfigSourceError and nothing else. An ``accept`` case
must then resolve without raising, match its expected assignments, and
produce events that serialize to strict JSON.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
from conftest import load_fixture, spec_fixtures_available

from traffical.client import build_decision_event, build_exposure_event
from traffical.config.source import ConfigSourceError, coerce_bundle, parse_json_strict
from traffical.engine.limits import dynamic_allocation_count, refresh_hint_ms
from traffical.engine.resolution import decide
from traffical.engine.types import ConfigBundle
from traffical.events.flusher import encode_batch
from traffical.options import TrafficalClientOptions

pytestmark = pytest.mark.skipif(
    not spec_fixtures_available(), reason="sdk-spec fixtures not checked out"
)

OPTIONS = TrafficalClientOptions(api_key="k", project_id="p", env="e", org_id="o")


def _fixture() -> dict[str, Any]:
    if not spec_fixtures_available():
        return {"bundleCases": [], "refreshHintCases": [], "dynamicCountCases": []}
    fixture = load_fixture("hostile_bundles")
    assert isinstance(fixture, dict)
    return fixture


FIXTURE = _fixture()


def _ids(cases: list[dict[str, Any]]) -> list[str]:
    return [str(case["name"]) for case in cases]


def _ingest(bundle_json: str) -> ConfigBundle:
    try:
        data = parse_json_strict(bundle_json)
    except ValueError as exc:
        raise ConfigSourceError(str(exc)) from exc
    return coerce_bundle(data)


def _reject_non_finite(literal: str) -> Any:
    raise AssertionError(f"event JSON contains the non-standard literal {literal}")


@pytest.mark.parametrize("case", FIXTURE["bundleCases"], ids=_ids(FIXTURE["bundleCases"]))
def test_hostile_bundle(case: dict[str, Any]) -> None:
    if case["expect"] == "reject":
        with pytest.raises(ConfigSourceError):
            _ingest(case["bundleJson"])
        return

    bundle = _ingest(case["bundleJson"])
    decision = decide(
        bundle,
        FIXTURE["context"],
        FIXTURE["defaults"],
        decision_id="dec_test",
        timestamp="2026-01-01T00:00:00.000Z",
    )
    for key, value in (case.get("expectedAssignments") or {}).items():
        assert decision.assignments[key] == value

    events = [
        build_decision_event(decision, OPTIONS, list(FIXTURE["defaults"]), 0),
        build_exposure_event(
            decision, OPTIONS, "2026-01-01T00:00:00.000Z", list(decision.metadata.layers)
        ),
    ]
    body = encode_batch([event for event in events if event is not None])
    json.loads(body, parse_constant=_reject_non_finite)


@pytest.mark.parametrize("case", FIXTURE["refreshHintCases"], ids=_ids(FIXTURE["refreshHintCases"]))
def test_refresh_hint(case: dict[str, Any]) -> None:
    assert refresh_hint_ms(case["input"]) == case["expectMs"]


@pytest.mark.parametrize(
    "case", FIXTURE["dynamicCountCases"], ids=_ids(FIXTURE["dynamicCountCases"])
)
def test_dynamic_allocation_count(case: dict[str, Any]) -> None:
    assert dynamic_allocation_count(case["value"]) == case["expectCount"]
