"""Fail-open behaviour of both clients: nothing raises, everything is visible."""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from test_client_async import make_async_options
from test_client_sync import CONTEXT, DEFAULTS, EXPECTED_BASIC, EdgeRecorder, make_options

import traffical.async_client as async_client_module
import traffical.client as client_module
from traffical import AssignmentLogEntry, AsyncTrafficalClient, Decision, TrafficalClient


@pytest.fixture
def basic_bundle(fixture_loader: Callable[[str], Any]) -> dict[str, Any]:
    bundle = fixture_loader("bundle_basic")
    assert isinstance(bundle, dict)
    return bundle


def _raise(*args: Any, **kwargs: Any) -> Any:
    raise RuntimeError("engine failure")


class TestReason:
    def test_resolved_when_a_policy_matched(self, basic_bundle: dict[str, Any]) -> None:
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
        assert decision.assignments == EXPECTED_BASIC
        assert decision.metadata.reason == "resolved"

    def test_default_when_no_policy_matched(self, basic_bundle: dict[str, Any]) -> None:
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide({}, DEFAULTS)
        assert decision.metadata.reason == "default"

    def test_no_bundle_when_config_never_arrived(self) -> None:
        recorder = EdgeRecorder(config_status=503)
        with TrafficalClient(make_options(recorder)) as client:
            assert client.wait_for_ready() is False
            decision = client.decide(CONTEXT, DEFAULTS)
        assert decision.assignments == DEFAULTS
        assert decision.metadata.reason == "no-bundle"

    def test_error_when_resolution_failed(
        self, basic_bundle: dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(client_module, "engine_decide", _raise)
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            diagnostics = client.get_diagnostics()
        assert decision.assignments == DEFAULTS
        assert decision.metadata.reason == "error"
        assert diagnostics.resolution_errors == 1
        assert diagnostics.last_error is not None
        assert diagnostics.last_error.tag == "decide"

    def test_server_mode_error_when_resolve_is_unavailable(self) -> None:
        recorder = EdgeRecorder(resolve_status=503)
        with TrafficalClient(make_options(recorder, evaluation_mode="server")) as client:
            decision = client.decide(CONTEXT, DEFAULTS)
            params = client.get_params(CONTEXT, DEFAULTS)
            diagnostics = client.get_diagnostics()
        assert decision.assignments == DEFAULTS
        assert decision.metadata.reason == "error"
        assert params == DEFAULTS
        assert diagnostics.resolution_errors == 2

    @pytest.mark.parametrize(
        "payload",
        [
            [1, 2, 3],
            {"assignments": "nope"},
            {"assignments": {}, "metadata": {"layers": [{"bucket": 1}]}},
            {"assignments": {}, "metadata": "nope"},
        ],
    )
    def test_server_mode_error_on_a_malformed_response(self, payload: Any) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=payload)

        options = make_options(
            EdgeRecorder(), evaluation_mode="server", transport=httpx.MockTransport(handler)
        )
        with TrafficalClient(options) as client:
            decision = client.decide(CONTEXT, DEFAULTS)
        assert decision.assignments == DEFAULTS
        assert decision.metadata.reason == "error"

    def test_server_mode_reads_wrong_typed_fields_as_absent(self) -> None:
        payload = {
            "decisionId": 7,
            "assignments": {"ui.buttonText": "Server"},
            "metadata": {
                "unitKeyValue": "user-abc",
                "layers": [
                    {
                        "layerId": "layer_ui",
                        "bucket": "12",
                        "policyId": "pol_1",
                        "allocationName": "a",
                        "probability": "NaN",
                    }
                ],
            },
        }

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=payload)

        options = make_options(
            EdgeRecorder(), evaluation_mode="server", transport=httpx.MockTransport(handler)
        )
        with TrafficalClient(options) as client:
            decision = client.decide(CONTEXT, DEFAULTS)
        assert decision.assignments["ui.buttonText"] == "Server"
        assert decision.metadata.reason == "resolved"
        assert decision.decision_id.startswith("dec_")
        layer = decision.metadata.layers[0]
        assert layer.bucket == -1
        assert layer.probability is None


class TestSyncNeverRaises:
    def test_get_params_returns_defaults(
        self, basic_bundle: dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(client_module, "resolve_parameters", _raise)
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.get_params(CONTEXT, DEFAULTS) == DEFAULTS
            assert client.get_diagnostics().resolution_errors == 1

    def test_garbage_arguments_do_not_raise(self, basic_bundle: dict[str, Any]) -> None:
        garbage: Any = None
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            assert client.get_params(garbage, garbage) == {}
            assert client.decide(garbage, garbage).assignments == {}
            assert client.decide(garbage, DEFAULTS).metadata.reason == "error"
            client.track_exposure(garbage)
            client.track(garbage, garbage, values=garbage)
            diagnostics = client.get_diagnostics()
        assert diagnostics.resolution_errors == 3
        assert diagnostics.side_effect_errors >= 1

    def test_hostile_context_values_resolve(self, basic_bundle: dict[str, Any]) -> None:
        context = {"userId": "user-abc", "score": math.nan, "big": 10**400, "inf": math.inf}
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(context, DEFAULTS)
            client.track_exposure(decision)
            client.track("purchase", {"amount": math.inf}, unit_key="user-abc", value=math.nan)
            assert client.flush_events(timeout=5.0)
            assert client.get_diagnostics().resolution_errors == 0
        assert decision.assignments == EXPECTED_BASIC

    def test_decision_event_failure_keeps_the_decision_and_the_assignment_log(
        self, basic_bundle: dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        entries: list[AssignmentLogEntry] = []
        monkeypatch.setattr(client_module, "build_decision_event", _raise)
        options = make_options(EdgeRecorder(basic_bundle), assignment_logger=entries.append)
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            diagnostics = client.get_diagnostics()
        assert decision.assignments == EXPECTED_BASIC
        assert diagnostics.side_effect_errors == 1
        assert entries and all(entry.type == "decision" for entry in entries)

    def test_raising_assignment_logger_is_counted(self, basic_bundle: dict[str, Any]) -> None:
        errors: list[tuple[str, Exception]] = []
        options = make_options(
            EdgeRecorder(basic_bundle),
            assignment_logger=_raise,
            on_error=lambda tag, error: errors.append((tag, error)),
        )
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            decision = client.decide(CONTEXT, DEFAULTS)
            client.track_exposure(decision)
            diagnostics = client.get_diagnostics()
        assert decision.assignments == EXPECTED_BASIC
        matched = sum(1 for layer in decision.metadata.layers if layer.policy_id)
        assert diagnostics.dropped_assignment_logs == 2 * matched
        assert [tag for tag, _ in errors] == ["assignment_logger"]

    def test_exposure_event_failure_is_contained(
        self, basic_bundle: dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(client_module, "build_exposure_event", _raise)
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            client.track_exposure(client.decide(CONTEXT, DEFAULTS))
            assert client.get_diagnostics().side_effect_errors == 1

    def test_flush_and_close_failures_are_contained(
        self, basic_bundle: dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = TrafficalClient(make_options(EdgeRecorder(basic_bundle)))
        pipeline = client._pipeline
        real_close = pipeline.close
        monkeypatch.setattr(pipeline, "flush", _raise)
        monkeypatch.setattr(pipeline, "close", _raise)
        assert client.flush_events(timeout=1.0) is False
        client.close()
        assert client.get_diagnostics().side_effect_errors == 2
        real_close()

    def test_get_diagnostics_never_raises(
        self, basic_bundle: dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            monkeypatch.setattr(client_module, "build_diagnostics", _raise)
            assert client.get_diagnostics().resolution_errors == 0

    def test_failing_hot_path_logs_at_a_bounded_rate(
        self,
        basic_bundle: dict[str, Any],
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setattr(client_module, "engine_decide", _raise)
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            with caplog.at_level(logging.DEBUG, logger="traffical"):
                for index in range(1000):
                    client.decide({"userId": f"user-{index}"}, DEFAULTS)
            assert client.get_diagnostics().resolution_errors == 1000
        assert len(caplog.records) == 1


class TestDiagnostics:
    def test_healthy_client(self, basic_bundle: dict[str, Any]) -> None:
        with TrafficalClient(make_options(EdgeRecorder(basic_bundle))) as client:
            assert client.wait_for_ready(timeout=5.0)
            diagnostics = client.get_diagnostics()
        assert diagnostics.has_bundle is True
        assert diagnostics.config_version == basic_bundle["version"]
        assert diagnostics.consecutive_config_fetch_failures == 0
        assert diagnostics.event_delivery_disabled is False
        assert diagnostics.last_error is None

    def test_config_fetch_failure_is_visible(self, caplog: pytest.LogCaptureFixture) -> None:
        recorder = EdgeRecorder(config_status=401)
        with (
            caplog.at_level(logging.WARNING, logger="traffical"),
            TrafficalClient(make_options(recorder)) as client,
        ):
            assert client.wait_for_ready() is False
            diagnostics = client.get_diagnostics()
        assert diagnostics.has_bundle is False
        assert diagnostics.config_fetch_failures >= 1
        assert diagnostics.consecutive_config_fetch_failures >= 1
        assert diagnostics.last_error is not None
        assert diagnostics.last_error.tag == "config.fetch"
        assert any("API key" in record.getMessage() for record in caplog.records)

    def test_rejected_bundle_keeps_the_local_config(self, basic_bundle: dict[str, Any]) -> None:
        broken = dict(basic_bundle)
        broken["hashing"] = {"unitKey": "userId", "bucketCount": 0}
        options = make_options(EdgeRecorder(broken), local_config=basic_bundle)
        with TrafficalClient(options) as client:
            assert client.wait_for_ready() is True
            assert client.get_params(CONTEXT, DEFAULTS) == EXPECTED_BASIC
            diagnostics = client.get_diagnostics()
        assert diagnostics.rejected_bundles >= 1
        assert diagnostics.config_version == basic_bundle["version"]

    def test_disabled_cloud_events_is_not_reported_as_degraded(
        self, basic_bundle: dict[str, Any]
    ) -> None:
        options = make_options(EdgeRecorder(basic_bundle), disable_cloud_events=True)
        with TrafficalClient(options) as client:
            assert client.get_diagnostics().event_delivery_disabled is False

    def test_rejected_api_key_disables_delivery_and_counts_events(
        self, basic_bundle: dict[str, Any]
    ) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/events/batch":
                return httpx.Response(401)
            return httpx.Response(200, json=basic_bundle)

        options = make_options(EdgeRecorder(), transport=httpx.MockTransport(handler))
        with TrafficalClient(options) as client:
            assert client.wait_for_ready(timeout=5.0)
            client.track("purchase", unit_key="user-abc")
            client.track("purchase", unit_key="user-abc")
            client.flush_events(timeout=5.0)
            diagnostics = client.get_diagnostics()
        assert diagnostics.event_delivery_disabled is True
        assert diagnostics.events_rejected == 2


class TestAsyncNeverRaises:
    @pytest.mark.asyncio
    async def test_reason_and_diagnostics(self, basic_bundle: dict[str, Any]) -> None:
        async with AsyncTrafficalClient(make_async_options(EdgeRecorder(basic_bundle))) as client:
            assert await client.wait_for_ready(timeout=5.0)
            decision = await client.decide(CONTEXT, DEFAULTS)
            diagnostics = client.get_diagnostics()
        assert decision.metadata.reason == "resolved"
        assert diagnostics.has_bundle is True
        assert diagnostics.resolution_errors == 0

    @pytest.mark.asyncio
    async def test_wait_for_ready_returns_false_when_config_is_unavailable(self) -> None:
        recorder = EdgeRecorder(config_status=500)
        async with AsyncTrafficalClient(make_async_options(recorder)) as client:
            assert await client.wait_for_ready() is False
            decision = await client.decide(CONTEXT, DEFAULTS)
            diagnostics = client.get_diagnostics()
        assert decision.metadata.reason == "no-bundle"
        assert diagnostics.consecutive_config_fetch_failures >= 1

    @pytest.mark.asyncio
    async def test_resolution_failure_returns_defaults(
        self, basic_bundle: dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(async_client_module, "engine_decide", _raise)
        monkeypatch.setattr(async_client_module, "resolve_parameters", _raise)
        async with AsyncTrafficalClient(make_async_options(EdgeRecorder(basic_bundle))) as client:
            assert await client.wait_for_ready(timeout=5.0)
            decision = await client.decide(CONTEXT, DEFAULTS)
            params = await client.get_params(CONTEXT, DEFAULTS)
            diagnostics = client.get_diagnostics()
        assert decision.assignments == DEFAULTS
        assert decision.metadata.reason == "error"
        assert params == DEFAULTS
        assert diagnostics.resolution_errors == 2

    @pytest.mark.asyncio
    async def test_side_effect_failures_are_contained(
        self, basic_bundle: dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        garbage: Any = None
        options = make_async_options(EdgeRecorder(basic_bundle), assignment_logger=_raise)
        async with AsyncTrafficalClient(options) as client:
            assert await client.wait_for_ready(timeout=5.0)
            decision: Decision = await client.decide(CONTEXT, DEFAULTS)
            client.track_exposure(decision)
            client.track_exposure(garbage)
            client.track(garbage, garbage, values=garbage)
            monkeypatch.setattr(async_client_module, "build_exposure_event", _raise)
            client.track_exposure(decision)
            diagnostics = client.get_diagnostics()
        assert decision.assignments == EXPECTED_BASIC
        assert diagnostics.dropped_assignment_logs >= 2
        assert diagnostics.side_effect_errors >= 2

    @pytest.mark.asyncio
    async def test_server_mode_failure(self) -> None:
        recorder = EdgeRecorder(resolve_status=500)
        options = make_async_options(recorder, evaluation_mode="server")
        async with AsyncTrafficalClient(options) as client:
            decision = await client.decide(CONTEXT, DEFAULTS)
            params = await client.get_params(CONTEXT, DEFAULTS)
        assert decision.metadata.reason == "error"
        assert params == DEFAULTS

    @pytest.mark.asyncio
    async def test_invalid_local_config_is_dropped(self) -> None:
        options = make_async_options(EdgeRecorder(config_status=500), local_config={"bad": 1})
        async with AsyncTrafficalClient(options) as client:
            assert client.bundle is None
            assert client.get_diagnostics().rejected_bundles == 1
