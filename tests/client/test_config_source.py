"""Tests for config sources (HTTP via httpx MockTransport, file, inline, callable)."""

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

from traffical.config import (
    CallableConfigSource,
    ConfigSource,
    ConfigSourceError,
    FileConfigSource,
    HTTPConfigSource,
    InlineConfigSource,
)
from traffical.engine.types import ConfigBundle


@pytest.fixture(scope="module")
def bundle_dict(fixture_loader: Callable[[str], Any]) -> dict[str, Any]:
    data = fixture_loader("bundle_basic")
    assert isinstance(data, dict)
    return data


@pytest.fixture(scope="module")
def bundle(bundle_dict: dict[str, Any]) -> ConfigBundle:
    return ConfigBundle.from_dict(bundle_dict)


def http_source(
    handler: Callable[[httpx.Request], httpx.Response],
    **kwargs: Any,
) -> HTTPConfigSource:
    return HTTPConfigSource(
        project_id=kwargs.pop("project_id", "proj_1"),
        env=kwargs.pop("env", "production"),
        api_key=kwargs.pop("api_key", "sk_test"),
        base_url=kwargs.pop("base_url", "https://sdk.traffical.io"),
        transport=httpx.MockTransport(handler),
        **kwargs,
    )


class TestHTTPConfigSource:
    def test_200_returns_bundle_and_stores_etag(self, bundle_dict: dict[str, Any]) -> None:
        seen: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return httpx.Response(200, json=bundle_dict, headers={"ETag": '"v42"'})

        with http_source(handler) as source:
            result = source.fetch()

        assert result.bundle is not None
        assert result.bundle.project_id == bundle_dict["projectId"]
        assert result.version == '"v42"'
        assert result.not_modified is False
        assert source.etag == '"v42"'

        request = seen[0]
        assert request.method == "GET"
        assert request.url.path == "/v1/config/proj_1"
        assert request.url.params["env"] == "production"
        assert request.headers["Authorization"] == "Bearer sk_test"
        assert "If-None-Match" not in request.headers

    def test_304_sends_if_none_match_and_returns_not_modified(
        self, bundle_dict: dict[str, Any]
    ) -> None:
        seen: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            if request.headers.get("If-None-Match") == '"v1"':
                return httpx.Response(304)
            return httpx.Response(200, json=bundle_dict, headers={"ETag": '"v1"'})

        with http_source(handler) as source:
            first = source.fetch()
            second = source.fetch()

        assert first.bundle is not None
        assert second.bundle is None
        assert second.not_modified is True
        assert second.version == '"v1"'
        assert seen[1].headers["If-None-Match"] == '"v1"'

    def test_http_error_status_raises(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(500)

        with http_source(handler) as source, pytest.raises(ConfigSourceError, match="HTTP 500"):
            source.fetch()

    def test_network_error_raises(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("boom", request=request)

        with http_source(handler) as source, pytest.raises(ConfigSourceError, match="boom"):
            source.fetch()

    def test_invalid_json_raises(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=b"not json")

        with http_source(handler) as source, pytest.raises(ConfigSourceError, match="JSON"):
            source.fetch()

    def test_invalid_bundle_shape_raises(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"unexpected": True})

        with http_source(handler) as source, pytest.raises(ConfigSourceError, match="payload"):
            source.fetch()

    def test_suggested_refresh_ms_parsed_from_response(self, bundle_dict: dict[str, Any]) -> None:
        payload = {**bundle_dict, "suggestedRefreshMs": 15000}

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=payload, headers={"ETag": '"v1"'})

        with http_source(handler) as source:
            result = source.fetch()

        assert result.bundle is not None
        assert result.suggested_refresh_ms == 15000.0

    def test_missing_or_invalid_suggested_refresh_ms_is_none(
        self, bundle_dict: dict[str, Any]
    ) -> None:
        for payload in (bundle_dict, {**bundle_dict, "suggestedRefreshMs": 0}):

            def handler(request: httpx.Request, body: Any = payload) -> httpx.Response:
                return httpx.Response(200, json=body)

            with http_source(handler) as source:
                assert source.fetch().suggested_refresh_ms is None

    def test_satisfies_config_source_protocol(self, bundle_dict: dict[str, Any]) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=bundle_dict)

        with http_source(handler) as source:
            assert isinstance(source, ConfigSource)


class TestFileConfigSource:
    def test_reads_bundle_from_disk(self, tmp_path: Path, bundle_dict: dict[str, Any]) -> None:
        path = tmp_path / "bundle.json"
        path.write_text(json.dumps(bundle_dict), encoding="utf-8")

        result = FileConfigSource(path).fetch()

        assert result.bundle is not None
        assert result.bundle.env == bundle_dict["env"]
        assert result.version is not None and result.version.startswith("mtime:")

    def test_missing_file_raises(self, tmp_path: Path) -> None:
        with pytest.raises(ConfigSourceError, match="could not read"):
            FileConfigSource(tmp_path / "missing.json").fetch()

    def test_invalid_json_raises(self, tmp_path: Path) -> None:
        path = tmp_path / "bad.json"
        path.write_text("{", encoding="utf-8")
        with pytest.raises(ConfigSourceError, match="invalid JSON"):
            FileConfigSource(path).fetch()


class TestInlineConfigSource:
    def test_returns_pre_parsed_bundle(self, bundle: ConfigBundle) -> None:
        result = InlineConfigSource(bundle).fetch()
        assert result.bundle is bundle
        assert result.version == bundle.version

    def test_accepts_mapping(self, bundle_dict: dict[str, Any]) -> None:
        result = InlineConfigSource(bundle_dict).fetch()
        assert result.bundle is not None
        assert result.bundle.project_id == bundle_dict["projectId"]

    def test_invalid_mapping_raises(self) -> None:
        with pytest.raises(ConfigSourceError):
            InlineConfigSource({"nope": 1})


class TestCallableConfigSource:
    def test_coerces_dict_result(self, bundle_dict: dict[str, Any]) -> None:
        result = CallableConfigSource(lambda: bundle_dict).fetch()
        assert result.bundle is not None
        assert result.bundle.org_id == bundle_dict["orgId"]

    def test_passes_through_bundle(self, bundle: ConfigBundle) -> None:
        result = CallableConfigSource(lambda: bundle).fetch()
        assert result.bundle is bundle

    def test_none_means_not_modified(self) -> None:
        result = CallableConfigSource(lambda: None).fetch()
        assert result.bundle is None
        assert result.not_modified is True

    def test_wraps_callable_errors(self) -> None:
        def explode() -> None:
            raise RuntimeError("kaput")

        with pytest.raises(ConfigSourceError, match="kaput"):
            CallableConfigSource(explode).fetch()
