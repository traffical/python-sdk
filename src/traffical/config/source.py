"""Config bundle delivery sources.

Modeled on the LaunchDarkly FeatureRequester seam: implementations decide
where the bundle comes from (HTTP, file, inline, callable) and the client
stays agnostic to the delivery mechanism.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

import httpx

from traffical.engine.types import ConfigBundle

DEFAULT_BASE_URL = "https://sdk.traffical.io"
DEFAULT_TIMEOUT_SECONDS = 10.0


class ConfigSourceError(Exception):
    """Raised when a config source cannot produce a bundle."""


@dataclass(frozen=True)
class FetchResult:
    """Outcome of a single config fetch.

    ``not_modified`` means the caller's current bundle is still fresh
    (HTTP 304 or an unchanged source); ``bundle`` is ``None`` in that case.
    ``version`` carries the source's freshness token (ETag, mtime, ...).
    ``suggested_refresh_ms`` is the server's requested poll interval (from the
    config response's ``suggestedRefreshMs``, when present and positive); the
    poller uses it in place of its default interval.
    """

    bundle: ConfigBundle | None
    version: str | None = None
    not_modified: bool = False
    suggested_refresh_ms: float | None = None


def _parse_suggested_refresh_ms(data: Any) -> float | None:
    """Reads a positive ``suggestedRefreshMs`` from a config response, else None."""
    if not isinstance(data, Mapping):
        return None
    raw = data.get("suggestedRefreshMs")
    if isinstance(raw, bool) or not isinstance(raw, int | float):
        return None
    return float(raw) if raw > 0 else None


@runtime_checkable
class ConfigSource(Protocol):
    """A source of config bundles; ``fetch`` raises ConfigSourceError on failure."""

    def fetch(self) -> FetchResult: ...


def coerce_bundle(value: ConfigBundle | Mapping[str, Any]) -> ConfigBundle:
    if isinstance(value, ConfigBundle):
        return value
    try:
        return ConfigBundle.from_dict(value)
    except (KeyError, TypeError, ValueError) as exc:
        # S8 (malformed-bundle DISCARD): a payload that parses as JSON but is
        # semantically malformed (missing required keys, bucketCount < 1,
        # missing/empty hashing.unitKey — see HashingConfig.from_dict) is
        # treated as a fetch failure. Raising here means the poller's error
        # path runs: it backs off and does NOT call set_bundle(), so the
        # last-good cached bundle is kept rather than replaced with garbage.
        raise ConfigSourceError(f"invalid config bundle payload: {exc}") from exc


class HTTPConfigSource:
    """Fetches ``GET {base_url}/v1/config/{project_id}?env={env}`` from the edge.

    Mirrors the Node client: ``Authorization: Bearer <api_key>`` auth and
    ETag / ``If-None-Match`` conditional requests with 304 handling.
    """

    def __init__(
        self,
        *,
        project_id: str,
        env: str,
        api_key: str,
        base_url: str = DEFAULT_BASE_URL,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        client: httpx.Client | None = None,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._url = f"{base_url.rstrip('/')}/v1/config/{project_id}"
        self._env = env
        self._api_key = api_key
        self._etag: str | None = None
        self._owns_client = client is None
        self._client = (
            client if client is not None else httpx.Client(timeout=timeout, transport=transport)
        )

    @property
    def etag(self) -> str | None:
        return self._etag

    def fetch(self) -> FetchResult:
        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {self._api_key}",
        }
        if self._etag is not None:
            headers["If-None-Match"] = self._etag

        try:
            response = self._client.get(self._url, params={"env": self._env}, headers=headers)
        except httpx.HTTPError as exc:
            raise ConfigSourceError(f"config fetch failed: {exc}") from exc

        if response.status_code == 304:
            return FetchResult(bundle=None, version=self._etag, not_modified=True)
        if not response.is_success:
            raise ConfigSourceError(f"config fetch returned HTTP {response.status_code}")

        try:
            data = response.json()
        except ValueError as exc:
            raise ConfigSourceError(f"config response was not valid JSON: {exc}") from exc
        bundle = coerce_bundle(data)

        self._etag = response.headers.get("ETag")
        return FetchResult(
            bundle=bundle,
            version=self._etag,
            suggested_refresh_ms=_parse_suggested_refresh_ms(data),
        )

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> HTTPConfigSource:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


class FileConfigSource:
    """Reads a bundle from a JSON file on disk (local dev, air-gapped, CI)."""

    def __init__(self, path: str | Path) -> None:
        self._path = Path(path)

    def fetch(self) -> FetchResult:
        try:
            stat = self._path.stat()
            raw = self._path.read_text(encoding="utf-8")
            data = json.loads(raw)
        except OSError as exc:
            raise ConfigSourceError(f"could not read config file {self._path}: {exc}") from exc
        except ValueError as exc:
            raise ConfigSourceError(f"invalid JSON in config file {self._path}: {exc}") from exc
        return FetchResult(bundle=coerce_bundle(data), version=f"mtime:{stat.st_mtime_ns}")


class InlineConfigSource:
    """A source backed by a pre-parsed in-memory bundle (offline, tests, bootstrap)."""

    def __init__(self, bundle: ConfigBundle | Mapping[str, Any]) -> None:
        self._bundle = coerce_bundle(bundle)

    def fetch(self) -> FetchResult:
        return FetchResult(bundle=self._bundle, version=self._bundle.version)


class CallableConfigSource:
    """Wraps a user callable returning a bundle dict, a ConfigBundle, or None.

    Returning ``None`` signals "no change"; exceptions are wrapped in
    ConfigSourceError so the poller's backoff handling applies uniformly.
    """

    def __init__(self, fn: Callable[[], ConfigBundle | Mapping[str, Any] | None]) -> None:
        self._fn = fn

    def fetch(self) -> FetchResult:
        try:
            value = self._fn()
        except ConfigSourceError:
            raise
        except Exception as exc:
            raise ConfigSourceError(f"config callable failed: {exc}") from exc
        if value is None:
            return FetchResult(bundle=None, not_modified=True)
        bundle = coerce_bundle(value)
        return FetchResult(bundle=bundle, version=bundle.version)
