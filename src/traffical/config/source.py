"""Config bundle delivery sources.

Modeled on the LaunchDarkly FeatureRequester seam: implementations decide
where the bundle comes from (HTTP, file, inline, callable) and the client
stays agnostic to the delivery mechanism.
"""

from __future__ import annotations

import contextlib
import json
import os
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

import httpx

from traffical._fork import register_fork_aware
from traffical.engine.limits import refresh_hint_ms
from traffical.engine.types import ConfigBundle

DEFAULT_BASE_URL = "https://sdk.traffical.io"
DEFAULT_TIMEOUT_SECONDS = 10.0
SUGGESTED_REFRESH_HEADER = "X-Suggested-Refresh-Ms"


class ConfigSourceError(Exception):
    """Raised when a config source cannot produce a bundle."""


class InvalidBundleError(ConfigSourceError):
    """A payload was received but is not a usable bundle; it is discarded whole."""


def _reject_constant(literal: str) -> Any:
    raise ValueError(f"{literal} is not valid JSON")


def parse_json_strict(text: str | bytes) -> Any:
    """``json.loads`` that rejects the non-standard NaN / Infinity literals."""
    return json.loads(text, parse_constant=_reject_constant)


@dataclass(frozen=True)
class FetchResult:
    """Outcome of a single config fetch.

    ``not_modified`` means the caller's current bundle is still fresh
    (HTTP 304 or an unchanged source); ``bundle`` is ``None`` in that case.
    ``version`` carries the source's freshness token (ETag, mtime, ...).
    ``suggested_refresh_ms`` is the server's requested poll interval, taken
    from the ``X-Suggested-Refresh-Ms`` response header or the body's
    ``suggestedRefreshMs`` and clamped to [1 s, 24 h]; the poller uses it in
    place of its default interval. A non-finite, zero or negative hint is None.
    """

    bundle: ConfigBundle | None
    version: str | None = None
    not_modified: bool = False
    suggested_refresh_ms: float | None = None


def _parse_suggested_refresh_ms(data: Any) -> int | None:
    """The clamped ``suggestedRefreshMs`` of a config response body, else None."""
    if not isinstance(data, Mapping):
        return None
    raw = data.get("suggestedRefreshMs")
    if isinstance(raw, str):
        # Only the header form may be a string; a body value must be a number.
        return None
    return refresh_hint_ms(raw)


def _suggested_refresh_ms(response: httpx.Response, data: Any = None) -> int | None:
    header = response.headers.get(SUGGESTED_REFRESH_HEADER)
    if header is not None:
        return refresh_hint_ms(header)
    return _parse_suggested_refresh_ms(data)


class BundleFileCache:
    """The last bundle that was fetched and validated, kept in a file.

    A process that starts while the config endpoint is unreachable resolves
    against this bundle instead of the caller's defaults. Writes go to a
    temporary file that is then renamed over the target, so a reader never
    sees a partial file and several processes can share one path.
    """

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = Path(path)

    @property
    def path(self) -> Path:
        return self._path

    def load(self) -> ConfigBundle | None:
        """The cached bundle, or None when there is no file. Raises when it is unusable.

        An unusable file is removed, so the same failure is not reported on
        every start.
        """
        try:
            raw = self._path.read_bytes()
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise ConfigSourceError(f"could not read config cache {self._path}: {exc}") from exc
        try:
            return coerce_bundle(parse_json_strict(raw))
        except Exception as exc:
            with contextlib.suppress(OSError):
                self._path.unlink()
            raise InvalidBundleError(f"discarded config cache {self._path}: {exc}") from exc

    def store(self, content: bytes) -> None:
        """Replaces the cache with ``content`` (the body of a validated response)."""
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._path.with_name(
            f".{self._path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        try:
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "wb") as handle:
                handle.write(content)
            os.replace(temporary, self._path)
        except BaseException:
            with contextlib.suppress(OSError):
                temporary.unlink()
            raise


@runtime_checkable
class ConfigSource(Protocol):
    """A source of config bundles; ``fetch`` raises ConfigSourceError on failure."""

    def fetch(self) -> FetchResult: ...


def coerce_bundle(value: ConfigBundle | Mapping[str, Any]) -> ConfigBundle:
    if isinstance(value, ConfigBundle):
        return value
    try:
        return ConfigBundle.from_dict(value)
    except Exception as exc:
        # S8/S11: a payload that is not a safely resolvable bundle is discarded
        # whole, whatever its shape. Raising here runs the poller's error path:
        # it backs off and does not call set_bundle(), so the last-good bundle
        # stays in use.
        raise InvalidBundleError(f"invalid config bundle payload: {exc}") from exc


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
        cache: BundleFileCache | None = None,
        on_cache_error: Callable[[Exception], None] | None = None,
    ) -> None:
        self._url = f"{base_url.rstrip('/')}/v1/config/{project_id}"
        self._env = env
        self._api_key = api_key
        self._etag: str | None = None
        self._cache = cache
        self._on_cache_error = on_cache_error
        self._owns_client = client is None
        self._timeout = timeout
        self._transport = transport
        self._client = (
            client if client is not None else httpx.Client(timeout=timeout, transport=transport)
        )
        if self._owns_client:
            register_fork_aware(self)

    def handle_fork(self) -> None:
        """Opens a fresh HTTP client in a forked child.

        The inherited client holds connections that the parent process still
        uses; they are abandoned here without being closed, so the parent's
        sessions stay intact.
        """
        if self._owns_client:
            self._client = httpx.Client(timeout=self._timeout, transport=self._transport)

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
            return FetchResult(
                bundle=None,
                version=self._etag,
                not_modified=True,
                suggested_refresh_ms=_suggested_refresh_ms(response),
            )
        if not response.is_success:
            raise ConfigSourceError(_status_message(response.status_code))

        try:
            data = parse_json_strict(response.content)
        except (ValueError, RecursionError) as exc:
            raise InvalidBundleError(f"config response was not valid JSON: {exc}") from exc
        bundle = coerce_bundle(data)

        self._etag = response.headers.get("ETag")
        self._store_in_cache(response.content)
        return FetchResult(
            bundle=bundle,
            version=self._etag,
            suggested_refresh_ms=_suggested_refresh_ms(response, data),
        )

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> HTTPConfigSource:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def _store_in_cache(self, content: bytes) -> None:
        if self._cache is None:
            return
        try:
            self._cache.store(content)
        except Exception as error:
            # The fetched bundle is still used; only the copy on disk is missing.
            if self._on_cache_error is not None:
                self._on_cache_error(error)


def _status_message(status: int) -> str:
    if status in (401, 403):
        return f"config fetch returned HTTP {status}: check the API key and its project access"
    if status == 404:
        return "config fetch returned HTTP 404: check project_id and env"
    return f"config fetch returned HTTP {status}"


class FileConfigSource:
    """Reads a bundle from a JSON file on disk (local dev, air-gapped, CI)."""

    def __init__(self, path: str | Path) -> None:
        self._path = Path(path)

    def fetch(self) -> FetchResult:
        try:
            stat = self._path.stat()
            raw = self._path.read_text(encoding="utf-8")
            data = parse_json_strict(raw)
        except OSError as exc:
            raise ConfigSourceError(f"could not read config file {self._path}: {exc}") from exc
        except (ValueError, RecursionError) as exc:
            raise InvalidBundleError(f"invalid JSON in config file {self._path}: {exc}") from exc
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
