"""Shared test helpers: sdk-spec path resolution and conformance fixture loading.

Conformance tests skip when the sdk-spec checkout is absent, which is right
for a contributor without it but would let CI pass without running them.
Setting ``TRAFFICAL_REQUIRE_SPEC_FIXTURES=1`` turns a missing checkout into a
failed run.
"""

import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

PACKAGE_ROOT = Path(__file__).resolve().parent.parent


def sdk_spec_path() -> Path:
    """Path to the sdk-spec checkout: $TRAFFICAL_SDK_SPEC_PATH or sibling ../sdk-spec."""
    override = os.environ.get("TRAFFICAL_SDK_SPEC_PATH")
    if override:
        return Path(override).resolve()
    return (PACKAGE_ROOT.parent / "sdk-spec").resolve()


def load_fixture(name: str) -> Any:
    """Loads a JSON fixture from sdk-spec/test-vectors/fixtures ('.json' optional)."""
    file_name = name if name.endswith(".json") else f"{name}.json"
    path = sdk_spec_path() / "test-vectors" / "fixtures" / file_name
    with path.open(encoding="utf-8") as f:
        return json.load(f)


def spec_fixtures_available() -> bool:
    return (sdk_spec_path() / "test-vectors" / "fixtures").is_dir()


def pytest_sessionstart(session: pytest.Session) -> None:
    if os.environ.get("TRAFFICAL_REQUIRE_SPEC_FIXTURES") == "1" and not spec_fixtures_available():
        raise pytest.UsageError(
            f"sdk-spec fixtures are required but were not found at {sdk_spec_path()}"
        )


@pytest.fixture(scope="session")
def spec_path() -> Path:
    return sdk_spec_path()


@pytest.fixture(scope="session")
def fixture_loader() -> Callable[[str], Any]:
    return load_fixture
