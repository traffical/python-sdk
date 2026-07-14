"""Sync quick start, runnable offline against a local config bundle.

Run from the python-sdk package root:

    uv run python examples/quickstart_sync.py

In production drop ``config_source``/``disable_cloud_events`` and use your real
api_key; the client then fetches and polls the bundle from the Traffical API.
"""

from __future__ import annotations

import os
from pathlib import Path

from traffical import TrafficalClient, TrafficalClientOptions
from traffical.config import FileConfigSource


def bundle_path() -> Path:
    spec = os.environ.get("TRAFFICAL_SDK_SPEC_PATH")
    root = Path(spec) if spec else Path(__file__).resolve().parents[2] / "sdk-spec"
    return root / "test-vectors" / "fixtures" / "bundle_basic.json"


def main() -> None:
    options = TrafficalClientOptions(
        api_key="sk_example",
        project_id="proj_test",
        env="production",
        org_id="org_test",
        config_source=FileConfigSource(bundle_path()),
        disable_cloud_events=True,  # offline demo: don't send events anywhere
    )

    with TrafficalClient(options) as client:
        ready = client.wait_for_ready(timeout=5.0)
        print(f"ready: {ready}")

        params = client.get_params(
            context={"userId": "user-abc"},
            defaults={"ui.primaryColor": "#000000", "pricing.discount": 0},
        )
        print(f"params: {params}")

        decision = client.decide({"userId": "user-abc"}, {"ui.primaryColor": "#000000"})
        print(f"decision {decision.decision_id}: {decision.assignments}")

        client.track_exposure(decision)
        client.track("checkout_completed", {"revenue": 49.0}, decision_id=decision.decision_id)
        client.flush_events(timeout=2.0)


if __name__ == "__main__":
    main()
