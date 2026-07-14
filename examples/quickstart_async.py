"""Asyncio quick start, runnable offline against a local config bundle.

Run from the python-sdk package root:

    uv run python examples/quickstart_async.py

The async client must be entered (or ``start()``-ed) from a running event
loop. In production drop ``config_source``/``disable_cloud_events`` and use
your real api_key.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path

from traffical import AsyncTrafficalClient, TrafficalClientOptions
from traffical.config import FileConfigSource


def bundle_path() -> Path:
    spec = os.environ.get("TRAFFICAL_SDK_SPEC_PATH")
    root = Path(spec) if spec else Path(__file__).resolve().parents[2] / "sdk-spec"
    return root / "test-vectors" / "fixtures" / "bundle_basic.json"


async def main() -> None:
    options = TrafficalClientOptions(
        api_key="sk_example",
        project_id="proj_test",
        env="production",
        org_id="org_test",
        config_source=FileConfigSource(bundle_path()),
        disable_cloud_events=True,  # offline demo: don't send events anywhere
    )

    async with AsyncTrafficalClient(options) as client:
        ready = await client.wait_for_ready(timeout=5.0)
        print(f"ready: {ready}")

        params = await client.get_params(
            context={"userId": "user-xyz"},
            defaults={"ui.primaryColor": "#000000", "pricing.discount": 0},
        )
        print(f"params: {params}")

        decision = await client.decide({"userId": "user-xyz"}, {"pricing.discount": 0})
        print(f"decision {decision.decision_id}: {decision.assignments}")

        client.track_exposure(decision)
        client.track("checkout_completed", {"revenue": 49.0}, decision_id=decision.decision_id)
        await client.flush_events(timeout=2.0)


if __name__ == "__main__":
    asyncio.run(main())
