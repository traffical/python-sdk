"""FastAPI integration: one client per process, created in the lifespan.

Requires extra dependencies (not part of the SDK):

    pip install fastapi uvicorn

Run from the python-sdk package root:

    uv run --with fastapi --with uvicorn uvicorn examples.fastapi_app:app

Then: curl 'http://127.0.0.1:8000/checkout?user_id=user-abc'

Notes:
- The sync TrafficalClient is used here on purpose: get_params()/decide() are
  sub-millisecond local lookups in bundle mode, so they are safe to call from
  async handlers without blocking concerns.
- Under gunicorn pre-fork workers the SDK re-arms its locks, restarts its
  background threads and opens its own connections in each child
  (os.register_at_fork), so a module-level client is fine too.
- wait_for_ready() returns False when no bundle could be loaded. The app still
  starts and serves the defaults passed to decide(); /healthz shows the state.
- Assignment rows go through a BatchingSink, so the request only appends to a
  queue. Replace write_rows() with a call to your own pipeline. The response
  also carries the rows, for the case where the caller reports them instead.
- close() is bounded by close_timeout_seconds; keep that below the grace period
  a terminating process gets.
- This demo runs offline against a local bundle file; in production drop
  config_source/disable_cloud_events and use your real api_key.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request

from traffical import AssignmentLogEntry, BatchingSink, TrafficalClient, TrafficalClientOptions
from traffical.config import FileConfigSource


def bundle_path() -> Path:
    spec = os.environ.get("TRAFFICAL_SDK_SPEC_PATH")
    root = Path(spec) if spec else Path(__file__).resolve().parents[2] / "sdk-spec"
    return root / "test-vectors" / "fixtures" / "bundle_basic.json"


def write_rows(entries: list[AssignmentLogEntry]) -> None:
    """Runs on the sink's thread, never on a request. Send the batch to your pipeline here."""
    for entry in entries:
        print(entry.to_row())


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    sink: BatchingSink[AssignmentLogEntry] = BatchingSink(write_rows, batch_size=200)
    client = TrafficalClient(
        TrafficalClientOptions(
            api_key="sk_example",
            project_id="proj_test",
            env="production",
            org_id="org_test",
            config_source=FileConfigSource(bundle_path()),
            disable_cloud_events=True,
            assignment_logger=sink,
            dedup_max_entries=200_000,
            close_timeout_seconds=5.0,
        )
    )
    client.wait_for_ready(timeout=5.0)
    app.state.traffical = client
    try:
        yield
    finally:
        client.close()  # flushes pending events
        sink.close()  # delivers the rows that are still queued


app = FastAPI(lifespan=lifespan)


@app.get("/checkout")
async def checkout(request: Request, user_id: str) -> dict[str, object]:
    client: TrafficalClient = request.app.state.traffical
    decision = client.decide(
        context={"userId": user_id},
        defaults={"ui.primaryColor": "#000000", "pricing.discount": 0},
    )
    client.track_exposure(decision)
    return {
        "user_id": user_id,
        "decision_id": decision.decision_id,
        "params": decision.assignments,
        "reason": decision.metadata.reason,
        "assignments": [entry.to_row() for entry in client.assignment_entries(decision)],
    }


@app.get("/healthz")
async def healthz(request: Request) -> dict[str, object]:
    client: TrafficalClient = request.app.state.traffical
    diagnostics = client.get_diagnostics()
    return {
        "has_bundle": diagnostics.has_bundle,
        "config_version": diagnostics.config_version,
        "consecutive_config_fetch_failures": diagnostics.consecutive_config_fetch_failures,
        "resolution_errors": diagnostics.resolution_errors,
        "dropped_assignment_logs": diagnostics.dropped_assignment_logs,
        "dropped_event_logs": diagnostics.dropped_event_logs,
    }
