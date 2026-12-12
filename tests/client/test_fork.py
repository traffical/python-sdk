"""A forked child uses its own connections and does not resend the parent's events.

Runs a real ``os.fork()`` against a local HTTP server. The server records the
client port of every request, which identifies the connection it arrived on.
"""

from __future__ import annotations

import json
import os
import sys
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest
from conftest import load_fixture, spec_fixtures_available

from traffical import TrafficalClient, TrafficalClientOptions

pytestmark = [
    pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork"),
    pytest.mark.skipif(not spec_fixtures_available(), reason="sdk-spec fixtures not checked out"),
    pytest.mark.filterwarnings("ignore:.*fork.*:DeprecationWarning"),
]


class Recorder:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.requests: list[tuple[str, int, list[str]]] = []

    def record(self, path: str, port: int, events: list[str]) -> None:
        with self.lock:
            self.requests.append((path, port, events))

    def snapshot(self) -> list[tuple[str, int, list[str]]]:
        with self.lock:
            return list(self.requests)


def make_handler(recorder: Recorder, bundle: dict[str, Any]) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _reply(self, payload: dict[str, Any]) -> None:
            body = json.dumps(payload).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            recorder.record("config", self.client_address[1], [])
            self._reply(bundle)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            payload = json.loads(self.rfile.read(length))
            names = [str(event.get("event")) for event in payload["events"]]
            recorder.record("events", self.client_address[1], names)
            self._reply({"accepted": True})

        def log_message(self, format: str, *args: Any) -> None:
            return

    return Handler


@pytest.fixture
def server() -> Iterator[tuple[str, Recorder]]:
    bundle = load_fixture("bundle_basic")
    recorder = Recorder()
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(recorder, bundle))
    httpd.daemon_threads = True
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}", recorder
    finally:
        httpd.shutdown()
        httpd.server_close()


def _child(client: TrafficalClient) -> int:
    """Runs in the forked child; returns its exit status."""
    poller = client._poller
    if poller is None:
        return 10
    poller.poll_once()
    if client.get_diagnostics().consecutive_config_fetch_failures != 0:
        return 11
    decision = client.decide({"userId": "user-abc"}, {"ui.buttonText": "Buy"})
    if decision.metadata.reason != "resolved":
        return 12
    client.track("from child", unit_key="user-abc")
    if not client.flush_events(timeout=5.0):
        return 13
    return 0


def test_forked_child_opens_its_own_connections(
    server: tuple[str, Recorder], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Keeps httpx from consulting the system proxy configuration, which is not
    # safe to query in a forked child on macOS.
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    base_url, recorder = server
    options = TrafficalClientOptions(
        api_key="sk_test",
        project_id="proj_test",
        env="production",
        org_id="org_test",
        base_url=base_url,
        refresh_interval_seconds=3600.0,
        flush_interval_seconds=3600.0,
        batch_size=100,
        track_decisions=False,
    )
    client = TrafficalClient(options)
    try:
        assert client.wait_for_ready(timeout=5.0)
        client.track("before fork, sent", unit_key="user-abc")
        assert client.flush_events(timeout=5.0)
        parent_ports = {port for _, port, _ in recorder.snapshot()}
        assert len(parent_ports) == 2
        requests_before_fork = len(recorder.snapshot())

        client.track("before fork, queued", unit_key="user-abc")

        sys.stdout.flush()
        sys.stderr.flush()
        pid = os.fork()
        if pid == 0:
            status = 99
            try:
                status = _child(client)
            finally:
                os._exit(status)

        _, wait_status = os.waitpid(pid, 0)
        assert os.waitstatus_to_exitcode(wait_status) == 0

        child_requests = recorder.snapshot()[requests_before_fork:]
        # The child fetches config at least once (its restarted poller may add
        # a second fetch) and sends exactly one batch.
        child_paths = [path for path, _, _ in child_requests]
        assert "config" in child_paths
        assert child_paths.count("events") == 1
        child_ports = {port for _, port, _ in child_requests}
        assert child_ports.isdisjoint(parent_ports)
        assert [names for _, _, names in child_requests if names] == [["from child"]]

        assert client.flush_events(timeout=5.0)
        sent = [name for _, _, names in recorder.snapshot() for name in names]
        assert sent.count("before fork, queued") == 1
        assert sent.count("from child") == 1
    finally:
        client.close(timeout=2.0)
