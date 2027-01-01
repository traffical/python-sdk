# Traffical Python SDK

[Traffical](https://traffical.io) is one control plane for experimentation, feature flags, and adaptive
optimization. Instead of hard-coding decisions, you expose **typed parameters** — numbers, strings, booleans,
and JSON, not just on/off toggles — and control behavior across web, mobile, push, and backend from a single
place. Parameters are resolved **locally in the SDK** (sub-millisecond, no network round trips at runtime), and
metrics are computed **warehouse-native**, against data you own. Start with a feature flag, graduate it to an
A/B test, and let adaptive optimization shift traffic to the winning allocation — all on the same parameter,
without a deploy.

This package is the **official Python SDK** (Python 3.10+) for Traffical, with first-class sync and asyncio
clients.

## Features

- **Local, in-process evaluation** — resolve a cached config bundle with no per-decision network call.
- **Typed parameters with safe defaults** — bool / string / number / JSON, each with a caller-provided
  fallback; every public call is fail-open (your defaults always win on errors).
- **Visible degradation** — every contained error is counted and reported at a bounded rate, and each
  decision says why it carries the values it does. See [Error handling and diagnostics](#error-handling-and-diagnostics).
- **Layered experimentation & targeting** — Google-style layered isolation, condition/attribute segmentation, and
  progressive (percentage) rollouts.
- **Adaptive optimization** — contextual-bandit scoring evaluated client-side.
- **BYO warehouse-native assignment logging** — route structured assignment rows through your own pipeline
  (a DB, a queue, Segment, RudderStack) so assignment data never has to leave your infrastructure.
- **Event tracking** — exposure, decision, and custom track events, batched and flushed on a background
  thread (or asyncio task), with retries and an atexit safety net.
- **Fork-safe by construction** — works under gunicorn pre-fork, celery, and anything else that calls
  `os.fork()` after client creation.
- **Pure, deterministic engine** — `traffical.engine` is stdlib-only (no I/O, no clocks, no globals) and
  conformance-tested against the cross-language SDK spec.

## Modes

- **Bundle mode (default)** — the SDK fetches a config bundle, refreshes it on a background poller, and
  resolves every parameter locally. No per-decision network call.
- **Server mode** — resolution is delegated to the Traffical edge via `POST /v1/resolve`. Use it when you
  want zero client-side evaluation logic.

## Installation

```bash
pip install traffical
# or
uv add traffical
```

Requires Python 3.10+. The only runtime dependency is [httpx](https://www.python-httpx.org/).

## Quick start

```python
from traffical import TrafficalClient, TrafficalClientOptions

client = TrafficalClient(
    TrafficalClientOptions(
        api_key="traffical_sk_…",
        project_id="proj_...",
        env="production",
        org_id="org_...",
    )
)
client.wait_for_ready(timeout=5.0)

# Resolve parameters with defaults as the fallback.
params = client.get_params(
    context={"userId": "user-abc", "country": "US"},
    defaults={"ui.primaryColor": "#000000", "pricing.discount": 0},
)
color = params["ui.primaryColor"]

# decide() returns a Decision (assignments + metadata). Call track_exposure()
# when the user actually sees the treatment.
decision = client.decide({"userId": "user-abc"}, {"ui.primaryColor": "#000000"})
resolved_color = decision.assignments["ui.primaryColor"]
client.track_exposure(decision)

# Custom analytics events, attributed to the decision. Numeric metrics go in
# the value / values options (not properties):
client.track("checkout_completed", value=49.0, decision_id=decision.decision_id)

client.close()  # flushes pending events; also usable as a context manager
```

`TrafficalClient` supports `with`-statement usage; `close()` is idempotent and flushes the event queue.

Every tracked event needs a unit key to be attributed. `track()` takes it from
the decision named by `decision_id` while that decision is among the last
1,000 the client made. In any other case pass `unit_key=...` yourself, for
example when the conversion is tracked by a different process than the one
that decided.

## Async quick start

`AsyncTrafficalClient` has the same surface with awaitable `get_params` / `decide` / `flush_events` /
`close`. Background work runs on the event loop; enter the context manager (or call `start()`) from a
running loop.

```python
import asyncio

from traffical import AsyncTrafficalClient, TrafficalClientOptions


async def main() -> None:
    async with AsyncTrafficalClient(
        TrafficalClientOptions(
            api_key="traffical_sk_…",
            project_id="proj_...",
            env="production",
            org_id="org_...",
        )
    ) as client:
        await client.wait_for_ready(timeout=5.0)
        decision = await client.decide({"userId": "user-abc"}, {"ui.primaryColor": "#000000"})
        client.track_exposure(decision)


asyncio.run(main())
```

## Server evaluation mode

Delegate resolution to the edge worker instead of evaluating a local bundle. Each `get_params()` /
`decide()` performs a `POST /v1/resolve`:

```python
options = TrafficalClientOptions(
    api_key="traffical_sk_…",
    project_id="proj_...",
    env="production",
    org_id="org_...",
    evaluation_mode="server",
)
```

In server mode `wait_for_ready()` returns immediately (there is no bundle to wait for) and resolve failures
fall back to your defaults.

## Warehouse-native assignment logging

Pass an `assignment_logger` callable to route structured per-layer rows through your own pipeline. Each
`AssignmentLogEntry` carries the stable `policy_key` / `allocation_key` used for warehouse joins, plus
`unit_key`, `layer_id`, `decision_id`, timestamps and SDK metadata. Combine with `disable_cloud_events=True`
to keep assignment data entirely on your own infrastructure:

```python
from traffical import AssignmentLogEntry, TrafficalClient, TrafficalClientOptions


def log_assignment(entry: AssignmentLogEntry) -> None:
    my_warehouse.insert("assignments", entry.__dict__)  # DB, queue, CDP, ...


client = TrafficalClient(
    TrafficalClientOptions(
        api_key="traffical_sk_…",
        project_id="proj_...",
        env="production",
        org_id="org_...",
        assignment_logger=log_assignment,
        disable_cloud_events=True,  # keep assignment data on your own infra
    )
)
```

The logger fires on every `decide()` (type `"decision"`) and `track_exposure()` (type `"exposure"`),
independent of `track_decisions`, decision deduplication, and `disable_cloud_events`. A decision event
records that the SDK resolved an allocation for a unit — the intent-to-treat (ITT) signal, whether or not
the unit saw it; an exposure event records that the unit actually experienced its allocation — the
treatment-on-the-treated (TOT) signal. Entries are
deduplicated per `unit:policy:allocation:type` with a 1-hour TTL; set
`deduplicate_assignment_logger=False` to receive every row. The dedup cache
lives in the process. With several workers or pods the same unit can produce
one row per process within the TTL. If you need one row per unit, deduplicate
downstream on `unit_key`, `policy_id` and `type`.

`assignment_id` identifies a row of one decision. It is derived from the
decision, the layer, the policy and the row type, so that row carries the same
id every time it is produced, whether it reached you through
`assignment_logger` or through `assignment_entries()`. Use it to drop a row
that was delivered twice. It does not join rows across decisions: two
decisions for the same unit, in one process or in two, have different ids.

`entry.unit_key_field` names the context field the unit key was read from, for
example `"userId"`. It is on the entry, not in `to_row()`, and it is `None` in
server evaluation mode. If the receiver of your rows needs it, add it to what
you send.

`AssignmentLogEntry.to_row()` maps the entry onto a flat, warehouse-friendly
snake_case row. Two field names are deliberately renamed for the warehouse
convention: the propensity is emitted as **`propensity`** (not `probability`),
and the entry `id` as **`assignment_id`**. Off-policy training columns
(`bucket`, `propensity`, `model_version`, `config_version`) are included, and
any filtered context (`properties`) is spread to the top level as CUPED
covariates. A context field never replaces one of the row's own columns, and a
non-finite number (`NaN`, `Infinity`) is written as `None`, so the row always
serializes to valid JSON.

The logger runs inline on the thread that called `decide()` or
`track_exposure()`. Keep it fast: hand the row to a queue or a batching client
instead of making a network call per row. An exception raised by the logger is
contained and counted in `get_diagnostics().dropped_assignment_logs`.

### Batching rows off the request path

`BatchingSink` is a logger that only appends to a bounded in-memory queue. A
daemon thread hands the queued rows to your handler in batches, so a slow
destination never adds latency to a request:

```python
from traffical import AssignmentLogEntry, BatchingSink


def send(entries: list[AssignmentLogEntry]) -> None:
    my_pipeline.write([entry.to_row() for entry in entries])


sink = BatchingSink(send, batch_size=200, flush_interval_seconds=1.0)
client = TrafficalClient(TrafficalClientOptions(..., assignment_logger=sink))
...
client.close()
sink.close()  # delivers what is still queued
```

The handler gets full batches of `batch_size` rows. Rows that do not fill a
batch go out once per `flush_interval_seconds`, so under steady load the number
of handler calls is close to rows divided by `batch_size`.

When the queue is full (`max_queue_size`, default 10,000) the oldest row is
dropped and counted in `sink.dropped_count`. A handler that raises loses its
batch, counted in `sink.failed_count` and reported through the sink's own
`on_error`. Retries are the handler's job. The sink is fork-aware like the
client, and it works for `event_logger` too.

The sink keeps its own counters (`dropped_count`, `failed_count`,
`delivered_count`, `queue_size`). They are not part of
`client.get_diagnostics()`, so a health check that should notice a failing
destination has to read both.

`sink.close(timeout)` starts no new handler call after the timeout, but it
does not interrupt one that is running. Give the handler its own timeout, and
count it into the time your process has for shutting down.

### Sending the rows from another service

When the process that decides is not the one that reports, take the rows with
`assignment_entries()` and carry them yourself, for example in your API
response:

```python
decision = client.decide(context, defaults)
return {
    "items": rank(decision.assignments),
    "assignments": [entry.to_row() for entry in client.assignment_entries(decision)],
}
```

`assignment_entries(decision)` returns one entry per matched layer. It applies
no deduplication and does not call `assignment_logger`. Pass `"exposure"` as
the second argument for exposure rows. The receiver forwards each row to your
pipeline unchanged. Calling it again for the same decision returns rows with
the same `assignment_id`, so a retried response does not create new rows
downstream if the receiver deduplicates on that id. A new request makes a new
decision and with it new ids.

## Full events through your own pipeline

`event_logger` receives every event the SDK builds, in the shape the SDK sends
to Traffical: `decision`, `exposure` and `track` events as plain dicts. Use it
when your pipeline should carry the complete event stream, not only the
assignment rows:

```python
from traffical import Event


def forward(event: Event) -> None:
    my_pipeline.send(event["type"], event)


client = TrafficalClient(
    TrafficalClientOptions(..., event_logger=forward, disable_cloud_events=True)
)
```

The logger sees the same events that cloud delivery sends, after decision and
exposure deduplication, and it keeps working with `disable_cloud_events=True`.
Each call gets its own copy in which non-finite numbers are already `None`, so
the dict serializes to strict JSON. It runs inline like `assignment_logger`.
An exception is contained and counted in `get_diagnostics().dropped_event_logs`.

## Error handling and diagnostics

No public method raises into your code. When something fails, the SDK returns
the defaults you passed and records what happened in three places.

**The decision itself.** `decision.metadata.reason` is one of:

| Reason | Meaning |
|--------|---------|
| `"resolved"` | A policy matched and supplied at least one value |
| `"default"` | Resolution ran, no policy matched, parameter defaults apply |
| `"no-bundle"` | No config bundle is available yet, your defaults apply |
| `"error"` | Resolution failed and was contained, your defaults apply |

**Counters.** `client.get_diagnostics()` returns a snapshot that is cheap
enough for a health check or a metrics scrape:

```python
d = client.get_diagnostics()
d.has_bundle                          # False: serving caller defaults
d.config_version                      # version of the bundle in use
d.consecutive_config_fetch_failures   # > 0: config refresh is failing, values may be stale
d.resolution_errors                   # decide()/get_params() calls that fell back to defaults
d.dropped_assignment_logs             # assignment_logger calls that raised
d.dropped_event_logs                  # event_logger calls that raised
d.rejected_bundles                    # bundles that failed validation and were discarded
d.events_dropped, d.events_rejected   # queue overflow / refused or unserializable events
d.event_delivery_disabled             # the API key was rejected for event delivery
d.last_error                          # ErrorInfo(tag, name, message) of the latest contained error
```

**Reports.** Each contained error is logged as a warning on the `traffical`
logger and passed to the optional `on_error(tag, error)` callback. Both are
rate limited: a failure that repeats on every request produces one report per
five minutes, with a count of the repeats in between. Use `on_error` to forward
contained errors to your error tracker. If you forward them to a logger
instead, each error shows up twice, because the SDK already logs it:

```python
options = TrafficalClientOptions(
    ...,
    on_error=lambda tag, error: sentry_sdk.capture_exception(error),
)
```

### Config bundles

A bundle is validated as a whole before it is used, whether it was fetched,
read from a file or passed as `local_config`. A bundle that fails validation is
discarded and the last good one stays in use. A failed fetch is retried with
exponential backoff and never clears the bundle you already have.

`wait_for_ready()` returns `True` once a bundle is available. Without a
timeout it returns as soon as the first fetch attempt has finished, so it
returns `False` instead of blocking when the config cannot be fetched. With a
timeout it keeps waiting for a bundle until the timeout elapses. Either way the
client keeps retrying in the background and serves your defaults meanwhile.

### Config cache and on-demand refresh

Set `config_cache_path` to keep the last fetched bundle in a file. A process
that starts while the config endpoint is unreachable then resolves against
that bundle instead of your defaults:

```python
TrafficalClientOptions(..., config_cache_path="/var/cache/myapp/traffical-bundle.json")
```

The cache applies to the built-in HTTP source. With a custom `config_source`
the option is ignored: the file is neither read nor written. The cache is read
once at construction and takes precedence over `local_config`, because it is
newer. Each successful fetch replaces the file
through a rename, so processes that share the path never read a partial file.
A cache file that does not validate is deleted and counted in
`rejected_bundles`. A path that cannot be written is reported through
`on_error` and the fetched bundle is used all the same. Point the path at
storage that survives a restart of the process. A container's own filesystem
does not survive a replaced container, a mounted volume does.

`refresh_config()` fetches the config now instead of at the next interval. It
returns `True` when the fetch succeeded, which includes "nothing changed". On
failure the held bundle stays in use.

## Sizing for a server process

The defaults are the same across all Traffical SDKs and suit a single user's
device. A server process that decides for many units should raise three of
them:

| Option | Default | Suggested for a busy server | Why |
|--------|---------|-----------------------------|-----|
| `dedup_max_entries` | `10000` | distinct units a process serves per hour, times the policies a unit matches, times 2 if you call `track_exposure()` | The assignment-logger cache holds one entry per unit, policy and row type. A full cache evicts its oldest entry, and that row is logged again |
| `batch_size` | `10` | `200` to `1000` | One request carries up to 1,000 events. Larger values are capped at 1,000 |
| `max_event_queue_size` | `1000` | `10000` or more | A full queue drops its oldest event (`events_dropped`) |

`batch_size` and `max_event_queue_size` only matter when the SDK delivers
events to Traffical. Each dedup entry costs roughly 200 bytes.

The decision cache holds one entry per unit and outcome. For a policy that
decides with a probability, the probability and the context it logs are part of
the outcome, so a contextual policy needs one entry per unit and context.

## Shutdown

`close()` delivers queued events and stops the background threads. It returns
within `close_timeout_seconds` (default 10) even when the events endpoint does
not answer. Events that could not be sent in that time are dropped. Pass
`close(timeout=...)` to choose the budget per call, and keep it below the grace
period your orchestrator gives a terminating process.

## Options reference

`TrafficalClientOptions` is a frozen dataclass; construct it with keyword arguments.

| Option | Default | Description |
|--------|---------|-------------|
| `api_key`, `project_id`, `env`, `org_id` | — | Required scoping + auth |
| `base_url` | `https://sdk.traffical.io` | Control-plane base URL |
| `evaluation_mode` | `"bundle"` | `"bundle"` (local) or `"server"` (`POST /v1/resolve`) |
| `refresh_interval_seconds` | `60.0` | Bundle refresh interval (seconds); `<= 0` fetches once, no background refresh |
| `config_timeout_seconds` | `10.0` | HTTP timeout for config-bundle fetch (seconds) |
| `events_timeout_seconds` | `10.0` | HTTP timeout for event delivery (seconds) |
| `resolve_timeout_seconds` | `5.0` | HTTP timeout for server-mode resolve calls (seconds) |
| `track_decisions` | `True` | Emit decision events on `decide()` |
| `decision_dedup_ttl_seconds` | `3600.0` | Decision-event dedup window (seconds). Within it, a unit's decision is reported again only if the outcome changes: the values, the policy or the allocation |
| `deduplicate_exposures` | `True` | Session-dedup exposures per unit/policy/allocation |
| `exposure_session_ttl_seconds` | `1800.0` | Exposure session-dedup window (seconds; 30 min) |
| `batch_size` | `10` | Auto-flush threshold; at most 1,000 events go into one request |
| `flush_interval_seconds` | `30.0` | Background flush interval (seconds) |
| `max_event_queue_size` | `1000` | Bounded event queue; overflow drops oldest |
| `event_max_retries` | `3` | Delivery retries per batch |
| `assignment_logger` | `None` | BYO warehouse logger, `(AssignmentLogEntry) -> None` |
| `deduplicate_assignment_logger` | `True` | Dedup logger rows per unit/policy/allocation/type |
| `disable_cloud_events` | `False` | Stop sending events to Traffical |
| `local_config` | `None` | Bootstrap/offline `ConfigBundle` (or raw `dict`); an invalid one is dropped and reported |
| `config_source` | `None` | Custom bundle source (`FileConfigSource`, `InlineConfigSource`, `CallableConfigSource`, or your own) |
| `transport`, `async_transport` | `None` | httpx transport seams (e.g. `MockTransport` in tests) |
| `on_error` | `None` | `(tag, error) -> None`, called for contained errors at a bounded rate |
| `event_logger` | `None` | `(event: dict) -> None`, called with every decision, exposure and track event |
| `dedup_max_entries` | `10000` | Capacity of each dedup cache (decisions, exposures, assignment logger) |
| `config_cache_path` | `None` | File that keeps the last fetched bundle for the next start |
| `close_timeout_seconds` | `10.0` | Upper bound for `close()` when called without a timeout |

## Fork safety (gunicorn, celery, …)

Pre-fork servers `os.fork()` after your app module — and your client — are created. Background threads do
not survive a fork, and inherited locks can be held by threads that no longer exist. The SDK handles this
automatically via `os.register_at_fork`:

- locks in the event queue, flusher, dedup caches, and config poller are re-armed in the child,
- dead background threads (event flusher, config poller) are dropped and restarted lazily on next use,
- the child opens its own HTTP connections instead of sharing the parent's sockets,
- events queued before the fork stay with the parent, so they are delivered once,
- each child process flushes its own events; an atexit/`weakref.finalize` safety net stops flushers of
  clients that are garbage-collected without `close()`.

What you should know:

- Creating the sync client at module import (pre-fork) is safe. Creating it once per worker, for example
  in a FastAPI lifespan or a gunicorn `post_fork` hook, is just as good and keeps startup errors per worker.
- Call `close()` (or `flush_events()`) in worker shutdown hooks if you need a hard delivery guarantee.
- The asyncio client is bound to the event loop it was started on; create it per process/loop, not pre-fork.
- If you pass your own `transport`, the SDK cannot reopen its connections after a fork. Create the client
  after the fork in that case.

## Cross-language conformance

The Python SDK shares the language-agnostic [Traffical SDK spec](https://github.com/traffical/sdk-spec)
(0.10.0) with the JS/TS, iOS and PHP SDKs: the same SHA-256 v2 (UTF-8 byte) assignment hashing, the same layered
resolution engine, and the same contextual-bandit scoring. Every release is gated on the spec's
deterministic conformance vectors — all resolution fixture suites (`basic`, `conditions`,
`conditions_omitted`, `contextual`, `contextual_boundary`, `contextual_gamma_zero`,
`contextual_high_floor`, `edge_policies`, `per_layer_unit_key`, `empty_unit_key`, `numeric_unit_key`,
`unicode`, plus the entity-weight and resolve vectors) — so a given unit buckets identically on every
platform.

The 0.7.0 drift-remediation vectors lock the cross-SDK behavior decisions this SDK implements: empty layer
`unitKey` overrides skip the layer (S1), numeric unit keys stringify via ECMAScript `Number::toString`
(S2), strict condition typing with `.length` paths (S3), single-event exposure with session dedup (S4),
omitted relational values never match (S5), the `safeGamma`/`effectiveFloor` softmax guards (S6), and
`modelVersion = generatedAt ?? modelVersion` (S7). Emitted exposure/decision/track payloads are also
validated against `events.schema.json` and the `events_conformance.json` vectors.

The host-safety vectors (S11, `hostile_bundles.json`) run as part of the same suite. They feed the SDK
malformed and out-of-range bundles, refresh hints and allocation counts and require that each one is
either rejected whole or resolved without raising, with events that serialize to strict JSON.

## Examples

Runnable scripts live in [examples/](examples/): a sync quick start, an asyncio variant, and a FastAPI
integration. They run offline against a local bundle file (`FileConfigSource`), so no API key is needed.

## Development

```bash
uv sync                                  # create the venv + install dev deps
uv run pytest                            # full suite (unit + conformance)
uv run mypy src/traffical                # strict type checking
uv run ruff check                        # lint
```

Conformance fixtures are loaded from the sdk-spec checkout, resolved from the `TRAFFICAL_SDK_SPEC_PATH`
environment variable and defaulting to the sibling `../sdk-spec` directory:

```bash
TRAFFICAL_SDK_SPEC_PATH=/path/to/sdk-spec uv run pytest tests/conformance
```

Conformance tests skip when the checkout is missing. Set `TRAFFICAL_REQUIRE_SPEC_FIXTURES=1` to fail the
run instead, as CI does.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full workflow.

## License

MIT — see [LICENSE](LICENSE).
