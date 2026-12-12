# Contributing to the Traffical Python SDK

Thank you for your interest in contributing!

## Getting started

### Prerequisites

- Python 3.10+
- [uv](https://docs.astral.sh/uv/) (manages the venv and dev dependencies via `pyproject.toml`)

### Setup

```bash
cd python-sdk
uv sync
```

### Everyday commands

Run everything from the `python-sdk` package root:

```bash
uv run pytest                 # full suite (unit + conformance)
uv run pytest tests/engine    # just the pure-engine tests
uv run pytest tests/conformance
uv run mypy src/traffical     # must pass --strict (configured in pyproject)
uv run ruff check             # lint
```

All three (pytest, mypy, ruff) must be green before a PR is mergeable.

## Conformance fixtures (sdk-spec)

The cross-language contract lives in the [sdk-spec](https://github.com/traffical/sdk-spec) repository:
JSON schemas plus deterministic test vectors (`test-vectors/fixtures/bundle_*.json` +
`expected_*.json`). `tests/conftest.py` resolves the spec checkout in this order:

1. `TRAFFICAL_SDK_SPEC_PATH` environment variable, if set:
   ```bash
   TRAFFICAL_SDK_SPEC_PATH=/path/to/sdk-spec uv run pytest tests/conformance
   ```
2. Otherwise the sibling directory `../sdk-spec` (the layout of the traffical-sdk workspace).

A pinned `tests/sdk-spec` git submodule (like the PHP SDK's) is planned for the standalone repository;
the `conftest.py` resolution order will stay the same, with the submodule becoming the default.

If a conformance test fails, treat the spec as the source of truth: fix the engine, not the fixture.
Spec changes go through the sdk-spec repository first.

## Project layout

- `src/traffical/engine/` — pure resolution engine: stdlib only, no I/O, no clocks, no globals;
  frozen dataclasses for models. Keep it that way.
- `src/traffical/config/` — bundle sources, store/readiness, background pollers.
- `src/traffical/events/` — event queue, flushers, dedup, BYO assignment logger.
- `src/traffical/client.py` / `async_client.py` — the public sync/async clients.
- `tests/` — `engine/`, `client/`, `conformance/` plus `conftest.py` (fixture loading).
- `examples/` — runnable offline examples; keep them working when the public API changes.

## Code style

- Full type annotations; `mypy --strict` clean.
- PEP 8 / snake_case public API; the surface mirrors the JS and PHP SDKs
  (`get_params`, `decide`, `track_exposure`, `track`, `flush_events`, `close`, `wait_for_ready`,
  `refresh_config`, `get_diagnostics`, `assignment_entries`).
- No comments that narrate the obvious.
- Fail-open: public client methods must never raise into application code; defaults win on errors.
- A contained error goes through `ErrorReporter` (`src/traffical/diagnostics.py`), which counts it and
  rate limits the log line and the `on_error` callback. Do not call `logger.exception` on a request path.
- Numbers read from a bundle, a response or the application's context go through
  `src/traffical/engine/limits.py` before they reach arithmetic.
- Application callbacks (`assignment_logger`, `event_logger`, `on_error`) run inline on a request
  thread. Call them inside a `try` that reports through `ErrorReporter`, and hand them copies, never
  objects the SDK keeps using.
- Defaults that the sdk-spec design contract fixes (batch size, intervals, timeouts) stay as they are.
  Server sizing goes through options and the README, not through different defaults.

## Pull request process

1. Ensure `uv run pytest`, `uv run mypy src/ tests/`, `uv run ruff check .` and
   `uv run ruff format --check .` pass. CI also fails when branch coverage drops below 90%
   (`uv run --with pytest-cov pytest --cov=traffical --cov-branch --cov-fail-under=90`).
2. Update README/examples if the public surface changed.
3. New behavior needs tests; cross-SDK behavior needs a pointer to the matching JS/PHP reference or
   sdk-spec section in the PR description.

## Releases

Versioning and publishing are automated with [release-please](https://github.com/googleapis/release-please)
(the Python-world equivalent of the changesets flow used by `js-sdk`) and PyPI
[trusted publishing](https://docs.pypi.org/trusted-publishers/). Never bump versions by hand.

### How it works

1. **Commit messages drive version bumps** ([Conventional Commits](https://www.conventionalcommits.org/)):
   - `fix: ...` → patch (0.1.0 → 0.1.1)
   - `feat: ...` → minor (0.1.0 → 0.2.0)
   - `feat!: ...` or a `BREAKING CHANGE:` footer → major (pre-1.0: minor)
   - `chore:`/`docs:`/`test:`/`refactor:` → no release
   Where changesets asks "what kind of change is this?" at `bunx changeset` time, here you answer it
   in the commit (squash-merge) message. PR titles should follow the same convention since PRs are
   squash-merged.
2. **Release PR**: on every push to `main`, the `release-please` workflow opens/updates a release PR
   (the analog of changesets' "Version Packages" PR) that bumps `version` in `pyproject.toml` and
   `SDK_VERSION` in `src/traffical/options.py` (via the `x-release-please-version` annotation) and
   updates `CHANGELOG.md`.
3. **Merging the release PR** tags `vX.Y.Z` and creates a GitHub release.
4. **The release triggers `publish.yml`**, which builds with `uv build` and publishes to PyPI via
   trusted publishing (OIDC; the `pypi` GitHub environment, no long-lived API token).

Version state lives in `.release-please-manifest.json` + `release-please-config.json`.

### One-time setup (maintainers)

- On [pypi.org](https://pypi.org/manage/account/publishing/): add a **pending trusted publisher** for
  project `traffical` → owner `traffical`, repository `python-sdk`, workflow `publish.yml`,
  environment `pypi`. The first publish claims the name.
- In the GitHub repo: create the `pypi` environment (optionally with required reviewers as a
  publish gate). Optional: a `RELEASE_PLEASE_TOKEN` PAT secret so CI runs on release PRs
  (the default `GITHUB_TOKEN` cannot trigger downstream workflows).

> **Warning:** publishing to PyPI makes the source public (the sdist contains the full package).
> Do not publish a release while this repository is meant to stay private.

### Release gates

- CI (`ci.yml`) must be green: full test suite including all sdk-spec conformance vector suites
  against the pinned spec version (`SDK_SPEC_VERSION` in `ci.yml`, fetched from the published
  `@traffical/sdk-spec` npm package), `mypy --strict`, `ruff check`, `ruff format --check`, and a
  wheel/sdist build whose contents are checked (`py.typed` present, no test files).
- Publishing to PyPI happens from CI only, never from developer machines.
