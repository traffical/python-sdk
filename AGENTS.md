# Agent Guidelines for the Traffical Python SDK

## Important Files

- **`CONTRIBUTING.md`** — full development workflow (uv, pytest, mypy, ruff, conformance fixtures).
  Always read and follow it when making changes.

## Hard Rules

- `src/traffical/engine/` must stay pure: stdlib only, no I/O, no clocks, no globals, frozen dataclasses.
- Public client methods are fail-open — they return the caller's defaults instead of raising.
- The cross-language contract in `../sdk-spec` is authoritative. If a conformance vector fails, fix the
  code, never the fixture.
- Never manually edit the version (`pyproject.toml` + `SDK_VERSION` in `src/traffical/options.py`)
  outside a dedicated release commit.

## Workflow

Run from the package root:

```bash
uv sync
uv run pytest
uv run mypy src/traffical   # --strict, configured in pyproject
uv run ruff check
```

All three must be green before committing. Conformance fixtures resolve via `TRAFFICAL_SDK_SPEC_PATH`,
defaulting to the sibling `../sdk-spec` (see `tests/conftest.py`).
