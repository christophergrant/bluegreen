# Bluegreen — Development Guide

## Prerequisites

- [uv](https://docs.astral.sh/uv/) (Python package/project manager)
- Python 3.10+
- Git

## Getting Started

After cloning, run the one-time setup:

```bash
make install
```

This does two things:

1. Installs all dev dependencies (`ruff`, `ty`, `pre-commit`, `pytest`) into a
   uv-managed virtual environment.
2. Installs a git **pre-commit hook** that blocks commits failing lint, format,
   or type checks.

## Common Operations

### Run all checks (lint + typecheck + format)

```bash
make check
```

This is the default target, so plain `make` does the same thing.

### Lint

```bash
make lint
```

Runs `ruff check` against `src/` and `tests/`. To auto-fix what ruff can:

```bash
uv run ruff check --fix src/ tests/
```

### Format

```bash
make format
```

Rewrites files in place with `ruff format`. To verify formatting without
changing files:

```bash
uv run ruff format --check src/ tests/
```

### Type Check

```bash
make typecheck
```

Runs `ty check` with the config in `pyproject.toml`. Third-party imports
(`pyspark`, `databricks`, `opentelemetry`) are allowed-unresolved since they're
runtime-only dependencies.

### Run Tests

```bash
make test
```

Unit tests mock PySpark, so **no Spark cluster is required**. Integration tests
use real PySpark; run with `make test-integration`.

### Add a Dependency

Runtime dependency:

```bash
uv add <package>
```

Dev-only dependency:

```bash
uv add --group dev <package>
```

Then commit the updated `pyproject.toml` and `uv.lock`.

## CLI Commands

The `bluegreen` CLI is the operational companion to Databricks Asset Bundles. It
handles the parts DABs doesn't: promoting, waiting, cleaning up, and diagnosing
blue-green deployments.

```bash
# Trigger cutover from GREEN to BLUE
uv run bluegreen promote --signal-dir /Volumes/.../signals --run-id 12345

# Wait for cutover to complete (polls, exits 0 on success)
uv run bluegreen wait --signal-dir /Volumes/.../signals --run-id 12345 --timeout 300

# Clean up signal files and leftover green artifacts
uv run bluegreen cleanup --signal-dir /Volumes/.../signals

# Run health diagnostics
uv run bluegreen diagnose --job-id 98765 --signal-dir /Volumes/.../signals --json
```

All commands work against both **local paths** and **remote Databricks
Volumes/DBFS paths** (auto-detected; requires a configured Databricks SDK).

| Command     | Purpose                                          |
| ----------- | ------------------------------------------------ |
| `promote`   | Write a promote signal file to trigger cutover   |
| `wait`      | Poll until the blue-green cutover completes      |
| `cleanup`   | Remove signal files and leftover green artifacts |
| `diagnose`  | Run health checks on the deployment              |

## Project Layout

```
src/bluegreen/
├── __init__.py      # Public exports
├── __main__.py      # python -m bluegreen entry point
├── cli.py           # Argparse CLI (promote, wait, cleanup, diagnose)
├── diagnose.py      # Health-check diagnostics (no Spark required)
├── operator.py      # StreamOperator — core blue-green coordinator
└── telemetry.py     # Optional OpenTelemetry tracing

tests/
├── conftest.py              # PySpark mocking fixtures
├── test_operator.py         # Unit tests for StreamOperator internals
├── test_streams.py          # Functional tests for the user-facing API
└── test_tla_invariants.py   # TLA+ safety/liveness property tests
```

## Pre-commit Hook

Every `git commit` automatically runs:

1. `ruff check` — linting
2. `ruff format --check` — formatting verification
3. `ty check` — type checking

If any check fails, the commit is blocked. Fix the issues and try again.

The hook source lives in `hooks/pre-commit` (tracked in the repo) and is
copied to `.git/hooks/` by `make install`. If you need to bypass it in an
emergency:

```bash
git commit --no-verify -m "wip: skip checks"
```

## Makefile Reference

| Target      | Description                                    |
| ----------- | ---------------------------------------------- |
| `check`     | Run all checks (default target)                |
| `lint`      | Run ruff linter                                |
| `format`    | Auto-format with ruff                          |
| `typecheck` | Run ty type checker                            |
| `test`      | Run unit tests (excludes integration)          |
| `test-integration` | Run integration tests (requires PySpark) |
| `install`   | Install dev deps + git hook                    |
| `help`      | Show all available targets                     |
