.DEFAULT_GOAL := check

# ── individual targets ────────────────────────────────────────────────────

.PHONY: lint format typecheck test test-integration check install

lint:          ## Run ruff linter
	uv run ruff check src/ tests/

format:        ## Run ruff formatter (write mode)
	uv run ruff format src/ tests/

typecheck:     ## Run ty type checker
	uv run ty check

test:          ## Run unit tests (excludes integration)
	uv run pytest tests/ -v --ignore=tests/integration -n auto --dist loadfile

test-integration:  ## Run integration tests (requires PySpark)
	uv run --group integration pytest tests/integration/ -v

# ── aggregate targets ─────────────────────────────────────────────────────

check: lint typecheck  ## Run all checks (lint + typecheck)
	uv run ruff format --check src/ tests/

# ── setup ─────────────────────────────────────────────────────────────────

install:       ## Install dev deps + git pre-commit hook
	uv sync --group dev
	@mkdir -p .git/hooks
	cp hooks/pre-commit .git/hooks/pre-commit
	chmod +x .git/hooks/pre-commit
	@echo "✓ pre-commit hook installed"

help:          ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-15s\033[0m %s\n", $$1, $$2}'
