from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version

from bluegreen.diagnose import HealthCheck
from bluegreen.operator import BLUE, GREEN, CutoverState, StreamOperator, StructuredStream
from bluegreen.state_compat import (
    MigrationAdvice,
    MigrationRecommender,
    Verdict,
    check_migration,
)

try:
    __version__ = version("bluegreen")
except PackageNotFoundError:
    __version__ = "0.0.0-dev"

try:
    from bluegreen._build_meta import GIT_SHA as __git_sha__
except ImportError:
    __git_sha__ = "dev"

__all__ = [
    "BLUE",
    "GREEN",
    "CutoverState",
    "HealthCheck",
    "MigrationAdvice",
    "MigrationRecommender",
    "StreamOperator",
    "StructuredStream",
    "Verdict",
    "__git_sha__",
    "__version__",
    "check_migration",
]


def __getattr__(name: str):
    """Lazy-import fileops to avoid pulling in pyarrow at import time."""
    if name in ("cp", "sync", "rm", "CopyResult", "SourceFileVanishedError"):
        from bluegreen import fileops

        return getattr(fileops, name)
    raise AttributeError(f"module 'bluegreen' has no attribute {name!r}")
