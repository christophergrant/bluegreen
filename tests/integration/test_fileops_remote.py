"""
Databricks Connect integration tests for bluegreen.fileops (cp & sync).

Uses ``databricks-labs-pytester`` fixtures (``make_volume``, ``spark``, ``ws``)
to test against real Unity Catalog Volumes on a workspace.  Skips gracefully
when no Databricks auth is configured.

Run with::

    DATABRICKS_HOST=... DATABRICKS_TOKEN=... \
    uv run --group remote-integration pytest tests/integration/test_fileops_remote.py -v

Set ``DATABRICKS_SERVERLESS_COMPUTE_ID=auto`` for serverless compute.
"""

from __future__ import annotations

import io
import os

import pytest

from bluegreen.fileops import CopyResult, cp, sync

NUM_FILES = 50
FILE_SIZE = 256

# ── Skip entire module when no Databricks auth is available ─────────────────

pytestmark = pytest.mark.skipif(
    not os.environ.get("DATABRICKS_HOST"),
    reason="DATABRICKS_HOST not set - skipping remote integration tests",
)


# ── Helpers ─────────────────────────────────────────────────────────────────


def _upload_test_files(
    ws,
    base_path: str,
    num_files: int = NUM_FILES,
    size: int = FILE_SIZE,
):
    """Upload *num_files* random files to *base_path* via the Databricks Files API."""
    for i in range(num_files):
        batch = i // 50
        fpath = f"{base_path}/batch_{batch}/file_{i:05d}.bin"
        ws.files.upload(fpath, io.BytesIO(os.urandom(size)), overwrite=True)


def _list_volume_files_recursive(ws, path: str) -> list:
    """Recursively list all files under *path* via the Databricks Files API."""
    results: list = []
    try:
        entries = list(ws.files.list_directory_contents(path))
    except Exception:
        return results
    for entry in entries:
        if entry.is_directory:
            sub = f"{path}/{entry.name}" if not entry.path else entry.path
            results.extend(_list_volume_files_recursive(ws, sub))
        else:
            results.append(entry)
    return results


# ── Fixtures ────────────────────────────────────────────────────────────────


@pytest.fixture
def vol_path(make_volume):
    """Create an ephemeral Unity Catalog Volume and return its ``/Volumes/`` path."""
    vol = make_volume()
    return f"/Volumes/{vol.catalog_name}/{vol.schema_name}/{vol.name}"


@pytest.fixture
def populated_src(ws, vol_path):
    """Upload test files to a ``src`` subdirectory inside the test volume."""
    src = f"{vol_path}/src"
    _upload_test_files(ws, src)
    return src


# ── Tests ───────────────────────────────────────────────────────────────────


def test_cp_volumes(spark, ws, populated_src, vol_path):
    """Copy real Volumes and verify via ``ws.files.list_directory_contents``."""
    dst = f"{vol_path}/cp_dst"
    result = cp(spark, populated_src, dst, strategy="spark", partitions=4)

    assert isinstance(result, CopyResult)
    assert result.files_copied == NUM_FILES
    assert result.files_failed == 0

    listed = _list_volume_files_recursive(ws, dst)
    assert len(listed) == NUM_FILES


def test_cp_strategy_spark(spark, populated_src, vol_path):
    """Force ``strategy='spark'`` and verify ``result.strategy == 'mapInArrow'``."""
    dst = f"{vol_path}/cp_strat_dst"
    result = cp(spark, populated_src, dst, strategy="spark", partitions=4)

    assert result.strategy == "mapInArrow"
    assert result.files_copied == NUM_FILES


def test_sync_volumes_full(spark, populated_src, vol_path):
    """Full sync to empty Volume destination."""
    dst = f"{vol_path}/sync_full_dst"
    result = sync(spark, populated_src, dst, partitions=4)

    assert result.files_copied == NUM_FILES
    assert result.files_failed == 0
    assert result.bytes_copied == NUM_FILES * FILE_SIZE


def test_sync_volumes_incremental(spark, ws, populated_src, vol_path):
    """Modify 5 source files (different size) and sync; only delta is copied."""
    dst = f"{vol_path}/sync_incr_dst"

    # Initial full copy
    cp(spark, populated_src, dst, strategy="spark", partitions=4)

    # Re-upload 5 source files with double the size (triggers size-based diff)
    for i in range(5):
        fpath = f"{populated_src}/batch_0/file_{i:05d}.bin"
        ws.files.upload(fpath, io.BytesIO(os.urandom(FILE_SIZE * 2)), overwrite=True)

    result = sync(spark, populated_src, dst, partitions=4)
    assert result.files_copied == 5
    assert result.files_failed == 0


def test_cp_result_throughput(spark, populated_src, vol_path):
    """Assert throughput and timing metrics are populated."""
    dst = f"{vol_path}/cp_tput_dst"
    result = cp(spark, populated_src, dst, strategy="spark", partitions=4)

    assert result.throughput_bytes_per_sec > 0
    assert result.files_per_sec > 0
    assert result.elapsed_seconds > 0
