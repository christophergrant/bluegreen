"""
Cross-strategy benchmarks for bluegreen fileops: PySpark mapInArrow vs SQL.

Compares all available implementations for cp and sync on the same dataset:

1. **Spark mapInArrow** — ``cp(spark, ..., strategy="spark")`` / ``sync(spark, ...)``
2. **SQL scalar UDFs** — ``bluegreen_copy_file`` applied over file listing
3. **SQL composed** — ``bluegreen_list_cp → bluegreen_copy_file`` (if UDTFs available)
4. **SQL stored procedures** — ``CALL cp(...)`` / ``CALL sync(...)`` (if available)
5. **Strategy auto** — ``cp(spark, ..., strategy="auto")``

Run with ``-v -s`` to see benchmark output::

    DATABRICKS_HOST=... DATABRICKS_TOKEN=... \
    DATABRICKS_WAREHOUSE_ID=... DATABRICKS_SERVERLESS_COMPUTE_ID=auto \
    uv run --group remote-integration pytest tests/integration/test_fileops_benchmark.py -v -s
"""

from __future__ import annotations

import io
import os
import time

import pytest
from sql_helpers import (
    execute_warehouse_sql,
    list_volume_files,
    list_volume_files_with_meta,
    register_sql_fileops,
    upload_test_files,
)

from bluegreen.fileops import cp, rm, sync

BENCH_FILES = 200
BENCH_FILE_SIZE = 1024  # 1 KB per file
BENCH_TOTAL_BYTES = BENCH_FILES * BENCH_FILE_SIZE

pytestmark = pytest.mark.skipif(
    not os.environ.get("DATABRICKS_HOST") or not os.environ.get("DATABRICKS_WAREHOUSE_ID"),
    reason="DATABRICKS_HOST or DATABRICKS_WAREHOUSE_ID not set",
)


# ── Helpers ─────────────────────────────────────────────────────────────────


def _sql(ws, wid, statement, *, timeout="0s"):
    return execute_warehouse_sql(ws, wid, statement, timeout=timeout)


def _report(name: str, elapsed: float, files: int, total_bytes: int):
    """Print a formatted benchmark result line (visible with ``-s``)."""
    mb = total_bytes / (1024 * 1024)
    tput = mb / elapsed if elapsed > 0 else 0
    fps = files / elapsed if elapsed > 0 else 0
    print(
        f"\n{'─' * 65}\n"
        f"  BENCH  {name}\n"
        f"  Time:       {elapsed:>8.2f}s\n"
        f"  Files:      {files:>8d}\n"
        f"  Data:       {mb:>8.2f} MB\n"
        f"  Throughput: {tput:>8.2f} MB/s\n"
        f"  Files/sec:  {fps:>8.1f}\n"
        f"{'─' * 65}"
    )


def _build_values_list(ws, src: str, dst: str) -> str:
    """Build a SQL VALUES list of (src_path, dst_path) from SDK file listing."""
    files = list_volume_files_with_meta(ws, src)
    pairs = []
    for f in files:
        src_path = f["path"]
        rel = os.path.relpath(src_path, src)
        dst_path = f"{dst}/{rel}"
        pairs.append(f"('{src_path}', '{dst_path}')")
    return ",\n".join(pairs)


# ── Fixtures ────────────────────────────────────────────────────────────────


@pytest.fixture
def bench_env(ws, make_volume):
    """Create a Volume, register SQL functions, upload benchmark data."""
    vol = make_volume()
    catalog = vol.catalog_name
    schema = vol.schema_name
    vol_path = f"/Volumes/{catalog}/{schema}/{vol.name}"
    warehouse_id = os.environ["DATABRICKS_WAREHOUSE_ID"]

    caps = register_sql_fileops(
        ws,
        catalog,
        schema,
        warehouse_id,
        vol_path=vol_path,
    )

    # Upload benchmark source files
    src = f"{vol_path}/bench_src"
    upload_test_files(ws, src, num_files=BENCH_FILES, size=BENCH_FILE_SIZE)

    return {
        "catalog": catalog,
        "schema": schema,
        "vol_path": vol_path,
        "warehouse_id": warehouse_id,
        "fqn": f"{catalog}.{schema}",
        "src": src,
        "caps": caps,
    }


# ═══════════════════════════════════════════════════════════════════════════
#  cp benchmarks
# ═══════════════════════════════════════════════════════════════════════════


def test_bench_cp_spark(spark, ws, bench_env):
    """Benchmark: cp via Spark mapInArrow."""
    dst = f"{bench_env['vol_path']}/bench_cp_spark"

    t0 = time.perf_counter()
    result = cp(spark, bench_env["src"], dst, strategy="spark", partitions=8)
    elapsed = time.perf_counter() - t0

    assert result.files_copied == BENCH_FILES
    assert result.files_failed == 0
    _report("cp / Spark mapInArrow", elapsed, result.files_copied, result.bytes_copied)


def test_bench_cp_spark_auto(spark, ws, bench_env):
    """Benchmark: cp with strategy='auto' (falls back to Spark on serverless)."""
    dst = f"{bench_env['vol_path']}/bench_cp_auto"

    t0 = time.perf_counter()
    result = cp(spark, bench_env["src"], dst, strategy="auto", partitions=8)
    elapsed = time.perf_counter() - t0

    assert result.files_copied == BENCH_FILES
    assert result.files_failed == 0
    _report(f"cp / auto (→ {result.strategy})", elapsed, result.files_copied, result.bytes_copied)


def test_bench_cp_sql_scalar(ws, bench_env):
    """Benchmark: cp via SQL scalar UDF with VALUES-based file listing."""
    if not bench_env["caps"].get("fuse"):
        pytest.skip("FUSE not available — SQL UDFs cannot do file I/O")
    fqn = bench_env["fqn"]
    wid = bench_env["warehouse_id"]
    src = bench_env["src"]
    dst = f"{bench_env['vol_path']}/bench_cp_sql_scalar"

    values = _build_values_list(ws, src, dst)

    t0 = time.perf_counter()
    _cols, rows = _sql(
        ws,
        wid,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src, dst, FALSE) AS bytes_written
        FROM VALUES {values} AS t(src, dst)
    """,
    )
    elapsed = time.perf_counter() - t0

    assert len(rows) == BENCH_FILES
    total_bytes = sum(int(r[0]) for r in rows if int(r[0]) >= 0)
    _report("cp / SQL scalar UDF (VALUES list)", elapsed, len(rows), total_bytes)


def test_bench_cp_sql_composed(ws, bench_env):
    """Benchmark: cp via SQL UDTF → scalar UDF pipeline."""
    if not bench_env["caps"].get("fuse"):
        pytest.skip("FUSE not available — SQL UDFs cannot do file I/O")
    if not bench_env["caps"]["udtfs"]:
        pytest.skip("UDTFs not supported on this runtime")

    fqn = bench_env["fqn"]
    wid = bench_env["warehouse_id"]
    src = bench_env["src"]
    dst = f"{bench_env['vol_path']}/bench_cp_sql_composed"

    t0 = time.perf_counter()
    _cols, rows = _sql(
        ws,
        wid,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src_path, dst_path, FALSE) AS bytes_written
        FROM {fqn}.bluegreen_list_cp('{src}', '{dst}', NULL, NULL)
    """,
    )
    elapsed = time.perf_counter() - t0

    assert len(rows) == BENCH_FILES
    total_bytes = sum(int(r[0]) for r in rows if int(r[0]) >= 0)
    _report("cp / SQL composed (UDTF→UDF)", elapsed, len(rows), total_bytes)


def test_bench_cp_sql_procedure(ws, bench_env):
    """Benchmark: cp via CALL stored procedure."""
    if not bench_env["caps"].get("fuse"):
        pytest.skip("FUSE not available — SQL UDFs cannot do file I/O")
    if not bench_env["caps"]["procedures"]:
        pytest.skip("Stored procedures not supported on this warehouse")

    fqn = bench_env["fqn"]
    wid = bench_env["warehouse_id"]
    src = bench_env["src"]
    dst = f"{bench_env['vol_path']}/bench_cp_sql_proc"

    t0 = time.perf_counter()
    cols, rows = _sql(ws, wid, f"CALL {fqn}.cp('{src}', '{dst}')")
    elapsed = time.perf_counter() - t0

    copied_idx = cols.index("files_copied")
    bytes_idx = cols.index("bytes_copied")
    assert int(rows[0][copied_idx]) == BENCH_FILES
    _report(
        "cp / SQL stored procedure",
        elapsed,
        int(rows[0][copied_idx]),
        int(rows[0][bytes_idx]),
    )


# ═══════════════════════════════════════════════════════════════════════════
#  sync (full) benchmarks
# ═══════════════════════════════════════════════════════════════════════════


def test_bench_sync_full_spark(spark, ws, bench_env):
    """Benchmark: full sync (empty dst) via Spark mapInArrow."""
    dst = f"{bench_env['vol_path']}/bench_sync_full_spark"

    t0 = time.perf_counter()
    result = sync(spark, bench_env["src"], dst, partitions=8)
    elapsed = time.perf_counter() - t0

    assert result.files_copied == BENCH_FILES
    assert result.files_failed == 0
    _report("sync full / Spark mapInArrow", elapsed, result.files_copied, result.bytes_copied)


def test_bench_sync_full_sql_scalar(ws, bench_env):
    """Benchmark: full sync (empty dst) via SQL scalar UDF + VALUES listing."""
    if not bench_env["caps"].get("fuse"):
        pytest.skip("FUSE not available — SQL UDFs cannot do file I/O")
    fqn = bench_env["fqn"]
    wid = bench_env["warehouse_id"]
    src = bench_env["src"]
    dst = f"{bench_env['vol_path']}/bench_sync_full_sql"

    values = _build_values_list(ws, src, dst)

    t0 = time.perf_counter()
    _cols, rows = _sql(
        ws,
        wid,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src, dst, FALSE) AS bytes_written
        FROM VALUES {values} AS t(src, dst)
    """,
    )
    elapsed = time.perf_counter() - t0

    assert len(rows) == BENCH_FILES
    total_bytes = sum(int(r[0]) for r in rows if int(r[0]) >= 0)
    _report("sync full / SQL scalar UDF (VALUES)", elapsed, len(rows), total_bytes)


# ═══════════════════════════════════════════════════════════════════════════
#  sync (incremental) benchmarks
# ═══════════════════════════════════════════════════════════════════════════


def _setup_incremental_spark(
    spark,
    ws,
    bench_env,
    dst_suffix: str,
    changed: int = 20,
):
    """Copy src → dst via Spark cp, then re-upload *changed* source files."""
    src = bench_env["src"]
    dst = f"{bench_env['vol_path']}/{dst_suffix}"

    cp(spark, src, dst, strategy="spark", partitions=8)

    # Re-upload some source files with different size
    for i in range(changed):
        fpath = f"{src}/batch_0/file_{i:05d}.bin"
        ws.files.upload(
            fpath,
            io.BytesIO(os.urandom(BENCH_FILE_SIZE * 2)),
            overwrite=True,
        )

    return dst, changed


def _setup_incremental_sql(ws, bench_env, dst_suffix: str, changed: int = 20):
    """Copy src → dst via SQL UDF, then re-upload *changed* source files."""
    fqn = bench_env["fqn"]
    wid = bench_env["warehouse_id"]
    src = bench_env["src"]
    dst = f"{bench_env['vol_path']}/{dst_suffix}"

    values = _build_values_list(ws, src, dst)
    _sql(
        ws,
        wid,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src, dst, FALSE)
        FROM VALUES {values} AS t(src, dst)
    """,
    )

    # Re-upload some source files with different size
    for i in range(changed):
        fpath = f"{src}/batch_0/file_{i:05d}.bin"
        ws.files.upload(
            fpath,
            io.BytesIO(os.urandom(BENCH_FILE_SIZE * 2)),
            overwrite=True,
        )

    return dst, changed


def test_bench_sync_incr_spark(spark, ws, bench_env):
    """Benchmark: incremental sync (20 of 200 changed) via Spark mapInArrow."""
    dst, changed = _setup_incremental_spark(
        spark,
        ws,
        bench_env,
        "bench_sincr_spark",
    )

    t0 = time.perf_counter()
    result = sync(spark, bench_env["src"], dst, partitions=8)
    elapsed = time.perf_counter() - t0

    assert result.files_copied == changed
    assert result.files_failed == 0
    _report(
        f"sync incr ({changed}/{BENCH_FILES} changed) / Spark mapInArrow",
        elapsed,
        result.files_copied,
        result.bytes_copied,
    )


def test_bench_sync_incr_sql_composed(ws, bench_env):
    """Benchmark: incremental sync (20 of 200 changed) via SQL UDTF → UDF."""
    if not bench_env["caps"].get("fuse"):
        pytest.skip("FUSE not available — SQL UDFs cannot do file I/O")
    if not bench_env["caps"]["udtfs"]:
        pytest.skip("UDTFs not supported on this runtime")

    dst, changed = _setup_incremental_sql(ws, bench_env, "bench_sincr_sql")
    fqn = bench_env["fqn"]
    wid = bench_env["warehouse_id"]
    src = bench_env["src"]

    t0 = time.perf_counter()
    _cols, rows = _sql(
        ws,
        wid,
        f"""
        SELECT
            action,
            CASE WHEN action = 'copy'
                 THEN {fqn}.bluegreen_copy_file(src_path, dst_path, FALSE)
                 ELSE 0
            END AS cp_result
        FROM {fqn}.bluegreen_list_sync(
            '{src}', '{dst}', NULL, NULL, FALSE, FALSE
        )
    """,
    )
    elapsed = time.perf_counter() - t0

    assert len(rows) == changed
    total_bytes = sum(int(r[1]) for r in rows if int(r[1]) >= 0)
    _report(
        f"sync incr ({changed}/{BENCH_FILES} changed) / SQL composed",
        elapsed,
        len(rows),
        total_bytes,
    )


# ═══════════════════════════════════════════════════════════════════════════
#  rm benchmarks
# ═══════════════════════════════════════════════════════════════════════════


def test_bench_rm_spark(spark, ws, bench_env):
    """Benchmark: rm via Spark mapInArrow."""
    # Copy files to a scratch dir, then delete them
    scratch = f"{bench_env['vol_path']}/bench_rm_spark"
    cp(spark, bench_env["src"], scratch, strategy="spark", partitions=8)

    t0 = time.perf_counter()
    result = rm(spark, scratch, partitions=8)
    elapsed = time.perf_counter() - t0

    assert result.files_deleted == BENCH_FILES
    assert result.files_failed == 0
    _report("rm / Spark mapInArrow", elapsed, result.files_deleted, result.bytes_copied)

    # Verbose JSON output
    print(f"\n  JSON (verbose): {result.to_dict(verbose=True)}")


def test_bench_rm_with_exclude(spark, ws, bench_env):
    """Benchmark: rm with exclude filter."""
    scratch = f"{bench_env['vol_path']}/bench_rm_exc"
    cp(spark, bench_env["src"], scratch, strategy="spark", partitions=8)

    t0 = time.perf_counter()
    result = rm(spark, scratch, partitions=8, exclude=["*file_0000*"])
    elapsed = time.perf_counter() - t0

    # Some files should have been protected by the exclude
    assert result.files_deleted < BENCH_FILES
    assert result.files_failed == 0
    _report(
        f"rm / exclude (*file_0000*) — {result.files_deleted}/{BENCH_FILES} deleted",
        elapsed,
        result.files_deleted,
        result.bytes_copied,
    )


# ═══════════════════════════════════════════════════════════════════════════
#  Correctness validation across strategies
# ═══════════════════════════════════════════════════════════════════════════


def test_bench_all_strategies_match(spark, ws, bench_env):
    """Verify Spark and SQL scalar UDF produce consistent results."""
    if not bench_env["caps"].get("fuse"):
        pytest.skip("FUSE not available — SQL UDFs cannot do file I/O")
    fqn = bench_env["fqn"]
    wid = bench_env["warehouse_id"]
    src = bench_env["src"]

    # Spark cp
    dst_spark = f"{bench_env['vol_path']}/valid_spark"
    r_spark = cp(spark, src, dst_spark, strategy="spark", partitions=8)

    # SQL scalar UDF cp
    dst_sql = f"{bench_env['vol_path']}/valid_sql"
    values = _build_values_list(ws, src, dst_sql)
    _, rows_sql = _sql(
        ws,
        wid,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src, dst, FALSE) AS bw
        FROM VALUES {values} AS t(src, dst)
    """,
    )
    sql_files = len(rows_sql)
    sql_bytes = sum(int(r[0]) for r in rows_sql if int(r[0]) >= 0)

    # Both must agree on file count
    assert r_spark.files_copied == BENCH_FILES
    assert sql_files == BENCH_FILES

    # Byte totals should match
    assert r_spark.bytes_copied == sql_bytes

    # Verify destination file counts via Files API
    listed_spark = list_volume_files(ws, dst_spark)
    listed_sql = list_volume_files(ws, dst_sql)
    assert len(listed_spark) == BENCH_FILES
    assert len(listed_sql) == BENCH_FILES
