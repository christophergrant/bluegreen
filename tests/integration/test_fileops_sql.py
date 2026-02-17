"""
Databricks SQL integration tests for bluegreen fileops SQL functions.

Tests the SQL-native implementation registered via ``sql/register_fileops.sql``:

- **Scalar UDFs**: ``bluegreen_copy_file``, ``bluegreen_delete_file``
  (always registered — uses inline syntax fallback on older runtimes)
- **UDTFs**: ``bluegreen_list_cp``, ``bluegreen_list_sync``
  (requires HANDLER support; skipped if unavailable)
- **Stored procedures**: ``cp``, ``sync``
  (requires DBR 17.0+; skipped if unavailable)

Run with::

    DATABRICKS_HOST=... DATABRICKS_TOKEN=... \
    DATABRICKS_WAREHOUSE_ID=... DATABRICKS_SERVERLESS_COMPUTE_ID=auto \
    uv run --group remote-integration pytest tests/integration/test_fileops_sql.py -v
"""

from __future__ import annotations

import io
import os

import pytest
from sql_helpers import (
    execute_warehouse_sql,
    list_volume_files,
    register_sql_fileops,
    upload_test_files,
)

NUM_FILES = 30
FILE_SIZE = 256

# ── Skip entire module when auth / warehouse is unavailable ──────────────────

pytestmark = pytest.mark.skipif(
    not os.environ.get("DATABRICKS_HOST") or not os.environ.get("DATABRICKS_WAREHOUSE_ID"),
    reason="DATABRICKS_HOST or DATABRICKS_WAREHOUSE_ID not set",
)


# ── Fixtures ────────────────────────────────────────────────────────────────


@pytest.fixture
def sql_env(ws, make_volume):
    """Create an ephemeral Volume and register SQL fileops functions.

    Returns a dict with ``catalog``, ``schema``, ``vol_path``, ``fqn``,
    ``warehouse_id``, and ``caps`` (dict of supported capabilities).
    """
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

    return {
        "catalog": catalog,
        "schema": schema,
        "vol_path": vol_path,
        "warehouse_id": warehouse_id,
        "fqn": f"{catalog}.{schema}",
        "caps": caps,
    }


@pytest.fixture
def populated_src(ws, sql_env):
    """Upload test files into ``src/`` under the test volume."""
    src = f"{sql_env['vol_path']}/src"
    upload_test_files(ws, src, num_files=NUM_FILES, size=FILE_SIZE)
    return src


def _sql(ws, env, statement, *, timeout="50s"):
    """Shortcut: execute SQL on the test warehouse."""
    return execute_warehouse_sql(ws, env["warehouse_id"], statement, timeout=timeout)


def _require_fuse(sql_env):
    if not sql_env["caps"].get("fuse"):
        pytest.skip("FUSE /Volumes access not available in UDF sandbox on this warehouse")


def _require_udtfs(sql_env):
    if not sql_env["caps"]["udtfs"]:
        pytest.skip("UDTFs not supported on this runtime (HANDLER syntax required)")


def _require_procedures(sql_env):
    if not sql_env["caps"]["procedures"]:
        pytest.skip("Stored procedures not supported on this warehouse")


# ═══════════════════════════════════════════════════════════════════════════
#  Registration / capabilities tests (always run)
# ═══════════════════════════════════════════════════════════════════════════


def test_scalar_udfs_registered(sql_env):
    """Scalar UDFs should always register (inline fallback)."""
    assert sql_env["caps"]["scalar_udfs"] is True


def test_capabilities_reported(sql_env):
    """Registration reports all four capability keys."""
    caps = sql_env["caps"]
    assert set(caps.keys()) == {"scalar_udfs", "udtfs", "procedures", "fuse"}


def test_udf_callable(ws, sql_env):
    """Scalar UDF is callable and returns a result (no file I/O needed)."""
    fqn = sql_env["fqn"]
    _cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_copy_file(NULL, NULL, FALSE)
    """,
    )
    assert len(rows) == 1
    assert int(rows[0][0]) == -2  # NULL input → error code


# ═══════════════════════════════════════════════════════════════════════════
#  Scalar UDF tests (require FUSE — inline syntax fallback)
# ═══════════════════════════════════════════════════════════════════════════


def test_copy_file_udf(ws, sql_env, populated_src):
    """bluegreen_copy_file copies a single file and returns bytes written."""
    _require_fuse(sql_env)
    fqn = sql_env["fqn"]
    src_file = f"{populated_src}/batch_0/file_00000.bin"
    dst_file = f"{sql_env['vol_path']}/udf_cp/file_00000.bin"

    _cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_copy_file('{src_file}', '{dst_file}', FALSE)
    """,
    )

    assert len(rows) == 1
    assert int(rows[0][0]) == FILE_SIZE


def test_copy_file_udf_vanished(ws, sql_env):
    """bluegreen_copy_file returns -1 for a missing source file."""
    _require_fuse(sql_env)
    fqn = sql_env["fqn"]
    vp = sql_env["vol_path"]

    _cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_copy_file(
            '{vp}/no_such_file.bin', '{vp}/dst.bin', FALSE
        )
    """,
    )

    assert int(rows[0][0]) == -1


def test_copy_file_udf_error_on_vanished(ws, sql_env):
    """bluegreen_copy_file raises when error_on_vanished=TRUE and source is missing."""
    _require_fuse(sql_env)
    fqn = sql_env["fqn"]
    vp = sql_env["vol_path"]

    with pytest.raises(RuntimeError, match="(?i)vanished|not found|error"):
        _sql(
            ws,
            sql_env,
            f"""
            SELECT {fqn}.bluegreen_copy_file(
                '{vp}/no_such.bin', '{vp}/dst.bin', TRUE
            )
        """,
        )


def test_delete_file_udf(ws, sql_env, populated_src):
    """bluegreen_delete_file removes a file and returns TRUE."""
    _require_fuse(sql_env)
    fqn = sql_env["fqn"]
    src_file = f"{populated_src}/batch_0/file_00000.bin"
    target = f"{sql_env['vol_path']}/del_test/file_00000.bin"

    # Copy a file so we have something to delete
    _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_copy_file('{src_file}', '{target}', FALSE)
    """,
    )

    _cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_delete_file('{target}')
    """,
    )

    assert len(rows) == 1
    assert rows[0][0] in ("true", "1", True, "TRUE")

    # Verify file is gone
    listed = list_volume_files(ws, f"{sql_env['vol_path']}/del_test")
    assert len(listed) == 0


def test_copy_batch_via_values(ws, sql_env, populated_src):
    """Batch copy N files via VALUES list + bluegreen_copy_file."""
    _require_fuse(sql_env)
    fqn = sql_env["fqn"]
    dst_base = f"{sql_env['vol_path']}/batch_cp"
    src_base = populated_src

    # Build VALUES list for first 10 files
    pairs = []
    for i in range(10):
        s = f"{src_base}/batch_0/file_{i:05d}.bin"
        d = f"{dst_base}/batch_0/file_{i:05d}.bin"
        pairs.append(f"('{s}', '{d}')")
    values = ",\n".join(pairs)

    _cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src, dst, FALSE) AS bytes_written
        FROM VALUES {values} AS t(src, dst)
    """,
    )

    assert len(rows) == 10
    for r in rows:
        assert int(r[0]) == FILE_SIZE

    listed = list_volume_files(ws, dst_base)
    assert len(listed) == 10


# ═══════════════════════════════════════════════════════════════════════════
#  UDTF tests (require HANDLER support — conditionally skipped)
# ═══════════════════════════════════════════════════════════════════════════


def test_list_cp_udtf(ws, sql_env, populated_src):
    """bluegreen_list_cp lists all source files with correct metadata."""
    _require_fuse(sql_env)
    _require_udtfs(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/list_cp_dst"

    cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT * FROM {fqn}.bluegreen_list_cp('{populated_src}', '{dst}', NULL, NULL)
    """,
    )

    assert len(rows) == NUM_FILES
    assert "src_path" in cols
    assert "dst_path" in cols
    assert "size" in cols

    size_idx = cols.index("size")
    for row in rows:
        assert int(row[size_idx]) == FILE_SIZE


def test_list_cp_exclude(ws, sql_env, populated_src):
    """bluegreen_list_cp respects exclude glob pattern."""
    _require_fuse(sql_env)
    _require_udtfs(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/list_cp_excl_dst"

    _cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT COUNT(*) FROM {fqn}.bluegreen_list_cp(
            '{populated_src}', '{dst}', '*.bin', NULL
        )
    """,
    )
    assert int(rows[0][0]) == 0


def test_list_sync_new_files(ws, sql_env, populated_src):
    """bluegreen_list_sync marks all files as 'new' when dst does not exist."""
    _require_fuse(sql_env)
    _require_udtfs(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/sync_new_dst"

    cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT * FROM {fqn}.bluegreen_list_sync(
            '{populated_src}', '{dst}', NULL, NULL, FALSE, FALSE
        )
    """,
    )

    assert len(rows) == NUM_FILES
    action_idx = cols.index("action")
    reason_idx = cols.index("reason")
    for row in rows:
        assert row[action_idx] == "copy"
        assert row[reason_idx] == "new"


def test_list_sync_no_changes(ws, sql_env, populated_src):
    """bluegreen_list_sync returns 0 rows when source matches destination."""
    _require_fuse(sql_env)
    _require_udtfs(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/sync_nochg_dst"

    _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src_path, dst_path, FALSE)
        FROM {fqn}.bluegreen_list_cp('{populated_src}', '{dst}', NULL, NULL)
    """,
        timeout="0s",
    )

    _cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT * FROM {fqn}.bluegreen_list_sync(
            '{populated_src}', '{dst}', NULL, NULL, FALSE, FALSE
        )
    """,
    )
    assert len(rows) == 0


def test_list_sync_size_change(ws, sql_env, populated_src):
    """bluegreen_list_sync detects files with changed size."""
    _require_fuse(sql_env)
    _require_udtfs(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/sync_sz_dst"

    _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src_path, dst_path, FALSE)
        FROM {fqn}.bluegreen_list_cp('{populated_src}', '{dst}', NULL, NULL)
    """,
        timeout="0s",
    )

    for i in range(3):
        fpath = f"{populated_src}/batch_0/file_{i:05d}.bin"
        ws.files.upload(fpath, io.BytesIO(os.urandom(FILE_SIZE * 2)), overwrite=True)

    cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT * FROM {fqn}.bluegreen_list_sync(
            '{populated_src}', '{dst}', NULL, NULL, FALSE, FALSE
        )
    """,
    )
    assert len(rows) == 3
    reason_idx = cols.index("reason")
    for row in rows:
        assert row[reason_idx] == "size_changed"


def test_list_sync_orphan_detection(ws, sql_env, populated_src):
    """bluegreen_list_sync detects orphan files with delete_orphans=TRUE."""
    _require_fuse(sql_env)
    _require_udtfs(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/sync_orphan_dst"

    _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src_path, dst_path, FALSE)
        FROM {fqn}.bluegreen_list_cp('{populated_src}', '{dst}', NULL, NULL)
    """,
        timeout="0s",
    )

    ws.files.upload(f"{dst}/orphan.bin", io.BytesIO(os.urandom(64)), overwrite=True)

    cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT * FROM {fqn}.bluegreen_list_sync(
            '{populated_src}', '{dst}', NULL, NULL, FALSE, TRUE
        )
    """,
    )
    action_idx = cols.index("action")
    deletes = [r for r in rows if r[action_idx] == "delete"]
    assert len(deletes) == 1


# ═══════════════════════════════════════════════════════════════════════════
#  Composed SQL pattern tests (UDTF → scalar UDF pipeline)
# ═══════════════════════════════════════════════════════════════════════════


def test_composed_cp(ws, sql_env, populated_src):
    """Full copy via composing bluegreen_list_cp → bluegreen_copy_file."""
    _require_fuse(sql_env)
    _require_udtfs(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/composed_cp_dst"

    _cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src_path, dst_path, FALSE) AS bytes_written
        FROM {fqn}.bluegreen_list_cp('{populated_src}', '{dst}', NULL, NULL)
    """,
        timeout="0s",
    )

    assert len(rows) == NUM_FILES
    for row in rows:
        assert int(row[0]) == FILE_SIZE

    listed = list_volume_files(ws, dst)
    assert len(listed) == NUM_FILES


def test_composed_sync_with_delete(ws, sql_env, populated_src):
    """Incremental sync via composing bluegreen_list_sync → copy/delete UDFs."""
    _require_fuse(sql_env)
    _require_udtfs(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/composed_sync_dst"

    # Set up dst
    _sql(
        ws,
        sql_env,
        f"""
        SELECT {fqn}.bluegreen_copy_file(src_path, dst_path, FALSE)
        FROM {fqn}.bluegreen_list_cp('{populated_src}', '{dst}', NULL, NULL)
    """,
        timeout="0s",
    )

    # Modify 2 source files and add orphan
    for i in range(2):
        fpath = f"{populated_src}/batch_0/file_{i:05d}.bin"
        ws.files.upload(fpath, io.BytesIO(os.urandom(FILE_SIZE * 3)), overwrite=True)
    ws.files.upload(f"{dst}/stale.bin", io.BytesIO(b"stale"), overwrite=True)

    cols, rows = _sql(
        ws,
        sql_env,
        f"""
        SELECT
            action,
            CASE WHEN action = 'copy'
                 THEN {fqn}.bluegreen_copy_file(src_path, dst_path, FALSE)
                 ELSE 0
            END AS cp_result,
            CASE WHEN action = 'delete'
                 THEN {fqn}.bluegreen_delete_file(dst_path)
                 ELSE FALSE
            END AS del_ok
        FROM {fqn}.bluegreen_list_sync(
            '{populated_src}', '{dst}', NULL, NULL, FALSE, TRUE
        )
    """,
        timeout="0s",
    )

    action_idx = cols.index("action")
    copies = [r for r in rows if r[action_idx] == "copy"]
    deletes = [r for r in rows if r[action_idx] == "delete"]
    assert len(copies) == 2
    assert len(deletes) == 1


# ═══════════════════════════════════════════════════════════════════════════
#  Stored procedure tests (require DBR 17.0+)
# ═══════════════════════════════════════════════════════════════════════════


def test_sql_cp_procedure(ws, sql_env, populated_src):
    """cp stored procedure copies all files and returns a summary row."""
    _require_fuse(sql_env)
    _require_procedures(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/proc_cp_dst"

    cols, rows = _sql(
        ws,
        sql_env,
        f"""
        CALL {fqn}.cp('{populated_src}', '{dst}')
    """,
        timeout="0s",
    )

    assert len(rows) == 1
    copied_idx = cols.index("files_copied")
    failed_idx = cols.index("files_failed")
    assert int(rows[0][copied_idx]) == NUM_FILES
    assert int(rows[0][failed_idx]) == 0

    listed = list_volume_files(ws, dst)
    assert len(listed) == NUM_FILES


def test_sql_cp_dry_run(ws, sql_env, populated_src):
    """cp stored procedure dry_run=TRUE reports counts without copying."""
    _require_fuse(sql_env)
    _require_procedures(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/proc_cp_dry_dst"

    cols, rows = _sql(
        ws,
        sql_env,
        f"""
        CALL {fqn}.cp('{populated_src}', '{dst}', TRUE)
    """,
    )

    assert len(rows) == 1
    found_idx = cols.index("files_found")
    assert int(rows[0][found_idx]) == NUM_FILES

    listed = list_volume_files(ws, dst)
    assert len(listed) == 0


def test_sql_sync_procedure(ws, sql_env, populated_src):
    """sync stored procedure performs a full sync."""
    _require_fuse(sql_env)
    _require_procedures(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/proc_sync_dst"

    cols, rows = _sql(
        ws,
        sql_env,
        f"""
        CALL {fqn}.sync('{populated_src}', '{dst}')
    """,
        timeout="0s",
    )

    assert len(rows) == 1
    copied_idx = cols.index("files_copied")
    assert int(rows[0][copied_idx]) == NUM_FILES


def test_sql_sync_procedure_incremental(ws, sql_env, populated_src):
    """sync stored procedure only copies changed files on second run."""
    _require_fuse(sql_env)
    _require_procedures(sql_env)
    fqn = sql_env["fqn"]
    dst = f"{sql_env['vol_path']}/proc_sync_incr_dst"

    _sql(ws, sql_env, f"CALL {fqn}.sync('{populated_src}', '{dst}')", timeout="0s")

    for i in range(3):
        fpath = f"{populated_src}/batch_0/file_{i:05d}.bin"
        ws.files.upload(fpath, io.BytesIO(os.urandom(FILE_SIZE * 2)), overwrite=True)

    cols, rows = _sql(
        ws,
        sql_env,
        f"""
        CALL {fqn}.sync('{populated_src}', '{dst}')
    """,
        timeout="0s",
    )

    assert len(rows) == 1
    copied_idx = cols.index("files_copied")
    assert int(rows[0][copied_idx]) == 3
