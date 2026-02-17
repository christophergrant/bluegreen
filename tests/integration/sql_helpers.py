"""
Shared helpers for SQL-based fileops integration tests.

Provides utilities for:

- Splitting ``register_fileops.sql`` into individual CREATE statements
- Executing SQL on a Databricks SQL warehouse via the Statement Execution API
- Registering bluegreen fileops SQL functions (with runtime-compat fallback)
- Uploading/listing test files via the Databricks Files API
- Probing FUSE availability on the target warehouse

Compute compatibility notes
---------------------------
The ``register_sql_fileops`` function dynamically detects which capabilities
are available on the target warehouse and returns a capabilities dict::

    {"scalar_udfs": bool, "udtfs": bool, "procedures": bool, "fuse": bool}

This matters because:

- **Serverless SQL warehouses** block FUSE (/Volumes) access inside Python
  UDF sandboxes — all file I/O UDFs return ``PermissionError``.
- **Serverless SQL warehouses** also reject ``RUNTIME_VERSION``/``HANDLER``
  syntax, so Python UDTFs cannot be created.  Scalar UDFs are automatically
  rewritten to inline syntax (``_convert_scalar_udf_to_inline``), stripping
  ``RUNTIME_VERSION``, ``HANDLER``, and ``DEFAULT`` clauses.
- **Classic clusters** and **SQL Pro warehouses** support everything.

Tests use ``_require_fuse()`` / ``_require_udtfs()`` / ``_require_procedures()``
helpers to conditionally skip based on detected capabilities, keeping the
test suite runnable on any warehouse type.
"""

from __future__ import annotations

import contextlib
import io
import os
import re
import time

# ── SQL template parsing ────────────────────────────────────────────────────


def read_fileops_sql_template() -> str:
    """Read the ``sql/register_fileops.sql`` template."""
    sql_path = os.path.join(
        os.path.dirname(__file__),
        "..",
        "..",
        "sql",
        "register_fileops.sql",
    )
    with open(os.path.normpath(sql_path)) as f:
        return f.read()


def split_sql_statements(sql: str) -> list[str]:
    """Split ``register_fileops.sql`` into individual CREATE statements.

    Handles:
    - ``$$``-delimited Python UDF bodies (may contain ``;``)
    - ``BEGIN ... END;`` stored-procedure bodies (contain ``END IF;``)
    """
    stmts: list[str] = []
    buf: list[str] = []
    in_dollar = False
    in_begin = False

    for line in sql.splitlines():
        stripped = line.strip()

        # Skip leading comment / blank lines outside any statement
        if not buf and (not stripped or stripped.startswith("--")):
            continue

        buf.append(line)

        # Toggle $$ quoting
        if stripped.count("$$") % 2 == 1:
            in_dollar = not in_dollar
        if in_dollar:
            continue

        upper = stripped.upper()

        # Enter stored-procedure body
        if upper == "AS BEGIN" or upper.endswith(" AS BEGIN"):
            in_begin = True
            continue

        # Exit stored-procedure body (standalone ``END;``, not ``END IF;``)
        if in_begin and upper == "END;":
            in_begin = False
            # fall through to emit

        # Emit statement at top-level ``;``
        if not in_begin and stripped.endswith(";"):
            stmt = "\n".join(buf).strip()
            if stmt:
                stmts.append(stmt)
            buf = []

    return stmts


def _convert_scalar_udf_to_inline(stmt: str) -> str:
    """Convert a HANDLER-style scalar UDF to the inline syntax.

    Strips ``RUNTIME_VERSION``, ``HANDLER`` clauses, and ``DEFAULT <value>``
    from parameter definitions (inline Python UDFs don't support defaults).

    Converts::

        def func_name(params):
            body

    to just ``body`` (de-indented one level) inside the ``$$`` block.
    """
    # Remove RUNTIME_VERSION and HANDLER lines
    lines = stmt.split("\n")
    filtered = [
        l
        for l in lines
        if not l.strip().upper().startswith("RUNTIME_VERSION")
        and not l.strip().upper().startswith("HANDLER")
    ]
    text = "\n".join(filtered)

    # Strip DEFAULT <value> from parameter definitions — inline Python UDFs
    # don't support parameter defaults.  Matches patterns like:
    #   DEFAULT FALSE, DEFAULT NULL, DEFAULT 'text', DEFAULT 0
    text = re.sub(
        r"\bDEFAULT\s+(?:'[^']*'|\"[^\"]*\"|\S+)",
        "",
        text,
        flags=re.IGNORECASE,
    )

    # Extract and transform the $$ body
    parts = text.split("$$")
    if len(parts) < 3:
        return text

    body_lines = parts[1].split("\n")
    new_lines: list[str] = []
    found_def = False

    for line in body_lines:
        stripped = line.strip()
        if not found_def and stripped.startswith("def ") and stripped.endswith(":"):
            found_def = True
            continue
        if found_def:
            # De-indent by one level (4 spaces)
            if line.startswith("    "):
                new_lines.append(line[4:])
            elif line.startswith("\t"):
                new_lines.append(line[1:])
            elif not stripped:
                new_lines.append("")
            else:
                new_lines.append(line)
        else:
            new_lines.append(line)

    parts[1] = "\n".join(new_lines)
    return "$$".join(parts)


def _is_scalar_udf(stmt: str) -> bool:
    """True if this is a scalar UDF (not UDTF, not PROCEDURE)."""
    upper = stmt.upper()
    return (
        "CREATE" in upper
        and "FUNCTION" in upper
        and "RETURNS TABLE" not in upper
        and "PROCEDURE" not in upper
    )


def _is_udtf(stmt: str) -> bool:
    upper = stmt.upper()
    return "RETURNS TABLE" in upper and "PROCEDURE" not in upper


def _is_procedure(stmt: str) -> bool:
    return "PROCEDURE" in stmt.upper()


# ── Statement Execution API ─────────────────────────────────────────────────


def execute_warehouse_sql(
    ws,
    warehouse_id: str,
    statement: str,
    *,
    timeout: str = "50s",
    poll_max_seconds: int = 600,
) -> tuple[list[str], list[list]]:
    """Execute a SQL statement on a Databricks SQL warehouse.

    Returns ``(column_names, data_rows)``.

    The Statement Execution API allows ``wait_timeout`` of 0s (async) or
    5-50s.  For long-running operations (file copies, etc.) pass
    ``timeout="0s"`` — the function will poll until completion or
    *poll_max_seconds* is exceeded.
    """
    from databricks.sdk.service.sql import Disposition, StatementState

    resp = ws.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=statement,
        wait_timeout=timeout,
        disposition=Disposition.INLINE,
    )

    # Poll if still running (long-running queries or async mode)
    poll_start = time.monotonic()
    while resp.status and resp.status.state in (
        StatementState.PENDING,
        StatementState.RUNNING,
    ):
        if time.monotonic() - poll_start > poll_max_seconds:
            raise TimeoutError(
                f"Statement still running after {poll_max_seconds}s: {statement[:80]}"
            )
        time.sleep(3)
        resp = ws.statement_execution.get_statement(resp.statement_id)

    if resp.status and resp.status.state == StatementState.FAILED:
        msg = ""
        if resp.status.error:
            msg = getattr(resp.status.error, "message", str(resp.status.error))
        raise RuntimeError(f"SQL execution failed: {msg}")

    columns: list[str] = []
    if resp.manifest and resp.manifest.schema and resp.manifest.schema.columns:
        columns = [c.name for c in resp.manifest.schema.columns]

    rows: list[list] = []
    if resp.result and resp.result.data_array:
        rows = resp.result.data_array

    return columns, rows


# ── File operations ──────────────────────────────────────────────────────────


def upload_test_files(
    ws,
    base_path: str,
    num_files: int = 50,
    size: int = 256,
) -> None:
    """Upload *num_files* random binary files via the Databricks Files API."""
    for i in range(num_files):
        batch = i // 50
        fpath = f"{base_path}/batch_{batch}/file_{i:05d}.bin"
        ws.files.upload(fpath, io.BytesIO(os.urandom(size)), overwrite=True)


def list_volume_files(ws, path: str) -> list:
    """Recursively list all files under *path* via the Databricks Files API."""
    results: list = []
    try:
        entries = list(ws.files.list_directory_contents(path))
    except Exception:
        return results
    for entry in entries:
        if entry.is_directory:
            sub = f"{path}/{entry.name}" if not entry.path else entry.path
            results.extend(list_volume_files(ws, sub))
        else:
            results.append(entry)
    return results


def list_volume_files_with_meta(ws, path: str) -> list[dict]:
    """Recursively list files with path, size, and mtime."""
    results: list[dict] = []
    try:
        entries = list(ws.files.list_directory_contents(path))
    except Exception:
        return results
    for entry in entries:
        if entry.is_directory:
            sub = f"{path}/{entry.name}" if not entry.path else entry.path
            results.extend(list_volume_files_with_meta(ws, sub))
        else:
            full = f"{path}/{entry.name}" if not entry.path else entry.path
            results.append(
                {
                    "path": full,
                    "size": getattr(entry, "file_size", 0) or 0,
                }
            )
    return results


# ── FUSE availability probe ──────────────────────────────────────────────────


def check_fuse_available(
    ws,
    warehouse_id: str,
    catalog: str,
    schema: str,
    vol_path: str,
) -> bool:
    """Probe whether FUSE ``/Volumes`` access works inside a Python UDF.

    Creates a tiny probe UDF, invokes it to check if ``os.path.exists`` and
    ``open()`` work on the test Volume, then drops it.  Returns ``True`` if
    the UDF can read/write via FUSE.
    """
    import logging

    log = logging.getLogger(__name__)
    fqn = f"{catalog}.{schema}"
    probe_name = f"{fqn}.__bluegreen_fuse_probe"

    # Embedded Python body for the FUSE probe UDF.
    # Kept as a plain string so ty doesn't parse it as top-level Python.
    _probe_body = (
        "import os\n"
        "try:\n"
        '    test_file = os.path.join(vol_root, "__fuse_probe.tmp")\n'
        '    with open(test_file, "w") as f:\n'
        '        f.write("probe")\n'
        "    os.remove(test_file)\n"
        '    return "OK"\n'
        "except PermissionError:\n"
        '    return "NO_FUSE"\n'
        "except Exception as e:\n"
        '    return f"ERROR:{type(e).__name__}"\n'
    )

    try:
        # Create a minimal probe UDF
        execute_warehouse_sql(
            ws,
            warehouse_id,
            f"""
            CREATE OR REPLACE FUNCTION {probe_name}(vol_root STRING)
            RETURNS STRING
            LANGUAGE PYTHON
            AS $$
{_probe_body}$$
            """,
            timeout="50s",
        )

        # Invoke the probe
        _, rows = execute_warehouse_sql(
            ws,
            warehouse_id,
            f"SELECT {probe_name}('{vol_path}')",
            timeout="50s",
        )

        result = rows[0][0] if rows else "NO_RESULT"
        fuse_ok = result == "OK"
        log.info("FUSE probe result: %s → fuse_available=%s", result, fuse_ok)

        # Cleanup
        with contextlib.suppress(RuntimeError):
            execute_warehouse_sql(
                ws,
                warehouse_id,
                f"DROP FUNCTION IF EXISTS {probe_name}",
                timeout="50s",
            )

        return fuse_ok

    except RuntimeError as e:
        log.info("FUSE probe UDF creation failed: %s", str(e)[:120])
        return False


# ── SQL function registration ───────────────────────────────────────────────


def register_sql_fileops(
    ws,
    catalog: str,
    schema: str,
    warehouse_id: str,
    *,
    vol_path: str | None = None,
) -> dict[str, bool]:
    """Register bluegreen fileops SQL functions in *catalog.schema*.

    Handles runtime compatibility:

    - **Scalar UDFs**: tries the original HANDLER/RUNTIME_VERSION syntax first.
      If the SQL parser rejects it, falls back to inline syntax.
    - **UDTFs**: attempted but may fail (require HANDLER which some runtimes
      don't support). Recorded as ``False`` in the result.
    - **Stored procedures**: attempted but skipped on older warehouses.
    - **FUSE access**: probed via a tiny UDF that writes/deletes a file on the
      Volume.  Without FUSE the file-copy UDFs will run but cannot perform I/O.

    Returns a dict mapping capability to success::

        {
            "scalar_udfs": True/False,
            "udtfs":       True/False,
            "procedures":  True/False,
            "fuse":        True/False,
        }
    """
    import logging

    log = logging.getLogger(__name__)

    sql_template = read_fileops_sql_template()
    sql = sql_template.replace("__CATALOG__", catalog).replace("__SCHEMA__", schema)

    result: dict[str, bool] = {
        "scalar_udfs": False,
        "udtfs": False,
        "procedures": False,
        "fuse": False,
    }

    for stmt in split_sql_statements(sql):
        # Extract function name for logging
        first_line = stmt.split("\n")[0]
        fn_match = re.search(r"(\w+)\s*\(", first_line)
        fn_name = fn_match.group(1) if fn_match else "unknown"

        if _is_scalar_udf(stmt):
            # Try original syntax first
            try:
                execute_warehouse_sql(ws, warehouse_id, stmt, timeout="50s")
                result["scalar_udfs"] = True
                log.info("Registered scalar UDF %s (original syntax)", fn_name)
                continue
            except RuntimeError as orig_err:
                log.info(
                    "Original syntax failed for %s: %s — trying inline",
                    fn_name,
                    str(orig_err)[:120],
                )
            # Fall back to inline syntax
            try:
                inline = _convert_scalar_udf_to_inline(stmt)
                execute_warehouse_sql(ws, warehouse_id, inline, timeout="50s")
                result["scalar_udfs"] = True
                log.info("Registered scalar UDF %s (inline syntax)", fn_name)
            except RuntimeError as e:
                raise RuntimeError(f"Failed to register scalar UDF {fn_name}: {e}") from e

        elif _is_udtf(stmt):
            try:
                execute_warehouse_sql(ws, warehouse_id, stmt, timeout="50s")
                result["udtfs"] = True
                log.info("Registered UDTF %s", fn_name)
            except RuntimeError as e:
                log.info("UDTF %s not supported: %s", fn_name, str(e)[:120])

        elif _is_procedure(stmt):
            try:
                execute_warehouse_sql(ws, warehouse_id, stmt, timeout="50s")
                result["procedures"] = True
                log.info("Registered procedure %s", fn_name)
            except RuntimeError as e:
                log.info("Procedure %s not supported: %s", fn_name, str(e)[:120])

    # Probe FUSE access if we have a Volume path
    if vol_path and result["scalar_udfs"]:
        result["fuse"] = check_fuse_available(
            ws,
            warehouse_id,
            catalog,
            schema,
            vol_path,
        )
    else:
        log.info("Skipping FUSE probe (no vol_path or scalar UDFs unavailable)")

    log.info("Registration result: %s", result)
    return result
