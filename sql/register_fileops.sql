-- ==========================================================================
-- register_fileops.sql
--
-- Register bluegreen fileops as Databricks SQL functions.
--
-- Architecture (batch-parallel):
--
--   Planning layer   ─  UDTFs list files and compute diffs (one row per file)
--   Execution layer  ─  Scalar UDFs copy/delete individual files
--   SQL engine       ─  Parallelizes scalar UDF calls across batch workers
--   Convenience      ─  Stored procedures compose planning + execution
--
--   The SQL warehouse distributes scalar UDF invocations across its
--   execution threads.  Parallelism scales with warehouse size — no
--   ThreadPoolExecutor needed.
--
-- Creates:
--   Scalar UDFs (execution):
--     1. bluegreen_copy_file()   - copy one file via FUSE
--     2. bluegreen_delete_file() - delete one file via FUSE
--
--   UDTFs (planning):
--     3. bluegreen_list_cp()     - list files for a full recursive copy
--     4. bluegreen_list_sync()   - diff src/dst, plan copy + delete actions
--
--   Stored procedures (convenience):
--     5. cp()   - full recursive copy with summary
--     6. sync() - incremental sync with summary
--
-- Prerequisites:
--   - Unity Catalog enabled
--   - CREATE FUNCTION privilege on the target schema
--   - Classic compute cluster (all-purpose or job) OR
--     Databricks SQL Pro/Serverless warehouse
--   - DBR 17.0+ for stored procedures (Public Preview)
--
-- Compute compatibility:
--
--   The scalar UDFs (copy/delete) rely on FUSE access to /Volumes paths
--   via os/shutil operations.  FUSE availability varies by compute type:
--
--   | Compute type               | FUSE in UDFs | UDTFs     | Procedures |
--   |----------------------------|--------------|-----------|------------|
--   | Classic cluster (notebook) | Yes          | Yes       | Yes*       |
--   | SQL Pro warehouse          | Yes          | Yes       | Yes*       |
--   | Serverless SQL warehouse   | NO           | NO**      | Yes*       |
--   | Serverless notebook/job    | Yes          | Yes       | Yes*       |
--
--   * Stored procedures require DBR 17.0+ (Public Preview).
--   ** Serverless SQL warehouses do not support RUNTIME_VERSION/HANDLER
--      syntax required for Python UDTFs as of 2026-02.  Scalar UDFs can
--      be registered using the older inline syntax (no HANDLER clause,
--      no DEFAULT parameter values) but cannot perform file I/O.
--
--   On serverless SQL warehouses, Python UDFs run in a sandboxed
--   environment that blocks filesystem access:
--     https://docs.databricks.com/aws/en/udf/unity-catalog
--     "Python UDFs execute in a secure, isolated environment and do not
--      have access to file systems or internal services."
--
--   For serverless compute, use the PySpark API instead:
--     from bluegreen.fileops import cp, sync
--     result = cp(spark, "/Volumes/.../src", "/Volumes/.../dst")
--
-- Setup:
--   Replace __CATALOG__ and __SCHEMA__ below, then run each statement.
--
-- Composability:
--   The building blocks (UDTFs + scalar UDFs) are independently useful.
--   You can query the plan, filter it, and apply the copy UDF yourself:
--
--     -- Preview what sync would do
--     SELECT * FROM __CATALOG__.__SCHEMA__.bluegreen_list_sync(
--       '/Volumes/.../src', '/Volumes/.../dst',
--       delete_orphans => TRUE, exclude => '*.tmp'
--     );
--
--     -- Copy only files > 1MB
--     SELECT __CATALOG__.__SCHEMA__.bluegreen_copy_file(src_path, dst_path) as bytes
--     FROM __CATALOG__.__SCHEMA__.bluegreen_list_cp(
--       '/Volumes/.../src', '/Volumes/.../dst'
--     )
--     WHERE size > 1048576;
-- ==========================================================================


-- ══════════════════════════════════════════════════════════════════════════
-- 1. bluegreen_copy_file  —  Scalar UDF: copy one file via FUSE
-- ══════════════════════════════════════════════════════════════════════════

CREATE OR REPLACE FUNCTION __CATALOG__.__SCHEMA__.bluegreen_copy_file(
    src_path            STRING  COMMENT 'Full source file path',
    dst_path            STRING  COMMENT 'Full destination file path',
    error_on_vanished   BOOLEAN DEFAULT FALSE  COMMENT 'Raise error if source file is missing'
)
RETURNS BIGINT
LANGUAGE PYTHON
RUNTIME_VERSION = '2.0'
HANDLER = 'copy_file'
COMMENT 'Copy a single file via FUSE mount. Returns bytes written (>=0), -1 if source vanished, -2 on other error. Designed for batch-parallel execution by the SQL engine across rows from a listing UDTF.'
AS $$
def copy_file(src_path, dst_path, error_on_vanished):
    if src_path is None or dst_path is None:
        return -2
    import os, shutil
    try:
        os.makedirs(os.path.dirname(dst_path), exist_ok=True)
        shutil.copy2(src_path, dst_path)
        return os.path.getsize(dst_path)
    except FileNotFoundError:
        if error_on_vanished:
            raise RuntimeError(f"Source file vanished: {src_path}")
        return -1
    except Exception:
        return -2
$$;


-- ══════════════════════════════════════════════════════════════════════════
-- 2. bluegreen_delete_file  —  Scalar UDF: delete one file via FUSE
-- ══════════════════════════════════════════════════════════════════════════

CREATE OR REPLACE FUNCTION __CATALOG__.__SCHEMA__.bluegreen_delete_file(
    file_path   STRING  COMMENT 'Full path of file to delete'
)
RETURNS BOOLEAN
LANGUAGE PYTHON
RUNTIME_VERSION = '2.0'
HANDLER = 'delete_file'
COMMENT 'Delete a single file via FUSE mount. Returns TRUE on success, FALSE on failure.'
AS $$
def delete_file(file_path):
    if file_path is None:
        return False
    import os
    try:
        os.remove(file_path)
        return True
    except Exception:
        return False
$$;


-- ══════════════════════════════════════════════════════════════════════════
-- 3. bluegreen_list_cp  —  UDTF: list files for a full recursive copy
-- ══════════════════════════════════════════════════════════════════════════

CREATE OR REPLACE FUNCTION __CATALOG__.__SCHEMA__.bluegreen_list_cp(
    src     STRING  COMMENT 'Source Volumes path, e.g. /Volumes/catalog/schema/vol/dir',
    dst     STRING  COMMENT 'Destination Volumes path',
    exclude STRING  DEFAULT NULL  COMMENT 'Comma-separated glob patterns to exclude (* matches /)',
    include STRING  DEFAULT NULL  COMMENT 'Comma-separated glob patterns to include (overrides exclude)'
)
RETURNS TABLE(
    src_path    STRING  COMMENT 'Full source file path',
    dst_path    STRING  COMMENT 'Computed destination file path',
    rel_path    STRING  COMMENT 'Path relative to src root',
    size        BIGINT  COMMENT 'File size in bytes'
)
LANGUAGE PYTHON
RUNTIME_VERSION = '2.0'
HANDLER = 'ListCpHandler'
COMMENT 'List all files that would be copied from src to dst, applying exclude/include filters. Returns one row per file. Pipe into bluegreen_copy_file() for batch-parallel execution.'
AS $$
import os
import re


def _glob_re(pattern):
    parts = []
    for c in pattern:
        if c == "*":
            parts.append(".*")
        elif c == "?":
            parts.append(".")
        elif c in r"\.[]{}()+^$|":
            parts.append("\\" + c)
        else:
            parts.append(c)
    return re.compile("^/?" + "".join(parts) + "$")


def _parse(s):
    if not s:
        return []
    return [p.strip() for p in s.split(",") if p.strip()]


def _match(rp, exc, inc):
    if exc and inc:
        return not any(r.search(rp) for r in exc) or any(r.search(rp) for r in inc)
    if exc:
        return not any(r.search(rp) for r in exc)
    if inc:
        return any(r.search(rp) for r in inc)
    return True


class ListCpHandler:
    def eval(self, src, dst, exclude, include):
        exc = [_glob_re(p) for p in _parse(exclude)]
        inc = [_glob_re(p) for p in _parse(include)]

        if not os.path.isdir(src):
            return

        for root, _, files in os.walk(src):
            for f in files:
                fp = os.path.join(root, f)
                rp = os.path.relpath(fp, src)
                if _match(rp, exc, inc):
                    try:
                        sz = os.path.getsize(fp)
                        yield (fp, os.path.join(dst, rp), rp, sz)
                    except OSError:
                        pass
$$;


-- ══════════════════════════════════════════════════════════════════════════
-- 4. bluegreen_list_sync  —  UDTF: diff src/dst and plan actions
-- ══════════════════════════════════════════════════════════════════════════

CREATE OR REPLACE FUNCTION __CATALOG__.__SCHEMA__.bluegreen_list_sync(
    src             STRING  COMMENT 'Source Volumes path',
    dst             STRING  COMMENT 'Destination Volumes path',
    exclude         STRING  DEFAULT NULL   COMMENT 'Comma-separated glob patterns to exclude (* matches /)',
    include         STRING  DEFAULT NULL   COMMENT 'Comma-separated glob patterns to include (overrides exclude)',
    ignore_existing BOOLEAN DEFAULT FALSE  COMMENT 'Skip files that already exist in dst regardless of changes',
    delete_orphans  BOOLEAN DEFAULT FALSE  COMMENT 'Include orphan files in dst for deletion'
)
RETURNS TABLE(
    action      STRING  COMMENT 'Planned action: copy or delete',
    src_path    STRING  COMMENT 'Full source path (NULL for deletes)',
    dst_path    STRING  COMMENT 'Full destination path',
    rel_path    STRING  COMMENT 'Path relative to src/dst root',
    size        BIGINT  COMMENT 'File size in bytes',
    reason      STRING  COMMENT 'Why: new, size_changed, mtime_newer, orphan'
)
LANGUAGE PYTHON
RUNTIME_VERSION = '2.0'
HANDLER = 'ListSyncHandler'
COMMENT 'Diff source and destination by path, size, and mtime. Returns one row per planned action (copy or delete). Pipe into bluegreen_copy_file() / bluegreen_delete_file() for batch-parallel execution.'
AS $$
import os
import re


def _glob_re(pattern):
    parts = []
    for c in pattern:
        if c == "*":
            parts.append(".*")
        elif c == "?":
            parts.append(".")
        elif c in r"\.[]{}()+^$|":
            parts.append("\\" + c)
        else:
            parts.append(c)
    return re.compile("^/?" + "".join(parts) + "$")


def _parse(s):
    if not s:
        return []
    return [p.strip() for p in s.split(",") if p.strip()]


def _match(rp, exc, inc):
    if exc and inc:
        return not any(r.search(rp) for r in exc) or any(r.search(rp) for r in inc)
    if exc:
        return not any(r.search(rp) for r in exc)
    if inc:
        return any(r.search(rp) for r in inc)
    return True


def _scan(base, exc, inc):
    result = {}
    if not os.path.isdir(base):
        return result
    for root, _, files in os.walk(base):
        for f in files:
            fp = os.path.join(root, f)
            rp = os.path.relpath(fp, base)
            if _match(rp, exc, inc):
                try:
                    st = os.stat(fp)
                    result[rp] = (fp, st.st_size, st.st_mtime)
                except OSError:
                    pass
    return result


class ListSyncHandler:
    def eval(self, src, dst, exclude, include, ignore_existing, delete_orphans):
        exc = [_glob_re(p) for p in _parse(exclude)]
        inc = [_glob_re(p) for p in _parse(include)]

        src_files = _scan(src, exc, inc)
        dst_files = _scan(dst, exc, inc)

        for rp, (src_fp, src_size, src_mtime) in src_files.items():
            dst_fp = os.path.join(dst, rp)
            if rp in dst_files:
                if ignore_existing:
                    continue
                _, dst_size, dst_mtime = dst_files[rp]
                if src_size != dst_size:
                    yield ("copy", src_fp, dst_fp, rp, src_size, "size_changed")
                elif src_mtime > dst_mtime:
                    yield ("copy", src_fp, dst_fp, rp, src_size, "mtime_newer")
            else:
                yield ("copy", src_fp, dst_fp, rp, src_size, "new")

        if delete_orphans:
            for rp, (dst_fp, dst_size, _) in dst_files.items():
                if rp not in src_files:
                    yield ("delete", None, dst_fp, rp, dst_size, "orphan")
$$;


-- ══════════════════════════════════════════════════════════════════════════
-- 5. Stored procedure: cp
--    Composes bluegreen_list_cp + bluegreen_copy_file with summary output.
--    Requires DBR 17.0+ (Public Preview).
-- ══════════════════════════════════════════════════════════════════════════

CREATE OR REPLACE PROCEDURE __CATALOG__.__SCHEMA__.cp(
    IN src              STRING  COMMENT 'Source Volumes path',
    IN dst              STRING  COMMENT 'Destination Volumes path',
    IN dry_run          BOOLEAN DEFAULT FALSE,
    IN error_on_vanished BOOLEAN DEFAULT FALSE,
    IN exclude          STRING  DEFAULT NULL,
    IN include          STRING  DEFAULT NULL
)
LANGUAGE SQL
SQL SECURITY INVOKER
COMMENT 'Parallel recursive copy between Volumes paths. Plans via bluegreen_list_cp(), executes via bluegreen_copy_file() in batch-parallel.'
AS BEGIN
    IF dry_run THEN
        SELECT
            CAST(COUNT(*)                     AS INT)    AS files_found,
            CAST(0                            AS INT)    AS files_copied,
            CAST(0                            AS INT)    AS files_skipped,
            CAST(0                            AS INT)    AS files_failed,
            COALESCE(SUM(size), 0)                       AS bytes_to_copy,
            TRUE                                         AS is_dry_run
        FROM __CATALOG__.__SCHEMA__.bluegreen_list_cp(src, dst, exclude, include);
    ELSE
        SELECT
            CAST(COUNT(*)                                              AS INT)    AS files_found,
            CAST(SUM(CASE WHEN result >= 0 THEN 1 ELSE 0 END)         AS INT)    AS files_copied,
            CAST(SUM(CASE WHEN result = -1 THEN 1 ELSE 0 END)         AS INT)    AS files_skipped,
            CAST(SUM(CASE WHEN result = -2 THEN 1 ELSE 0 END)         AS INT)    AS files_failed,
            COALESCE(SUM(CASE WHEN result >= 0 THEN result ELSE 0 END), 0)       AS bytes_copied,
            FALSE                                                                AS is_dry_run
        FROM (
            SELECT __CATALOG__.__SCHEMA__.bluegreen_copy_file(
                       src_path, dst_path, error_on_vanished
                   ) AS result
            FROM __CATALOG__.__SCHEMA__.bluegreen_list_cp(src, dst, exclude, include)
        );
    END IF;
END;


-- ══════════════════════════════════════════════════════════════════════════
-- 6. Stored procedure: sync
--    Composes bluegreen_list_sync + copy/delete UDFs with summary output.
--    Requires DBR 17.0+ (Public Preview).
-- ══════════════════════════════════════════════════════════════════════════

CREATE OR REPLACE PROCEDURE __CATALOG__.__SCHEMA__.sync(
    IN src              STRING  COMMENT 'Source Volumes path',
    IN dst              STRING  COMMENT 'Destination Volumes path',
    IN dry_run          BOOLEAN DEFAULT FALSE,
    IN error_on_vanished BOOLEAN DEFAULT FALSE,
    IN delete_orphans   BOOLEAN DEFAULT FALSE,
    IN ignore_existing  BOOLEAN DEFAULT FALSE,
    IN exclude          STRING  DEFAULT NULL,
    IN include          STRING  DEFAULT NULL
)
LANGUAGE SQL
SQL SECURITY INVOKER
COMMENT 'Incremental sync with rsync semantics. Plans via bluegreen_list_sync(), executes copy/delete in batch-parallel.'
AS BEGIN
    IF dry_run THEN
        SELECT
            CAST(SUM(CASE WHEN action = 'copy'   THEN 1 ELSE 0 END)       AS INT)    AS files_to_copy,
            CAST(SUM(CASE WHEN action = 'delete'  THEN 1 ELSE 0 END)      AS INT)    AS files_to_delete,
            COALESCE(SUM(CASE WHEN action = 'copy' THEN size ELSE 0 END), 0)         AS bytes_to_copy,
            TRUE                                                                     AS is_dry_run
        FROM __CATALOG__.__SCHEMA__.bluegreen_list_sync(
            src, dst, exclude, include, ignore_existing, delete_orphans
        );
    ELSE
        SELECT
            CAST(SUM(CASE WHEN action = 'copy'   AND cp_result >= 0  THEN 1 ELSE 0 END) AS INT) AS files_copied,
            CAST(SUM(CASE WHEN action = 'copy'   AND cp_result = -1  THEN 1 ELSE 0 END) AS INT) AS files_skipped,
            CAST(SUM(CASE WHEN action = 'copy'   AND cp_result = -2  THEN 1 ELSE 0 END) AS INT) AS files_failed,
            CAST(SUM(CASE WHEN action = 'delete'  AND del_ok         THEN 1 ELSE 0 END) AS INT) AS files_deleted,
            COALESCE(SUM(CASE WHEN cp_result >= 0 THEN cp_result ELSE 0 END), 0)                AS bytes_copied,
            FALSE                                                                               AS is_dry_run
        FROM (
            SELECT
                action,
                CASE WHEN action = 'copy'
                     THEN __CATALOG__.__SCHEMA__.bluegreen_copy_file(
                              src_path, dst_path, error_on_vanished)
                     ELSE 0
                END AS cp_result,
                CASE WHEN action = 'delete'
                     THEN __CATALOG__.__SCHEMA__.bluegreen_delete_file(dst_path)
                     ELSE FALSE
                END AS del_ok
            FROM __CATALOG__.__SCHEMA__.bluegreen_list_sync(
                src, dst, exclude, include, ignore_existing, delete_orphans
            )
        );
    END IF;
END;
