"""
Parallel file copy and sync for Databricks Volumes and DBFS.

Two strategies, selected automatically:

1. **dbutils parallel** (preferred on classic clusters, DBR >= 7.3):
   Enables ``spark.databricks.service.dbutils.fs.parallel.enabled`` and
   delegates to ``dbutils.fs.cp(src, dst, recurse=True)``.  The runtime
   parallelises listing on the driver (thread pool) and the copy itself as
   a Spark job across workers.  Benchmarked at 10-60x faster than single-
   threaded dbutils on 16-32 worker clusters.

2. **binaryFile + mapInArrow** (fallback, works everywhere including
   Databricks Connect serverless):
   ``binaryFile`` parallelises reads via Spark's internal filesystem;
   ``mapInArrow`` writes via FUSE on executors with zero ser/de overhead.
   Fault-tolerant: files that vanish mid-copy are silently skipped (unless
   ``error_on_vanished=True``).

Rsync-like primitives
---------------------
- **error_on_vanished**: Fail if a source file disappears during copy
  (analogous to rsync exit code 24 becoming a hard error).
- **delete**: Remove files from *dst* that don't exist in *src*
  (``rsync --delete``).  Respects exclude patterns — excluded files in *dst*
  are never deleted.
- **dry_run**: Report what *would* happen without writing anything
  (``rsync --dry-run`` / ``-n``).
- **exclude / include**: Glob-based path filtering (``rsync --exclude``
  / ``--include``).  ``*`` matches any characters including ``/``;
  ``?`` matches one character.  When both are given, *include* overrides
  *exclude* (a file matching any include pattern is kept even if it also
  matches an exclude pattern).  When only *include* is given it acts as a
  whitelist.
- **ignore_existing**: Skip files that already exist in *dst* regardless
  of size or modification time (``rsync --ignore-existing``).

The ``sync`` variant computes a diff by **path**, **size**, and
**modificationTime** (at microsecond precision — the best the underlying
filesystem provides), then copies only new or changed files.

Examples
--------
From a notebook::

    from bluegreen.fileops import cp, sync, rm

    result = cp(spark, "/Volumes/cat/sch/vol/src", "/Volumes/cat/sch/vol/dst")
    print(result)

    result = sync(spark, "/Volumes/cat/sch/vol/src", "/Volumes/cat/sch/vol/dst",
                  delete=True, exclude=["*.tmp", "*.log"])
    print(result)

    result = rm(spark, "/Volumes/cat/sch/vol/old_data")
    print(result)

From the CLI::

    bluegreen cp /Volumes/cat/sch/vol/src /Volumes/cat/sch/vol/dst
    bluegreen sync /Volumes/cat/sch/vol/src /Volumes/cat/sch/vol/dst --delete --exclude '*.tmp'
    bluegreen sync ... --dry-run --delete          # preview what would happen
    bluegreen cp ... --error-on-vanished           # fail if source files disappear
    bluegreen rm /Volumes/cat/sch/vol/old_data     # parallel recursive delete
    bluegreen rm ... --exclude '*.parquet'          # keep parquet files

SQL vs. PySpark — compute compatibility
----------------------------------------
``sql/register_fileops.sql`` registers equivalent ``cp``/``sync`` functions
as Databricks SQL UDFs/UDTFs/stored procedures.  The SQL functions use
``shutil.copy2`` and ``os.remove`` via the ``/Volumes`` FUSE mount, which
imposes a **compute-type restriction**:

- **Classic clusters, SQL Pro warehouses, serverless notebooks/jobs**:
  FUSE is available — SQL functions work normally.
- **Serverless SQL warehouses**: Python UDFs run in a sandboxed
  environment that **blocks all filesystem access** (``PermissionError``).
  Per `Databricks docs <https://docs.databricks.com/aws/en/udf/unity-catalog>`_:
  "Python UDFs execute in a secure, isolated environment and do not
  have access to file systems or internal services."

  Additionally, serverless SQL warehouses do not support the
  ``RUNTIME_VERSION``/``HANDLER`` syntax required for Python UDTFs
  (as of 2026-02).  Scalar UDFs can be registered using older inline
  syntax but cannot perform file I/O.

**Recommendation**: On serverless SQL warehouses, use the PySpark API
(this module) which parallelises via ``mapInArrow`` and FUSE on Spark
executors — this works on all compute types.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import Column, SparkSession

log = logging.getLogger("bluegreen.fileops")

DEFAULT_PARTITIONS = 32


# ── Runtime detection ────────────────────────────────────────────────────────


def _on_databricks(spark: SparkSession) -> bool:
    """True when the SparkSession is connected to a Databricks runtime."""
    try:
        if spark.conf.get("spark.databricks.clusterUsageTags.clusterId", ""):
            return True
    except Exception:
        pass
    try:
        from databricks.connect import DatabricksSession

        if isinstance(spark, DatabricksSession):
            return True
    except ImportError:
        pass
    return False


def _normalize_path_col(col_name: str):
    """Spark column expression: strip ``file:/``, ``file:///``, and ``dbfs:`` prefixes.

    Hadoop's LocalFileSystem uses ``file:/path`` (single slash) while Java's
    ``File.toURI()`` uses ``file:///path`` (triple slash).  This handles both.
    """
    from pyspark.sql import functions as fn

    return fn.regexp_replace(
        fn.regexp_replace(col_name, r"^file:/+", "/"),
        r"^dbfs:",
        "",
    )


# Spark confs for the dbutils parallel feature (DBR >= 7.3)
_PARALLEL_ENABLED = "spark.databricks.service.dbutils.fs.parallel.enabled"
_PARALLEL_LS_THREADS = "spark.databricks.service.dbutils.fs.parallel.ls.threadPoolSize"
_PARALLEL_LS_TIMEOUT = "spark.databricks.service.dbutils.fs.parallel.ls.timeoutSeconds"


# ── Exceptions ───────────────────────────────────────────────────────────────


class SourceFileVanishedError(RuntimeError):
    """Raised when source files disappear mid-copy and *error_on_vanished* is set.

    Analogous to rsync exit-code 24 (partial transfer due to vanished source
    files) but treated as a hard error rather than a warning.
    """

    def __init__(self, vanished_count: int, examples: list[str] | None = None):
        self.vanished_count = vanished_count
        self.examples = examples or []
        detail = f"{vanished_count} source file(s) vanished during copy"
        if self.examples:
            shown = self.examples[:5]
            detail += ": " + ", ".join(shown)
            if vanished_count > 5:
                detail += f" (and {vanished_count - 5} more)"
        super().__init__(detail)


# ── Result ──────────────────────────────────────────────────────────────────


@dataclass
class CopyResult:
    """Summary of a cp, sync, or rm operation."""

    files_found: int = 0
    files_copied: int = 0
    files_skipped: int = 0
    files_failed: int = 0
    files_deleted: int = 0
    bytes_copied: int = 0
    bytes_deleted: int = 0
    elapsed_seconds: float = 0.0
    strategy: str = ""
    dry_run: bool = False
    failures: list[dict] | None = None
    _vanished_paths: list[str] = field(default_factory=list, init=False, repr=False)
    _stats: dict = field(default_factory=dict, init=False, repr=False)

    @property
    def total_bytes(self) -> int:
        """Total bytes processed (copied + deleted)."""
        return self.bytes_copied + self.bytes_deleted

    @property
    def throughput_bytes_per_sec(self) -> float:
        return self.total_bytes / self.elapsed_seconds if self.elapsed_seconds > 0 else 0.0

    @property
    def files_per_sec(self) -> float:
        total = self.files_copied or self.files_deleted
        return total / self.elapsed_seconds if self.elapsed_seconds > 0 else 0.0

    def to_dict(self, *, verbose: bool = False) -> dict:
        """Serialize to a JSON-friendly dict.

        Parameters
        ----------
        verbose : bool
            When False (default), return only vital/summary stats.
            When True, include per-file timing percentiles, file-size
            distribution, parallelism factor, and full failure details.
        """
        if self.strategy.startswith("rm"):
            op = "rm"
        elif self.strategy.startswith("sync"):
            op = "sync"
        else:
            op = "cp"

        d: dict = {
            "status": "dry_run" if self.dry_run else "completed",
            "operation": op,
            "strategy": self.strategy,
            "files_found": self.files_found,
        }

        is_delete_only = self.files_deleted > 0 and self.files_copied == 0
        if not is_delete_only:
            d["files_copied"] = self.files_copied
        if self.files_deleted:
            d["files_deleted"] = self.files_deleted
        d["files_failed"] = self.files_failed
        d["bytes"] = self.total_bytes
        d["elapsed_seconds"] = round(self.elapsed_seconds, 3)

        if self.elapsed_seconds > 0 and not self.dry_run:
            files_total = self.files_copied or self.files_deleted
            if files_total > 0:
                if self.total_bytes > 0:
                    d["throughput_mb_per_sec"] = round(
                        self.total_bytes / self.elapsed_seconds / 1_048_576, 2
                    )
                d["files_per_sec"] = round(files_total / self.elapsed_seconds, 1)

        if not verbose:
            return d

        # ── verbose fields ────────────────────────────────────────────────
        if self.files_skipped:
            d["files_skipped"] = self.files_skipped
        if self._stats.get("partitions"):
            d["partitions"] = self._stats["partitions"]

        for key in ("min_file_bytes", "max_file_bytes", "avg_file_bytes"):
            val = self._stats.get(key)
            if val is not None:
                d[key] = round(val, 2) if isinstance(val, float) else val

        for key in ("p50_ms", "p99_ms", "avg_ms", "total_io_ms"):
            val = self._stats.get(key)
            if val is not None:
                d[key] = round(val, 3)

        io_ms = self._stats.get("total_io_ms")
        if io_ms and self.elapsed_seconds > 0:
            d["parallelism_factor"] = round((io_ms / 1000) / self.elapsed_seconds, 1)

        if self.failures:
            d["failures"] = self.failures

        return d

    def __str__(self) -> str:
        import json as _json

        return _json.dumps(self.to_dict())


# ── Path filtering (rsync-style exclude / include) ──────────────────────────


def _glob_to_regex(pattern: str) -> str:
    """Convert a glob pattern to a Java-compatible regex for PySpark ``rlike``.

    ``*`` matches zero or more characters (including ``/``).
    ``?`` matches exactly one character.

    The resulting regex is anchored and tolerates an optional leading ``/``
    on the input path (relative paths from the listing may or may not start
    with ``/``).
    """
    parts: list[str] = []
    i = 0
    while i < len(pattern):
        c = pattern[i]
        if c == "*":
            parts.append(".*")
            i += 1
        elif c == "?":
            parts.append(".")
            i += 1
        elif c in r"\.[]{}()+^$|":
            parts.append("\\" + c)
            i += 1
        else:
            parts.append(c)
            i += 1
    return "^/?" + "".join(parts) + "$"


def _build_path_filter(
    *,
    exclude: list[str] | None = None,
    include: list[str] | None = None,
    col_name: str = "rel_path",
) -> Column | None:
    """Build a PySpark ``Column`` boolean expression for path filtering.

    Returns ``None`` when no filtering is needed.

    Semantics (rsync-like):
    - *exclude* only  — files matching any pattern are dropped.
    - *include* only  — acts as a whitelist; only matching files are kept.
    - Both             — a file is kept if it does **not** match any exclude
      pattern **or** it matches any include pattern (include wins).
    """
    from pyspark.sql import functions as fn

    exclude = [p for p in (exclude or []) if p]
    include = [p for p in (include or []) if p]

    if not exclude and not include:
        return None

    col = fn.col(col_name)

    def _any_match(patterns: list[str]) -> Column:
        expr = fn.lit(False)
        for pat in patterns:
            expr = expr | col.rlike(_glob_to_regex(pat))
        return expr

    if exclude and include:
        return ~_any_match(exclude) | _any_match(include)

    if exclude:
        return ~_any_match(exclude)

    # include-only → whitelist
    return _any_match(include)


# ── dbutils parallel (fast path) ────────────────────────────────────────────


def _get_dbutils(spark: SparkSession):
    """Return DBUtils if running on a Databricks cluster, else None."""
    try:
        from pyspark.dbutils import DBUtils

        return DBUtils(spark)
    except Exception:
        pass
    # Notebook-injected global
    try:
        import builtins

        db = getattr(builtins, "dbutils", None)
        if db is not None:
            return db
    except Exception:
        pass
    return None


def _dbutils_available(spark: SparkSession) -> bool:
    """Check if we can use dbutils.fs on this session (driver-side only)."""
    return _get_dbutils(spark) is not None


def _enable_parallel(spark: SparkSession, thread_pool_size: int = 20) -> None:
    """Enable the parallel dbutils.fs feature and configure it."""
    spark.conf.set(_PARALLEL_ENABLED, "true")
    spark.conf.set(_PARALLEL_LS_THREADS, str(thread_pool_size))
    spark.conf.set(_PARALLEL_LS_TIMEOUT, "7200")
    log.info(
        "Enabled parallel dbutils.fs (threads=%d)",
        thread_pool_size,
    )


def _cp_dbutils(
    spark: SparkSession,
    src: str,
    dst: str,
    *,
    thread_pool_size: int = 20,
) -> CopyResult:
    """Copy using parallel dbutils.fs.cp — fastest on classic clusters."""
    dbutils = _get_dbutils(spark)
    _enable_parallel(spark, thread_pool_size=thread_pool_size)

    log.info("cp (dbutils parallel) %s → %s", src, dst)
    t0 = time.perf_counter()

    # dbutils.fs.cp expects dbfs: prefix for DBFS, bare path for Volumes
    cp_src = f"dbfs:{src}" if not src.startswith(("dbfs:", "/Volumes/")) else src
    cp_dst = f"dbfs:{dst}" if not dst.startswith(("dbfs:", "/Volumes/")) else dst

    success = dbutils.fs.cp(cp_src, cp_dst, recurse=True)
    elapsed = time.perf_counter() - t0

    if not success:
        return CopyResult(
            strategy="dbutils-parallel",
            elapsed_seconds=elapsed,
            failures=[{"src": src, "error": "dbutils.fs.cp returned False"}],
            files_failed=1,
        )

    # dbutils.fs.cp doesn't return per-file stats; count via ls
    try:
        files = _dbutils_ls_recursive(dbutils, cp_dst)
        total_bytes = sum(f.size for f in files)
        n = len(files)
    except Exception:
        n = 0
        total_bytes = 0

    return CopyResult(
        files_found=n,
        files_copied=n,
        bytes_copied=total_bytes,
        elapsed_seconds=elapsed,
        strategy="dbutils-parallel",
    )


def _dbutils_ls_recursive(dbutils, path: str) -> list:
    """Recursive listing via dbutils.fs.ls."""
    results = []
    try:
        entries = dbutils.fs.ls(path)
    except Exception:
        return results
    for entry in entries:
        if entry.isDir():
            results.extend(_dbutils_ls_recursive(dbutils, entry.path))
        else:
            results.append(entry)
    return results


# ── FUSE path helpers ───────────────────────────────────────────────────────


def _to_fuse(path: str) -> str:
    """Convert a logical path to a FUSE-accessible path on an executor.

    /Volumes/... → /Volumes/...  (already FUSE-accessible)
    /tmp/...     → /dbfs/tmp/... (DBFS FUSE mount)
    dbfs:/...    → strip prefix, then apply above
    """
    if path.startswith("dbfs:"):
        path = path[5:]
    if path.startswith("/Volumes/"):
        return path
    if not path.startswith("/dbfs/"):
        return "/dbfs" + path
    return path


# ── Arrow UDF (fallback path) ──────────────────────────────────────────────


def _resolve_fuse_path(path: str, *, use_fuse: bool, strip_file_scheme: bool = False) -> str:
    """Map a logical/scheme path to a writeable path on an executor.

    Defined at module level for documentation; the UDF factories inline
    equivalent logic so that the closures remain self-contained for Spark
    serialisation.
    """
    if not use_fuse:
        if strip_file_scheme and path.startswith("file:/"):
            return "/" + path[6:].lstrip("/")
        return path
    if path.startswith("dbfs:"):
        path = path[5:]
    if strip_file_scheme and path.startswith("file:/"):
        path = "/" + path[6:].lstrip("/")
    if path.startswith("/Volumes/"):
        return path
    if not path.startswith("/dbfs/"):
        return "/dbfs" + path
    return path


def _classify_error(exc: Exception) -> str:
    """Classify a file operation error — ``"skipped_not_found"`` for vanished files."""
    if isinstance(exc, FileNotFoundError):
        return "skipped_not_found"
    if isinstance(exc, OSError):
        msg = str(exc)
        if "No such file" in msg or "not found" in msg.lower():
            return "skipped_not_found"
    return str(exc)


def _make_copy_udf(*, use_fuse: bool = True, fuse_copy: bool = False):
    """Build the mapInArrow UDF for file copy.

    Self-contained (no module-level references) so it can be serialised
    to remote executors via Databricks Connect.

    Parameters
    ----------
    use_fuse : bool
        Map paths through the FUSE mount (True on Databricks).
    fuse_copy : bool
        When True, read source content directly via FUSE on each executor
        instead of from the DataFrame's ``content`` column.  Avoids Spark's
        ~2 GB per-column byte limit and reduces executor memory pressure.
    """
    import pyarrow as pa

    def _copy_batch(iterator):
        import os as _os
        import time as _time

        def _resolve(path):
            if not use_fuse:
                if path.startswith("file:/"):
                    return "/" + path[6:].lstrip("/")
                return path
            if path.startswith("dbfs:"):
                path = path[5:]
            if path.startswith("file:/"):
                path = "/" + path[6:].lstrip("/")
            if path.startswith("/Volumes/"):
                return path
            if not path.startswith("/dbfs/"):
                return "/dbfs" + path
            return path

        def _classify(exc):
            if isinstance(exc, FileNotFoundError):
                return "skipped_not_found"
            if isinstance(exc, OSError):
                msg = str(exc)
                if "No such file" in msg or "not found" in msg.lower():
                    return "skipped_not_found"
            return str(exc)

        for batch in iterator:
            src_paths = batch.column("path")
            dst_paths = batch.column("dst_path")
            src_l, dst_l, bytes_l, ok_l, err_l, ms_l = [], [], [], [], [], []

            for idx in range(batch.num_rows):
                src, dst = src_paths[idx].as_py(), dst_paths[idx].as_py()
                t0 = _time.perf_counter_ns()
                try:
                    local_dst = _resolve(dst)
                    _os.makedirs(_os.path.dirname(local_dst), exist_ok=True)
                    if fuse_copy:
                        local_src = _resolve(src)
                        written = 0
                        with open(local_src, "rb") as fsrc, open(local_dst, "wb") as fdst:
                            while True:
                                buf = fsrc.read(1_048_576)
                                if not buf:
                                    break
                                fdst.write(buf)
                                written += len(buf)
                    else:
                        with open(local_dst, "wb") as f:
                            written = f.write(batch.column("content")[idx].as_py())
                    src_l.append(src)
                    dst_l.append(dst)
                    bytes_l.append(written)
                    ok_l.append(True)
                    err_l.append(None)
                except Exception as e:
                    src_l.append(src)
                    dst_l.append(dst)
                    bytes_l.append(0)
                    ok_l.append(False)
                    err_l.append(_classify(e))
                ms_l.append((_time.perf_counter_ns() - t0) / 1_000_000)

            yield pa.RecordBatch.from_arrays(
                [
                    pa.array(src_l, pa.string()),
                    pa.array(dst_l, pa.string()),
                    pa.array(bytes_l, pa.int64()),
                    pa.array(ok_l, pa.bool_()),
                    pa.array(err_l, pa.string()),
                    pa.array(ms_l, pa.float64()),
                ],
                names=[
                    "src_path",
                    "dst_path",
                    "bytes_written",
                    "success",
                    "error",
                    "elapsed_ms",
                ],
            )

    return _copy_batch


def _make_delete_udf(*, use_fuse: bool = True):
    """Build the mapInArrow UDF for parallel file deletion on executors.

    Self-contained for serialisation to remote executors.
    """
    import pyarrow as pa

    def _delete_batch(iterator):
        import os as _os
        import time as _time

        def _resolve(path):
            if not use_fuse:
                return path
            if path.startswith("dbfs:"):
                path = path[5:]
            if path.startswith("/Volumes/"):
                return path
            if not path.startswith("/dbfs/"):
                return "/dbfs" + path
            return path

        for batch in iterator:
            paths = batch.column("path")
            path_l, ok_l, err_l, ms_l = [], [], [], []

            for i in range(batch.num_rows):
                p = paths[i].as_py()
                t0 = _time.perf_counter_ns()
                try:
                    _os.remove(_resolve(p))
                    path_l.append(p)
                    ok_l.append(True)
                    err_l.append(None)
                except Exception as e:
                    path_l.append(p)
                    ok_l.append(False)
                    err_l.append(str(e))
                ms_l.append((_time.perf_counter_ns() - t0) / 1_000_000)

            yield pa.RecordBatch.from_arrays(
                [
                    pa.array(path_l, pa.string()),
                    pa.array(ok_l, pa.bool_()),
                    pa.array(err_l, pa.string()),
                    pa.array(ms_l, pa.float64()),
                ],
                names=["path", "success", "error", "elapsed_ms"],
            )

    return _delete_batch


# ── Internal helpers ────────────────────────────────────────────────────────


def _result_schema():
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("src_path", StringType()),
            StructField("dst_path", StringType()),
            StructField("bytes_written", LongType()),
            StructField("success", BooleanType()),
            StructField("error", StringType()),
            StructField("elapsed_ms", DoubleType()),
        ]
    )


def _delete_result_schema():
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("path", StringType()),
            StructField("success", BooleanType()),
            StructField("error", StringType()),
            StructField("elapsed_ms", DoubleType()),
        ]
    )


def _read_binary(
    spark: SparkSession,
    path: str,
    *,
    ignore_corrupt: bool = False,
    metadata_only: bool = False,
):
    """Read a path with binaryFile, handling scheme prefixes.

    ``ignoreMissingFiles`` is always enabled — without it a single vanished
    file crashes the entire Spark job before any UDF-level fault handling
    can kick in.  The user-facing ``error_on_vanished`` flag provides the
    strict-mode check *after* the job completes.

    Parameters
    ----------
    ignore_corrupt : bool
        Set ``ignoreCorruptFiles=true``.  Useful for ``rm`` where file
        content is irrelevant.
    metadata_only : bool
        When True, immediately project away the ``content`` column so Spark
        can skip reading file bodies (significant for ``rm``).

    On Databricks: bare paths like ``/tmp/...`` get a ``dbfs:`` prefix.
    On local PySpark: paths are passed through as-is.
    """
    if path.startswith("dbfs:"):
        load_path = path
    elif _on_databricks(spark):
        load_path = f"dbfs:{path}"
    else:
        load_path = path

    reader = (
        spark.read.format("binaryFile")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*")
        .option("ignoreMissingFiles", "true")
    )
    if ignore_corrupt:
        reader = reader.option("ignoreCorruptFiles", "true")

    df = reader.load(load_path)

    if metadata_only:
        df = df.select("path", "length", "modificationTime")

    return df


def _obs_to_dict(obs) -> dict:
    """Extract observed metrics as a plain dict (handles Row and dict)."""
    raw = obs.get
    return raw.asDict() if hasattr(raw, "asDict") else raw


def _timing_stats(elapsed_ms_list: list[float]) -> dict:
    """Compute percentile timing stats from per-file elapsed_ms values."""
    if not elapsed_ms_list:
        return {}
    elapsed_ms_list.sort()
    n = len(elapsed_ms_list)
    return {
        "p50_ms": elapsed_ms_list[n // 2],
        "p99_ms": elapsed_ms_list[min(int(n * 0.99), n - 1)],
        "avg_ms": sum(elapsed_ms_list) / n,
        "total_io_ms": sum(elapsed_ms_list),
    }


def _collect_result(rows, *, strategy: str = "mapInArrow") -> CopyResult:
    """Turn collected Row objects into a CopyResult."""
    copied = 0
    skipped = 0
    failed = 0
    bytes_copied = 0
    failures = []
    vanished: list[str] = []
    elapsed_ms_list: list[float] = []

    for r in rows:
        if r["success"]:
            copied += 1
            bytes_copied += r["bytes_written"]
            ms = r["elapsed_ms"]
            if ms is not None:
                elapsed_ms_list.append(ms)
        elif r["error"] == "skipped_not_found":
            skipped += 1
            vanished.append(r["src_path"])
        else:
            failed += 1
            failures.append({"src": r["src_path"], "error": r["error"]})

    result = CopyResult(
        files_found=len(rows),
        files_copied=copied,
        files_skipped=skipped,
        files_failed=failed,
        bytes_copied=bytes_copied,
        strategy=strategy,
        failures=failures if failures else None,
    )
    result._vanished_paths = vanished
    result._stats.update(_timing_stats(elapsed_ms_list))
    return result


def _delete_spark(
    spark: SparkSession,
    paths_df,
    *,
    partitions: int = DEFAULT_PARTITIONS,
) -> tuple[int, int, list[dict] | None, dict]:
    """Delete files in parallel across Spark executors via mapInArrow.

    Mirrors the ``sc.parallelize(paths).foreach { fs.delete }`` pattern from
    Databricks' internal ``FSUtilsParallel.rmParallel`` but uses
    ``mapInArrow`` so it works over Databricks Connect and serverless.

    Parameters
    ----------
    paths_df : DataFrame
        Must have a ``path`` column with absolute logical paths.
    partitions : int
        Number of Spark partitions for the delete job.

    Returns
    -------
    tuple[int, int, list[dict] | None, dict]
        ``(files_deleted, files_failed, failures, timing_stats)``
    """
    is_dbr = _on_databricks(spark)
    df = paths_df.select("path").repartition(partitions)

    rows = df.mapInArrow(
        _make_delete_udf(use_fuse=is_dbr), schema=_delete_result_schema()
    ).collect()

    deleted = 0
    failed = 0
    failures: list[dict] = []
    elapsed_ms_list: list[float] = []
    for r in rows:
        if r["success"]:
            deleted += 1
            ms = r["elapsed_ms"]
            if ms is not None:
                elapsed_ms_list.append(ms)
        else:
            failed += 1
            failures.append({"path": r["path"], "error": r["error"]})
            log.warning("Failed to delete %s: %s", r["path"], r["error"])

    return deleted, failed, failures if failures else None, _timing_stats(elapsed_ms_list)


def _dry_run_agg(
    df,
    *,
    strategy: str,
    partitions: int,
    t0: float,
    is_delete: bool = False,
) -> CopyResult:
    """Aggregate file stats for a dry-run report without writing anything."""
    from pyspark.sql import functions as fn

    agg_row = df.agg(
        fn.count("*").alias("cnt"),
        fn.sum("length").alias("total_bytes"),
        fn.min("length").alias("min_bytes"),
        fn.max("length").alias("max_bytes"),
        fn.avg("length").alias("avg_bytes"),
    ).first()

    count = agg_row["cnt"]
    total = agg_row["total_bytes"] or 0

    kwargs: dict = dict(
        files_found=count,
        elapsed_seconds=time.perf_counter() - t0,
        strategy=strategy,
        dry_run=True,
    )
    if is_delete:
        kwargs["files_deleted"] = count
        kwargs["bytes_deleted"] = total
    else:
        kwargs["files_copied"] = count
        kwargs["bytes_copied"] = total

    result = CopyResult(**kwargs)
    result._stats.update(
        partitions=partitions,
        min_file_bytes=agg_row["min_bytes"] or 0,
        max_file_bytes=agg_row["max_bytes"] or 0,
        avg_file_bytes=agg_row["avg_bytes"] or 0,
    )
    return result


def _observe_and_update(result: CopyResult, obs, *, partitions: int, strategy: str) -> None:
    """Pull Observation metrics into a CopyResult."""
    stats = _obs_to_dict(obs)
    if not stats:
        return
    result.files_found = stats["num_files"]
    result._stats.update(
        partitions=partitions,
        min_file_bytes=stats.get("min_bytes") or 0,
        max_file_bytes=stats.get("max_bytes") or 0,
        avg_file_bytes=stats.get("avg_bytes") or 0,
    )
    log.info(
        "cp (%s) observed: %d files, %d bytes source",
        strategy,
        stats["num_files"],
        stats.get("total_bytes") or 0,
    )


def _cp_spark(
    spark: SparkSession,
    src: str,
    dst: str,
    *,
    partitions: int = DEFAULT_PARTITIONS,
    exclude: list[str] | None = None,
    include: list[str] | None = None,
    dry_run: bool = False,
    fuse: bool = False,
) -> CopyResult:
    """Copy using binaryFile + mapInArrow (works everywhere).

    When ``fuse=True``, file content is read/written via FUSE on each
    executor instead of through the Spark DataFrame — avoids the ~2 GB
    per-column limit and reduces executor memory pressure.
    """
    from pyspark.sql import functions as fn

    is_dbr = _on_databricks(spark)
    strategy = "fuse" if fuse else "mapInArrow"
    log.info(
        "cp (%s) %s -> %s  (partitions=%d, dry_run=%s)",
        strategy,
        src,
        dst,
        partitions,
        dry_run,
    )
    t0 = time.perf_counter()

    df = _read_binary(spark, src, metadata_only=fuse)

    df = df.withColumn(
        "rel_path",
        fn.regexp_replace(_normalize_path_col("path"), f"^{src}", ""),
    )

    path_filter = _build_path_filter(exclude=exclude, include=include)
    if path_filter is not None:
        df = df.filter(path_filter)
        log.info("Path filter applied: exclude=%s include=%s", exclude, include)

    if dry_run:
        return _dry_run_agg(df, strategy=strategy, partitions=partitions, t0=t0)

    from pyspark.sql import Observation

    obs = Observation(f"cp_{strategy}_stats")
    df_copy = df.withColumn("dst_path", fn.concat(fn.lit(dst), fn.col("rel_path"))).observe(
        obs,
        fn.count(fn.lit(1)).alias("num_files"),
        fn.sum("length").alias("total_bytes"),
        fn.min("length").alias("min_bytes"),
        fn.max("length").alias("max_bytes"),
        fn.avg("length").alias("avg_bytes"),
    )
    if fuse:
        df_copy = df_copy.select("path", "dst_path")
    df_copy = df_copy.repartition(partitions)

    rows = df_copy.mapInArrow(
        _make_copy_udf(use_fuse=is_dbr, fuse_copy=fuse),
        schema=_result_schema(),
    ).collect()

    result = _collect_result(rows, strategy=strategy)
    _observe_and_update(result, obs, partitions=partitions, strategy=strategy)
    result.elapsed_seconds = time.perf_counter() - t0
    return result


# ── Public API ──────────────────────────────────────────────────────────────


def cp(
    spark: SparkSession,
    src: str,
    dst: str,
    *,
    partitions: int = DEFAULT_PARTITIONS,
    strategy: str = "auto",
    error_on_vanished: bool = False,
    dry_run: bool = False,
    exclude: list[str] | None = None,
    include: list[str] | None = None,
) -> CopyResult:
    """Parallel recursive copy from *src* to *dst*.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session (notebook, job, or Databricks Connect).
    src : str
        Source directory (Volumes path or DBFS path).
    dst : str
        Destination directory (must be FUSE-writable — Volumes on serverless,
        Volumes or DBFS on classic compute).
    partitions : int
        Spark partitions for the mapInArrow fallback path.
    strategy : str
        ``"auto"`` (default) uses dbutils parallel when available, falls back
        to mapInArrow.  ``"dbutils"`` forces the dbutils path (fails if
        dbutils is unavailable).  ``"spark"`` forces binaryFile + mapInArrow.
        ``"fuse"`` uses metadata-only listing (no file content in the
        DataFrame) and copies via FUSE read/write on each executor — avoids
        Spark's ~2 GB per-column limit and reduces memory pressure for
        directories with large files.

        .. note::

           ``exclude``, ``include``, ``dry_run``, and ``error_on_vanished``
           require per-file control and automatically force the ``"spark"``
           (or ``"fuse"``) strategy.  Requesting ``strategy="dbutils"``
           together with any of these raises ``ValueError``.

    error_on_vanished : bool
        If ``True``, raise :class:`SourceFileVanishedError` when any source
        file disappears during the copy (instead of silently skipping it).
    dry_run : bool
        If ``True``, list what *would* be copied without writing anything.
    exclude : list[str] | None
        Glob patterns — matching files are skipped.  ``*`` matches any
        characters including ``/``; ``?`` matches one character.
    include : list[str] | None
        Glob patterns — matching files are always kept (overrides *exclude*).
        When used alone acts as a whitelist.

    Returns
    -------
    CopyResult
        Summary with counts, bytes, throughput, and any failures.

    Raises
    ------
    SourceFileVanishedError
        When *error_on_vanished* is ``True`` and files disappeared mid-copy.
    ValueError
        When ``strategy="dbutils"`` is combined with options that need
        per-file control.
    """
    log.info("cp %s → %s  (strategy=%s, partitions=%d)", src, dst, strategy, partitions)

    needs_per_file = any([exclude, include, dry_run, error_on_vanished])
    if needs_per_file and strategy == "dbutils":
        raise ValueError(
            "strategy='dbutils' is incompatible with exclude, include, "
            "dry_run, and error_on_vanished — use strategy='auto' or 'spark'."
        )

    use_dbutils = not needs_per_file and (
        strategy == "dbutils" or (strategy == "auto" and _dbutils_available(spark))
    )

    if use_dbutils:
        if not _dbutils_available(spark):
            raise RuntimeError(
                "strategy='dbutils' requested but dbutils is not available "
                "(are you running on a Databricks cluster?)"
            )
        result = _cp_dbutils(spark, src, dst)
    else:
        result = _cp_spark(
            spark,
            src,
            dst,
            partitions=partitions,
            exclude=exclude,
            include=include,
            dry_run=dry_run,
            fuse=(strategy == "fuse"),
        )

    if error_on_vanished and result.files_skipped > 0:
        raise SourceFileVanishedError(result.files_skipped, result._vanished_paths)

    log.info("cp complete: %s", result)
    return result


def _sync_list_and_diff(
    spark: SparkSession,
    src: str,
    dst: str,
    *,
    path_filter,
    ignore_existing: bool,
    delete: bool,
    exclude: list[str] | None,
    include: list[str] | None,
):
    """List source and destination, compute the delta and orphan sets.

    Returns ``(src_df, delta_paths, orphan_df, orphan_count)`` where
    *delta_paths* has a single ``rel_path`` column of files that need
    copying, and *orphan_df* (may be ``None``) lists destination files
    to remove when ``delete=True``.
    """
    from pyspark.sql import functions as fn

    # Source listing (metadata only — no content read)
    src_df = _read_binary(spark, src, metadata_only=True).select(
        fn.regexp_replace(_normalize_path_col("path"), f"^{src}", "").alias("rel_path"),
        fn.col("length").alias("src_length"),
        fn.unix_micros("modificationTime").alias("src_mtime_us"),
    )
    if path_filter is not None:
        src_df = src_df.filter(path_filter)
        log.info("Path filter applied to src: exclude=%s include=%s", exclude, include)

    # Destination listing (may be empty / non-existent)
    dst_df = None
    try:
        _dst_raw = _read_binary(spark, dst, metadata_only=True)
        _dst_raw.limit(1).count()
        dst_df = _dst_raw.select(
            fn.regexp_replace(_normalize_path_col("path"), f"^{dst}", "").alias("rel_path"),
            fn.col("length").alias("dst_length"),
            fn.unix_micros("modificationTime").alias("dst_mtime_us"),
        )
    except Exception:
        pass

    # Delta: files that are new, resized, or have a newer mtime in src
    if dst_df is not None:
        joined = src_df.join(dst_df, on="rel_path", how="left")
        if ignore_existing:
            delta_paths = joined.filter(fn.col("dst_length").isNull()).select("rel_path")
        else:
            delta_paths = joined.filter(
                fn.col("dst_length").isNull()
                | (fn.col("src_length") != fn.col("dst_length"))
                | (fn.col("src_mtime_us") > fn.col("dst_mtime_us"))
            ).select("rel_path")
    else:
        delta_paths = src_df.select("rel_path")

    # Orphans: files in dst that don't exist in src (for --delete)
    orphan_df = None
    orphan_count = 0
    if delete and dst_df is not None:
        dst_for_delete = dst_df
        if path_filter is not None:
            dst_for_delete = dst_for_delete.filter(path_filter)
        orphan_df = dst_for_delete.join(src_df, on="rel_path", how="left_anti")
        orphan_count = orphan_df.count()
        if orphan_count > 0:
            log.info("sync --delete: %d orphan files in dst", orphan_count)

    return src_df, delta_paths, orphan_df, orphan_count


def _sync_execute_copy(
    spark: SparkSession,
    src: str,
    dst: str,
    src_df,
    delta_paths,
    *,
    is_dbr: bool,
    use_fuse: bool,
    partitions: int,
    strategy: str,
) -> CopyResult:
    """Build the copy DataFrame for sync and execute via mapInArrow."""
    from pyspark.sql import Observation
    from pyspark.sql import functions as fn

    copy_obs = Observation("sync_copy_stats")

    if use_fuse:
        length_col = "src_length"
        to_copy = (
            delta_paths.join(src_df.select("rel_path", "src_length"), on="rel_path")
            .withColumn("path", fn.concat(fn.lit(src), fn.col("rel_path")))
            .withColumn("dst_path", fn.concat(fn.lit(dst), fn.col("rel_path")))
            .observe(
                copy_obs,
                fn.count(fn.lit(1)).alias("num_files"),
                fn.sum(length_col).alias("total_bytes"),
                fn.min(length_col).alias("min_bytes"),
                fn.max(length_col).alias("max_bytes"),
                fn.avg(length_col).alias("avg_bytes"),
            )
            .select("path", "dst_path")
            .repartition(partitions)
        )
    else:
        length_col = "length"
        src_full = _read_binary(spark, src)
        src_with_rel = src_full.withColumn(
            "rel_path",
            fn.regexp_replace(_normalize_path_col("path"), f"^{src}", ""),
        )
        to_copy = (
            src_with_rel.join(delta_paths, on="rel_path", how="inner")
            .withColumn("dst_path", fn.concat(fn.lit(dst), fn.col("rel_path")))
            .observe(
                copy_obs,
                fn.count(fn.lit(1)).alias("num_files"),
                fn.sum(length_col).alias("total_bytes"),
                fn.min(length_col).alias("min_bytes"),
                fn.max(length_col).alias("max_bytes"),
                fn.avg(length_col).alias("avg_bytes"),
            )
            .repartition(partitions)
        )

    rows = to_copy.mapInArrow(
        _make_copy_udf(use_fuse=is_dbr, fuse_copy=use_fuse),
        schema=_result_schema(),
    ).collect()

    result = _collect_result(rows, strategy=strategy)
    _observe_and_update(result, copy_obs, partitions=partitions, strategy="sync")
    return result


def _sync_delete_orphans(
    spark: SparkSession,
    dst: str,
    orphan_df,
    result: CopyResult,
    *,
    partitions: int,
) -> None:
    """Delete orphan files in *dst* and update *result* in place."""
    from pyspark.sql import Observation
    from pyspark.sql import functions as fn

    delete_obs = Observation("sync_delete_stats")
    orphan_with_path = orphan_df.withColumn(
        "path", fn.concat(fn.lit(dst), fn.col("rel_path"))
    ).observe(delete_obs, fn.count(fn.lit(1)).alias("num_files"))

    deleted, del_failed, del_failures, _del_timing = _delete_spark(
        spark, orphan_with_path, partitions=partitions
    )
    result.files_deleted = deleted
    delete_stats = _obs_to_dict(delete_obs)
    if delete_stats:
        log.info("sync delete observed: %d files", delete_stats["num_files"])
    if del_failed > 0:
        result.files_failed += del_failed
        if del_failures:
            result.failures = (result.failures or []) + del_failures


def sync(
    spark: SparkSession,
    src: str,
    dst: str,
    *,
    partitions: int = DEFAULT_PARTITIONS,
    strategy: str = "auto",
    error_on_vanished: bool = False,
    dry_run: bool = False,
    delete: bool = False,
    ignore_existing: bool = False,
    exclude: list[str] | None = None,
    include: list[str] | None = None,
) -> CopyResult:
    """Incremental sync — copy only new, resized, or modified files.

    Lists both *src* and *dst* via ``binaryFile`` (metadata only — content is
    projected away for the diff).  Compares by **size** and
    **modificationTime** (at microsecond precision — the best the underlying
    filesystem provides).  A file is copied if it is:

    - missing in *dst*, or
    - has a different size, or
    - has a newer modification time in *src*.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    src, dst : str
        Source and destination directories.
    partitions : int
        Number of Spark partitions.
    strategy : str
        ``"auto"`` or ``"spark"`` (default) reads file content into the
        DataFrame via ``binaryFile`` and writes via ``mapInArrow``.
        ``"fuse"`` uses metadata-only listing and copies via FUSE
        read/write on each executor — avoids the ~2 GB per-column limit
        and reduces memory pressure for large files.
    error_on_vanished : bool
        Raise :class:`SourceFileVanishedError` if any source file disappears
        during the copy instead of silently skipping it.
    dry_run : bool
        Report what *would* be copied (and deleted) without writing anything.
    delete : bool
        After syncing, remove files in *dst* that are not present in *src*.
        Files matching *exclude* patterns are protected from deletion
        (consistent with ``rsync --delete``).
    ignore_existing : bool
        Skip files that already exist in *dst* regardless of size or
        modification time (``rsync --ignore-existing``).  Only new files
        (absent from *dst*) are copied.
    exclude : list[str] | None
        Glob patterns — matching source files are excluded from the transfer
        and protected from ``--delete``.
    include : list[str] | None
        Glob patterns — matching files are always kept (overrides *exclude*).
        When used alone acts as a whitelist.

    Returns
    -------
    CopyResult
        Summary (``files_found`` reflects only the delta).

    Raises
    ------
    SourceFileVanishedError
        When *error_on_vanished* is ``True`` and files disappeared mid-copy.
    """
    from pyspark.sql import functions as fn

    use_fuse = strategy == "fuse"
    is_dbr = _on_databricks(spark)
    log.info(
        "sync %s -> %s  (strategy=%s, partitions=%d, delete=%s, ignore_existing=%s, dry_run=%s)",
        src,
        dst,
        strategy,
        partitions,
        delete,
        ignore_existing,
        dry_run,
    )
    t0 = time.perf_counter()
    sync_strategy = "sync/fuse" if use_fuse else "sync/mapInArrow"
    path_filter = _build_path_filter(exclude=exclude, include=include)

    # ── List + diff ───────────────────────────────────────────────────────
    src_df, delta_paths, orphan_df, orphan_count = _sync_list_and_diff(
        spark,
        src,
        dst,
        path_filter=path_filter,
        ignore_existing=ignore_existing,
        delete=delete,
        exclude=exclude,
        include=include,
    )

    delta_count = delta_paths.count()
    if delta_count == 0 and orphan_count == 0:
        log.info("sync: already in sync, nothing to copy or delete")
        return CopyResult(
            strategy=sync_strategy,
            elapsed_seconds=time.perf_counter() - t0,
            dry_run=dry_run,
        )

    # ── Dry run ───────────────────────────────────────────────────────────
    if dry_run:
        delta_with_size = delta_paths.join(
            src_df.select("rel_path", fn.col("src_length").alias("length")),
            on="rel_path",
        )
        result = _dry_run_agg(
            delta_with_size, strategy=sync_strategy, partitions=partitions, t0=t0
        )
        result.files_deleted = orphan_count
        log.info("sync dry run: %s", result)
        return result

    # ── Copy delta ────────────────────────────────────────────────────────
    log.info("sync: %d files to copy, %d files to delete", delta_count, orphan_count)
    result = _sync_execute_copy(
        spark,
        src,
        dst,
        src_df,
        delta_paths,
        is_dbr=is_dbr,
        use_fuse=use_fuse,
        partitions=partitions,
        strategy=sync_strategy,
    )

    # ── Delete orphans ────────────────────────────────────────────────────
    if orphan_count > 0 and orphan_df is not None:
        _sync_delete_orphans(spark, dst, orphan_df, result, partitions=partitions)

    result.elapsed_seconds = time.perf_counter() - t0
    if error_on_vanished and result.files_skipped > 0:
        raise SourceFileVanishedError(result.files_skipped, result._vanished_paths)

    log.info("sync complete: %s", result)
    return result


def rm(
    spark: SparkSession,
    path: str,
    *,
    partitions: int = DEFAULT_PARTITIONS,
    exclude: list[str] | None = None,
    include: list[str] | None = None,
    dry_run: bool = False,
) -> CopyResult:
    """Parallel recursive remove — delete files at *path* using Spark.

    Lists files via ``binaryFile``, applies optional exclude/include
    filters, then deletes matching files in parallel across Spark
    executors via FUSE.  Mirrors the ``FSUtilsParallel.rmParallel``
    pattern from the Databricks runtime but uses ``mapInArrow`` so it
    works over Databricks Connect and serverless.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session (notebook, job, or Databricks Connect).
    path : str
        Directory to delete (Volumes path or DBFS path).
    partitions : int
        Spark partitions for the delete job.
    exclude : list[str] | None
        Glob patterns — matching files are *not* deleted.
    include : list[str] | None
        Glob patterns — matching files are always deleted (overrides
        *exclude*).  When used alone acts as a whitelist of files to
        delete.
    dry_run : bool
        If ``True``, list what *would* be deleted without removing anything.

    Returns
    -------
    CopyResult
        Summary with counts and timing.  ``files_deleted`` is the primary
        metric; ``files_copied`` / ``bytes_copied`` will be zero.

    Examples
    --------
    From a notebook::

        from bluegreen.fileops import rm

        result = rm(spark, "/Volumes/cat/sch/vol/old_data")
        print(result)

        result = rm(spark, "/Volumes/cat/sch/vol/mixed",
                     exclude=["*.parquet"], dry_run=True)
        print(result)

    From the CLI::

        bluegreen rm /Volumes/cat/sch/vol/old_data
        bluegreen rm /Volumes/cat/sch/vol/mixed --exclude '*.parquet' --dry-run
    """
    from pyspark.sql import functions as fn

    log.info(
        "rm %s  (partitions=%d, dry_run=%s, exclude=%s, include=%s)",
        path,
        partitions,
        dry_run,
        exclude,
        include,
    )
    t0 = time.perf_counter()

    # ── List files at target path (metadata only — no content read) ──────
    df = _read_binary(spark, path, ignore_corrupt=True, metadata_only=True)

    df = df.withColumn(
        "rel_path",
        fn.regexp_replace(_normalize_path_col("path"), f"^{path}", ""),
    )

    # ── Apply exclude / include filters ───────────────────────────────────
    path_filter = _build_path_filter(exclude=exclude, include=include)
    if path_filter is not None:
        df = df.filter(path_filter)
        log.info("Path filter applied: exclude=%s include=%s", exclude, include)

    # ── Dry run — report counts without deleting ──────────────────────────
    if dry_run:
        return _dry_run_agg(
            df, strategy="rm/mapInArrow", partitions=partitions, t0=t0, is_delete=True
        )

    # ── Delete via Spark (distributed across executors) ───────────────────
    from pyspark.sql import Observation

    obs = Observation("rm_stats")
    to_delete = df.withColumn("path", fn.concat(fn.lit(path), fn.col("rel_path"))).observe(
        obs,
        fn.count(fn.lit(1)).alias("num_files"),
        fn.sum("length").alias("total_bytes"),
        fn.min("length").alias("min_bytes"),
        fn.max("length").alias("max_bytes"),
        fn.avg("length").alias("avg_bytes"),
    )

    deleted, failed, failures, del_timing = _delete_spark(spark, to_delete, partitions=partitions)

    stats = _obs_to_dict(obs)
    total_bytes = (stats.get("total_bytes") or 0) if stats else 0
    files_found = stats["num_files"] if stats else (deleted + failed)
    log.info("rm observed: %d files, %d bytes", files_found, total_bytes)

    result = CopyResult(
        files_found=files_found,
        files_deleted=deleted,
        files_failed=failed,
        bytes_deleted=total_bytes,
        elapsed_seconds=time.perf_counter() - t0,
        strategy="rm/mapInArrow",
        failures=failures,
    )
    result._stats.update(del_timing)
    result._stats["partitions"] = partitions
    if stats:
        result._stats.update(
            min_file_bytes=stats.get("min_bytes") or 0,
            max_file_bytes=stats.get("max_bytes") or 0,
            avg_file_bytes=stats.get("avg_bytes") or 0,
        )

    log.info("rm complete: %s", result)
    return result
