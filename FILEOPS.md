# fileops

Parallel file copy, sync, and delete for Databricks Volumes. Think rsync, but distributed across Spark executors.

## The Problem

Copying files on Databricks Volumes is painfully slow. A single-threaded `dbutils.fs.cp` on a directory with thousands of small files (checkpoint dirs, config trees, staging areas) can take minutes. The SDK Files API with a thread pool is better, but you're still bottlenecked by one machine's network and CPU.

fileops fixes this by pushing the work out to Spark executors. Reads happen via `binaryFile`, writes happen via `mapInArrow` + FUSE — zero ser/de overhead, fully distributed. On clusters with `dbutils` available, it can also enable the undocumented parallel `dbutils.fs.cp` mode which is 10-60x faster than the default.

## Benchmarks

### Small checkpoint directory (1,285 files / 38 MB)

| Strategy | Time | Throughput | Files/sec |
|---|---|---|---|
| SDK Files API + 32 threads (baseline) | 47.2s | 0.80 MB/s | 27.2 |
| Spark `binaryFile` + `mapInArrow` (32 partitions) | 8.1s | 4.69 MB/s | 158.6 |
| `dbutils` parallel (16-worker cluster) | 3.4s | 11.2 MB/s | 378.0 |

### Bulk copy at scale (10k files × 1 MB = 10 GB, 8× i3.xlarge)

| Strategy | How it copies | Time | Throughput | Files/sec | Serverless | Classic |
|---|---|---|---|---|:---:|:---:|
| `fuse` | Spark metadata listing + FUSE fs copy | **90.4s** | 110.6 MB/s | 110.6 | Yes | Yes |
| `dbutils` | `dbutils.fs.cp` (parallel flag) | 91.5s | ~109 MB/s | ~109 | No | Yes |
| `spark` | Spark `binaryFile` read + `mapInArrow` write | 94.2s | 106.2 MB/s | 106.2 | Yes | Yes |

All three are competitive at 1 MB file sizes. The differences show up at the edges:

- **`spark`** — reads file content via Spark's `binaryFile` data source into a DataFrame column, then writes it to the destination via `mapInArrow` + FUSE. Works everywhere, but the content column hits Spark's ~2 GB per-column byte limit on large files.
- **`fuse`** — also distributed across Spark executors, but the DataFrame only carries file paths (metadata-only listing). Each executor reads from source and writes to destination directly via FUSE. No content ever touches the DataFrame, so there's no file-size limit and less memory pressure.
- **`dbutils`** — requires a classic cluster with `spark.databricks.service.dbutils.fs.parallel.enabled=true`. When the parallel flag is set, the driver lists files with a thread pool then launches a Spark job for the copies. Without the parallel flag it's single-threaded and takes 60+ minutes for the same workload. Does not work through Databricks Connect — must be called from the driver (notebook or job).

### Strategy compatibility

| | Serverless | Classic cluster | Databricks Connect | Notebooks | Large files (100 MB+) |
|---|:---:|:---:|:---:|:---:|:---:|
| `spark` (binaryFile) | Yes | Yes | Yes | Yes | No (2 GB limit) |
| `fuse` (fs copy) | Yes | Yes | Yes | Yes | Yes |
| `dbutils` (parallel) | No | Yes | No | Yes | Yes |

Sync is even faster on subsequent runs — it diffs by path, size, and mtime, then only copies what changed.

## Install

```bash
pip install 'bluegreen[fileops]'
```

This pulls in `databricks-connect` and `pyarrow`. If you're running inside a Databricks notebook, you already have everything — just `import bluegreen.fileops`.

## Python API

```python
from bluegreen.fileops import cp, sync, rm

# Full copy
result = cp(spark, "/Volumes/catalog/schema/vol/src", "/Volumes/catalog/schema/vol/dst")
print(result)
# {"status":"completed","operation":"cp","strategy":"mapInArrow","files_found":1285,"files_copied":1285,"files_failed":0,"bytes":39812480,"elapsed_seconds":8.1,"throughput_mb_per_sec":4.69,"files_per_sec":158.6}

# Incremental sync — only copies new or changed files
result = sync(spark, src, dst, delete=True, exclude=["*.tmp", "*.log"])

# Parallel recursive delete
result = rm(spark, "/Volumes/catalog/schema/vol/old_data")

# Dry run — see what would happen without writing anything
result = sync(spark, src, dst, delete=True, dry_run=True)
```

### Key options

| Parameter | `cp` | `sync` | `rm` | Description |
|---|:---:|:---:|:---:|---|
| `partitions` | x | x | x | Spark partitions / parallelism (default: 32) |
| `strategy` | x | x | | `"auto"`, `"dbutils"`, `"spark"`, or `"fuse"` |
| `error_on_vanished` | x | x | | Fail if source files disappear mid-copy |
| `dry_run` | x | x | x | Preview without writing |
| `delete` | | x | | Remove dst files not in src (`rsync --delete`) |
| `ignore_existing` | | x | | Skip files that already exist in dst |
| `exclude` | x | x | x | Glob patterns to skip (`*` matches `/`) |
| `include` | x | x | x | Glob patterns to force-keep (overrides exclude) |

All three functions return a `CopyResult` with `files_found`, `files_copied`, `files_deleted`, `files_failed`, `bytes_copied`, `elapsed_seconds`, and computed `throughput_bytes_per_sec` / `files_per_sec`.

## CLI

```bash
# Copy
bluegreen cp /Volumes/cat/sch/vol/src /Volumes/cat/sch/vol/dst
bluegreen cp /Volumes/cat/sch/vol/src /Volumes/cat/sch/vol/dst -p 64 --strategy spark
bluegreen cp /Volumes/cat/sch/vol/src /Volumes/cat/sch/vol/dst --strategy fuse   # large files

# Sync (incremental)
bluegreen sync /Volumes/cat/sch/vol/src /Volumes/cat/sch/vol/dst --delete
bluegreen sync /Volumes/cat/sch/vol/src /Volumes/cat/sch/vol/dst --delete --exclude '*.tmp' -n

# Delete
bluegreen rm /Volumes/cat/sch/vol/old_data
bluegreen rm /Volumes/cat/sch/vol/mixed --exclude '*.parquet' --dry-run

# Connect options
bluegreen cp src dst --profile my-workspace --serverless
```

Output is always JSON, so you can pipe it:

```bash
bluegreen sync src dst --delete -v | jq '.files_per_sec'
```

Pass `-v` / `--verbose` for extended stats: timing percentiles (p50, p99), file-size distribution, and parallelism factor.

## How It Works

Three strategies, selected by `strategy=`:

1. **`dbutils`** — on classic clusters, enables `spark.databricks.service.dbutils.fs.parallel.enabled` and delegates to the runtime's internal parallel copy. The driver lists files with a thread pool, then launches a Spark job for the actual copies. Only available on classic clusters, must be called from the driver (not through Connect).

2. **`spark`** (default fallback) — Spark's `binaryFile` data source reads file content into a DataFrame column, then `mapInArrow` writes each file to the destination via FUSE. Both Spark strategies distribute work across executors, but this one carries the actual bytes through the DataFrame. Simple and fast for small-to-medium files, but the content column hits Spark's ~2 GB per-column byte limit on large files.

3. **`fuse`** — also Spark-distributed, but the DataFrame only carries file paths (metadata-only listing via `binaryFile` with content pruned). Each executor reads the source file and writes the destination file directly via FUSE. No file content ever touches the DataFrame, so there's no size limit and dramatically less memory pressure. Same throughput as `spark` on small files, and the only safe option for large files.

`auto` (the default) picks `dbutils` on clusters, falls back to `spark`. Use `strategy="fuse"` explicitly when your files are large.

`sync` does a metadata-only listing of both source and destination (no content read for the diff), compares by path + size + modification time at microsecond precision, then copies only the delta. Pass `strategy="fuse"` to sync to use fs copy instead of binaryFile content for the copy step too.

Files that vanish mid-copy (common with streaming checkpoint compaction) are silently skipped by default. Pass `error_on_vanished=True` if you want strict mode.

### When to use which

| Scenario | Recommended | Why |
|---|---|---|
| Checkpoint dirs (many small files) | `spark` or `auto` | binaryFile batch-reads small files efficiently |
| Large files (100 MB+) | `fuse` | Avoids 2 GB column limit, lower memory pressure |
| Mixed (some large, some small) | `fuse` | Safe for all sizes, minor overhead on small files |
| Classic cluster, driver context | `dbutils` or `auto` | Parallel flag makes it competitive, simplest code path |
| Serverless or Connect | `spark` or `fuse` | dbutils not available |
| Unknown / don't care | `auto` | Works for typical workloads |

## SQL Interface

For environments where PySpark isn't available, fileops is also exposed as SQL functions via `sql/register_fileops.sql`. Composable planning UDTFs + scalar copy/delete UDFs. Works on classic clusters and SQL Pro warehouses (not serverless SQL warehouses due to FUSE sandbox restrictions).

```sql
-- Preview what sync would do
SELECT * FROM catalog.schema.bluegreen_list_sync(
  '/Volumes/.../src', '/Volumes/.../dst',
  delete_orphans => TRUE
);

-- Execute
CALL catalog.schema.sync(
  src => '/Volumes/.../src',
  dst => '/Volumes/.../dst',
  delete_orphans => TRUE,
  exclude => '*.tmp'
);
```
