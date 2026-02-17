"""
Build V1 streaming state for cross-version checkpoint compatibility testing.

Runs each base query builder for a few seconds to establish checkpoint state,
then saves the checkpoints to --output-dir/<case_id>/checkpoint.

Usage:
    uv run --group integration --with 'pyspark==3.5.5' \
        python tests/integration/build_v1_state.py \
        --output-dir /tmp/compat_checkpoints/3.5.5

    uv run --group integration --with 'pyspark==4.1.1' \
        python tests/integration/build_v1_state.py \
        --output-dir /tmp/compat_checkpoints/4.1.1
"""

from __future__ import annotations

import argparse
import contextlib
import json
import time
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession

# Import the shared query builders and harness utilities
from test_state_compat_matrix import (
    _ROCKSDB,
    V1_CHUNK_SIZE,
    V1_SLEEP,
    _start_query,
    agg_base,
    agg_base_two_aggs,
    agg_base_two_keys,
    agg_base_with_named_key,
    dedup_base,
    dedup_base_named,
    dedup_base_two_cols,
    dedup_wm_base,
    fmgws_base,
    join_base,
    join_base_left,
    stateless_base,
)

# Operators to build V1 state for: (case_id, builder_fn, spark_conf)
# These are the "base" queries — one per operator family.
V1_CASES = [
    ("agg_base", agg_base, {}),
    ("agg_base_two_keys", agg_base_two_keys, {}),
    ("agg_base_two_aggs", agg_base_two_aggs, {}),
    ("agg_base_named_key", agg_base_with_named_key, {}),
    ("dedup_base", dedup_base, {}),
    ("dedup_base_two_cols", dedup_base_two_cols, {}),
    ("dedup_base_named", dedup_base_named, {}),
    ("dedup_wm_base", dedup_wm_base, {}),
    ("join_base", join_base, {}),
    ("join_base_left", join_base_left, {}),
    ("fmgws_base", fmgws_base, {}),
    ("stateless_base", stateless_base, {}),
    # RocksDB variants
    ("agg_base_rocksdb", agg_base, _ROCKSDB),
    ("dedup_base_rocksdb", dedup_base, _ROCKSDB),
    ("join_base_rocksdb", join_base, _ROCKSDB),
]


def build_all(output_dir: Path):
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("build-v1-state")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )
    spark.sparkContext.addPyFile(str(Path(__file__).parent / "test_state_compat_matrix.py"))  # type: ignore[possibly-missing-attribute]

    output_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "spark_version": pyspark.__version__,
        "cases": {},
    }

    print(f"Building V1 state with PySpark {pyspark.__version__}")
    print(f"Output: {output_dir}")

    for chunk_start in range(0, len(V1_CASES), V1_CHUNK_SIZE):
        chunk = V1_CASES[chunk_start : chunk_start + V1_CHUNK_SIZE]
        active = []

        # Apply conf and start queries
        for case_id, builder_fn, conf in chunk:
            cp = str(output_dir / case_id / "checkpoint")
            out = str(output_dir / case_id / "output")

            # Apply conf overrides
            stash = {}
            for k, v in conf.items():
                try:
                    stash[k] = spark.conf.get(k)
                except Exception:
                    stash[k] = ""
                spark.conf.set(k, v)

            try:
                q = _start_query(spark, builder_fn, cp, out)
                active.append((case_id, q, stash))
            except Exception as e:
                print(f"  SKIP {case_id}: V1 failed to start: {e}")
                manifest["cases"][case_id] = {"status": "failed", "error": str(e)[:200]}
                # Restore conf
                for k, v in stash.items():
                    if v:
                        spark.conf.set(k, v)
                    else:
                        with contextlib.suppress(Exception):
                            spark.conf.unset(k)

        time.sleep(V1_SLEEP)

        # Stop all and record results
        for case_id, q, stash in active:
            with contextlib.suppress(Exception):
                q.stop()
        for case_id, q, stash in active:
            with contextlib.suppress(Exception):
                q.awaitTermination()
            if q.recentProgress:
                manifest["cases"][case_id] = {
                    "status": "ok",
                    "batches": len(q.recentProgress),
                }
                print(f"  OK {case_id}: {len(q.recentProgress)} batches")
            else:
                manifest["cases"][case_id] = {"status": "no_batches"}
                print(f"  WARN {case_id}: no batches completed")

            # Restore conf
            for k, v in stash.items():
                if v:
                    spark.conf.set(k, v)
                else:
                    with contextlib.suppress(Exception):
                        spark.conf.unset(k)

    # Write manifest
    manifest_path = output_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2))
    print(f"\nManifest: {manifest_path}")
    ok_count = sum(1 for c in manifest["cases"].values() if c["status"] == "ok")
    print(f"Built {ok_count}/{len(V1_CASES)} cases successfully")

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Build V1 streaming state for cross-version testing"
    )
    parser.add_argument(
        "--output-dir", type=Path, required=True, help="Directory to save checkpoints"
    )
    args = parser.parse_args()
    build_all(args.output_dir)
