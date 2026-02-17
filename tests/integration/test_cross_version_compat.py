"""
Cross-version checkpoint compatibility tests.

Reads pre-built V1 checkpoints (created by build_v1_state.py with an older/
newer PySpark version) and attempts V2 restarts with the *current* PySpark.

Usage:
    # Step 1: build state with 3.5.5
    uv run --group integration --with 'pyspark==3.5.5' \
        python tests/integration/build_v1_state.py \
        --output-dir /tmp/compat_checkpoints/3.5.5

    # Step 2: restart with 4.1.1
    uv run --group integration --with 'pyspark==4.1.1' \
        pytest tests/integration/test_cross_version_compat.py \
        --checkpoint-dir /tmp/compat_checkpoints/3.5.5 \
        -v --tb=short -s --override-ini="addopts="
"""

from __future__ import annotations

import contextlib
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import pyspark
import pytest
from pyspark.sql import SparkSession
from test_state_compat_matrix import (
    _ROCKSDB,
    _extract_error,
    _start_query,
    agg_add_aggregate,
    agg_add_grouping_key,
    agg_base,
    dedup_add_column,
    dedup_base,
    dedup_wm_base,
    fmgws_base,
    fmgws_change_state_schema,
    join_base,
    join_change_to_left,
)


@dataclass
class CrossVersionResult:
    case_id: str
    v1_spark_version: str
    v2_spark_version: str = pyspark.__version__
    compatible: bool = True
    error_class: str = ""
    error_message: str = ""


# Each entry: (case_id, v2_builder_fn, v2_conf, v1_checkpoint_case_id)
# v1_checkpoint_case_id maps to the directory created by build_v1_state.py
CROSS_VERSION_CASES = [
    # Same query restarts (baseline compatibility)
    ("xv__agg_same", agg_base, {}, "agg_base"),
    ("xv__dedup_same", dedup_base, {}, "dedup_base"),
    ("xv__dedup_wm_same", dedup_wm_base, {}, "dedup_wm_base"),
    ("xv__join_same", join_base, {}, "join_base"),
    ("xv__fmgws_same", fmgws_base, {}, "fmgws_base"),
    # Changes across versions
    ("xv__agg_add_key", agg_add_grouping_key, {}, "agg_base"),
    ("xv__agg_add_aggregate", agg_add_aggregate, {}, "agg_base"),
    ("xv__dedup_add_col", dedup_add_column, {}, "dedup_base"),
    ("xv__join_change_type", join_change_to_left, {}, "join_base"),
    ("xv__fmgws_change_state", fmgws_change_state_schema, {}, "fmgws_base"),
    # Provider switch across versions
    ("xv__agg_to_rocksdb", agg_base, _ROCKSDB, "agg_base"),
    ("xv__agg_from_rocksdb", agg_base, {}, "agg_base_rocksdb"),
]


@pytest.fixture(scope="session")
def checkpoint_dir(request):
    val = request.config.getoption("--checkpoint-dir")
    if val is None:
        pytest.skip("--checkpoint-dir not provided")
    p = Path(val)
    if not p.exists():
        pytest.skip(f"Checkpoint dir does not exist: {p}")
    return p


@pytest.fixture(scope="session")
def v1_manifest(checkpoint_dir):
    manifest_path = checkpoint_dir / "manifest.json"
    if not manifest_path.exists():
        pytest.skip(f"No manifest.json in {checkpoint_dir}")
    return json.loads(manifest_path.read_text())


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[*]")
        .appName("cross-version-compat")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_cross_version_compat(spark, checkpoint_dir, v1_manifest, tmp_path):
    """Test checkpoint compatibility across PySpark versions."""
    v1_version = v1_manifest["spark_version"]
    v2_version = pyspark.__version__

    results: list[dict] = []

    print(f"\n{'=' * 70}")
    print(f"  CROSS-VERSION: {v1_version} -> {v2_version}")
    print(f"  Checkpoints from: {checkpoint_dir}")
    print(f"{'=' * 70}")

    for case_id, v2_builder, v2_conf, v1_case_id in CROSS_VERSION_CASES:
        # Check if V1 state was built successfully
        v1_info = v1_manifest["cases"].get(v1_case_id)
        if not v1_info or v1_info["status"] != "ok":
            r = CrossVersionResult(
                case_id=case_id,
                v1_spark_version=v1_version,
                compatible=False,
                error_class="V1_NOT_AVAILABLE",
                error_message=f"V1 case {v1_case_id} not built: {v1_info}",
            )
            results.append(asdict(r))
            print(f"  SKIP {case_id}: V1 state not available")
            continue

        cp = str(checkpoint_dir / v1_case_id / "checkpoint")
        out = str(tmp_path / case_id / "output")

        # Apply V2 conf
        stash = {}
        for k, v in v2_conf.items():
            try:
                stash[k] = spark.conf.get(k)
            except Exception:
                stash[k] = ""
            spark.conf.set(k, v)

        try:
            q2 = _start_query(spark, v2_builder, cp, out, trigger={"availableNow": True})
            q2.awaitTermination()
            exc = q2.exception()
            if exc is not None:
                ec, em = _extract_error(exc)
                r = CrossVersionResult(
                    case_id=case_id,
                    v1_spark_version=v1_version,
                    compatible=False,
                    error_class=ec,
                    error_message=em,
                )
            else:
                r = CrossVersionResult(
                    case_id=case_id,
                    v1_spark_version=v1_version,
                    compatible=True,
                )
        except Exception as e:
            ec, em = _extract_error(e)
            r = CrossVersionResult(
                case_id=case_id,
                v1_spark_version=v1_version,
                compatible=False,
                error_class=ec,
                error_message=em,
            )

        # Restore conf
        for k, v in stash.items():
            if v:
                spark.conf.set(k, v)
            else:
                with contextlib.suppress(Exception):
                    spark.conf.unset(k)

        results.append(asdict(r))
        status = "COMPATIBLE" if r.compatible else "INCOMPATIBLE"
        err = f" [{r.error_class}]" if r.error_class else ""
        print(f"  {case_id}: {status}{err}")

    # Write results
    out_file = Path(__file__).parent / f"cross_version_{v1_version}_to_{v2_version}.json"
    out_file.write_text(json.dumps(results, indent=2))

    compat_count = sum(1 for r in results if r["compatible"])
    incompat_count = len(results) - compat_count
    print(f"\n{'=' * 70}")
    print(f"  RESULTS: {compat_count} compatible, {incompat_count} incompatible")
    print(f"  JSON ({len(results)} entries) -> {out_file}")
    print(f"{'=' * 70}\n")
