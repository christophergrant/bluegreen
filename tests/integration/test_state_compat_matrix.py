"""
Empirical state migration compatibility tests for Spark Structured Streaming.

Runs real PySpark queries against every stateful-operator / change combination
to determine which modifications allow checkpoint reuse and which don't.

Results are collected into ``state_compat_matrix_<version>.json`` — the
ground-truth table that bluegreen's state_compat module uses at runtime.

Supports PySpark 3.5+. Features that require 4.0+ (transformWithStateInPandas,
Avro encoding) are automatically skipped on older versions.

Run:
    uv run --group integration pytest tests/integration/test_state_compat_matrix.py -v --tb=short -s
"""

from __future__ import annotations

import contextlib
import json
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path

import pyspark
import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    expr,
    window,
)
from pyspark.sql.functions import (
    sum as spark_sum,
)
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ── Version detection ────────────────────────────────────────────────────────

SPARK_VERSION = tuple(int(x) for x in pyspark.__version__.split(".")[:2])
"""(major, minor) tuple, e.g. (4, 1)."""

try:
    from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

    HAS_TWS = True
except ImportError:
    HAS_TWS = False

# Streaming .limit() (StreamingGlobalLimitExec) — available from Spark 4.0+
HAS_STREAMING_LIMIT = SPARK_VERSION >= (4, 0)

# ── Result model ────────────────────────────────────────────────────────────


@dataclass
class CompatResult:
    case_id: str
    operator: str
    change: str
    compatible: bool
    spark_version: str = pyspark.__version__
    error_class: str = ""
    error_message: str = ""


# ── Session-scoped fixtures ─────────────────────────────────────────────────

RESULTS_FILE = Path(__file__).parent / f"state_compat_matrix_{pyspark.__version__}.json"

QueryBuilder = Callable[[SparkSession, str, str], "tuple[DataFrame, dict]"]
"""(spark, checkpoint_path, output_path) -> (dataframe, writeStream_kwargs)"""


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[*]")
        .appName("state-compat-matrix")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )
    # Ship this test module to PySpark workers so UDF functions can be deserialized
    session.sparkContext.addPyFile(str(Path(__file__)))  # type: ignore[possibly-missing-attribute]
    yield session
    session.stop()


@pytest.fixture(scope="session")
def compat_results():
    """Accumulates results; test writes JSON directly at the end."""
    results: list[dict] = []
    yield results


# ── Harness ─────────────────────────────────────────────────────────────────


def _start_query(
    spark: SparkSession,
    build_fn: QueryBuilder,
    cp: str,
    out: str,
    trigger: dict | None = None,
) -> StreamingQuery:
    """Build a DataFrame + writeStream kwargs via *build_fn*, then start it."""
    df, ws_kwargs = build_fn(spark, cp, out)
    writer = (
        df.writeStream.format(ws_kwargs.get("format", "parquet"))
        .outputMode(ws_kwargs.get("outputMode", "append"))
        .option("checkpointLocation", cp)
        .option("path", out)
        .trigger(**(trigger or {"processingTime": "1 second"}))
    )
    for k, v in ws_kwargs.get("options", {}).items():
        writer = writer.option(k, v)
    return writer.start()


def _conf_key(conf: dict) -> str:
    """Hashable key for a spark-conf dict so we can group cases."""
    return json.dumps(conf, sort_keys=True) if conf else "{}"


def _apply_conf(spark: SparkSession, conf: dict, stash: dict):
    """Set spark confs; save originals in *stash* for later restore."""
    for k, v in conf.items():
        try:
            stash[k] = spark.conf.get(k) or ""
        except Exception:
            stash[k] = ""
        spark.conf.set(k, v)


def _restore_conf(spark: SparkSession, stash: dict):
    """Undo conf changes recorded by _apply_conf."""
    for k, v in stash.items():
        if v:
            spark.conf.set(k, v)
        else:
            with contextlib.suppress(Exception):
                spark.conf.unset(k)


def _extract_error(e: Exception) -> tuple[str, str]:
    """Return (error_class, error_message) from a Spark exception."""
    msg = str(e)
    if "[" in msg and "]" in msg:
        error_class = msg[msg.index("[") + 1 : msg.index("]")]
    else:
        error_class = type(e).__name__
    return error_class, msg[:500]


V1_CHUNK_SIZE = 10
"""Max concurrent V1 streaming queries per sub-batch.

Each streaming query needs ~1 thread for its micro-batch loop.
Capping at 10 keeps thread contention manageable on local[*].
"""

V1_SLEEP = 4.0
"""Seconds to let each V1 sub-batch run before stopping."""


def run_batch(
    spark: SparkSession,
    cases: list[tuple],
    base_dir: Path,
) -> list[CompatResult]:
    """Run a batch of cases that share the same (v1_conf, v2_conf).

    V1 queries are sub-batched in chunks of V1_CHUNK_SIZE to avoid
    thread starvation.  V2 restarts (availableNow) are lightweight
    and run all at once after all V1 state is built.
    """
    if not cases:
        return []

    v1_conf = cases[0][5]
    v2_conf = cases[0][6]
    stash: dict[str, str] = {}

    # ── Apply V1 conf ──────────────────────────────────────────────────
    _apply_conf(spark, v1_conf, stash)

    # ── Phase 1: build V1 state in sub-batches ─────────────────────────
    v1_queries: list[StreamingQuery | Exception | None] = [None] * len(cases)
    case_dirs: list[tuple[str, str]] = [("", "")] * len(cases)

    for chunk_start in range(0, len(cases), V1_CHUNK_SIZE):
        chunk_end = min(chunk_start + V1_CHUNK_SIZE, len(cases))
        active = []
        for i in range(chunk_start, chunk_end):
            case_id = cases[i][0]
            v1_fn = cases[i][3]
            cp = str(base_dir / case_id / "checkpoint")
            out = str(base_dir / case_id / "output")
            case_dirs[i] = (cp, out)
            try:
                q = _start_query(spark, v1_fn, cp, out)
                v1_queries[i] = q
                active.append(q)
            except Exception as e:
                v1_queries[i] = e

        time.sleep(V1_SLEEP)

        for q in active:
            with contextlib.suppress(Exception):
                q.stop()
        for q in active:
            with contextlib.suppress(Exception):
                q.awaitTermination()

    # ── Switch to V2 conf if different ─────────────────────────────────
    if _conf_key(v1_conf) != _conf_key(v2_conf):
        _restore_conf(spark, stash)
        stash.clear()
        _apply_conf(spark, v2_conf, stash)

    # ── Phase 2: start all V2 queries concurrently ─────────────────────
    results: list[CompatResult | None] = [None] * len(cases)
    v2_queries: list[tuple[int, StreamingQuery]] = []

    for i, (case_id, _op, _ch, _v1_fn, v2_fn, _v1c, _v2c) in enumerate(cases):
        cp, out = case_dirs[i]
        v1q = v1_queries[i]
        if isinstance(v1q, Exception):
            results[i] = CompatResult(
                case_id=case_id,
                operator=_op,
                change=_ch,
                compatible=False,
                error_class="V1_FAILED",
                error_message=f"V1 failed to start: {v1q}"[:500],
            )
            continue
        if v1q is None or not v1q.recentProgress:
            results[i] = CompatResult(
                case_id=case_id,
                operator=_op,
                change=_ch,
                compatible=False,
                error_class="V1_NO_BATCHES",
                error_message="V1 produced no batches",
            )
            continue

        try:
            q2 = _start_query(spark, v2_fn, cp, out, trigger={"availableNow": True})
            v2_queries.append((i, q2))
        except Exception as e:
            ec, em = _extract_error(e)
            results[i] = CompatResult(
                case_id=case_id,
                operator=_op,
                change=_ch,
                compatible=False,
                error_class=ec,
                error_message=em,
            )

    # ── Wait for all V2 queries to finish ──────────────────────────────
    for idx, q2 in v2_queries:
        case_id, _op, _ch = cases[idx][0], cases[idx][1], cases[idx][2]
        try:
            q2.awaitTermination()
            exc = q2.exception()
            if exc is not None:
                ec, em = _extract_error(exc)
                results[idx] = CompatResult(
                    case_id=case_id,
                    operator=_op,
                    change=_ch,
                    compatible=False,
                    error_class=ec,
                    error_message=em,
                )
            else:
                results[idx] = CompatResult(
                    case_id=case_id,
                    operator=_op,
                    change=_ch,
                    compatible=True,
                )
        except Exception as e:
            ec, em = _extract_error(e)
            results[idx] = CompatResult(
                case_id=case_id,
                operator=_op,
                change=_ch,
                compatible=False,
                error_class=ec,
                error_message=em,
            )

    # ── Restore conf ───────────────────────────────────────────────────
    _restore_conf(spark, stash)

    return [r for r in results if r is not None]


# ═══════════════════════════════════════════════════════════════════════════
# QUERY BUILDERS — Streaming Aggregation
# ═══════════════════════════════════════════════════════════════════════════


def _rate(spark: SparkSession, rows_per_second: int = 1000) -> DataFrame:
    return (
        spark.readStream.format("rate")
        .option("rowsPerSecond", rows_per_second)
        .option("numPartitions", 1)
        .load()
    )


# ── Aggregation: base variants ──────────────────────────────────────────────


def agg_base(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_base_two_keys(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("bucket", (col("value") % 5))
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"), col("bucket"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_base_two_aggs(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"), spark_sum("value").alias("total"))
    )
    return df, {"outputMode": "append"}


# ── Aggregation: changed variants ──────────────────────────────────────────


def agg_add_grouping_key(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("bucket", (col("value") % 5))
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"), col("bucket"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_remove_grouping_key(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_change_key_type(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("bucket", (col("value") % 5).cast("string"))
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"), col("bucket"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_base_with_named_key(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("key", (col("value") % 5))
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"), col("key"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_rename_key(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("k", (col("value") % 5))
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"), col("k"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_add_aggregate(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"), spark_sum("value").alias("total"))
    )
    return df, {"outputMode": "append"}


def agg_remove_aggregate(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_change_agg_function(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"), avg("value").alias("total"))
    )
    return df, {"outputMode": "append"}


def agg_change_window_duration(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "10 seconds"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_change_watermark(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withWatermark("timestamp", "20 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_add_filter_before(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .filter(col("value") > 0)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_add_filter_after(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"))
        .filter(col("cnt") > 0)
    )
    return df, {"outputMode": "append"}


# ═══════════════════════════════════════════════════════════════════════════
# QUERY BUILDERS — dropDuplicates
# ═══════════════════════════════════════════════════════════════════════════


def dedup_base(spark: SparkSession, cp: str, out: str):
    df = _rate(spark).withColumn("key", (col("value") % 10).cast("long")).dropDuplicates(["key"])
    return df, {"outputMode": "append"}


def dedup_base_two_cols(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("key", (col("value") % 10).cast("long"))
        .dropDuplicates(["key", "value"])
    )
    return df, {"outputMode": "append"}


def dedup_change_columns(spark: SparkSession, cp: str, out: str):
    df = _rate(spark).withColumn("key", (col("value") % 10).cast("long")).dropDuplicates(["value"])
    return df, {"outputMode": "append"}


def dedup_add_column(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("key", (col("value") % 10).cast("long"))
        .dropDuplicates(["key", "value"])
    )
    return df, {"outputMode": "append"}


def dedup_remove_column(spark: SparkSession, cp: str, out: str):
    df = _rate(spark).withColumn("key", (col("value") % 10).cast("long")).dropDuplicates(["key"])
    return df, {"outputMode": "append"}


def dedup_change_type(spark: SparkSession, cp: str, out: str):
    df = _rate(spark).withColumn("key", (col("value") % 10).cast("string")).dropDuplicates(["key"])
    return df, {"outputMode": "append"}


def dedup_add_filter(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .filter(col("value") > 0)
        .withColumn("key", (col("value") % 10).cast("long"))
        .dropDuplicates(["key"])
    )
    return df, {"outputMode": "append"}


def dedup_base_named(spark: SparkSession, cp: str, out: str):
    df = _rate(spark).withColumn("key", (col("value") % 10).cast("long")).dropDuplicates(["key"])
    return df, {"outputMode": "append"}


def dedup_rename_column(spark: SparkSession, cp: str, out: str):
    df = _rate(spark).withColumn("k", (col("value") % 10).cast("long")).dropDuplicates(["k"])
    return df, {"outputMode": "append"}


# ═══════════════════════════════════════════════════════════════════════════
# QUERY BUILDERS — dropDuplicatesWithinWatermark
# ═══════════════════════════════════════════════════════════════════════════


def dedup_wm_base(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("key", (col("value") % 10).cast("long"))
        .withWatermark("timestamp", "10 seconds")
        .dropDuplicatesWithinWatermark(["key"])
    )
    return df, {"outputMode": "append"}


def dedup_wm_change_columns(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("key", (col("value") % 10).cast("long"))
        .withWatermark("timestamp", "10 seconds")
        .dropDuplicatesWithinWatermark(["value"])
    )
    return df, {"outputMode": "append"}


def dedup_wm_add_column(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("key", (col("value") % 10).cast("long"))
        .withWatermark("timestamp", "10 seconds")
        .dropDuplicatesWithinWatermark(["key", "value"])
    )
    return df, {"outputMode": "append"}


def dedup_wm_change_watermark(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("key", (col("value") % 10).cast("long"))
        .withWatermark("timestamp", "20 seconds")
        .dropDuplicatesWithinWatermark(["key"])
    )
    return df, {"outputMode": "append"}


def dedup_wm_change_type(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withColumn("key", (col("value") % 10).cast("string"))
        .withWatermark("timestamp", "10 seconds")
        .dropDuplicatesWithinWatermark(["key"])
    )
    return df, {"outputMode": "append"}


def dedup_wm_add_filter(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .filter(col("value") > 0)
        .withColumn("key", (col("value") % 10).cast("long"))
        .withWatermark("timestamp", "10 seconds")
        .dropDuplicatesWithinWatermark(["key"])
    )
    return df, {"outputMode": "append"}


# ═══════════════════════════════════════════════════════════════════════════
# QUERY BUILDERS — Stream-Stream Join
# ═══════════════════════════════════════════════════════════════════════════


def _join_streams(spark: SparkSession):
    df1 = (
        _rate(spark, 500)
        .withWatermark("timestamp", "10 seconds")
        .selectExpr("timestamp as ts1", "value as v1")
    )
    df2 = (
        _rate(spark, 500)
        .withWatermark("timestamp", "10 seconds")
        .selectExpr("timestamp as ts2", "value as v2")
    )
    return df1, df2


def join_base(spark: SparkSession, cp: str, out: str):
    df1, df2 = _join_streams(spark)
    joined = df1.join(
        df2,
        expr("ts1 = ts2 AND ts1 >= ts2 - interval 5 seconds AND ts1 <= ts2 + interval 5 seconds"),
    )
    return joined, {"outputMode": "append"}


def join_change_to_left(spark: SparkSession, cp: str, out: str):
    df1, df2 = _join_streams(spark)
    joined = df1.join(
        df2,
        expr("ts1 = ts2 AND ts1 >= ts2 - interval 5 seconds AND ts1 <= ts2 + interval 5 seconds"),
        "left_outer",
    )
    return joined, {"outputMode": "append"}


def join_base_left(spark: SparkSession, cp: str, out: str):
    df1, df2 = _join_streams(spark)
    joined = df1.join(
        df2,
        expr("ts1 = ts2 AND ts1 >= ts2 - interval 5 seconds AND ts1 <= ts2 + interval 5 seconds"),
        "left_outer",
    )
    return joined, {"outputMode": "append"}


def join_change_to_inner(spark: SparkSession, cp: str, out: str):
    df1, df2 = _join_streams(spark)
    joined = df1.join(
        df2,
        expr("ts1 = ts2 AND ts1 >= ts2 - interval 5 seconds AND ts1 <= ts2 + interval 5 seconds"),
        "inner",
    )
    return joined, {"outputMode": "append"}


def join_change_equi_columns(spark: SparkSession, cp: str, out: str):
    df1, df2 = _join_streams(spark)
    joined = df1.join(
        df2,
        expr("v1 = v2 AND ts1 >= ts2 - interval 5 seconds AND ts1 <= ts2 + interval 5 seconds"),
    )
    return joined, {"outputMode": "append"}


def join_add_condition(spark: SparkSession, cp: str, out: str):
    df1, df2 = _join_streams(spark)
    joined = df1.join(
        df2,
        expr(
            "ts1 = ts2 AND ts1 >= ts2 - interval 5 seconds "
            "AND ts1 <= ts2 + interval 5 seconds AND v1 > 0"
        ),
    )
    return joined, {"outputMode": "append"}


def join_add_filter_left(spark: SparkSession, cp: str, out: str):
    df1, df2 = _join_streams(spark)
    df1 = df1.filter(col("v1") > 0)
    joined = df1.join(
        df2,
        expr("ts1 = ts2 AND ts1 >= ts2 - interval 5 seconds AND ts1 <= ts2 + interval 5 seconds"),
    )
    return joined, {"outputMode": "append"}


def join_change_watermark(spark: SparkSession, cp: str, out: str):
    df1 = (
        _rate(spark, 500)
        .withWatermark("timestamp", "20 seconds")
        .selectExpr("timestamp as ts1", "value as v1")
    )
    df2 = (
        _rate(spark, 500)
        .withWatermark("timestamp", "20 seconds")
        .selectExpr("timestamp as ts2", "value as v2")
    )
    joined = df1.join(
        df2,
        expr("ts1 = ts2 AND ts1 >= ts2 - interval 5 seconds AND ts1 <= ts2 + interval 5 seconds"),
    )
    return joined, {"outputMode": "append"}


# ═══════════════════════════════════════════════════════════════════════════
# QUERY BUILDERS — applyInPandasWithState (flatMapGroupsWithState)
# ═══════════════════════════════════════════════════════════════════════════

_FMGWS_OUTPUT_SCHEMA = StructType(
    [StructField("key", LongType()), StructField("count", LongType())]
)
_FMGWS_STATE_SCHEMA = StructType([StructField("count", LongType())])

_FMGWS_OUTPUT_SCHEMA_EXTRA = StructType(
    [
        StructField("key", LongType()),
        StructField("count", LongType()),
        StructField("extra", StringType()),
    ]
)
_FMGWS_STATE_SCHEMA_EXTRA = StructType(
    [StructField("count", LongType()), StructField("name", StringType())]
)
_FMGWS_STATE_SCHEMA_REMOVED = StructType([])  # empty
_FMGWS_STATE_SCHEMA_RETYPED = StructType([StructField("count", DoubleType())])


def _fmgws_func(key, pdfs, state):
    """Standard update function for applyInPandasWithState."""
    import pandas as pd

    total = 0
    for pdf in pdfs:
        total += len(pdf)
    if state.exists:
        prev = state.get
        total += prev[0]
    state.update((total,))
    yield pd.DataFrame({"key": [key[0]], "count": [total]})


def _fmgws_func_extra_state(key, pdfs, state):
    import pandas as pd

    total = 0
    for pdf in pdfs:
        total += len(pdf)
    if state.exists:
        prev = state.get
        total += prev[0]
    state.update((total, "x"))
    yield pd.DataFrame({"key": [key[0]], "count": [total]})


def _fmgws_func_extra_output(key, pdfs, state):
    import pandas as pd

    total = 0
    for pdf in pdfs:
        total += len(pdf)
    if state.exists:
        prev = state.get
        total += prev[0]
    state.update((total,))
    yield pd.DataFrame({"key": [key[0]], "count": [total], "extra": ["x"]})


def _fmgws_func_retyped(key, pdfs, state):
    import pandas as pd

    total = 0.0
    for pdf in pdfs:
        total += float(len(pdf))
    if state.exists:
        prev = state.get
        total += float(prev[0])
    state.update((total,))
    yield pd.DataFrame({"key": [key[0]], "count": [int(total)]})


def fmgws_base(spark: SparkSession, cp: str, out: str):
    from pyspark.sql.streaming.state import GroupStateTimeout

    df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
    result = df.groupBy("key").applyInPandasWithState(
        _fmgws_func,
        _FMGWS_OUTPUT_SCHEMA,
        _FMGWS_STATE_SCHEMA,
        "append",
        GroupStateTimeout.NoTimeout,
    )
    return result, {"outputMode": "append"}


def fmgws_change_state_schema(spark: SparkSession, cp: str, out: str):
    from pyspark.sql.streaming.state import GroupStateTimeout

    df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
    result = df.groupBy("key").applyInPandasWithState(
        _fmgws_func_extra_state,
        _FMGWS_OUTPUT_SCHEMA,
        _FMGWS_STATE_SCHEMA_EXTRA,
        "append",
        GroupStateTimeout.NoTimeout,
    )
    return result, {"outputMode": "append"}


def fmgws_remove_state_field(spark: SparkSession, cp: str, out: str):
    from pyspark.sql.streaming.state import GroupStateTimeout

    df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
    result = df.groupBy("key").applyInPandasWithState(
        lambda k, pdfs, s: (
            __import__("pandas").DataFrame({"key": [k[0]], "count": [0]}) for _ in [None]
        ),
        _FMGWS_OUTPUT_SCHEMA,
        _FMGWS_STATE_SCHEMA_REMOVED,
        "append",
        GroupStateTimeout.NoTimeout,
    )
    return result, {"outputMode": "append"}


def fmgws_change_state_type(spark: SparkSession, cp: str, out: str):
    from pyspark.sql.streaming.state import GroupStateTimeout

    df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
    result = df.groupBy("key").applyInPandasWithState(
        _fmgws_func_retyped,
        _FMGWS_OUTPUT_SCHEMA,
        _FMGWS_STATE_SCHEMA_RETYPED,
        "append",
        GroupStateTimeout.NoTimeout,
    )
    return result, {"outputMode": "append"}


def fmgws_change_output_schema(spark: SparkSession, cp: str, out: str):
    from pyspark.sql.streaming.state import GroupStateTimeout

    df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
    result = df.groupBy("key").applyInPandasWithState(
        _fmgws_func_extra_output,
        _FMGWS_OUTPUT_SCHEMA_EXTRA,
        _FMGWS_STATE_SCHEMA,
        "append",
        GroupStateTimeout.NoTimeout,
    )
    return result, {"outputMode": "append"}


def fmgws_change_grouping_key(spark: SparkSession, cp: str, out: str):
    from pyspark.sql.streaming.state import GroupStateTimeout

    df = _rate(spark).withColumn("key", (col("value") % 10).cast("long"))
    result = df.groupBy("key").applyInPandasWithState(
        _fmgws_func,
        _FMGWS_OUTPUT_SCHEMA,
        _FMGWS_STATE_SCHEMA,
        "append",
        GroupStateTimeout.NoTimeout,
    )
    return result, {"outputMode": "append"}


def fmgws_change_key_type(spark: SparkSession, cp: str, out: str):
    from pyspark.sql.streaming.state import GroupStateTimeout

    output = StructType([StructField("key", StringType()), StructField("count", LongType())])

    def func(key, pdfs, state):
        import pandas as pd

        total = 0
        for pdf in pdfs:
            total += len(pdf)
        if state.exists:
            total += state.get[0]
        state.update((total,))
        yield pd.DataFrame({"key": [str(key[0])], "count": [total]})

    df = _rate(spark).withColumn("key", (col("value") % 5).cast("string"))
    result = df.groupBy("key").applyInPandasWithState(
        func,
        output,
        _FMGWS_STATE_SCHEMA,
        "append",
        GroupStateTimeout.NoTimeout,
    )
    return result, {"outputMode": "append"}


# ═══════════════════════════════════════════════════════════════════════════
# QUERY BUILDERS — Cross-operator changes
# ═══════════════════════════════════════════════════════════════════════════


def stateless_base(spark: SparkSession, cp: str, out: str):
    df = _rate(spark).select("timestamp", "value")
    return df, {"outputMode": "append"}


def stateless_to_agg(spark: SparkSession, cp: str, out: str):
    df = (
        _rate(spark)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"))
    )
    return df, {"outputMode": "append"}


def agg_to_stateless(spark: SparkSession, cp: str, out: str):
    df = _rate(spark).select("timestamp", "value")
    return df, {"outputMode": "append"}


def agg_to_dedup(spark: SparkSession, cp: str, out: str):
    df = _rate(spark).withColumn("key", (col("value") % 10).cast("long")).dropDuplicates(["key"])
    return df, {"outputMode": "append"}


def agg_then_dedup(spark: SparkSession, cp: str, out: str):
    """Chain two stateful operators: aggregation followed by dedup."""
    df = (
        _rate(spark)
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window("timestamp", "5 seconds"))
        .agg(count("value").alias("cnt"))
        .withColumn("bucket", (col("cnt") % 3).cast("long"))
        .dropDuplicates(["bucket"])
    )
    return df, {"outputMode": "append"}


# ═══════════════════════════════════════════════════════════════════════════
# COMMON SPARK CONF DICTS
# ═══════════════════════════════════════════════════════════════════════════

_ROCKSDB: dict[str, str] = {
    "spark.sql.streaming.stateStore.providerClass": (
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
    ),
}
_AVRO: dict[str, str] = {
    "spark.sql.streaming.stateStore.encodingFormat": "avro",
}
_ROCKSDB_AVRO: dict[str, str] = {**_ROCKSDB, **_AVRO}


# ═══════════════════════════════════════════════════════════════════════════
# QUERY BUILDERS — transformWithStateInPandas (StatefulProcessor API)
# ═══════════════════════════════════════════════════════════════════════════

_TWS_OUTPUT = StructType(
    [
        StructField("key", LongType()),
        StructField("count", LongType()),
    ]
)

_TWS_OUTPUT_V2 = StructType(
    [
        StructField("key", LongType()),
        StructField("count", LongType()),
        StructField("label", StringType()),
    ]
)

# ── transformWithStateInPandas processors (PySpark 4.0+ only) ──────────────
# Guarded behind HAS_TWS so the module can be imported on PySpark 3.5 (where
# StatefulProcessor does not exist). TWS_CASES etc. are empty on 3.5.

if HAS_TWS:

    class _TwsCounterV1(StatefulProcessor):  # type: ignore[possibly-unresolved-reference]
        """V1: single ValueState(count: Long)."""

        def init(self, handle: StatefulProcessorHandle) -> None:
            self.count_state = handle.getValueState("count", LongType())  # type: ignore[invalid-argument-type]

        def handleInputRows(self, key, rows, timer_values):  # type: ignore[invalid-method-override]
            import pandas as pd

            total = 0
            for pdf in rows:
                total += len(pdf)
            if self.count_state.exists():
                total += self.count_state.get()  # type: ignore[unsupported-operator]
            self.count_state.update(total)  # type: ignore[invalid-argument-type]
            yield pd.DataFrame({"key": [key[0]], "count": [total]})

        def close(self) -> None:
            pass

    class _TwsCounterV2AddField(StatefulProcessor):  # type: ignore[possibly-unresolved-reference]
        """V2: adds new ValueState(label: String)."""

        def init(self, handle: StatefulProcessorHandle) -> None:
            self.count_state = handle.getValueState("count", LongType())  # type: ignore[invalid-argument-type]
            self.label_state = handle.getValueState("label", StringType())  # type: ignore[invalid-argument-type]

        def handleInputRows(self, key, rows, timer_values):  # type: ignore[invalid-method-override]
            import pandas as pd

            total = 0
            for pdf in rows:
                total += len(pdf)
            if self.count_state.exists():
                total += self.count_state.get()  # type: ignore[unsupported-operator]
            self.count_state.update(total)  # type: ignore[invalid-argument-type]
            if not self.label_state.exists():
                self.label_state.update("new")  # type: ignore[invalid-argument-type]
            yield pd.DataFrame(
                {
                    "key": [key[0]],
                    "count": [total],
                    "label": [self.label_state.get()],
                }
            )

        def close(self) -> None:
            pass

    class _TwsCounterV2RemoveVar(StatefulProcessor):  # type: ignore[possibly-unresolved-reference]
        """V2: Removes count state, uses total instead."""

        def init(self, handle: StatefulProcessorHandle) -> None:
            handle.deleteIfExists("count")
            self.total_state = handle.getValueState("total", LongType())  # type: ignore[invalid-argument-type]

        def handleInputRows(self, key, rows, timer_values):  # type: ignore[invalid-method-override]
            import pandas as pd

            total = 0
            for pdf in rows:
                total += len(pdf)
            if self.total_state.exists():
                total += self.total_state.get()  # type: ignore[unsupported-operator]
            self.total_state.update(total)  # type: ignore[invalid-argument-type]
            yield pd.DataFrame({"key": [key[0]], "count": [total]})

        def close(self) -> None:
            pass

    class _TwsCounterV2ListState(StatefulProcessor):  # type: ignore[possibly-unresolved-reference]
        """V2: Adds a ListState."""

        def init(self, handle: StatefulProcessorHandle) -> None:
            self.count_state = handle.getValueState("count", LongType())  # type: ignore[invalid-argument-type]
            self.history = handle.getListState("history", LongType())  # type: ignore[invalid-argument-type]

        def handleInputRows(self, key, rows, timer_values):  # type: ignore[invalid-method-override]
            import pandas as pd

            total = 0
            for pdf in rows:
                total += len(pdf)
            if self.count_state.exists():
                total += self.count_state.get()  # type: ignore[unsupported-operator]
            self.count_state.update(total)  # type: ignore[invalid-argument-type]
            self.history.appendValue(total)  # type: ignore[invalid-argument-type]
            yield pd.DataFrame({"key": [key[0]], "count": [total]})

        def close(self) -> None:
            pass

    class _TwsCounterV2MapState(StatefulProcessor):  # type: ignore[possibly-unresolved-reference]
        """V2: Adds a MapState."""

        def init(self, handle: StatefulProcessorHandle) -> None:
            self.count_state = handle.getValueState("count", LongType())  # type: ignore[invalid-argument-type]
            self.tags = handle.getMapState("tags", StringType(), LongType())  # type: ignore[invalid-argument-type]

        def handleInputRows(self, key, rows, timer_values):  # type: ignore[invalid-method-override]
            import pandas as pd

            total = 0
            for pdf in rows:
                total += len(pdf)
            if self.count_state.exists():
                total += self.count_state.get()  # type: ignore[unsupported-operator]
            self.count_state.update(total)  # type: ignore[invalid-argument-type]
            self.tags.updateValue("latest", total)  # type: ignore[invalid-argument-type]
            yield pd.DataFrame({"key": [key[0]], "count": [total]})

        def close(self) -> None:
            pass

    class _TwsCounterV2WidenType(StatefulProcessor):  # type: ignore[possibly-unresolved-reference]
        """V2: Widens ValueState Long->Double."""

        def init(self, handle: StatefulProcessorHandle) -> None:
            self.count_state = handle.getValueState("count", DoubleType())  # type: ignore[invalid-argument-type]

        def handleInputRows(self, key, rows, timer_values):  # type: ignore[invalid-method-override]
            import pandas as pd

            total = 0.0
            for pdf in rows:
                total += float(len(pdf))
            if self.count_state.exists():
                total += self.count_state.get()  # type: ignore[unsupported-operator]
            self.count_state.update(total)  # type: ignore[invalid-argument-type]
            yield pd.DataFrame({"key": [key[0]], "count": [int(total)]})

        def close(self) -> None:
            pass

    class _TwsCounterV2ChangeKeyType(StatefulProcessor):  # type: ignore[possibly-unresolved-reference]
        """V2: key is String instead of Long."""

        def init(self, handle: StatefulProcessorHandle) -> None:
            self.count_state = handle.getValueState("count", LongType())  # type: ignore[invalid-argument-type]

        def handleInputRows(self, key, rows, timer_values):  # type: ignore[invalid-method-override]
            import pandas as pd

            total = 0
            for pdf in rows:
                total += len(pdf)
            if self.count_state.exists():
                total += self.count_state.get()  # type: ignore[unsupported-operator]
            self.count_state.update(total)  # type: ignore[invalid-argument-type]
            yield pd.DataFrame({"key": [str(key[0])], "count": [total]})

        def close(self) -> None:
            pass

    def tws_base(spark: SparkSession, cp: str, out: str):
        df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
        result = df.groupBy("key").transformWithStateInPandas(
            statefulProcessor=_TwsCounterV1(),
            outputStructType=_TWS_OUTPUT,
            outputMode="append",
            timeMode="none",
        )
        return result, {"outputMode": "append"}

    def tws_add_state_var(spark: SparkSession, cp: str, out: str):
        df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
        result = df.groupBy("key").transformWithStateInPandas(
            statefulProcessor=_TwsCounterV2AddField(),
            outputStructType=_TWS_OUTPUT_V2,
            outputMode="append",
            timeMode="none",
        )
        return result, {"outputMode": "append"}

    def tws_remove_state_var(spark: SparkSession, cp: str, out: str):
        df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
        result = df.groupBy("key").transformWithStateInPandas(
            statefulProcessor=_TwsCounterV2RemoveVar(),
            outputStructType=_TWS_OUTPUT,
            outputMode="append",
            timeMode="none",
        )
        return result, {"outputMode": "append"}

    def tws_add_list_state(spark: SparkSession, cp: str, out: str):
        df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
        result = df.groupBy("key").transformWithStateInPandas(
            statefulProcessor=_TwsCounterV2ListState(),
            outputStructType=_TWS_OUTPUT,
            outputMode="append",
            timeMode="none",
        )
        return result, {"outputMode": "append"}

    def tws_add_map_state(spark: SparkSession, cp: str, out: str):
        df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
        result = df.groupBy("key").transformWithStateInPandas(
            statefulProcessor=_TwsCounterV2MapState(),
            outputStructType=_TWS_OUTPUT,
            outputMode="append",
            timeMode="none",
        )
        return result, {"outputMode": "append"}

    def tws_widen_state_type(spark: SparkSession, cp: str, out: str):
        df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
        result = df.groupBy("key").transformWithStateInPandas(
            statefulProcessor=_TwsCounterV2WidenType(),
            outputStructType=_TWS_OUTPUT,
            outputMode="append",
            timeMode="none",
        )
        return result, {"outputMode": "append"}

    def tws_change_key_type(spark: SparkSession, cp: str, out: str):
        output = StructType(
            [
                StructField("key", StringType()),
                StructField("count", LongType()),
            ]
        )
        df = _rate(spark).withColumn("key", (col("value") % 5).cast("string"))
        result = df.groupBy("key").transformWithStateInPandas(
            statefulProcessor=_TwsCounterV2ChangeKeyType(),
            outputStructType=output,
            outputMode="append",
            timeMode="none",
        )
        return result, {"outputMode": "append"}

    def tws_change_output_schema(spark: SparkSession, cp: str, out: str):
        df = _rate(spark).withColumn("key", (col("value") % 5).cast("long"))
        result = df.groupBy("key").transformWithStateInPandas(
            statefulProcessor=_TwsCounterV1(),
            outputStructType=_TWS_OUTPUT_V2,
            outputMode="append",
            timeMode="none",
        )
        return result, {"outputMode": "append"}

    def tws_change_grouping_key(spark: SparkSession, cp: str, out: str):
        df = _rate(spark).withColumn("key", (col("value") % 10).cast("long"))
        result = df.groupBy("key").transformWithStateInPandas(
            statefulProcessor=_TwsCounterV1(),
            outputStructType=_TWS_OUTPUT,
            outputMode="append",
            timeMode="none",
        )
        return result, {"outputMode": "append"}


# ═══════════════════════════════════════════════════════════════════════════
# TEST MATRIX
# ═══════════════════════════════════════════════════════════════════════════

# Each entry: (case_id, operator, change_description, v1_builder, v2_builder,
#              v1_spark_conf_overrides, v2_spark_conf_overrides)

CaseSpec = tuple[str, str, str, QueryBuilder, QueryBuilder, dict, dict]

AGG_CASES: list[CaseSpec] = [
    ("agg__baseline", "aggregation", "same query", agg_base, agg_base, {}, {}),
    (
        "agg__add_grouping_key",
        "aggregation",
        "add grouping key",
        agg_base,
        agg_add_grouping_key,
        {},
        {},
    ),
    (
        "agg__remove_grouping_key",
        "aggregation",
        "remove grouping key",
        agg_base_two_keys,
        agg_remove_grouping_key,
        {},
        {},
    ),
    (
        "agg__change_key_type",
        "aggregation",
        "change key type (long->string)",
        agg_base_two_keys,
        agg_change_key_type,
        {},
        {},
    ),
    (
        "agg__rename_key",
        "aggregation",
        "rename grouping key",
        agg_base_with_named_key,
        agg_rename_key,
        {},
        {},
    ),
    (
        "agg__add_aggregate",
        "aggregation",
        "add aggregate column",
        agg_base,
        agg_add_aggregate,
        {},
        {},
    ),
    (
        "agg__remove_aggregate",
        "aggregation",
        "remove aggregate column",
        agg_base_two_aggs,
        agg_remove_aggregate,
        {},
        {},
    ),
    (
        "agg__change_agg_function",
        "aggregation",
        "change agg function (sum->avg)",
        agg_base_two_aggs,
        agg_change_agg_function,
        {},
        {},
    ),
    (
        "agg__change_window_duration",
        "aggregation",
        "change window 5s->10s",
        agg_base,
        agg_change_window_duration,
        {},
        {},
    ),
    (
        "agg__change_watermark",
        "aggregation",
        "change watermark 10s->20s",
        agg_base,
        agg_change_watermark,
        {},
        {},
    ),
    (
        "agg__change_shuffle_partitions",
        "aggregation",
        "change shuffle.partitions 2->4",
        agg_base,
        agg_base,
        {"spark.sql.shuffle.partitions": "2"},
        {"spark.sql.shuffle.partitions": "4"},
    ),
    (
        "agg__add_filter_before",
        "aggregation",
        "add filter before groupBy",
        agg_base,
        agg_add_filter_before,
        {},
        {},
    ),
    (
        "agg__add_filter_after",
        "aggregation",
        "add filter after agg",
        agg_base,
        agg_add_filter_after,
        {},
        {},
    ),
]

DEDUP_CASES: list[CaseSpec] = [
    ("dedup__baseline", "dropDuplicates", "same query", dedup_base, dedup_base, {}, {}),
    (
        "dedup__change_columns",
        "dropDuplicates",
        "change dedup columns",
        dedup_base,
        dedup_change_columns,
        {},
        {},
    ),
    (
        "dedup__add_column",
        "dropDuplicates",
        "add dedup column",
        dedup_base,
        dedup_add_column,
        {},
        {},
    ),
    (
        "dedup__remove_column",
        "dropDuplicates",
        "remove dedup column",
        dedup_base_two_cols,
        dedup_remove_column,
        {},
        {},
    ),
    (
        "dedup__change_type",
        "dropDuplicates",
        "change column type (long->string)",
        dedup_base,
        dedup_change_type,
        {},
        {},
    ),
    (
        "dedup__change_shuffle_partitions",
        "dropDuplicates",
        "change shuffle.partitions 2->4",
        dedup_base,
        dedup_base,
        {"spark.sql.shuffle.partitions": "2"},
        {"spark.sql.shuffle.partitions": "4"},
    ),
    (
        "dedup__add_filter_before",
        "dropDuplicates",
        "add filter before dedup",
        dedup_base,
        dedup_add_filter,
        {},
        {},
    ),
    (
        "dedup__rename_column",
        "dropDuplicates",
        "rename dedup column",
        dedup_base_named,
        dedup_rename_column,
        {},
        {},
    ),
]

DEDUP_WM_CASES: list[CaseSpec] = [
    (
        "dedup_wm__baseline",
        "dropDuplicatesWithinWatermark",
        "same query",
        dedup_wm_base,
        dedup_wm_base,
        {},
        {},
    ),
    (
        "dedup_wm__change_columns",
        "dropDuplicatesWithinWatermark",
        "change dedup columns",
        dedup_wm_base,
        dedup_wm_change_columns,
        {},
        {},
    ),
    (
        "dedup_wm__add_column",
        "dropDuplicatesWithinWatermark",
        "add dedup column",
        dedup_wm_base,
        dedup_wm_add_column,
        {},
        {},
    ),
    (
        "dedup_wm__change_watermark",
        "dropDuplicatesWithinWatermark",
        "change watermark 10s->20s",
        dedup_wm_base,
        dedup_wm_change_watermark,
        {},
        {},
    ),
    (
        "dedup_wm__change_type",
        "dropDuplicatesWithinWatermark",
        "change column type (long->string)",
        dedup_wm_base,
        dedup_wm_change_type,
        {},
        {},
    ),
    (
        "dedup_wm__change_shuffle_partitions",
        "dropDuplicatesWithinWatermark",
        "change shuffle.partitions 2->4",
        dedup_wm_base,
        dedup_wm_base,
        {"spark.sql.shuffle.partitions": "2"},
        {"spark.sql.shuffle.partitions": "4"},
    ),
    (
        "dedup_wm__add_filter_before",
        "dropDuplicatesWithinWatermark",
        "add filter before dedup",
        dedup_wm_base,
        dedup_wm_add_filter,
        {},
        {},
    ),
]

JOIN_CASES: list[CaseSpec] = [
    ("join__baseline", "stream_stream_join", "same query", join_base, join_base, {}, {}),
    (
        "join__change_type_to_left",
        "stream_stream_join",
        "inner -> left_outer",
        join_base,
        join_change_to_left,
        {},
        {},
    ),
    (
        "join__change_type_to_inner",
        "stream_stream_join",
        "left_outer -> inner",
        join_base_left,
        join_change_to_inner,
        {},
        {},
    ),
    (
        "join__change_equi_columns",
        "stream_stream_join",
        "change equi-join columns",
        join_base,
        join_change_equi_columns,
        {},
        {},
    ),
    (
        "join__add_condition",
        "stream_stream_join",
        "add extra join condition",
        join_base,
        join_add_condition,
        {},
        {},
    ),
    (
        "join__change_shuffle_partitions",
        "stream_stream_join",
        "change shuffle.partitions 2->4",
        join_base,
        join_base,
        {"spark.sql.shuffle.partitions": "2"},
        {"spark.sql.shuffle.partitions": "4"},
    ),
    (
        "join__add_filter_left",
        "stream_stream_join",
        "add filter on left stream",
        join_base,
        join_add_filter_left,
        {},
        {},
    ),
    (
        "join__change_watermark",
        "stream_stream_join",
        "change watermark 10s->20s",
        join_base,
        join_change_watermark,
        {},
        {},
    ),
]

FMGWS_CASES: list[CaseSpec] = [
    ("fmgws__baseline", "applyInPandasWithState", "same query", fmgws_base, fmgws_base, {}, {}),
    (
        "fmgws__change_state_schema",
        "applyInPandasWithState",
        "add field to state schema",
        fmgws_base,
        fmgws_change_state_schema,
        {},
        {},
    ),
    (
        "fmgws__remove_state_field",
        "applyInPandasWithState",
        "remove all state fields",
        fmgws_base,
        fmgws_remove_state_field,
        {},
        {},
    ),
    (
        "fmgws__change_state_type",
        "applyInPandasWithState",
        "change state type (long->double)",
        fmgws_base,
        fmgws_change_state_type,
        {},
        {},
    ),
    (
        "fmgws__change_output_schema",
        "applyInPandasWithState",
        "add field to output schema",
        fmgws_base,
        fmgws_change_output_schema,
        {},
        {},
    ),
    (
        "fmgws__change_grouping_key",
        "applyInPandasWithState",
        "change grouping mod (5->10)",
        fmgws_base,
        fmgws_change_grouping_key,
        {},
        {},
    ),
    (
        "fmgws__change_key_type",
        "applyInPandasWithState",
        "change key type (long->string)",
        fmgws_base,
        fmgws_change_key_type,
        {},
        {},
    ),
    (
        "fmgws__change_shuffle_partitions",
        "applyInPandasWithState",
        "change shuffle.partitions 2->4",
        fmgws_base,
        fmgws_base,
        {"spark.sql.shuffle.partitions": "2"},
        {"spark.sql.shuffle.partitions": "4"},
    ),
]

CROSS_CASES: list[CaseSpec] = [
    (
        "cross__stateless_to_stateful",
        "cross_operator",
        "stateless -> aggregation",
        stateless_base,
        stateless_to_agg,
        {},
        {},
    ),
    (
        "cross__stateful_to_stateless",
        "cross_operator",
        "aggregation -> stateless",
        agg_base,
        agg_to_stateless,
        {},
        {},
    ),
    (
        "cross__swap_agg_to_dedup",
        "cross_operator",
        "aggregation -> dropDuplicates",
        agg_base,
        agg_to_dedup,
        {},
        {},
    ),
    (
        "cross__add_second_op",
        "cross_operator",
        "single agg -> agg + dedup chain",
        agg_base,
        agg_then_dedup,
        {},
        {},
    ),
]

# ── transformWithStateInPandas (default HDFS provider, no Avro) ─────────────
# These lists are empty on PySpark < 4.0 where TWS does not exist.

if HAS_TWS:
    TWS_CASES: list[CaseSpec] = [
        (
            "tws__baseline",
            "transformWithStateInPandas",
            "same query",
            tws_base,
            tws_base,
            _ROCKSDB,
            _ROCKSDB,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws__add_state_var",
            "transformWithStateInPandas",
            "add new ValueState variable",
            tws_base,
            tws_add_state_var,
            _ROCKSDB,
            _ROCKSDB,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws__remove_state_var",
            "transformWithStateInPandas",
            "remove state var + add new one",
            tws_base,
            tws_remove_state_var,
            _ROCKSDB,
            _ROCKSDB,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws__add_list_state",
            "transformWithStateInPandas",
            "add ListState variable",
            tws_base,
            tws_add_list_state,
            _ROCKSDB,
            _ROCKSDB,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws__add_map_state",
            "transformWithStateInPandas",
            "add MapState variable",
            tws_base,
            tws_add_map_state,
            _ROCKSDB,
            _ROCKSDB,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws__widen_state_type",
            "transformWithStateInPandas",
            "widen ValueState Long->Double",
            tws_base,
            tws_widen_state_type,
            _ROCKSDB,
            _ROCKSDB,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws__change_key_type",
            "transformWithStateInPandas",
            "change key type Long->String",
            tws_base,
            tws_change_key_type,
            _ROCKSDB,
            _ROCKSDB,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws__change_output_schema",
            "transformWithStateInPandas",
            "widen output schema",
            tws_base,
            tws_change_output_schema,
            _ROCKSDB,
            _ROCKSDB,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws__change_grouping_key",
            "transformWithStateInPandas",
            "change grouping mod 5->10",
            tws_base,
            tws_change_grouping_key,
            _ROCKSDB,
            _ROCKSDB,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws__change_shuffle_partitions",
            "transformWithStateInPandas",
            "change shuffle.partitions 2->4",
            tws_base,
            tws_base,
            {**_ROCKSDB, "spark.sql.shuffle.partitions": "2"},
            {**_ROCKSDB, "spark.sql.shuffle.partitions": "4"},
        ),  # type: ignore[possibly-unresolved-reference]
    ]

    TWS_AVRO_CASES: list[CaseSpec] = [
        (
            "tws_avro__baseline",
            "tws+avro",
            "same query with Avro",
            tws_base,
            tws_base,
            _ROCKSDB_AVRO,
            _ROCKSDB_AVRO,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws_avro__add_state_var",
            "tws+avro",
            "add new ValueState variable",
            tws_base,
            tws_add_state_var,
            _ROCKSDB_AVRO,
            _ROCKSDB_AVRO,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws_avro__remove_state_var",
            "tws+avro",
            "remove state var + add new one",
            tws_base,
            tws_remove_state_var,
            _ROCKSDB_AVRO,
            _ROCKSDB_AVRO,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws_avro__add_list_state",
            "tws+avro",
            "add ListState variable",
            tws_base,
            tws_add_list_state,
            _ROCKSDB_AVRO,
            _ROCKSDB_AVRO,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws_avro__add_map_state",
            "tws+avro",
            "add MapState variable",
            tws_base,
            tws_add_map_state,
            _ROCKSDB_AVRO,
            _ROCKSDB_AVRO,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws_avro__widen_state_type",
            "tws+avro",
            "widen ValueState Long->Double",
            tws_base,
            tws_widen_state_type,
            _ROCKSDB_AVRO,
            _ROCKSDB_AVRO,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "tws_avro__change_key_type",
            "tws+avro",
            "change key type Long->String",
            tws_base,
            tws_change_key_type,
            _ROCKSDB_AVRO,
            _ROCKSDB_AVRO,
        ),  # type: ignore[possibly-unresolved-reference]
    ]

    AVRO_MIGRATION_CASES: list[CaseSpec] = [
        (
            "avro_mig__enable_avro_on_tws",
            "avro_migration",
            "turn on Avro mid-stream (TWS)",
            tws_base,
            tws_base,
            _ROCKSDB,
            _ROCKSDB_AVRO,
        ),  # type: ignore[possibly-unresolved-reference]
        (
            "avro_mig__disable_avro_on_tws",
            "avro_migration",
            "turn off Avro mid-stream (TWS)",
            tws_base,
            tws_base,
            _ROCKSDB_AVRO,
            _ROCKSDB,
        ),  # type: ignore[possibly-unresolved-reference]
    ]
else:
    TWS_CASES: list[CaseSpec] = []
    TWS_AVRO_CASES: list[CaseSpec] = []
    AVRO_MIGRATION_CASES: list[CaseSpec] = []

# ── applyInPandasWithState + Avro (does Avro help the legacy API?) ────────

FMGWS_AVRO_CASES: list[CaseSpec] = [
    (
        "fmgws_avro__baseline",
        "fmgws+avro",
        "same query with Avro",
        fmgws_base,
        fmgws_base,
        _AVRO,
        _AVRO,
    ),
    (
        "fmgws_avro__change_state_schema",
        "fmgws+avro",
        "add field to state schema",
        fmgws_base,
        fmgws_change_state_schema,
        _AVRO,
        _AVRO,
    ),
    (
        "fmgws_avro__remove_state_field",
        "fmgws+avro",
        "remove all state fields",
        fmgws_base,
        fmgws_remove_state_field,
        _AVRO,
        _AVRO,
    ),
    (
        "fmgws_avro__change_state_type",
        "fmgws+avro",
        "change state type (long->double)",
        fmgws_base,
        fmgws_change_state_type,
        _AVRO,
        _AVRO,
    ),
    (
        "fmgws_avro__change_key_type",
        "fmgws+avro",
        "change key type (long->string)",
        fmgws_base,
        fmgws_change_key_type,
        _AVRO,
        _AVRO,
    ),
]

# ── RocksDB provider variants (built-in operators) ────────────────────────

ROCKSDB_CASES: list[CaseSpec] = [
    (
        "rocksdb_agg__baseline",
        "agg+rocksdb",
        "same query on RocksDB",
        agg_base,
        agg_base,
        _ROCKSDB,
        _ROCKSDB,
    ),
    (
        "rocksdb_agg__add_grouping_key",
        "agg+rocksdb",
        "add grouping key on RocksDB",
        agg_base,
        agg_add_grouping_key,
        _ROCKSDB,
        _ROCKSDB,
    ),
    (
        "rocksdb_agg__add_aggregate",
        "agg+rocksdb",
        "add aggregate on RocksDB",
        agg_base,
        agg_add_aggregate,
        _ROCKSDB,
        _ROCKSDB,
    ),
    (
        "rocksdb_dedup__add_column",
        "dedup+rocksdb",
        "add dedup column on RocksDB",
        dedup_base,
        dedup_add_column,
        _ROCKSDB,
        _ROCKSDB,
    ),
    (
        "rocksdb_join__change_equi_cols",
        "join+rocksdb",
        "change equi-columns on RocksDB",
        join_base,
        join_change_equi_columns,
        _ROCKSDB,
        _ROCKSDB,
    ),
    (
        "rocksdb_join__change_type",
        "join+rocksdb",
        "inner->left on RocksDB",
        join_base,
        join_change_to_left,
        _ROCKSDB,
        _ROCKSDB,
    ),
]

# ── Avro encoding on built-in operators ───────────────────────────────────

AVRO_BUILTIN_CASES: list[CaseSpec] = [
    (
        "avro_agg__baseline",
        "agg+avro",
        "same agg query with Avro",
        agg_base,
        agg_base,
        _AVRO,
        _AVRO,
    ),
    (
        "avro_agg__add_aggregate",
        "agg+avro",
        "add aggregate with Avro",
        agg_base,
        agg_add_aggregate,
        _AVRO,
        _AVRO,
    ),
    (
        "avro_agg__remove_aggregate",
        "agg+avro",
        "remove aggregate with Avro",
        agg_base_two_aggs,
        agg_remove_aggregate,
        _AVRO,
        _AVRO,
    ),
    (
        "avro_agg__change_agg_function",
        "agg+avro",
        "change agg function with Avro (sum->avg)",
        agg_base_two_aggs,
        agg_change_agg_function,
        _AVRO,
        _AVRO,
    ),
    (
        "avro_agg__add_grouping_key",
        "agg+avro",
        "add grouping key with Avro",
        agg_base,
        agg_add_grouping_key,
        _AVRO,
        _AVRO,
    ),
    (
        "avro_dedup__change_type",
        "dedup+avro",
        "change dedup col type with Avro",
        dedup_base,
        dedup_change_type,
        _AVRO,
        _AVRO,
    ),
]

# ── Provider switching ────────────────────────────────────────────────────

PROVIDER_SWITCH_CASES: list[CaseSpec] = [
    (
        "provider__hdfs_to_rocksdb_agg",
        "provider_switch",
        "HDFS->RocksDB on agg",
        agg_base,
        agg_base,
        {},
        _ROCKSDB,
    ),
    (
        "provider__rocksdb_to_hdfs_agg",
        "provider_switch",
        "RocksDB->HDFS on agg",
        agg_base,
        agg_base,
        _ROCKSDB,
        {},
    ),
    (
        "provider__hdfs_to_rocksdb_dedup",
        "provider_switch",
        "HDFS->RocksDB on dedup",
        dedup_base,
        dedup_base,
        {},
        _ROCKSDB,
    ),
]

# ── Checkpoint format version v1/v2 switching ─────────────────────────────

_CPV1: dict[str, str] = {"spark.sql.streaming.stateStore.checkpointFormatVersion": "1"}
_CPV2: dict[str, str] = {"spark.sql.streaming.stateStore.checkpointFormatVersion": "2"}

CHECKPOINT_FORMAT_CASES: list[CaseSpec] = [
    # v1 -> v2 upgrade
    ("cpv__v1_to_v2_agg", "checkpoint_version", "v1->v2 on agg", agg_base, agg_base, _CPV1, _CPV2),
    (
        "cpv__v1_to_v2_dedup",
        "checkpoint_version",
        "v1->v2 on dedup",
        dedup_base,
        dedup_base,
        _CPV1,
        _CPV2,
    ),
    (
        "cpv__v1_to_v2_join",
        "checkpoint_version",
        "v1->v2 on join",
        join_base,
        join_base,
        _CPV1,
        _CPV2,
    ),
    (
        "cpv__v1_to_v2_fmgws",
        "checkpoint_version",
        "v1->v2 on fmgws",
        fmgws_base,
        fmgws_base,
        _CPV1,
        _CPV2,
    ),
    # v2 -> v1 downgrade
    ("cpv__v2_to_v1_agg", "checkpoint_version", "v2->v1 on agg", agg_base, agg_base, _CPV2, _CPV1),
    (
        "cpv__v2_to_v1_dedup",
        "checkpoint_version",
        "v2->v1 on dedup",
        dedup_base,
        dedup_base,
        _CPV2,
        _CPV1,
    ),
    (
        "cpv__v2_to_v1_join",
        "checkpoint_version",
        "v2->v1 on join",
        join_base,
        join_base,
        _CPV2,
        _CPV1,
    ),
    (
        "cpv__v2_to_v1_fmgws",
        "checkpoint_version",
        "v2->v1 on fmgws",
        fmgws_base,
        fmgws_base,
        _CPV2,
        _CPV1,
    ),
    # v2 baseline (both sides)
    (
        "cpv__v2_baseline_agg",
        "checkpoint_version",
        "v2 baseline on agg",
        agg_base,
        agg_base,
        _CPV2,
        _CPV2,
    ),
    (
        "cpv__v2_baseline_dedup",
        "checkpoint_version",
        "v2 baseline on dedup",
        dedup_base,
        dedup_base,
        _CPV2,
        _CPV2,
    ),
    # v2 + RocksDB combo
    (
        "cpv__v2_rocksdb_agg",
        "checkpoint_version",
        "v2+RocksDB on agg",
        agg_base,
        agg_base,
        {**_CPV2, **_ROCKSDB},
        {**_CPV2, **_ROCKSDB},
    ),
    (
        "cpv__v2_rocksdb_dedup",
        "checkpoint_version",
        "v2+RocksDB on dedup",
        dedup_base,
        dedup_base,
        {**_CPV2, **_ROCKSDB},
        {**_CPV2, **_ROCKSDB},
    ),
]


# ═══════════════════════════════════════════════════════════════════════════
# QUERY BUILDERS — StreamingGlobalLimit
# ═══════════════════════════════════════════════════════════════════════════


if HAS_STREAMING_LIMIT:

    def limit_base(spark: SparkSession, cp: str, out: str):
        """Streaming query with a global row limit."""
        df = _rate(spark).limit(10000)
        return df, {"outputMode": "append"}

    def limit_change_value(spark: SparkSession, cp: str, out: str):
        """Same query but with a higher limit value."""
        df = _rate(spark).limit(20000)
        return df, {"outputMode": "append"}

    def limit_lower_value(spark: SparkSession, cp: str, out: str):
        """Same query but with a lower limit value."""
        df = _rate(spark).limit(5000)
        return df, {"outputMode": "append"}

    def dedup_then_limit(spark: SparkSession, cp: str, out: str):
        """Multi-operator: dedup followed by global limit."""
        df = (
            _rate(spark)
            .withColumn("key", (col("value") % 10).cast("long"))
            .dropDuplicates(["key"])
            .limit(10000)
        )
        return df, {"outputMode": "append"}

    LIMIT_CASES: list[CaseSpec] = [
        ("limit__baseline", "streamingGlobalLimit", "same query", limit_base, limit_base, {}, {}),
        (
            "limit__increase_value",
            "streamingGlobalLimit",
            "increase limit 10000->20000",
            limit_base,
            limit_change_value,
            {},
            {},
        ),
        (
            "limit__decrease_value",
            "streamingGlobalLimit",
            "decrease limit 10000->5000",
            limit_base,
            limit_lower_value,
            {},
            {},
        ),
    ]

    CROSS_LIMIT_CASES: list[CaseSpec] = [
        (
            "cross__stateless_to_limit",
            "cross_operator",
            "stateless -> limit",
            stateless_base,
            limit_base,
            {},
            {},
        ),
        (
            "cross__limit_to_stateless",
            "cross_operator",
            "limit -> stateless",
            limit_base,
            stateless_base,
            {},
            {},
        ),
    ]

    COMBO_CASES: list[CaseSpec] = [
        (
            "combo__dedup_limit_baseline",
            "multi_operator",
            "dedup + limit baseline",
            dedup_then_limit,
            dedup_then_limit,
            {},
            {},
        ),
        (
            "combo__dedup_to_dedup_limit",
            "multi_operator",
            "dedup -> dedup + limit",
            dedup_base,
            dedup_then_limit,
            {},
            {},
        ),
        (
            "combo__dedup_limit_to_dedup",
            "multi_operator",
            "dedup + limit -> dedup only",
            dedup_then_limit,
            dedup_base,
            {},
            {},
        ),
    ]
else:
    LIMIT_CASES: list[CaseSpec] = []
    CROSS_LIMIT_CASES: list[CaseSpec] = []
    COMBO_CASES: list[CaseSpec] = []


ALL_CASES = (
    AGG_CASES
    + DEDUP_CASES
    + DEDUP_WM_CASES
    + JOIN_CASES
    + FMGWS_CASES
    + CROSS_CASES
    + TWS_CASES
    + TWS_AVRO_CASES
    + AVRO_MIGRATION_CASES
    + FMGWS_AVRO_CASES
    + ROCKSDB_CASES
    + AVRO_BUILTIN_CASES
    + PROVIDER_SWITCH_CASES
    + CHECKPOINT_FORMAT_CASES
    + LIMIT_CASES
    + CROSS_LIMIT_CASES
    + COMBO_CASES
)


# ═══════════════════════════════════════════════════════════════════════════
# BATCHED TEST — groups cases by config profile, runs each group in parallel
# ═══════════════════════════════════════════════════════════════════════════


def _group_by_conf(
    cases: list[CaseSpec],
) -> dict[tuple[str, str], list[CaseSpec]]:
    """Group cases by (v1_conf_key, v2_conf_key) so we can batch them."""
    groups: dict[tuple[str, str], list[CaseSpec]] = {}
    for case in cases:
        key = (_conf_key(case[5]), _conf_key(case[6]))
        groups.setdefault(key, []).append(case)
    return groups


def test_state_compat_matrix(spark, tmp_path, compat_results):
    """Run the full compatibility matrix in batched parallel mode.

    Cases are grouped by their Spark conf profile. Within each group,
    all V1 queries start concurrently, sleep once, then all V2 restarts
    run concurrently.  This cuts total wall-clock time from ~7 min to
    under 1 min for 87 cases.
    """
    groups = _group_by_conf(ALL_CASES)
    total = len(ALL_CASES)
    done = 0

    print(f"\n{'=' * 70}")
    print(f"  STATE COMPAT MATRIX — {total} cases in {len(groups)} config groups")
    print(f"{'=' * 70}")

    for (v1k, v2k), cases in groups.items():
        label = "default"
        if "rocksdb" in v1k.lower() or "rocksdb" in v2k.lower():
            label = "rocksdb"
        if "avro" in v1k.lower() or "avro" in v2k.lower():
            label = f"{label}+avro" if label != "default" else "avro"
        if v1k != v2k:
            label = f"{label} (conf switch)"

        print(f"\n  ── group: {label} ({len(cases)} cases) ──")

        batch_results = run_batch(spark, cases, tmp_path)

        for r in batch_results:
            compat_results.append(asdict(r))
            status = "COMPATIBLE" if r.compatible else "INCOMPATIBLE"
            err = f" [{r.error_class}]" if r.error_class else ""
            print(f"    {r.case_id}: {status}{err}")

        done += len(cases)
        print(f"  ({done}/{total} complete)")

    # Write JSON and print summary
    RESULTS_FILE.write_text(json.dumps(compat_results, indent=2))
    compat_count = sum(1 for r in compat_results if r["compatible"])
    incompat_count = len(compat_results) - compat_count
    print(f"\n{'=' * 70}")
    print(f"  RESULTS: {compat_count} compatible, {incompat_count} incompatible")
    print(f"  JSON ({len(compat_results)} entries) -> {RESULTS_FILE}")
    print(f"{'=' * 70}\n")
