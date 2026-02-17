"""
State migration compatibility recommender.

Reads checkpoint metadata, compares it against the new streaming query's plan,
and uses empirical compatibility matrices to produce a go/no-go recommendation
for checkpoint migration during blue-green deployments.

Architecture::

    CheckpointInspector  ─┐
                          ├─→  MigrationRecommender.check()  →  MigrationAdvice
    QueryPlanInspector   ─┘                │
                                    CompatDatabase
                                    (empirical JSON)
"""

from __future__ import annotations

import contextlib
import json
import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING

from bluegreen._fs import FileIO

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("bluegreen.state_compat")


# ═══════════════════════════════════════════════════════════════════════════════
# Spark version detection
# ═══════════════════════════════════════════════════════════════════════════════

# DBR major → (spark_major, spark_minor) baseline.
# The pattern is stable: each DBR line maps to one Spark major.minor.
_DBR_MAJOR_TO_SPARK: dict[int, tuple[int, int]] = {
    13: (3, 4),
    14: (3, 5),
    15: (3, 5),
    16: (4, 0),
    17: (4, 1),
}


def spark_version_for_dbr(dbr_version: str) -> str | None:
    """Derive the Spark major.minor version from a DBR version string.

    Accepts any of: ``"16.2"``, ``"16.2 ML"``, ``"16.2.x-scala2.12"``,
    ``"16.2.x-gpu-ml-scala2.12"``.

    Returns e.g. ``"4.0"`` or ``None`` for unrecognised DBR majors.
    """
    # Normalise: strip ML/GPU/Photon/scala suffixes, take major.minor
    stripped = dbr_version.strip()
    if not stripped:
        return None
    cleaned = stripped.split()[0].split("-")[0]
    tokens = cleaned.split(".")
    if not tokens or not tokens[0].isdigit():
        return None
    dbr_major = int(tokens[0])
    spark = _DBR_MAJOR_TO_SPARK.get(dbr_major)
    if spark is None:
        return None
    return f"{spark[0]}.{spark[1]}"


def detect_spark_version(spark: SparkSession | None = None) -> str | None:
    """Get the Spark version from the active session.

    On Databricks, ``spark.version`` returns the real Spark version
    (e.g. ``"3.5.0"``).  This is the authoritative source — no DBR mapping
    needed when a live session is available.
    """
    if spark is not None:
        try:
            return spark.version
        except Exception:
            pass
    # Try to grab the active session
    try:
        from pyspark.sql import SparkSession as _SS

        active = _SS.getActiveSession()
        if active:
            return active.version
    except Exception:
        pass
    return None


# ═══════════════════════════════════════════════════════════════════════════════
# Checkpoint operator names → canonical operator families
# ═══════════════════════════════════════════════════════════════════════════════

# Spark's internal operator names from state metadata → our canonical families.
#
# Operator names come from two sources:
#   1. Checkpoint metadata: ``state/<id>/_metadata/metadata`` contains the
#      operator's ``shortName``.
#   2. Physical plan ``Exec`` class names (appear in ``explain()`` output).
#
# Scala/Java and Python variants of the same logical API have different
# physical operators (and different state serialization formats), so they
# map to **distinct** canonical families.
_OPERATOR_MAP: dict[str, str] = {
    # ── Built-in operators (language-agnostic) ────────────────────────
    "stateStoreSave": "aggregation",
    "StateStoreSaveExec": "aggregation",
    "StatefulStreamlineAggregate": "aggregation",  # Photon real-time mode
    "StatefulStreamlineAggExec": "aggregation",
    "sessionWindowStateStoreSave": "aggregation",  # session window agg
    "SessionWindowStateStoreSaveExec": "aggregation",
    "dedupe": "dropDuplicates",
    "StreamingDeduplicateExec": "dropDuplicates",
    "dedupeWithinWatermark": "dropDuplicatesWithinWatermark",
    "StreamingDeduplicateWithinWatermarkExec": "dropDuplicatesWithinWatermark",
    "symmetricHashJoin": "stream_stream_join",
    "StreamingSymmetricHashJoinExec": "stream_stream_join",
    "globalLimit": "streamingGlobalLimit",
    "StreamingGlobalLimitExec": "streamingGlobalLimit",
    # ── Scala/Java stateful operators ─────────────────────────────────
    "flatMapGroupsWithState": "flatMapGroupsWithState",
    "FlatMapGroupsWithStateExec": "flatMapGroupsWithState",
    "transformWithState": "transformWithState",
    "TransformWithStateExec": "transformWithState",
    # ── Python stateful operators ─────────────────────────────────────
    "applyInPandasWithState": "applyInPandasWithState",
    "FlatMapGroupsInPandasWithStateExec": "applyInPandasWithState",
    "transformWithStateInPandasExec": "transformWithStateInPandas",
    "TransformWithStateInPandasExec": "transformWithStateInPandas",
    "transformWithStateInPySparkExec": "transformWithStateInPySpark",
    "TransformWithStateInPySparkExec": "transformWithStateInPySpark",
}


def _canonical_operator(spark_name: str) -> str:
    """Map a Spark internal operator name to our canonical operator family."""
    return _OPERATOR_MAP.get(spark_name, spark_name)


# ═══════════════════════════════════════════════════════════════════════════════
# Checkpoint inspector — reads operator info from checkpoint directory
# ═══════════════════════════════════════════════════════════════════════════════


@dataclass
class OperatorInfo:
    """Metadata for one stateful operator found in a checkpoint."""

    operator_id: int
    operator_name: str  # raw Spark name (e.g. "stateStoreSave")
    canonical_name: str  # our name (e.g. "aggregation")
    state_stores: list[str] = field(default_factory=list)
    num_partitions: int = 0
    key_schema: str = ""  # JSON string
    value_schema: str = ""  # JSON string


@dataclass
class CheckpointInfo:
    """Everything we can learn about a checkpoint before starting a query."""

    path: str
    query_id: str = ""
    operators: list[OperatorInfo] = field(default_factory=list)
    provider_class: str = ""
    encoding_format: str = ""
    checkpoint_format_version: int = 1
    num_shuffle_partitions: int = 0
    has_state: bool = False

    @property
    def primary_operator(self) -> str:
        """The canonical name of the main stateful operator, or 'unknown'."""
        if self.operators:
            return self.operators[0].canonical_name
        return "unknown"


class CheckpointInspector:
    """Reads checkpoint metadata from disk (local or dbutils)."""

    def __init__(self, dbutils=None):
        self._dbutils = dbutils
        self._fs = FileIO(dbutils=dbutils)

    def inspect(self, checkpoint_path: str) -> CheckpointInfo:
        """Read all available metadata from a Spark Structured Streaming checkpoint."""
        info = CheckpointInfo(path=checkpoint_path)

        # Read query ID from metadata file
        meta_path = f"{checkpoint_path}/metadata"
        content = self._read_file(meta_path)
        if content:
            with contextlib.suppress(json.JSONDecodeError, TypeError):
                info.query_id = json.loads(content).get("id", "")

        # Read latest offset to get Spark conf
        info = self._read_offset_conf(checkpoint_path, info)

        # Read commit log to detect checkpoint format version
        info = self._read_commit_version(checkpoint_path, info)

        # Read state operator metadata
        info = self._read_state_metadata(checkpoint_path, info)

        return info

    def _read_file(self, path: str) -> str | None:
        """Read file contents, returning None on failure."""
        return self._fs.read_file_safe(path)

    def _list_dir(self, path: str) -> list[str]:
        """List directory entries."""
        return self._fs.list_dir(path)

    def _read_offset_conf(self, cp: str, info: CheckpointInfo) -> CheckpointInfo:
        """Read the latest offset file for Spark session conf."""
        offsets = self._list_dir(f"{cp}/offsets")
        numbered = sorted(
            [f for f in offsets if f.isdigit()],
            key=int,
        )
        if not numbered:
            return info

        content = self._read_file(f"{cp}/offsets/{numbered[-1]}")
        if not content:
            return info

        # Offset format: line 0 = version ("v1"), line 1 = batch metadata JSON,
        # line 2+ = per-source offsets. We only need line 1.
        lines = content.split("\n")
        if len(lines) < 2:
            return info

        try:
            data = json.loads(lines[1])
        except (json.JSONDecodeError, TypeError):
            return info

        conf = data.get("conf", {})
        info.provider_class = conf.get("spark.sql.streaming.stateStore.providerClass", "")
        info.encoding_format = conf.get(
            "spark.sql.streaming.stateStore.encodingFormat", "unsaferow"
        )
        partitions_str = conf.get("spark.sql.shuffle.partitions", "")
        if partitions_str.isdigit():
            info.num_shuffle_partitions = int(partitions_str)

        return info

    def _read_commit_version(self, cp: str, info: CheckpointInfo) -> CheckpointInfo:
        """Detect checkpoint format version from commit log files."""
        commits = self._list_dir(f"{cp}/commits")
        numbered = sorted(
            [f for f in commits if f.isdigit()],
            key=int,
        )
        if not numbered:
            return info

        content = self._read_file(f"{cp}/commits/{numbered[-1]}")
        if not content:
            return info

        # Format: first line is version string
        first_line = content.split("\n", 1)[0].strip()
        if first_line == "v2":
            info.checkpoint_format_version = 2
        else:
            info.checkpoint_format_version = 1

        return info

    def _read_state_metadata(self, cp: str, info: CheckpointInfo) -> CheckpointInfo:
        """Read per-operator state metadata."""
        state_dir = f"{cp}/state"
        operator_dirs = self._list_dir(state_dir)

        for op_id_str in sorted(operator_dirs):
            if not op_id_str.isdigit():
                continue
            op_id = int(op_id_str)

            # Read operator-level metadata
            meta_content = self._read_file(f"{state_dir}/{op_id_str}/_metadata/metadata")
            if not meta_content:
                continue

            info.has_state = True

            # Format: first line is version ("v1"), rest is JSON
            lines = meta_content.split("\n", 1)
            if len(lines) < 2:
                continue

            try:
                meta = json.loads(lines[1])
            except (json.JSONDecodeError, TypeError):
                continue

            op_info_raw = meta.get("operatorInfo", {})
            raw_name = op_info_raw.get("operatorName", "unknown")
            stores = meta.get("stateStoreInfo", [])

            op = OperatorInfo(
                operator_id=op_id,
                operator_name=raw_name,
                canonical_name=_canonical_operator(raw_name),
                state_stores=[s.get("storeName", "") for s in stores],
                num_partitions=stores[0].get("numPartitions", 0) if stores else 0,
            )

            # Read key/value schema from the first partition's default store
            schema_content = self._read_file(f"{state_dir}/{op_id_str}/0/_metadata/schema")
            if schema_content:
                op.key_schema, op.value_schema = _parse_state_schema(schema_content)

            info.operators.append(op)

        return info


def _parse_state_schema(raw: str) -> tuple[str, str]:
    """Parse the binary-ish state schema file into (key_json, value_json).

    The format is: version byte(s), then two JSON schemas separated by
    length-prefixed binary framing. We extract the JSON objects heuristically.

    Brace counting respects JSON string boundaries so that braces inside
    quoted strings (e.g. ``{"key": "value with { brace"}``) are not
    miscounted.
    """
    key_schema = ""
    value_schema = ""
    schemas: list[str] = []
    depth = 0
    start = -1
    in_string = False
    escape_next = False

    for i, ch in enumerate(raw):
        if escape_next:
            escape_next = False
            continue
        if ch == "\\" and in_string:
            escape_next = True
            continue
        if ch == '"' and depth > 0:
            in_string = not in_string
            continue
        if in_string:
            continue
        if ch == "{":
            if depth == 0:
                start = i
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0 and start >= 0:
                schemas.append(raw[start : i + 1])
                start = -1

    if len(schemas) >= 2:
        key_schema = schemas[0]
        value_schema = schemas[1]
    elif len(schemas) == 1:
        key_schema = schemas[0]

    return key_schema, value_schema


# ═══════════════════════════════════════════════════════════════════════════════
# Query plan inspector — detects operators from a DataFrame's logical plan
# ═══════════════════════════════════════════════════════════════════════════════

# Patterns to detect stateful operators from plan text.
# Checked against both logical plan (pre-start) and physical plan (post-start).
# Order matters: more specific patterns are checked first.  In particular,
# Python-specific patterns (e.g. ``TransformWithStateInPandas``) must appear
# before their generic prefixes (e.g. ``TransformWithState``).
_PLAN_OPERATOR_PATTERNS: list[tuple[str, str]] = [
    # Physical plan nodes (only present after query starts)
    ("StateStoreSave", "aggregation"),
    ("StatefulStreamlineAgg", "aggregation"),  # Photon real-time mode
    ("SessionWindowStateStoreSave", "aggregation"),  # session window agg
    ("StreamingDeduplicateWithinWatermark", "dropDuplicatesWithinWatermark"),
    ("StreamingDeduplicate", "dropDuplicates"),
    ("StreamingSymmetricHashJoin", "stream_stream_join"),
    ("StreamingGlobalLimit", "streamingGlobalLimit"),
    # Python-specific (more specific prefix — must come before generic)
    ("FlatMapGroupsInPandasWithState", "applyInPandasWithState"),
    ("TransformWithStateInPandas", "transformWithStateInPandas"),
    ("TransformWithStateInPySpark", "transformWithStateInPySpark"),
    # Scala/generic (less specific — catches remaining variants)
    ("FlatMapGroupsWithState", "flatMapGroupsWithState"),
    ("TransformWithState", "transformWithState"),
    # Logical plan nodes (present before query starts — streaming DataFrames)
    ("DeduplicateWithinWatermark", "dropDuplicatesWithinWatermark"),
    ("Deduplicate", "dropDuplicates"),
    ("Aggregate", "aggregation"),
    ("Join", "stream_stream_join"),
    ("FlatMapGroupsInPandas", "applyInPandasWithState"),
    ("GlobalLimit", "streamingGlobalLimit"),
]


@dataclass
class PlanOperatorInfo:
    """A stateful operator detected from a DataFrame's logical/physical plan."""

    canonical_name: str
    node_name: str = ""
    key_schema: str = ""


def _get_plan_string(df: DataFrame) -> str:
    """Get the query plan as a string.

    Uses public PySpark APIs first, falling back to internal ``_jdf`` for
    classic-only edge cases.

    Priority:

    1. **``explain()`` with stdout capture** — public API, works on classic
       PySpark, Spark Connect, and Databricks Connect.
    2. **``_jdf.queryExecution().toString()``** — internal, classic PySpark
       only.  Kept as a fallback for pre-3.4 environments where ``explain()``
       on streaming DataFrames may behave differently.
    """
    # Approach 1: Capture explain() output (public API, all backends)
    try:
        import contextlib
        import io

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            df.explain(extended=True)
        result = buf.getvalue()
        if result.strip():
            return result
    except Exception:
        pass

    # Approach 2: _jdf (classic PySpark only — internal, no Connect support)
    try:
        return df._jdf.queryExecution().toString()  # type: ignore[union-attr]
    except Exception:
        pass

    return ""


def inspect_plan(df: DataFrame) -> list[PlanOperatorInfo]:
    """Detect stateful operators from a DataFrame's plan.

    Works with both pre-start streaming DataFrames (logical plan) and
    post-start queries (physical plan). Uses the string representation
    for maximum portability across Spark versions.
    """
    plan_str = _get_plan_string(df)
    if not plan_str:
        return []

    operators: list[PlanOperatorInfo] = []
    seen: set[str] = set()

    # Scan plan lines for operator patterns. We check line-by-line to avoid
    # false matches (e.g. "Join" in a column alias). The plan uses ~Node or
    # +- Node as line prefixes.
    for line in plan_str.split("\n"):
        stripped = line.strip().lstrip("+-~ ")
        for pattern, canonical in _PLAN_OPERATOR_PATTERNS:
            if stripped.startswith(pattern) and canonical not in seen:
                operators.append(
                    PlanOperatorInfo(
                        canonical_name=canonical,
                        node_name=pattern,
                    )
                )
                seen.add(canonical)
                break  # one match per line

    return operators


# ═══════════════════════════════════════════════════════════════════════════════
# Compatibility database — loaded from empirical test matrices
# ═══════════════════════════════════════════════════════════════════════════════

# Hard-coded rules distilled from the empirical test matrices.
# These capture the invariants that held across all tested Spark versions
# (3.5.8, 4.0.2, 4.1.1). They are the "ground truth" for go/no-go decisions.
#
# Format: (operator, change_category) → compatible
# change_category is what we can detect from comparing the checkpoint metadata
# against the new query plan.

_COMPAT_RULES: dict[tuple[str, str], bool] = {
    # ── aggregation ──────────────────────────────────────────────────────
    ("aggregation", "same_query"): True,
    ("aggregation", "key_schema_changed"): False,
    ("aggregation", "value_schema_changed"): False,
    ("aggregation", "shuffle_partitions_changed"): True,
    ("aggregation", "watermark_changed"): True,
    ("aggregation", "filter_added"): True,
    # ── dropDuplicates ───────────────────────────────────────────────────
    ("dropDuplicates", "same_query"): True,
    ("dropDuplicates", "key_schema_changed"): False,
    ("dropDuplicates", "shuffle_partitions_changed"): True,
    ("dropDuplicates", "filter_added"): True,
    # ── dropDuplicatesWithinWatermark ────────────────────────────────────
    ("dropDuplicatesWithinWatermark", "same_query"): True,
    ("dropDuplicatesWithinWatermark", "key_schema_changed"): False,
    ("dropDuplicatesWithinWatermark", "watermark_changed"): True,
    ("dropDuplicatesWithinWatermark", "shuffle_partitions_changed"): True,
    # ── stream_stream_join ───────────────────────────────────────────────
    ("stream_stream_join", "same_query"): True,
    ("stream_stream_join", "key_schema_changed"): False,
    ("stream_stream_join", "join_type_changed"): True,  # inner↔left works
    ("stream_stream_join", "shuffle_partitions_changed"): True,
    ("stream_stream_join", "watermark_changed"): True,
    ("stream_stream_join", "filter_added"): True,
    # ── applyInPandasWithState ───────────────────────────────────────────
    ("applyInPandasWithState", "same_query"): True,
    ("applyInPandasWithState", "key_schema_changed"): False,
    ("applyInPandasWithState", "value_schema_changed"): False,
    ("applyInPandasWithState", "shuffle_partitions_changed"): True,
    # ── transformWithStateInPandas ───────────────────────────────────────
    # TWS is flexible with named state variables; additions/removals work
    ("transformWithStateInPandas", "same_query"): True,
    ("transformWithStateInPandas", "key_schema_changed"): False,
    ("transformWithStateInPandas", "state_var_added"): True,
    ("transformWithStateInPandas", "state_var_removed"): True,
    ("transformWithStateInPandas", "state_type_widened"): False,
    ("transformWithStateInPandas", "shuffle_partitions_changed"): True,
    # ── streamingGlobalLimit ────────────────────────────────────────────
    # State is a single Long counter (key=NullType, value=LongType).
    ("streamingGlobalLimit", "same_query"): True,
    ("streamingGlobalLimit", "limit_value_changed"): True,
    ("streamingGlobalLimit", "shuffle_partitions_changed"): True,
    # ── flatMapGroupsWithState (Scala/Java) ─────────────────────────────
    ("flatMapGroupsWithState", "same_query"): True,
    ("flatMapGroupsWithState", "key_schema_changed"): False,
    ("flatMapGroupsWithState", "value_schema_changed"): False,
    ("flatMapGroupsWithState", "shuffle_partitions_changed"): True,
    # ── transformWithState (Scala/Java) ─────────────────────────────────
    ("transformWithState", "same_query"): True,
    ("transformWithState", "key_schema_changed"): False,
    ("transformWithState", "state_var_added"): True,
    ("transformWithState", "state_var_removed"): True,
    ("transformWithState", "state_type_widened"): False,
    ("transformWithState", "shuffle_partitions_changed"): True,
    # ── transformWithStateInPySpark ──────────────────────────────────────
    ("transformWithStateInPySpark", "same_query"): True,
    ("transformWithStateInPySpark", "key_schema_changed"): False,
    ("transformWithStateInPySpark", "state_var_added"): True,
    ("transformWithStateInPySpark", "state_var_removed"): True,
    ("transformWithStateInPySpark", "state_type_widened"): False,
    ("transformWithStateInPySpark", "shuffle_partitions_changed"): True,
    # ── cross-operator changes ───────────────────────────────────────────
    ("cross_operator", "operator_changed"): False,
    # ── provider switching ───────────────────────────────────────────────
    ("provider_switch", "hdfs_to_rocksdb"): False,
    ("provider_switch", "rocksdb_to_hdfs"): False,
    # ── checkpoint format version ────────────────────────────────────────
    ("checkpoint_version", "v1_to_v2"): False,
    ("checkpoint_version", "v2_to_v1"): False,
    ("checkpoint_version", "v2_on_hdfs"): False,
    ("checkpoint_version", "v2_on_rocksdb"): True,
    # ── encoding format (Avro) ───────────────────────────────────────────
    ("avro", "avro_on_builtin_operator"): False,  # Avro only works with TWS
    ("avro", "enable_avro_on_tws"): True,
    ("avro", "disable_avro_on_tws"): True,
}

# The provider class substring that indicates RocksDB
_ROCKSDB_PROVIDER = "RocksDBStateStoreProvider"
_HDFS_PROVIDER = "HDFSBackedStateStoreProvider"


# ═══════════════════════════════════════════════════════════════════════════════
# Migration advice — the go/no-go verdict
# ═══════════════════════════════════════════════════════════════════════════════


class Verdict(str, Enum):
    """Migration recommendation."""

    GO = "go"
    NO_GO = "no_go"
    UNKNOWN = "unknown"  # can't determine — user should decide


@dataclass
class MigrationAdvice:
    """Result of a migration compatibility check."""

    verdict: Verdict
    reasons: list[str] = field(default_factory=list)
    checkpoint_info: CheckpointInfo | None = None
    detected_changes: list[str] = field(default_factory=list)

    @property
    def should_copy_state(self) -> bool:
        """True if we recommend copying the full checkpoint (state included)."""
        return self.verdict == Verdict.GO

    @property
    def should_copy_offsets_only(self) -> bool:
        """True if state is incompatible but offsets can still be reused."""
        return self.verdict == Verdict.NO_GO

    def summary(self) -> str:
        lines = [f"Migration verdict: {self.verdict.value.upper()}"]
        for r in self.reasons:
            lines.append(f"  - {r}")
        if self.detected_changes:
            lines.append("Detected changes:")
            for c in self.detected_changes:
                lines.append(f"  - {c}")
        return "\n".join(lines)


# ═══════════════════════════════════════════════════════════════════════════════
# MigrationRecommender — the main entry point
# ═══════════════════════════════════════════════════════════════════════════════


class MigrationRecommender:
    """Recommends whether checkpoint state can be migrated during blue-green.

    Usage::

        recommender = MigrationRecommender(dbutils=dbutils)
        advice = recommender.check(
            checkpoint_path="/Volumes/.../my_stream/checkpoint",
            new_stream_df=my_dataframe,
            new_spark_conf={"spark.sql.streaming.stateStore.providerClass": "..."},
        )
        if advice.should_copy_state:
            # full checkpoint clone
        elif advice.should_copy_offsets_only:
            # copy offsets/commits/sources but skip state/
        else:
            # user decides

    Parameters
    ----------
    dbutils : optional
        Databricks dbutils for remote file access.
    """

    def __init__(self, dbutils=None):
        self._inspector = CheckpointInspector(dbutils=dbutils)

    def check(
        self,
        checkpoint_path: str,
        new_stream_df: DataFrame | None = None,
        new_spark_conf: dict[str, str] | None = None,
        new_provider_class: str | None = None,
        new_encoding_format: str | None = None,
    ) -> MigrationAdvice:
        """Check if a checkpoint can be safely migrated.

        Parameters
        ----------
        checkpoint_path
            Path to the existing (BLUE) checkpoint.
        new_stream_df
            The new DataFrame that GREEN will stream. If provided, the plan
            is inspected to detect operator changes.
        new_spark_conf
            Spark conf overrides for the new query. Used to detect provider/
            encoding/checkpoint format changes.
        new_provider_class
            Shorthand for the state store provider class. Overrides
            ``new_spark_conf`` if both are set.
        new_encoding_format
            Shorthand for the state store encoding format.

        Returns
        -------
        MigrationAdvice
            The go/no-go recommendation with reasons.
        """
        conf = dict(new_spark_conf or {})
        if new_provider_class:
            conf["spark.sql.streaming.stateStore.providerClass"] = new_provider_class
        if new_encoding_format:
            conf["spark.sql.streaming.stateStore.encodingFormat"] = new_encoding_format

        # Step 1: Inspect the checkpoint
        cp_info = self._inspector.inspect(checkpoint_path)

        if not cp_info.has_state:
            return MigrationAdvice(
                verdict=Verdict.GO,
                reasons=["No state in checkpoint — safe to migrate."],
                checkpoint_info=cp_info,
            )

        changes: list[str] = []
        blocked: list[str] = []
        ok: list[str] = []

        # Step 2: Check provider switching
        self._check_provider(cp_info, conf, changes, blocked, ok)

        # Step 3: Check encoding format
        self._check_encoding(cp_info, conf, changes, blocked, ok)

        # Step 4: Check checkpoint format version
        self._check_checkpoint_version(cp_info, conf, changes, blocked, ok)

        # Step 5: Check operator changes (if we have the new DataFrame)
        if new_stream_df is not None:
            self._check_operators(cp_info, new_stream_df, changes, blocked, ok)

        # Step 6: Build verdict
        if blocked:
            return MigrationAdvice(
                verdict=Verdict.NO_GO,
                reasons=blocked,
                checkpoint_info=cp_info,
                detected_changes=changes,
            )

        if not changes and ok:
            return MigrationAdvice(
                verdict=Verdict.GO,
                reasons=ok or ["No incompatible changes detected."],
                checkpoint_info=cp_info,
                detected_changes=changes,
            )

        if changes and not blocked:
            # Changes detected but none are known-blocked
            return MigrationAdvice(
                verdict=Verdict.GO,
                reasons=ok or ["All detected changes are known-compatible."],
                checkpoint_info=cp_info,
                detected_changes=changes,
            )

        # No DataFrame to compare, can't fully determine
        reasons = ok if ok else ["No new DataFrame provided — can't fully assess."]
        return MigrationAdvice(
            verdict=Verdict.UNKNOWN if not ok else Verdict.GO,
            reasons=reasons,
            checkpoint_info=cp_info,
            detected_changes=changes,
        )

    # ── individual checks ────────────────────────────────────────────────

    def _check_provider(
        self,
        cp: CheckpointInfo,
        conf: dict[str, str],
        changes: list[str],
        blocked: list[str],
        ok: list[str],
    ):
        new_provider = conf.get("spark.sql.streaming.stateStore.providerClass", "")
        if not new_provider or not cp.provider_class:
            return

        old_is_rocksdb = _ROCKSDB_PROVIDER in cp.provider_class
        new_is_rocksdb = _ROCKSDB_PROVIDER in new_provider

        if old_is_rocksdb == new_is_rocksdb:
            return  # same provider, no issue

        if old_is_rocksdb and not new_is_rocksdb:
            direction = "RocksDB → HDFS"
            rule_key = ("provider_switch", "rocksdb_to_hdfs")
        else:
            direction = "HDFS → RocksDB"
            rule_key = ("provider_switch", "hdfs_to_rocksdb")

        changes.append(f"State store provider change: {direction}")
        if not _COMPAT_RULES.get(rule_key, False):
            blocked.append(f"Provider switch ({direction}) is not supported for state migration.")
        else:
            ok.append(f"Provider switch ({direction}) is compatible.")

    def _check_encoding(
        self,
        cp: CheckpointInfo,
        conf: dict[str, str],
        changes: list[str],
        blocked: list[str],
        ok: list[str],
    ):
        new_encoding = conf.get(
            "spark.sql.streaming.stateStore.encodingFormat",
            "unsaferow",
        )
        old_encoding = cp.encoding_format or "unsaferow"

        if old_encoding == new_encoding:
            return

        changes.append(f"Encoding format change: {old_encoding} → {new_encoding}")

        # Avro only works with transformWithState, not built-in operators
        is_tws = cp.primary_operator in (
            "transformWithStateInPandas",
            "transformWithState",
            "transformWithStateInPySpark",
        )

        if new_encoding == "avro" and not is_tws:
            blocked.append(
                "Avro encoding is only supported with transformWithState, "
                f"but checkpoint uses {cp.primary_operator}."
            )
            return

        if is_tws:
            if old_encoding == "unsaferow" and new_encoding == "avro":
                ok.append("Enabling Avro on transformWithState is compatible.")
            elif old_encoding == "avro" and new_encoding == "unsaferow":
                ok.append("Disabling Avro on transformWithState is compatible.")
        else:
            blocked.append(
                f"Encoding format change ({old_encoding} → {new_encoding}) "
                f"is not supported for {cp.primary_operator}."
            )

    def _check_checkpoint_version(
        self,
        cp: CheckpointInfo,
        conf: dict[str, str],
        changes: list[str],
        blocked: list[str],
        ok: list[str],
    ):
        new_version_str = conf.get("spark.sql.streaming.stateStore.checkpointFormatVersion", "")
        if not new_version_str:
            return

        try:
            new_version = int(new_version_str)
        except ValueError:
            return

        old_version = cp.checkpoint_format_version

        if old_version == new_version:
            # v2 on HDFS is still a problem
            if new_version == 2:
                is_rocksdb = _ROCKSDB_PROVIDER in (cp.provider_class or "")
                new_provider = conf.get("spark.sql.streaming.stateStore.providerClass", "")
                if new_provider:
                    is_rocksdb = _ROCKSDB_PROVIDER in new_provider

                if not is_rocksdb:
                    changes.append("Checkpoint format v2 on HDFS provider")
                    blocked.append(
                        "Checkpoint format v2 is only supported with RocksDB, "
                        "not the HDFS state store provider."
                    )
            return

        changes.append(f"Checkpoint format version change: v{old_version} → v{new_version}")

        if old_version == 1 and new_version == 2:
            blocked.append(
                "Upgrading checkpoint format v1 → v2 is not supported "
                "(v2 cannot read v1 commit logs)."
            )
        elif old_version == 2 and new_version == 1:
            blocked.append("Downgrading checkpoint format v2 → v1 is not supported.")

    def _check_operators(
        self,
        cp: CheckpointInfo,
        new_df: DataFrame,
        changes: list[str],
        blocked: list[str],
        ok: list[str],
    ):
        """Compare checkpoint operators against the new DataFrame's plan."""
        new_ops = inspect_plan(new_df)

        if not new_ops and not cp.operators:
            ok.append("No stateful operators in either old or new query.")
            return

        cp_ops = {op.canonical_name for op in cp.operators}
        new_op_names = {op.canonical_name for op in new_ops}

        # Stateless → stateful or vice versa
        if not cp_ops and new_op_names:
            changes.append("Adding stateful operator to previously stateless query")
            ok.append("New query adds stateful operators — checkpoint has no state to conflict.")
            return

        if cp_ops and not new_op_names:
            changes.append("Removing all stateful operators (going stateless)")
            ok.append("New query is stateless — existing state is simply unused.")
            return

        # Operator type changed (e.g. aggregation → dropDuplicates)
        if cp_ops != new_op_names:
            added = new_op_names - cp_ops
            removed = cp_ops - new_op_names
            if added or removed:
                desc = []
                if removed:
                    desc.append(f"removed: {', '.join(sorted(removed))}")
                if added:
                    desc.append(f"added: {', '.join(sorted(added))}")
                changes.append(f"Operator change: {'; '.join(desc)}")
                blocked.append(
                    "Changing the stateful operator type requires fresh state. "
                    f"Old: {', '.join(sorted(cp_ops))}. "
                    f"New: {', '.join(sorted(new_op_names))}."
                )
                return

        # Same operator type — compare schemas if we can
        for cp_op in cp.operators:
            if cp_op.key_schema:
                # We can't easily get the new key schema before the query starts,
                # but we record that the operator is the same type
                ok.append(
                    f"Operator '{cp_op.canonical_name}' preserved "
                    f"(same type in old and new query)."
                )

        if not ok and not blocked:
            ok.append("Same operator types detected in old and new queries.")


# ═══════════════════════════════════════════════════════════════════════════════
# Public convenience function
# ═══════════════════════════════════════════════════════════════════════════════


def check_migration(
    checkpoint_path: str,
    new_stream_df: DataFrame | None = None,
    new_spark_conf: dict[str, str] | None = None,
    dbutils=None,
) -> MigrationAdvice:
    """Check if a checkpoint can be safely migrated during blue-green cutover.

    This is the main entry point for external callers.

    Parameters
    ----------
    checkpoint_path
        Path to the existing (BLUE) checkpoint.
    new_stream_df
        The new DataFrame that GREEN will stream.
    new_spark_conf
        Spark conf overrides for the new query.
    dbutils
        Databricks dbutils for remote file access.

    Returns
    -------
    MigrationAdvice
        go/no_go/unknown verdict with reasons.

    Examples
    --------
    >>> advice = check_migration("/Volumes/.../checkpoint", my_df)
    >>> if advice.should_copy_state:
    ...     clone_full_checkpoint()
    >>> elif advice.should_copy_offsets_only:
    ...     clone_offsets_only()
    """
    return MigrationRecommender(dbutils=dbutils).check(
        checkpoint_path=checkpoint_path,
        new_stream_df=new_stream_df,
        new_spark_conf=new_spark_conf,
    )
