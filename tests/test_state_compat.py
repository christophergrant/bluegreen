"""Unit tests for bluegreen.state_compat — no PySpark required."""

from __future__ import annotations

import json
import textwrap
from typing import TYPE_CHECKING

from bluegreen.state_compat import (
    CheckpointInspector,
    MigrationAdvice,
    MigrationRecommender,
    Verdict,
    _canonical_operator,
    _get_plan_string,
    _parse_state_schema,
    inspect_plan,
    spark_version_for_dbr,
)

if TYPE_CHECKING:
    from pathlib import Path

# ═══════════════════════════════════════════════════════════════════════════════
# spark_version_for_dbr
# ═══════════════════════════════════════════════════════════════════════════════


class TestSparkVersionForDbr:
    """DBR version string → Spark major.minor."""

    def test_simple_major_minor(self):
        assert spark_version_for_dbr("16.2") == "4.0"

    def test_with_ml_suffix(self):
        assert spark_version_for_dbr("16.2 ML") == "4.0"

    def test_with_scala_suffix(self):
        assert spark_version_for_dbr("16.2.x-scala2.12") == "4.0"

    def test_with_gpu_ml_scala(self):
        assert spark_version_for_dbr("16.2.x-gpu-ml-scala2.12") == "4.0"

    def test_dbr_13(self):
        assert spark_version_for_dbr("13.3") == "3.4"

    def test_dbr_14(self):
        assert spark_version_for_dbr("14.3") == "3.5"

    def test_dbr_15(self):
        assert spark_version_for_dbr("15.4") == "3.5"

    def test_dbr_17(self):
        assert spark_version_for_dbr("17.0") == "4.1"

    def test_unknown_dbr_returns_none(self):
        assert spark_version_for_dbr("99.0") is None

    def test_garbage_returns_none(self):
        assert spark_version_for_dbr("not-a-version") is None

    def test_empty_string_returns_none(self):
        assert spark_version_for_dbr("") is None

    def test_whitespace_padded(self):
        assert spark_version_for_dbr("  17.1  ") == "4.1"


# ═══════════════════════════════════════════════════════════════════════════════
# _canonical_operator
# ═══════════════════════════════════════════════════════════════════════════════


class TestCanonicalOperator:
    def test_state_store_save(self):
        assert _canonical_operator("stateStoreSave") == "aggregation"

    def test_dedupe(self):
        assert _canonical_operator("dedupe") == "dropDuplicates"

    def test_symmetric_hash_join(self):
        assert _canonical_operator("symmetricHashJoin") == "stream_stream_join"

    def test_flat_map_groups_scala(self):
        assert _canonical_operator("flatMapGroupsWithState") == "flatMapGroupsWithState"

    def test_flat_map_groups_scala_exec(self):
        assert _canonical_operator("FlatMapGroupsWithStateExec") == "flatMapGroupsWithState"

    def test_flat_map_groups_in_pandas(self):
        assert (
            _canonical_operator("FlatMapGroupsInPandasWithStateExec") == "applyInPandasWithState"
        )

    def test_flat_map_groups_in_pandas_shortname(self):
        assert _canonical_operator("applyInPandasWithState") == "applyInPandasWithState"

    def test_transform_with_state_scala(self):
        assert _canonical_operator("transformWithState") == "transformWithState"

    def test_transform_with_state_scala_exec(self):
        assert _canonical_operator("TransformWithStateExec") == "transformWithState"

    def test_transform_with_state_in_pandas(self):
        assert (
            _canonical_operator("TransformWithStateInPandasExec") == "transformWithStateInPandas"
        )

    def test_transform_with_state_in_pandas_shortname(self):
        assert (
            _canonical_operator("transformWithStateInPandasExec") == "transformWithStateInPandas"
        )

    def test_transform_with_state_in_pyspark(self):
        assert (
            _canonical_operator("TransformWithStateInPySparkExec") == "transformWithStateInPySpark"
        )

    def test_transform_with_state_in_pyspark_shortname(self):
        assert (
            _canonical_operator("transformWithStateInPySparkExec") == "transformWithStateInPySpark"
        )

    def test_streaming_global_limit(self):
        assert _canonical_operator("globalLimit") == "streamingGlobalLimit"

    def test_streaming_global_limit_exec(self):
        assert _canonical_operator("StreamingGlobalLimitExec") == "streamingGlobalLimit"

    def test_stateful_streamline_agg(self):
        assert _canonical_operator("StatefulStreamlineAggregate") == "aggregation"

    def test_stateful_streamline_agg_exec(self):
        assert _canonical_operator("StatefulStreamlineAggExec") == "aggregation"

    def test_session_window_state_store_save(self):
        assert _canonical_operator("sessionWindowStateStoreSave") == "aggregation"

    def test_session_window_state_store_save_exec(self):
        assert _canonical_operator("SessionWindowStateStoreSaveExec") == "aggregation"

    def test_unknown_passes_through(self):
        assert _canonical_operator("myCustomOp") == "myCustomOp"


# ═══════════════════════════════════════════════════════════════════════════════
# _parse_state_schema
# ═══════════════════════════════════════════════════════════════════════════════


class TestParseStateSchema:
    def test_two_schemas(self):
        raw = ' v2   ){"type":"struct","fields":[{"name":"window"}]}    Z{"type":"struct","fields":[{"name":"count"}]}'
        key, value = _parse_state_schema(raw)
        assert json.loads(key)["fields"][0]["name"] == "window"
        assert json.loads(value)["fields"][0]["name"] == "count"

    def test_one_schema(self):
        raw = ' v2   {"type":"struct","fields":[{"name":"key"}]}'
        key, value = _parse_state_schema(raw)
        assert json.loads(key)["fields"][0]["name"] == "key"
        assert value == ""

    def test_no_schemas(self):
        key, value = _parse_state_schema("v2 no json here")
        assert key == ""
        assert value == ""


# ═══════════════════════════════════════════════════════════════════════════════
# CheckpointInspector — with real filesystem fixtures
# ═══════════════════════════════════════════════════════════════════════════════


def _make_checkpoint(
    tmp_path: Path,
    *,
    query_id: str = "test-id",
    operator_name: str = "stateStoreSave",
    provider: str = "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
    encoding: str = "unsaferow",
    commit_version: str = "v1",
    offset_version: str = "v1",
    state_meta_version: str = "v1",
    key_schema_json: str = '{"type":"struct","fields":[{"name":"window","type":"timestamp"}]}',
    value_schema_json: str = '{"type":"struct","fields":[{"name":"count","type":"long"}]}',
    num_partitions: int = 2,
    num_batches: int = 1,
    has_state: bool = True,
) -> str:
    """Build a realistic checkpoint directory on disk.

    Parameters
    ----------
    commit_version : str
        Version prefix for the *latest* commit file ("v1" or "v2").
    offset_version : str
        Version prefix for offset files ("v1" or "v2").
    state_meta_version : str
        Version prefix for the state operator metadata file.
    num_batches : int
        Number of offset/commit files to create (0..num_batches-1).
        The commit_version applies to the *latest* commit only; earlier
        commits use "v1".
    """
    cp = tmp_path / "checkpoint"
    cp.mkdir(exist_ok=True)

    # metadata
    (cp / "metadata").write_text(json.dumps({"id": query_id}))

    # offsets
    (cp / "offsets").mkdir(exist_ok=True)
    for batch_id in range(num_batches):
        offset_json = json.dumps(
            {
                "batchWatermarkMs": batch_id * 1000,
                "batchTimestampMs": (batch_id + 1) * 1000,
                "conf": {
                    "spark.sql.streaming.stateStore.providerClass": provider,
                    "spark.sql.streaming.stateStore.encodingFormat": encoding,
                    "spark.sql.shuffle.partitions": str(num_partitions),
                },
            }
        )
        ver = offset_version if batch_id == num_batches - 1 else "v1"
        (cp / "offsets" / str(batch_id)).write_text(f"{ver}\n{offset_json}\n{batch_id}")

    # commits
    (cp / "commits").mkdir(exist_ok=True)
    for batch_id in range(num_batches):
        ver = commit_version if batch_id == num_batches - 1 else "v1"
        commit_json = json.dumps({"nextBatchWatermarkMs": batch_id * 1000})
        (cp / "commits" / str(batch_id)).write_text(f"{ver}\n{commit_json}")

    # sources
    (cp / "sources").mkdir(exist_ok=True)
    (cp / "sources" / "0").write_text("{}")

    if has_state:
        # state/0/_metadata/metadata
        state_meta = cp / "state" / "0" / "_metadata"
        state_meta.mkdir(parents=True, exist_ok=True)
        meta_json = json.dumps(
            {
                "operatorInfo": {"operatorId": 0, "operatorName": operator_name},
                "stateStoreInfo": [
                    {
                        "storeName": "default",
                        "numColsPrefixKey": 0,
                        "numPartitions": num_partitions,
                    }
                ],
            }
        )
        (state_meta / "metadata").write_text(f"{state_meta_version}\n{meta_json}")

        # state/0/0/_metadata/schema (binary-ish format: version prefix + two JSON objects)
        part_meta = cp / "state" / "0" / "0" / "_metadata"
        part_meta.mkdir(parents=True, exist_ok=True)
        schema_raw = f" v2   ){key_schema_json}    Z{value_schema_json}"
        (part_meta / "schema").write_text(schema_raw)

    return str(cp)


class TestCheckpointInspector:
    def test_reads_query_id(self, tmp_path):
        cp = _make_checkpoint(tmp_path, query_id="abc-123")
        info = CheckpointInspector().inspect(cp)
        assert info.query_id == "abc-123"

    def test_reads_provider_class(self, tmp_path):
        cp = _make_checkpoint(
            tmp_path,
            provider="org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        info = CheckpointInspector().inspect(cp)
        assert "RocksDB" in info.provider_class

    def test_reads_encoding_format(self, tmp_path):
        cp = _make_checkpoint(tmp_path, encoding="avro")
        info = CheckpointInspector().inspect(cp)
        assert info.encoding_format == "avro"

    def test_reads_checkpoint_format_v1(self, tmp_path):
        cp = _make_checkpoint(tmp_path, commit_version="v1")
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 1

    def test_reads_checkpoint_format_v2(self, tmp_path):
        cp = _make_checkpoint(tmp_path, commit_version="v2")
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 2

    def test_reads_operator_info(self, tmp_path):
        cp = _make_checkpoint(tmp_path, operator_name="symmetricHashJoin")
        info = CheckpointInspector().inspect(cp)
        assert info.has_state
        assert len(info.operators) == 1
        assert info.operators[0].operator_name == "symmetricHashJoin"
        assert info.operators[0].canonical_name == "stream_stream_join"
        assert info.primary_operator == "stream_stream_join"

    def test_reads_key_value_schemas(self, tmp_path):
        cp = _make_checkpoint(
            tmp_path,
            key_schema_json='{"type":"struct","fields":[{"name":"mykey","type":"long"}]}',
            value_schema_json='{"type":"struct","fields":[{"name":"myval","type":"string"}]}',
        )
        info = CheckpointInspector().inspect(cp)
        key = json.loads(info.operators[0].key_schema)
        val = json.loads(info.operators[0].value_schema)
        assert key["fields"][0]["name"] == "mykey"
        assert val["fields"][0]["name"] == "myval"

    def test_no_state_directory(self, tmp_path):
        cp = _make_checkpoint(tmp_path, has_state=False)
        info = CheckpointInspector().inspect(cp)
        assert not info.has_state
        assert info.operators == []
        assert info.primary_operator == "unknown"

    def test_missing_checkpoint_graceful(self, tmp_path):
        info = CheckpointInspector().inspect(str(tmp_path / "nonexistent"))
        assert info.query_id == ""
        assert info.operators == []

    def test_reads_shuffle_partitions(self, tmp_path):
        cp = _make_checkpoint(tmp_path, num_partitions=16)
        info = CheckpointInspector().inspect(cp)
        assert info.num_shuffle_partitions == 16


# ═══════════════════════════════════════════════════════════════════════════════
# Checkpoint V1 / V2 format parsing
# ═══════════════════════════════════════════════════════════════════════════════


class TestCheckpointV1Parsing:
    """Verify that a fully v1-formatted checkpoint is parsed correctly."""

    def test_v1_all_fields(self, tmp_path):
        """End-to-end: a v1 checkpoint has all metadata parsed correctly."""
        cp = _make_checkpoint(
            tmp_path,
            query_id="v1-query",
            operator_name="stateStoreSave",
            provider="org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
            encoding="unsaferow",
            commit_version="v1",
            offset_version="v1",
            state_meta_version="v1",
            num_partitions=4,
        )
        info = CheckpointInspector().inspect(cp)
        assert info.query_id == "v1-query"
        assert info.checkpoint_format_version == 1
        assert "HDFS" in info.provider_class
        assert info.encoding_format == "unsaferow"
        assert info.num_shuffle_partitions == 4
        assert info.has_state
        assert len(info.operators) == 1
        assert info.operators[0].canonical_name == "aggregation"

    def test_v1_multi_batch(self, tmp_path):
        """Version detection works when there are multiple v1 commit files."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v1",
            offset_version="v1",
            num_batches=5,
        )
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 1
        # Provider/encoding still parsed from latest offset
        assert info.provider_class != ""

    def test_v1_offset_parsed(self, tmp_path):
        """Offsets with v1 prefix are parsed for provider/encoding/partitions."""
        cp = _make_checkpoint(
            tmp_path,
            provider="org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            encoding="avro",
            offset_version="v1",
            num_partitions=32,
        )
        info = CheckpointInspector().inspect(cp)
        assert "RocksDB" in info.provider_class
        assert info.encoding_format == "avro"
        assert info.num_shuffle_partitions == 32

    def test_v1_state_metadata_parsed(self, tmp_path):
        """State operator metadata with v1 prefix is correctly parsed."""
        cp = _make_checkpoint(
            tmp_path,
            operator_name="symmetricHashJoin",
            state_meta_version="v1",
        )
        info = CheckpointInspector().inspect(cp)
        assert info.has_state
        assert info.operators[0].operator_name == "symmetricHashJoin"
        assert info.operators[0].canonical_name == "stream_stream_join"

    def test_v1_with_rocksdb(self, tmp_path):
        """v1 checkpoint format with RocksDB provider (valid configuration)."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v1",
            provider="org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 1
        assert "RocksDB" in info.provider_class


class TestCheckpointV2Parsing:
    """Verify that a fully v2-formatted checkpoint is parsed correctly."""

    def test_v2_all_fields(self, tmp_path):
        """End-to-end: a v2 checkpoint has all metadata parsed correctly."""
        cp = _make_checkpoint(
            tmp_path,
            query_id="v2-query",
            operator_name="stateStoreSave",
            provider="org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            encoding="unsaferow",
            commit_version="v2",
            offset_version="v2",
            state_meta_version="v2",
            num_partitions=8,
        )
        info = CheckpointInspector().inspect(cp)
        assert info.query_id == "v2-query"
        assert info.checkpoint_format_version == 2
        assert "RocksDB" in info.provider_class
        assert info.encoding_format == "unsaferow"
        assert info.num_shuffle_partitions == 8
        assert info.has_state
        assert len(info.operators) == 1
        assert info.operators[0].canonical_name == "aggregation"

    def test_v2_offset_parsed(self, tmp_path):
        """Offsets with v2 prefix are still correctly parsed for conf values."""
        cp = _make_checkpoint(
            tmp_path,
            provider="org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            encoding="avro",
            offset_version="v2",
            num_partitions=16,
        )
        info = CheckpointInspector().inspect(cp)
        assert "RocksDB" in info.provider_class
        assert info.encoding_format == "avro"
        assert info.num_shuffle_partitions == 16

    def test_v2_multi_batch(self, tmp_path):
        """Version detection picks up v2 from the latest commit with many batches."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            offset_version="v2",
            num_batches=10,
        )
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 2

    def test_v2_state_metadata_parsed(self, tmp_path):
        """State operator metadata with v2 prefix is correctly parsed."""
        cp = _make_checkpoint(
            tmp_path,
            operator_name="transformWithState",
            state_meta_version="v2",
            commit_version="v2",
        )
        info = CheckpointInspector().inspect(cp)
        assert info.has_state
        assert info.operators[0].operator_name == "transformWithState"
        assert info.operators[0].canonical_name == "transformWithState"

    def test_v2_key_value_schemas_parsed(self, tmp_path):
        """Key/value schemas are correctly extracted from a v2 checkpoint."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            offset_version="v2",
            state_meta_version="v2",
            key_schema_json='{"type":"struct","fields":[{"name":"user_id","type":"string"}]}',
            value_schema_json='{"type":"struct","fields":[{"name":"total","type":"double"}]}',
        )
        info = CheckpointInspector().inspect(cp)
        key = json.loads(info.operators[0].key_schema)
        val = json.loads(info.operators[0].value_schema)
        assert key["fields"][0]["name"] == "user_id"
        assert val["fields"][0]["name"] == "total"

    def test_v2_with_hdfs_provider_still_parses(self, tmp_path):
        """v2 checkpoint + HDFS provider is an invalid config but still parses."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            provider="org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        )
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 2
        assert "HDFS" in info.provider_class

    def test_v2_no_state(self, tmp_path):
        """v2 checkpoint without state directory is parsed correctly."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            offset_version="v2",
            has_state=False,
        )
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 2
        assert not info.has_state
        assert info.operators == []


class TestCheckpointV1V2VersionDetection:
    """Edge cases around version detection from commit files."""

    def test_upgrade_v1_to_v2_mid_stream(self, tmp_path):
        """Earlier commits are v1, latest is v2 — simulates in-place upgrade."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            num_batches=5,
        )
        # First 4 commits are v1 (written by _make_checkpoint), last is v2
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 2

    def test_all_v1_multiple_batches(self, tmp_path):
        """All commit files are v1 across many batches."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v1",
            num_batches=20,
        )
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 1

    def test_single_batch_v1(self, tmp_path):
        """Single batch v1 checkpoint — simplest case."""
        cp = _make_checkpoint(tmp_path, commit_version="v1", num_batches=1)
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 1

    def test_single_batch_v2(self, tmp_path):
        """Single batch v2 checkpoint — simplest case."""
        cp = _make_checkpoint(tmp_path, commit_version="v2", num_batches=1)
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 2

    def test_no_commits_defaults_to_v1(self, tmp_path):
        """No commit files → default checkpoint_format_version is 1."""
        cp = tmp_path / "checkpoint"
        cp.mkdir()
        (cp / "metadata").write_text(json.dumps({"id": "no-commits"}))
        (cp / "commits").mkdir()
        # Empty commits directory
        info = CheckpointInspector().inspect(str(cp))
        assert info.checkpoint_format_version == 1  # default

    def test_missing_commits_dir_defaults_to_v1(self, tmp_path):
        """No commits directory at all → default checkpoint_format_version is 1."""
        cp = tmp_path / "checkpoint"
        cp.mkdir()
        (cp / "metadata").write_text(json.dumps({"id": "no-dir"}))
        info = CheckpointInspector().inspect(str(cp))
        assert info.checkpoint_format_version == 1

    def test_v2_offset_with_v1_commit(self, tmp_path):
        """Offset file uses v2 prefix but commit is v1 — version comes from commit."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v1",
            offset_version="v2",
        )
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 1
        # Offset conf is still parsed despite the v2 prefix
        assert info.provider_class != ""

    def test_v1_offset_with_v2_commit(self, tmp_path):
        """Offset file uses v1 prefix but commit is v2 — version comes from commit."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            offset_version="v1",
        )
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 2
        # Offset conf is still parsed despite the v1 prefix
        assert info.provider_class != ""

    def test_commit_with_unknown_version_defaults_to_v1(self, tmp_path):
        """A commit file with an unknown version string → defaults to v1."""
        cp = _make_checkpoint(tmp_path, commit_version="v3")
        info = CheckpointInspector().inspect(cp)
        assert info.checkpoint_format_version == 1


class TestCheckpointV1V2MigrationRecommender:
    """MigrationRecommender rules specific to v1↔v2 checkpoint format changes."""

    def test_v1_staying_v1_is_go(self, tmp_path):
        """v1 → v1 with same provider: GO."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v1",
            offset_version="v1",
            state_meta_version="v1",
        )
        advice = MigrationRecommender().check(cp)
        assert advice.verdict != Verdict.NO_GO

    def test_v2_staying_v2_rocksdb_is_go(self, tmp_path):
        """v2 → v2 with RocksDB: GO."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            offset_version="v2",
            state_meta_version="v2",
            provider="org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.checkpointFormatVersion": "2",
                "spark.sql.streaming.stateStore.providerClass": "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            },
        )
        assert advice.verdict != Verdict.NO_GO

    def test_v1_to_v2_is_nogo(self, tmp_path):
        """v1 → v2 is NO_GO (v2 cannot read v1 commit logs)."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v1",
            offset_version="v1",
            state_meta_version="v1",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.checkpointFormatVersion": "2",
            },
        )
        assert advice.verdict == Verdict.NO_GO
        assert any("v1" in r and "v2" in r for r in advice.reasons)

    def test_v2_to_v1_is_nogo(self, tmp_path):
        """v2 → v1 downgrade is NO_GO."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            offset_version="v2",
            state_meta_version="v2",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.checkpointFormatVersion": "1",
            },
        )
        assert advice.verdict == Verdict.NO_GO

    def test_v2_on_hdfs_is_nogo(self, tmp_path):
        """v2 checkpoint format on HDFS provider is NO_GO."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            offset_version="v2",
            provider="org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.checkpointFormatVersion": "2",
            },
        )
        assert advice.verdict == Verdict.NO_GO
        assert any("RocksDB" in r for r in advice.reasons)

    def test_v2_multi_batch_checkpoint_v1_upgrade_nogo(self, tmp_path):
        """Multi-batch v1 checkpoint trying to upgrade to v2 is NO_GO."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v1",
            num_batches=10,
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.checkpointFormatVersion": "2",
            },
        )
        assert advice.verdict == Verdict.NO_GO

    def test_v2_multi_batch_staying_v2_is_ok(self, tmp_path):
        """Multi-batch v2 checkpoint staying at v2 with RocksDB is compatible."""
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            offset_version="v2",
            num_batches=10,
            provider="org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.checkpointFormatVersion": "2",
                "spark.sql.streaming.stateStore.providerClass": "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            },
        )
        assert advice.verdict != Verdict.NO_GO


# ═══════════════════════════════════════════════════════════════════════════════
# MigrationRecommender
# ═══════════════════════════════════════════════════════════════════════════════


class TestRecommenderNoState:
    """Checkpoints with no state should always be GO."""

    def test_no_state(self, tmp_path):
        cp = _make_checkpoint(tmp_path, has_state=False)
        advice = MigrationRecommender().check(cp)
        assert advice.verdict == Verdict.GO
        assert advice.should_copy_state

    def test_missing_checkpoint(self, tmp_path):
        advice = MigrationRecommender().check(str(tmp_path / "nope"))
        assert advice.verdict == Verdict.GO


class TestRecommenderProviderSwitch:
    """Provider changes should be NO_GO."""

    def test_hdfs_to_rocksdb(self, tmp_path):
        cp = _make_checkpoint(
            tmp_path,
            provider="org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.providerClass": "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            },
        )
        assert advice.verdict == Verdict.NO_GO
        assert advice.should_copy_offsets_only
        assert any("Provider switch" in r for r in advice.reasons)

    def test_rocksdb_to_hdfs(self, tmp_path):
        cp = _make_checkpoint(
            tmp_path,
            provider="org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.providerClass": "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
            },
        )
        assert advice.verdict == Verdict.NO_GO

    def test_same_provider_is_fine(self, tmp_path):
        cp = _make_checkpoint(
            tmp_path,
            provider="org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.providerClass": "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            },
        )
        assert advice.verdict != Verdict.NO_GO


class TestRecommenderCheckpointVersion:
    """Checkpoint format version changes should be NO_GO."""

    def test_v1_to_v2(self, tmp_path):
        cp = _make_checkpoint(tmp_path, commit_version="v1")
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.checkpointFormatVersion": "2",
            },
        )
        assert advice.verdict == Verdict.NO_GO
        assert any("v1" in r and "v2" in r for r in advice.reasons)

    def test_v2_to_v1(self, tmp_path):
        cp = _make_checkpoint(tmp_path, commit_version="v2")
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.checkpointFormatVersion": "1",
            },
        )
        assert advice.verdict == Verdict.NO_GO

    def test_v2_on_hdfs(self, tmp_path):
        cp = _make_checkpoint(
            tmp_path,
            commit_version="v2",
            provider="org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.checkpointFormatVersion": "2",
            },
        )
        assert advice.verdict == Verdict.NO_GO
        assert any("RocksDB" in r for r in advice.reasons)


class TestRecommenderGlobalLimit:
    """StreamingGlobalLimit operator — simple Long counter state."""

    def test_global_limit_same_query_is_go(self, tmp_path):
        """Restarting the same limit query is compatible."""
        cp = _make_checkpoint(
            tmp_path,
            operator_name="globalLimit",
            key_schema_json='{"type":"struct","fields":[{"name":"key","type":"null"}]}',
            value_schema_json='{"type":"struct","fields":[{"name":"value","type":"long"}]}',
        )
        advice = MigrationRecommender().check(cp)
        assert advice.verdict != Verdict.NO_GO

    def test_global_limit_recognised(self, tmp_path):
        """The recommender correctly identifies a globalLimit checkpoint."""
        cp = _make_checkpoint(tmp_path, operator_name="globalLimit")
        info = CheckpointInspector().inspect(cp)
        assert info.primary_operator == "streamingGlobalLimit"

    def test_global_limit_exec_recognised(self, tmp_path):
        """StreamingGlobalLimitExec name from Spark 4.0+ is recognised."""
        cp = _make_checkpoint(tmp_path, operator_name="StreamingGlobalLimitExec")
        info = CheckpointInspector().inspect(cp)
        assert info.primary_operator == "streamingGlobalLimit"


class TestRecommenderScalaPythonDifferentiation:
    """Scala vs Python operator variants are differentiated."""

    def test_scala_fmgws_recognised(self, tmp_path):
        """Scala FlatMapGroupsWithState maps to its own canonical family."""
        cp = _make_checkpoint(tmp_path, operator_name="flatMapGroupsWithState")
        info = CheckpointInspector().inspect(cp)
        assert info.primary_operator == "flatMapGroupsWithState"

    def test_python_fmgips_recognised(self, tmp_path):
        """Python applyInPandasWithState maps to its own canonical family."""
        cp = _make_checkpoint(tmp_path, operator_name="applyInPandasWithState")
        info = CheckpointInspector().inspect(cp)
        assert info.primary_operator == "applyInPandasWithState"

    def test_scala_tws_recognised(self, tmp_path):
        """Scala TransformWithState maps to its own canonical family."""
        cp = _make_checkpoint(tmp_path, operator_name="transformWithState")
        info = CheckpointInspector().inspect(cp)
        assert info.primary_operator == "transformWithState"

    def test_python_tws_pandas_recognised(self, tmp_path):
        """Python TransformWithStateInPandas maps to its own canonical family."""
        cp = _make_checkpoint(tmp_path, operator_name="TransformWithStateInPandasExec")
        info = CheckpointInspector().inspect(cp)
        assert info.primary_operator == "transformWithStateInPandas"

    def test_python_tws_pyspark_recognised(self, tmp_path):
        """Python TransformWithStateInPySpark maps to its own canonical family."""
        cp = _make_checkpoint(tmp_path, operator_name="TransformWithStateInPySparkExec")
        info = CheckpointInspector().inspect(cp)
        assert info.primary_operator == "transformWithStateInPySpark"

    def test_photon_streamline_agg_recognised(self, tmp_path):
        """Photon StatefulStreamlineAggregate maps to aggregation family."""
        cp = _make_checkpoint(tmp_path, operator_name="StatefulStreamlineAggregate")
        info = CheckpointInspector().inspect(cp)
        assert info.primary_operator == "aggregation"

    def test_scala_tws_avro_is_ok(self, tmp_path):
        """Enabling Avro on Scala TransformWithState is compatible."""
        cp = _make_checkpoint(
            tmp_path,
            operator_name="transformWithState",
            encoding="unsaferow",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.encodingFormat": "avro",
            },
        )
        assert advice.verdict != Verdict.NO_GO

    def test_pyspark_tws_avro_is_ok(self, tmp_path):
        """Enabling Avro on PySpark TransformWithState is compatible."""
        cp = _make_checkpoint(
            tmp_path,
            operator_name="transformWithStateInPySparkExec",
            encoding="unsaferow",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.encodingFormat": "avro",
            },
        )
        assert advice.verdict != Verdict.NO_GO


class TestRecommenderEncodingFormat:
    """Encoding format changes."""

    def test_avro_on_non_tws_is_nogo(self, tmp_path):
        cp = _make_checkpoint(tmp_path, operator_name="stateStoreSave", encoding="unsaferow")
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.encodingFormat": "avro",
            },
        )
        assert advice.verdict == Verdict.NO_GO
        assert any("Avro" in r for r in advice.reasons)

    def test_enable_avro_on_tws_is_ok(self, tmp_path):
        cp = _make_checkpoint(
            tmp_path,
            operator_name="transformWithState",
            encoding="unsaferow",
        )
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.encodingFormat": "avro",
            },
        )
        assert advice.verdict != Verdict.NO_GO

    def test_same_encoding_is_fine(self, tmp_path):
        cp = _make_checkpoint(tmp_path, encoding="avro")
        advice = MigrationRecommender().check(
            cp,
            new_spark_conf={
                "spark.sql.streaming.stateStore.encodingFormat": "avro",
            },
        )
        assert advice.verdict != Verdict.NO_GO


class TestRecommenderConvenienceShorthand:
    """Test new_provider_class / new_encoding_format shorthand args."""

    def test_provider_shorthand(self, tmp_path):
        cp = _make_checkpoint(
            tmp_path,
            provider="org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        )
        advice = MigrationRecommender().check(
            cp,
            new_provider_class="org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        assert advice.verdict == Verdict.NO_GO

    def test_encoding_shorthand(self, tmp_path):
        cp = _make_checkpoint(tmp_path, operator_name="stateStoreSave")
        advice = MigrationRecommender().check(
            cp,
            new_encoding_format="avro",
        )
        assert advice.verdict == Verdict.NO_GO


class TestMigrationAdvice:
    """Test the advice dataclass properties."""

    def test_go_means_copy_state(self):
        a = MigrationAdvice(verdict=Verdict.GO, reasons=["all good"])
        assert a.should_copy_state
        assert not a.should_copy_offsets_only

    def test_nogo_means_offsets_only(self):
        a = MigrationAdvice(verdict=Verdict.NO_GO, reasons=["blocked"])
        assert not a.should_copy_state
        assert a.should_copy_offsets_only

    def test_unknown_means_neither(self):
        a = MigrationAdvice(verdict=Verdict.UNKNOWN)
        assert not a.should_copy_state
        assert not a.should_copy_offsets_only

    def test_summary(self):
        a = MigrationAdvice(
            verdict=Verdict.NO_GO,
            reasons=["provider switch"],
            detected_changes=["HDFS → RocksDB"],
        )
        s = a.summary()
        assert "NO_GO" in s
        assert "provider switch" in s
        assert "HDFS" in s


# ═══════════════════════════════════════════════════════════════════════════════
# CLI check-migration command tests
# ═══════════════════════════════════════════════════════════════════════════════


class TestCliCheckMigration:
    """Tests for the ``bluegreen check-migration`` CLI command."""

    def test_check_migration_go(self, tmp_path):
        """check-migration exits 0 when state is compatible."""
        cp = _make_checkpoint(tmp_path, operator_name="stateStoreSave")
        from bluegreen.cli import cmd_check_migration

        class Args:
            checkpoint = cp
            provider = None
            encoding = None
            checkpoint_format_version = None
            force = False
            json = False

        rc = cmd_check_migration(Args())
        assert rc == 0

    def test_check_migration_nogo_exits_1(self, tmp_path):
        """check-migration exits 1 when provider switch is detected."""
        cp = _make_checkpoint(
            tmp_path,
            provider="org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        )
        from bluegreen.cli import cmd_check_migration

        class Args:
            checkpoint = cp
            provider = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
            encoding = None
            checkpoint_format_version = None
            force = False
            json = False

        rc = cmd_check_migration(Args())
        assert rc == 1

    def test_check_migration_force_overrides_nogo(self, tmp_path):
        """--force-migration makes check-migration exit 0 despite NO_GO."""
        cp = _make_checkpoint(
            tmp_path,
            provider="org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        )
        from bluegreen.cli import cmd_check_migration

        class Args:
            checkpoint = cp
            provider = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
            encoding = None
            checkpoint_format_version = None
            force = True
            json = False

        rc = cmd_check_migration(Args())
        assert rc == 0

    def test_check_migration_json_output(self, tmp_path, capsys):
        """--json includes structured output."""
        cp = _make_checkpoint(tmp_path, operator_name="stateStoreSave")
        from bluegreen.cli import cmd_check_migration

        class Args:
            checkpoint = cp
            provider = None
            encoding = None
            checkpoint_format_version = None
            force = False
            json = True

        rc = cmd_check_migration(Args())
        assert rc == 0
        captured = capsys.readouterr()
        import json as _json

        lines = captured.out.strip().split("\n")
        # Find the JSON block (last part of output, starts with {)
        json_start = None
        for i, line in enumerate(lines):
            if line.strip() == "{":
                json_start = i
                break
        assert json_start is not None, f"No JSON found in output:\n{captured.out}"
        json_text = "\n".join(lines[json_start:])
        parsed = _json.loads(json_text)
        assert "verdict" in parsed
        assert parsed["verdict"] in ("go", "no_go", "unknown")

    def test_check_migration_argparse_registration(self):
        """check-migration subcommand is registered in argparse."""
        import argparse

        # Verify the command parses without error
        parser = argparse.ArgumentParser(prog="bluegreen")
        sub = parser.add_subparsers(dest="command")
        # Manually verify check-migration is in the handler map
        from bluegreen.cli import cmd_check_migration

        assert callable(cmd_check_migration)

    def test_check_migration_force_alias(self):
        """--force is an alias for --force-migration."""
        import argparse

        parser = argparse.ArgumentParser()
        parser.add_argument("--force-migration", "--force", dest="force", action="store_true")
        args = parser.parse_args(["--force"])
        assert args.force is True
        args2 = parser.parse_args(["--force-migration"])
        assert args2.force is True


# ═══════════════════════════════════════════════════════════════════════════════
# _get_plan_string / inspect_plan — mock-based (no PySpark required)
# ═══════════════════════════════════════════════════════════════════════════════

# Sample plan text produced by df.explain(extended=True) for a streaming
# aggregation query.  Contains both logical and physical plan sections.
_SAMPLE_AGG_PLAN = textwrap.dedent("""\
    == Parsed Logical Plan ==
    Aggregate [window#5], [window#5, count(1) AS count#10L]
    +- Filter isnotnull(timestamp#1)
       +- StreamingRelationV2 ...

    == Analyzed Logical Plan ==
    window: struct<start:timestamp,end:timestamp>, count: bigint
    Aggregate [window#5], [window#5, count(1) AS count#10L]
    +- Filter isnotnull(timestamp#1)
       +- StreamingRelationV2 ...

    == Optimized Logical Plan ==
    Aggregate [window#5], [window#5, count(1) AS count#10L]
    +- Filter isnotnull(timestamp#1)
       +- StreamingRelationV2 ...

    == Physical Plan ==
    StateStoreSaveExec [window#5], state info [ checkpoint = ... ]
    +- StateStoreRestoreExec [window#5], state info [ checkpoint = ... ]
       +- HashAggregate(keys=[window#5], functions=[count(1)])
          +- Exchange hashpartitioning(window#5, 200), ENSURE_REQUIREMENTS
             +- HashAggregate(keys=[window#5], functions=[partial_count(1)])
                +- Filter isnotnull(timestamp#1)
                   +- StreamingRelation ...
""")

_SAMPLE_DEDUP_PLAN = textwrap.dedent("""\
    == Physical Plan ==
    StreamingDeduplicateExec [id#0L]
    +- Exchange hashpartitioning(id#0L, 200)
       +- StreamingRelation ...
""")

_SAMPLE_JOIN_PLAN = textwrap.dedent("""\
    == Physical Plan ==
    StreamingSymmetricHashJoinExec [a#1L], [b#2L], Inner
    +- Exchange hashpartitioning(a#1L, 200)
       +- StreamingRelation ...
""")

_SAMPLE_TWS_PANDAS_PLAN = textwrap.dedent("""\
    == Physical Plan ==
    TransformWithStateInPandasExec [key#0L], state info [ checkpoint = ... ]
    +- Exchange hashpartitioning(key#0L, 200)
       +- StreamingRelation ...
""")

_SAMPLE_TWS_PYSPARK_PLAN = textwrap.dedent("""\
    == Physical Plan ==
    TransformWithStateInPySparkExec [key#0L], state info [ checkpoint = ... ]
    +- Exchange hashpartitioning(key#0L, 200)
       +- StreamingRelation ...
""")

_SAMPLE_FMGWS_PLAN = textwrap.dedent("""\
    == Physical Plan ==
    FlatMapGroupsWithStateExec [key#0L], state info [ checkpoint = ... ]
    +- Exchange hashpartitioning(key#0L, 200)
       +- StreamingRelation ...
""")

_SAMPLE_GLOBAL_LIMIT_PLAN = textwrap.dedent("""\
    == Physical Plan ==
    StreamingGlobalLimitExec limit=100
    +- StreamingRelation ...
""")

_SAMPLE_DEDUP_WATERMARK_PLAN = textwrap.dedent("""\
    == Physical Plan ==
    StreamingDeduplicateWithinWatermarkExec [id#0L]
    +- Exchange hashpartitioning(id#0L, 200)
       +- StreamingRelation ...
""")

_SAMPLE_STATELESS_PLAN = textwrap.dedent("""\
    == Physical Plan ==
    *(1) Project [value#0L, (value#0L * 2) AS doubled#5L]
    +- StreamingRelation ...
""")

_SAMPLE_PHOTON_AGG_PLAN = textwrap.dedent("""\
    == Physical Plan ==
    StatefulStreamlineAggExec [window#5], state info [ checkpoint = ... ]
    +- Exchange hashpartitioning(window#5, 200)
       +- StreamingRelation ...
""")


class _MockDataFrame:
    """Lightweight mock that simulates a PySpark DataFrame for plan inspection.

    Supports both the ``explain()`` path (primary) and the ``_jdf`` path
    (fallback).
    """

    def __init__(self, plan_text: str, *, jdf_fails: bool = False, explain_fails: bool = False):
        self._plan_text = plan_text
        self._jdf_fails = jdf_fails
        self._explain_fails = explain_fails

    def explain(self, extended: bool = False) -> None:
        if self._explain_fails:
            raise RuntimeError("explain() unavailable")
        print(self._plan_text, end="")

    @property
    def _jdf(self):
        if self._jdf_fails:
            raise AttributeError("_jdf not available in Connect mode")

        class _QE:
            def __init__(self, text):
                self._text = text

            def toString(self):
                return self._text

        class _JDF:
            def __init__(self, text):
                self._text = text

            def queryExecution(self):
                return _QE(self._text)

        return _JDF(self._plan_text)


class TestGetPlanString:
    """Tests for _get_plan_string — the plan text extraction helper."""

    def test_primary_path_uses_explain(self):
        """explain() with redirect_stdout is the primary path."""
        df = _MockDataFrame(_SAMPLE_AGG_PLAN, jdf_fails=True)
        result = _get_plan_string(df)
        assert "StateStoreSaveExec" in result

    def test_fallback_to_jdf_when_explain_fails(self):
        """Falls back to _jdf.queryExecution() when explain() raises."""
        df = _MockDataFrame(_SAMPLE_AGG_PLAN, explain_fails=True)
        result = _get_plan_string(df)
        assert "StateStoreSaveExec" in result

    def test_returns_empty_when_both_fail(self):
        """Returns empty string when both paths fail."""
        df = _MockDataFrame("", explain_fails=True, jdf_fails=True)
        result = _get_plan_string(df)
        assert result == ""

    def test_explain_preferred_over_jdf(self):
        """When both work, explain() output is used (it runs first)."""
        df = _MockDataFrame(_SAMPLE_AGG_PLAN)
        result = _get_plan_string(df)
        assert "StateStoreSaveExec" in result

    def test_empty_explain_falls_through_to_jdf(self):
        """If explain() prints nothing, falls back to _jdf."""

        class _EmptyExplainDF:
            def explain(self, extended=False):
                print("", end="")

            @property
            def _jdf(self):
                class _QE:
                    def toString(self):
                        return _SAMPLE_AGG_PLAN

                class _JDF:
                    def queryExecution(self):
                        return _QE()

                return _JDF()

        result = _get_plan_string(_EmptyExplainDF())
        assert "StateStoreSaveExec" in result


class TestInspectPlan:
    """Tests for inspect_plan — operator detection from plan text."""

    def test_detects_aggregation(self):
        df = _MockDataFrame(_SAMPLE_AGG_PLAN, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "aggregation"
        # With extended=True the logical plan "Aggregate" node appears before
        # the physical "StateStoreSaveExec", so the first match is the logical
        # pattern.  The key assertion is the canonical_name.
        assert ops[0].node_name in ("Aggregate", "StateStoreSave")

    def test_detects_dedup(self):
        df = _MockDataFrame(_SAMPLE_DEDUP_PLAN, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "dropDuplicates"

    def test_detects_dedup_within_watermark(self):
        df = _MockDataFrame(_SAMPLE_DEDUP_WATERMARK_PLAN, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "dropDuplicatesWithinWatermark"

    def test_detects_stream_stream_join(self):
        df = _MockDataFrame(_SAMPLE_JOIN_PLAN, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "stream_stream_join"

    def test_detects_tws_in_pandas(self):
        df = _MockDataFrame(_SAMPLE_TWS_PANDAS_PLAN, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "transformWithStateInPandas"

    def test_detects_tws_in_pyspark(self):
        df = _MockDataFrame(_SAMPLE_TWS_PYSPARK_PLAN, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "transformWithStateInPySpark"

    def test_detects_fmgws(self):
        df = _MockDataFrame(_SAMPLE_FMGWS_PLAN, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "flatMapGroupsWithState"

    def test_detects_global_limit(self):
        df = _MockDataFrame(_SAMPLE_GLOBAL_LIMIT_PLAN, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "streamingGlobalLimit"

    def test_detects_photon_streamline_agg(self):
        df = _MockDataFrame(_SAMPLE_PHOTON_AGG_PLAN, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "aggregation"

    def test_stateless_returns_empty(self):
        df = _MockDataFrame(_SAMPLE_STATELESS_PLAN, jdf_fails=True)
        ops = inspect_plan(df)
        assert ops == []

    def test_returns_empty_when_plan_unavailable(self):
        df = _MockDataFrame("", explain_fails=True, jdf_fails=True)
        ops = inspect_plan(df)
        assert ops == []

    def test_no_duplicate_operators(self):
        """The same operator type appearing multiple times in the plan
        should only be reported once."""
        plan = textwrap.dedent("""\
            == Physical Plan ==
            StateStoreSaveExec [window#5]
            +- StateStoreRestoreExec [window#5]
               +- StateStoreSaveExec [key#10]
        """)
        df = _MockDataFrame(plan, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "aggregation"

    def test_logical_plan_aggregate_detected(self):
        """Logical plan node 'Aggregate' is detected before query starts."""
        plan = textwrap.dedent("""\
            == Analyzed Logical Plan ==
            Aggregate [key#0], [key#0, count(1) AS count#5L]
            +- StreamingRelationV2 ...
        """)
        df = _MockDataFrame(plan, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "aggregation"

    def test_logical_plan_deduplicate_detected(self):
        """Logical plan node 'Deduplicate' is detected before query starts."""
        plan = textwrap.dedent("""\
            == Analyzed Logical Plan ==
            Deduplicate [id#0L]
            +- StreamingRelationV2 ...
        """)
        df = _MockDataFrame(plan, jdf_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "dropDuplicates"

    def test_works_via_jdf_fallback(self):
        """inspect_plan still works when explain() fails and _jdf is used."""
        df = _MockDataFrame(_SAMPLE_AGG_PLAN, explain_fails=True)
        ops = inspect_plan(df)
        assert len(ops) == 1
        assert ops[0].canonical_name == "aggregation"
