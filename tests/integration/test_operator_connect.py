"""
Databricks Connect smoke tests for StreamOperator primitives.

Validates that the operator's core filesystem operations — signal read/write,
checkpoint cloning, and file existence checks — work correctly through
Databricks Connect's REST-backed dbutils.  These operations are the transport
layer for the entire blue-green protocol.

Does NOT re-test protocol logic (covered by unit tests) or streaming query
lifecycle (requires a real streaming source/sink).  The goal is to catch
regressions in Connect's dbutils behaviour that the mocked unit tests can't.

Requires Databricks auth (DATABRICKS_HOST + DATABRICKS_TOKEN) and a workspace
with Unity Catalog.  Uses ``databricks-labs-pytester`` fixtures for ephemeral
Volume provisioning.

Run with::

    DATABRICKS_HOST=... DATABRICKS_TOKEN=... \\
    uv run --group remote-integration pytest tests/integration/test_operator_connect.py -v

Set ``DATABRICKS_SERVERLESS_COMPUTE_ID=auto`` for serverless compute.
"""

from __future__ import annotations

import json
import os
import time

import pytest

# ── Skip entire module when no Databricks auth is available ─────────────────

pytestmark = pytest.mark.skipif(
    not os.environ.get("DATABRICKS_HOST"),
    reason="DATABRICKS_HOST not set — skipping Databricks Connect smoke tests",
)


# ── Fixtures ────────────────────────────────────────────────────────────────


@pytest.fixture
def vol_path(make_volume):
    """Create an ephemeral Unity Catalog Volume and return its /Volumes/ path."""
    vol = make_volume()
    return f"/Volumes/{vol.catalog_name}/{vol.schema_name}/{vol.name}"


@pytest.fixture
def operator(spark, vol_path):
    """Build a StreamOperator wired to Connect's dbutils against the test Volume.

    StreamOperator.__init__ reads ``signal_directory`` from spark.conf, but
    Spark Connect rejects custom (non-``spark.*``) config keys.  We construct
    the object directly, resolve dbutils from the Connect session, and set
    the minimal attributes the filesystem methods need.
    """
    from bluegreen.operator import StreamOperator

    signal_dir = f"{vol_path}/signals"

    op = object.__new__(StreamOperator)
    op.spark = spark
    op._dbutils = StreamOperator._resolve_dbutils(spark)
    op.signal_dir = signal_dir
    op.run_id = "connect_smoke_test"
    op.job_id = "smoke"

    assert op._dbutils is not None, (
        "dbutils should be available via Databricks Connect — is pyspark.dbutils importable?"
    )
    return op


# ── Signal file round-trip ──────────────────────────────────────────────────


class TestSignalRoundTrip:
    """Verify write → exists → read → overwrite → read cycle through Connect dbutils."""

    def test_write_and_read(self, operator, vol_path):
        path = f"{vol_path}/signals/test_signal"
        payload = json.dumps({"run_id": "42", "ts": time.time()})

        operator._write_file(path, payload)

        assert operator._file_exists(path)
        content = operator._read_file(path)
        parsed = json.loads(content)
        assert parsed["run_id"] == "42"

    def test_overwrite(self, operator, vol_path):
        path = f"{vol_path}/signals/test_overwrite"

        operator._write_file(path, "v1")
        assert operator._read_file(path) == "v1"

        operator._write_file(path, "v2")
        assert operator._read_file(path) == "v2"

    def test_nonexistent_file(self, operator, vol_path):
        path = f"{vol_path}/signals/does_not_exist_{time.time_ns()}"
        assert not operator._file_exists(path)


# ── Checkpoint copy ─────────────────────────────────────────────────────────


class TestCheckpointCopy:
    """Verify _copy_dir and _copy_offsets_only through Connect dbutils."""

    def test_copy_dir(self, operator, vol_path):
        """Full recursive checkpoint copy via dbutils."""
        src = f"{vol_path}/cp_src"
        dst = f"{vol_path}/cp_dst"

        # Populate a minimal checkpoint structure via dbutils (proven to work)
        operator._write_file(f"{src}/metadata", '{"id":"abc-123"}')
        operator._write_file(f"{src}/offsets/0", '{"kafka":{"topic":{"0":100}}}')
        operator._write_file(f"{src}/offsets/1", '{"kafka":{"topic":{"0":200}}}')
        operator._write_file(f"{src}/commits/0", "v1")
        operator._write_file(f"{src}/state/0/0/1.delta", "state_data")

        operator._copy_dir(src, dst)

        assert operator._read_file(f"{dst}/metadata") == '{"id":"abc-123"}'
        assert operator._read_file(f"{dst}/offsets/0") == '{"kafka":{"topic":{"0":100}}}'
        assert operator._read_file(f"{dst}/offsets/1") == '{"kafka":{"topic":{"0":200}}}'
        assert operator._read_file(f"{dst}/commits/0") == "v1"
        assert operator._read_file(f"{dst}/state/0/0/1.delta") == "state_data"

    def test_copy_offsets_only(self, operator, vol_path):
        """Offsets-only copy skips state/ directory."""
        src = f"{vol_path}/cp_offsets_src"
        dst = f"{vol_path}/cp_offsets_dst"

        operator._write_file(f"{src}/metadata", "meta")
        operator._write_file(f"{src}/offsets/0", "offset_0")
        operator._write_file(f"{src}/commits/0", "commit_0")
        operator._write_file(f"{src}/sources/0", "source_0")
        operator._write_file(f"{src}/state/0/0/1.delta", "should_be_skipped")

        operator._copy_offsets_only(src, dst)

        assert operator._read_file(f"{dst}/metadata") == "meta"
        assert operator._read_file(f"{dst}/offsets/0") == "offset_0"
        assert operator._read_file(f"{dst}/commits/0") == "commit_0"
        assert operator._read_file(f"{dst}/sources/0") == "source_0"
        assert not operator._file_exists(f"{dst}/state")

    def test_remove_dir_via_fs(self, operator, vol_path):
        """FileIO.delete_file cleans up files."""
        path = f"{vol_path}/cp_remove"
        file_path = f"{path}/nested.txt"
        operator._write_file(file_path, "content")

        assert operator._file_exists(file_path), "file should exist before remove"
        operator._fs.delete_file(file_path)
        assert not operator._file_exists(file_path), "file should be gone after delete"


# ── Simulated signal protocol ──────────────────────────────────────────────


class TestSignalProtocol:
    """End-to-end signal write/detect cycle matching the blue-green protocol."""

    def test_blue_stop_signal(self, operator, vol_path):
        """Simulate GREEN writing a stop signal for BLUE and BLUE detecting it."""
        run_id = "proto_blue_100"
        signal_path = f"{vol_path}/signals/blue_{run_id}"

        payload = json.dumps(
            {
                "new_run_id": "green_200",
                "ts": time.time(),
            }
        )
        operator._write_file(signal_path, payload)

        assert operator._file_exists(signal_path)
        content = json.loads(operator._read_file(signal_path))
        assert content["new_run_id"] == "green_200"

    def test_green_ack_signal(self, operator, vol_path):
        """Simulate BLUE writing a shutdown ack for GREEN."""
        run_id = "proto_blue_100"
        ack_path = f"{vol_path}/signals/green_{run_id}"

        payload = json.dumps(
            {
                "signal_payload": "switchover_v2",
                "stopped_streams": ["orders", "inventory"],
                "run_id": run_id,
                "ts": time.time(),
            }
        )
        operator._write_file(ack_path, payload)

        content = json.loads(operator._read_file(ack_path))
        assert content["stopped_streams"] == ["orders", "inventory"]

    def test_promote_and_ack(self, operator, vol_path):
        """Simulate the full promote → promote_ack signal exchange."""
        green_run_id = "proto_green_200"

        # Operator writes promote signal
        promote_path = f"{vol_path}/signals/promote_{green_run_id}"
        operator._write_file(
            promote_path,
            json.dumps({"operator": "ci_pipeline", "ts": time.time()}),
        )
        assert operator._file_exists(promote_path)

        # GREEN writes promote ack
        ack_path = f"{vol_path}/signals/promote_ack_{green_run_id}"
        operator._write_file(
            ack_path,
            json.dumps(
                {
                    "run_id": green_run_id,
                    "blue_run_id": "100",
                    "promoted": True,
                    "table_mappings": {
                        "orders": {
                            "blue": "catalog.silver.orders",
                            "green": "catalog.silver.orders_200__green",
                        },
                    },
                }
            ),
        )

        ack = json.loads(operator._read_file(ack_path))
        assert ack["promoted"] is True
        assert ack["table_mappings"]["orders"]["blue"] == "catalog.silver.orders"
