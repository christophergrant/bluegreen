"""
Functional tests for the user-facing StructuredStream + StreamOperator API.

These verify what a user's notebook experience looks like:
  1. Define streaming DataFrames with transforms.
  2. Pair each with write parameters in a StructuredStream.
  3. Pass the list to StreamOperator.run().

Internal signal/listener mechanics are tested separately in test_operator.py.
"""

import json
import os
import threading
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# ---------------------------------------------------------------------------
# Mock helpers
# ---------------------------------------------------------------------------


class MockSparkConf:
    def __init__(self, values: dict):
        self._values = values

    def get(self, key, default=None):
        if key in self._values:
            return self._values[key]
        if default is not None:
            return default
        raise Exception(f"Config key not found: {key}")


class MockSpark:
    def __init__(self, conf_values: dict):
        self.conf = MockSparkConf(conf_values)


def mock_dataframe():
    """
    Returns (df, writer, query).

    ``df.writeStream`` chains through ``writer``, and ``.start()`` returns
    ``query`` — a mock StreamingQuery you can inspect and control.
    """
    df = MagicMock(name="DataFrame")
    query = MagicMock(name="StreamingQuery")
    query.isActive = True

    writer = MagicMock(name="DataStreamWriter")
    for method in ("queryName", "outputMode", "format", "trigger", "option", "options"):
        getattr(writer, method).return_value = writer
    writer.start.return_value = query
    writer.toTable.return_value = query

    df.writeStream = writer
    return df, writer, query


def make_manager(tmp_path, **kwargs):
    """Minimal StreamOperator wired to a temp signal directory."""
    from bluegreen import StreamOperator

    mode = kwargs.pop("mode", "hot-restart")
    spark = MockSpark({"signal_directory": str(tmp_path), "bluegreen.mode": mode})
    mgr = StreamOperator(
        spark=spark,  # type: ignore[invalid-argument-type]
        run_id=kwargs.pop("run_id", "t1"),
        poll_seconds=kwargs.pop("poll_seconds", 0.05),
        **kwargs,
    )
    mgr._dbutils = None  # force local filesystem in tests
    return mgr


# ===========================================================================
# Stream definition
# ===========================================================================


class TestStreamDefinition:
    """Users define streams declaratively — verify construction and defaults."""

    def test_minimal_definition(self):
        """Only the four required fields; everything else has sensible defaults."""
        from bluegreen import StructuredStream

        df, _, _ = mock_dataframe()

        s = StructuredStream(
            name="orders",
            stream=df,
            checkpoint_location="/mnt/cp/orders",
            output="/mnt/silver/orders",
        )

        assert s.name == "orders"
        assert s.output_mode == "append"
        assert s.write_format == "delta"
        assert s.trigger == {"processingTime": "10 seconds"}
        assert s.write_options == {}
        assert not s.is_active  # not started yet

    def test_positional_construction(self):
        """The four required fields can be passed positionally for terseness."""
        from bluegreen import StructuredStream

        df, _, _ = mock_dataframe()

        s = StructuredStream("orders", df, "/mnt/cp/orders", "/mnt/silver/orders")

        assert s.name == "orders"
        assert s.checkpoint_location == "/mnt/cp/orders"
        assert s.output == "/mnt/silver/orders"

    def test_full_customization(self):
        """All fields specified — nothing defaults."""
        from bluegreen import StructuredStream

        df, _, _ = mock_dataframe()

        s = StructuredStream(
            name="inventory_agg",
            stream=df,
            checkpoint_location="/mnt/cp/inv",
            output="/mnt/gold/inv_agg",
            output_mode="complete",
            trigger={"processingTime": "30 seconds"},
            write_options={"mergeSchema": "true"},
            write_format="parquet",
        )

        assert s.output_mode == "complete"
        assert s.trigger == {"processingTime": "30 seconds"}
        assert s.write_options == {"mergeSchema": "true"}
        assert s.write_format == "parquet"

    def test_is_active_before_start(self):
        """is_active is False before start() is ever called."""
        from bluegreen import StructuredStream

        df, _, _ = mock_dataframe()
        s = StructuredStream("s", df, "/cp", "/out")
        assert not s.is_active


# ===========================================================================
# Stream start — verifies the writeStream chain
# ===========================================================================


class TestStreamStart:
    """start() must pass every config field to the Spark writeStream builder."""

    def test_start_configures_write_stream(self):
        """Verify queryName, outputMode, format, trigger, and options are called."""
        from bluegreen import StructuredStream

        df, writer, query = mock_dataframe()

        s = StructuredStream("orders", df, "/cp/orders", "/out/orders")
        result = s.start()

        writer.queryName.assert_called_once_with("orders")
        writer.outputMode.assert_called_once_with("append")
        writer.format.assert_called_once_with("delta")
        writer.trigger.assert_called_once_with(processingTime="10 seconds")
        writer.option.assert_any_call("checkpointLocation", "/cp/orders")
        writer.option.assert_any_call("path", "/out/orders")
        writer.start.assert_called_once()
        assert result is query

    def test_start_merges_write_options(self):
        """write_options are merged alongside checkpoint and path."""
        from bluegreen import StructuredStream

        df, writer, _ = mock_dataframe()

        s = StructuredStream(
            name="s",
            stream=df,
            checkpoint_location="/cp",
            output="/out",
            write_options={"mergeSchema": "true", "maxFilesPerTrigger": "100"},
        )
        s.start()

        writer.option.assert_any_call("checkpointLocation", "/cp")
        writer.options.assert_called_once_with(
            mergeSchema="true",
            maxFilesPerTrigger="100",
        )

    def test_custom_trigger(self):
        """Custom trigger dict is unpacked correctly."""
        from bluegreen import StructuredStream

        df, writer, _ = mock_dataframe()

        s = StructuredStream(
            "s",
            df,
            "/cp",
            "/out",
            trigger={"availableNow": True},
        )
        s.start()

        writer.trigger.assert_called_once_with(availableNow=True)

    def test_custom_output_mode_and_format(self):
        """Non-default output mode and format are forwarded."""
        from bluegreen import StructuredStream

        df, writer, _ = mock_dataframe()

        s = StructuredStream(
            "s",
            df,
            "/cp",
            "/out",
            output_mode="complete",
            write_format="parquet",
        )
        s.start()

        writer.outputMode.assert_called_once_with("complete")
        writer.format.assert_called_once_with("parquet")

    def test_start_uses_to_table_for_uc_output(self):
        """When output looks like a UC table (dots, no leading /), uses toTable."""
        from bluegreen import StructuredStream

        df, writer, query = mock_dataframe()

        s = StructuredStream("orders", df, "/cp/orders", "catalog.schema.orders")
        result = s.start()

        writer.toTable.assert_called_once_with("catalog.schema.orders")
        writer.start.assert_not_called()
        assert result is query

    def test_start_uses_path_for_filesystem_output(self):
        """When output starts with /, uses option('path', ...).start()."""
        from bluegreen import StructuredStream

        df, writer, query = mock_dataframe()

        s = StructuredStream("orders", df, "/cp/orders", "/mnt/silver/orders")
        result = s.start()

        writer.option.assert_any_call("path", "/mnt/silver/orders")
        writer.start.assert_called_once()
        writer.toTable.assert_not_called()
        assert result is query

    def test_is_active_after_start(self):
        """After start(), is_active reflects the query state."""
        from bluegreen import StructuredStream

        df, _, query = mock_dataframe()

        s = StructuredStream("s", df, "/cp", "/out")
        s.start()

        query.isActive = True
        assert s.is_active

        query.isActive = False
        assert not s.is_active


# ===========================================================================
# Stream stop
# ===========================================================================


class TestStreamStop:
    """stop() gracefully terminates the underlying query."""

    def test_stop_calls_query_stop_and_await(self):
        """stop() calls query.stop() then awaitTermination with timeout."""
        from bluegreen import StructuredStream

        df, _, query = mock_dataframe()

        s = StructuredStream("s", df, "/cp", "/out")
        s.start()
        query.isActive = True

        s.stop(timeout=15.0)

        query.stop.assert_called_once()
        query.awaitTermination.assert_called_once_with(timeout=15.0)

    def test_stop_is_noop_when_not_started(self):
        """stop() before start() does nothing — no exceptions."""
        from bluegreen import StructuredStream

        df, _, query = mock_dataframe()

        s = StructuredStream("s", df, "/cp", "/out")
        s.stop()  # should not raise

        query.stop.assert_not_called()

    def test_stop_is_noop_when_inactive(self):
        """stop() when query is already inactive does nothing."""
        from bluegreen import StructuredStream

        df, _, query = mock_dataframe()

        s = StructuredStream("s", df, "/cp", "/out")
        s.start()
        query.isActive = False

        s.stop()

        query.stop.assert_not_called()


# ===========================================================================
# List-based run()
# ===========================================================================


class TestListBasedRun:
    """The primary interface: pass a list of streams to run()."""

    def test_run_with_list_starts_all(self, tmp_path):
        """run(streams) starts every stream in the list."""
        from bluegreen import StructuredStream

        mgr = make_manager(tmp_path)

        streams = []
        for name in ("orders", "inventory", "sessions"):
            df, _writer, query = mock_dataframe()
            s = StructuredStream(name, df, f"/cp/{name}", f"/out/{name}")
            query.isActive = False  # die immediately so run() exits
            streams.append(s)

        # run() will start streams, listener, then exit because streams are dead
        mgr.run(streams)

        assert len(mgr.streams) == 3
        for s in mgr.streams:
            assert s._query is not None  # start() was called

    def test_run_with_add_pattern(self, tmp_path):
        """add() + run() still works as a builder alternative."""
        from bluegreen import StructuredStream

        mgr = make_manager(tmp_path)

        for name in ("a", "b"):
            df, _, query = mock_dataframe()
            query.isActive = False
            s = StructuredStream(name, df, f"/cp/{name}", f"/out/{name}")
            mgr.add(s)

        mgr.run()

        assert len(mgr.streams) == 2
        for s in mgr.streams:
            assert s._query is not None

    def test_run_list_replaces_added(self, tmp_path):
        """Passing streams to run() replaces any previously add()-ed streams."""
        from bluegreen import StructuredStream

        mgr = make_manager(tmp_path)

        # add one stream via add()
        df1, _, q1 = mock_dataframe()
        q1.isActive = False
        mgr.add(StructuredStream("old", df1, "/cp/old", "/out/old"))

        # pass a different list to run()
        df2, _, q2 = mock_dataframe()
        q2.isActive = False
        new_streams = [StructuredStream("new", df2, "/cp/new", "/out/new")]

        mgr.run(new_streams)

        assert len(mgr.streams) == 1
        assert mgr.streams[0].name == "new"

    def test_run_fails_on_empty(self, tmp_path):
        """run() with no streams raises ValueError immediately."""
        mgr = make_manager(tmp_path)

        with pytest.raises(ValueError, match="No streams to run"):
            mgr.run()

    def test_run_empty_list_fails(self, tmp_path):
        """run([]) also raises ValueError."""
        mgr = make_manager(tmp_path)

        with pytest.raises(ValueError, match="No streams to run"):
            mgr.run([])


# ===========================================================================
# Mixed configurations
# ===========================================================================


class TestMixedStreams:
    """Streams with different modes, formats, and triggers coexist."""

    def test_heterogeneous_streams(self, tmp_path):
        """Three streams with different configs all start correctly."""
        from bluegreen import StructuredStream

        mgr = make_manager(tmp_path)

        configs = [
            dict(
                name="append_delta",
                output_mode="append",
                write_format="delta",
                trigger={"processingTime": "10 seconds"},
            ),
            dict(
                name="complete_parquet",
                output_mode="complete",
                write_format="parquet",
                trigger={"processingTime": "30 seconds"},
            ),
            dict(
                name="once_delta",
                output_mode="append",
                write_format="delta",
                trigger={"availableNow": True},
            ),
        ]

        streams = []
        writers = []
        for cfg in configs:
            df, writer, query = mock_dataframe()
            query.isActive = False
            s = StructuredStream(
                name=str(cfg["name"]),
                stream=df,
                checkpoint_location=f"/cp/{cfg['name']}",
                output=f"/out/{cfg['name']}",
                output_mode=str(cfg["output_mode"]),
                write_format=str(cfg["write_format"]),
                trigger=cfg["trigger"],  # type: ignore[arg-type]
            )
            streams.append(s)
            writers.append(writer)

        mgr.run(streams)

        # Verify each writer got the right config
        writers[0].outputMode.assert_called_with("append")
        writers[0].format.assert_called_with("delta")
        writers[0].trigger.assert_called_with(processingTime="10 seconds")

        writers[1].outputMode.assert_called_with("complete")
        writers[1].format.assert_called_with("parquet")
        writers[1].trigger.assert_called_with(processingTime="30 seconds")

        writers[2].outputMode.assert_called_with("append")
        writers[2].format.assert_called_with("delta")
        writers[2].trigger.assert_called_with(availableNow=True)


# ===========================================================================
# End-to-end: signal causes graceful shutdown of a list
# ===========================================================================


class TestEndToEnd:
    """Full flow: define streams → run(list) → signal → all stopped."""

    def test_signal_stops_list_of_streams(self, tmp_path):
        """
        Simulates what a user's job looks like end-to-end:
          1. Define three streams with different configs.
          2. Pass them as a list to run().
          3. An external signal arrives.
          4. All streams are stopped; ack file is written.
        """
        from bluegreen import StructuredStream

        signal_dir = str(tmp_path)
        mgr = make_manager(tmp_path, run_id="job_42")

        # Three streams that stay "active" until stopped
        streams = []
        queries = []
        for name in ("bronze_to_silver", "silver_to_gold", "gold_agg"):
            df, _, query = mock_dataframe()
            query.isActive = True
            query.stop.side_effect = lambda q=query: setattr(q, "isActive", False)
            cp_dir = str(tmp_path / "cp" / name)
            os.makedirs(cp_dir, exist_ok=True)
            s = StructuredStream(name, df, cp_dir, f"/out/{name}")
            streams.append(s)
            queries.append(query)

        # Write the stop signal after a short delay
        def send_signal():
            time.sleep(0.15)
            path = os.path.join(signal_dir, "blue_job_42")
            with open(path, "w") as f:
                f.write(json.dumps({"new_run_id": "job_99"}))

        signaler = threading.Thread(target=send_signal)
        signaler.start()

        mgr.run(streams)

        # All queries were stopped
        for q in queries:
            q.stop.assert_called_once()

        # Ack file written
        ack_path = os.path.join(signal_dir, "green_job_42")
        assert os.path.exists(ack_path)
        ack = json.loads(Path(ack_path).read_text())
        assert set(ack["stopped_streams"]) == {"bronze_to_silver", "silver_to_gold", "gold_agg"}

        signaler.join()
