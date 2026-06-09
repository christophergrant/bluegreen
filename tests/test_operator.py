"""
Tests for blue-green stream operator framework.

All Databricks services (SparkSession, StreamingQuery, dbutils, WorkspaceClient)
are mocked so tests run locally without any cluster.
"""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

# ---------------------------------------------------------------------------
# Mock Databricks primitives
# ---------------------------------------------------------------------------


class MockSparkConf:
    """Mimics spark.conf.get() with a configurable dict."""

    def __init__(self, values: dict | None = None):
        self._values = values or {}

    def get(self, key, default=None):
        if key in self._values:
            return self._values[key]
        if default is not None:
            return default
        raise Exception(f"Config key not found: {key}")


class MockSparkSession:
    def __init__(self, conf_values: dict | None = None):
        self.conf = MockSparkConf(conf_values or {})
        self.conf.set = lambda k, v: self.conf._values.__setitem__(k, v)


class MockStreamingQuery:
    """Mimics pyspark StreamingQuery."""

    def __init__(self, name: str = "mock_query", active: bool = True):
        self.name = name
        self._active = active
        self._stopped = False

    @property
    def isActive(self):
        return self._active and not self._stopped

    def stop(self):
        self._stopped = True
        self._active = False

    def awaitTermination(self, timeout=None):
        pass


class MockRun:
    """Mimics a Databricks SDK Run object."""

    def __init__(self, run_id: int, start_time: int = 0):
        self.run_id = run_id
        self.start_time = start_time


class MockJobsAPI:
    """Mimics WorkspaceClient().jobs with controllable list_runs."""

    def __init__(self, runs: list | None = None):
        self.runs = runs or []

    def list_runs(self, job_id=None, active_only=None):
        return self.runs


class MockWorkspaceClient:
    def __init__(self, runs: list | None = None):
        self.jobs = MockJobsAPI(runs)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def make_stream(name: str, active: bool = True):
    """Create a StructuredStream with a pre-attached mock query."""
    from bluegreen import StructuredStream

    mock_query = MockStreamingQuery(name=name, active=active)
    s = StructuredStream(
        name=name,
        stream=MagicMock(),  # DataFrame — never used in tests
        checkpoint_location="/tmp/fake_cp",
        output="/tmp/fake_output",
    )
    s._query = mock_query  # type: ignore[invalid-assignment]
    return s


def make_manager(
    tmp_path: str,
    run_id: str = "test_run_123",
    poll_seconds: float = 0.1,
    max_listener_failures: int = 10,
    spark_conf: dict | None = None,
    mode: str = "hot-restart",
    green_checkpoint_base: str | None = None,
):
    """Create a StreamOperator wired to a temp signal directory."""
    from bluegreen import StreamOperator

    conf = spark_conf or {}
    conf.setdefault("signal_directory", tmp_path)
    conf.setdefault("bluegreen.mode", mode)
    conf.setdefault("bluegreen.blue_ack_checkpoint_poll_seconds", 0)
    if green_checkpoint_base:
        conf.setdefault("checkpoint_base_green", green_checkpoint_base)
    spark = MockSparkSession(conf)
    mgr = StreamOperator(
        spark=spark,  # type: ignore[invalid-argument-type]
        run_id=run_id,
        poll_seconds=poll_seconds,
        max_listener_failures=max_listener_failures,
    )
    mgr._dbutils = None  # force local filesystem in tests
    return mgr


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestRoleDetection:
    """1 & 2: Role auto-detection via Jobs API."""

    def test_no_other_runs_is_blue(self, tmp_path):
        """No other active runs -> role is Blue."""
        from bluegreen import BLUE

        mgr = make_manager(str(tmp_path))

        my_run_id = 100
        runs = [MockRun(my_run_id, start_time=1000)]
        mock_client = MockWorkspaceClient(runs)

        mgr.spark.conf._values["spark.databricks.job.id"] = "42"
        mgr.spark.conf._values["spark.databricks.job.runId"] = str(my_run_id)
        mgr.job_id = "42"
        mgr.run_id = str(my_run_id)

        with (
            patch.dict("sys.modules", {"databricks": MagicMock(), "databricks.sdk": MagicMock()}),
            patch("databricks.sdk.WorkspaceClient", return_value=mock_client),
        ):
            role = mgr._resolve_role()

        assert role == BLUE
        assert mgr._other_run_id is None

    def test_later_start_is_green(self, tmp_path):
        """I started after the other run -> I am Green."""
        from bluegreen import GREEN

        mgr = make_manager(str(tmp_path))

        my_run_id = 200
        other_run_id = 100
        runs = [
            MockRun(other_run_id, start_time=1000),  # other started first
            MockRun(my_run_id, start_time=2000),  # I started later
        ]
        mock_client = MockWorkspaceClient(runs)

        mgr.spark.conf._values["spark.databricks.job.id"] = "42"
        mgr.spark.conf._values["spark.databricks.job.runId"] = str(my_run_id)
        mgr.job_id = "42"
        mgr.run_id = str(my_run_id)

        with (
            patch.dict("sys.modules", {"databricks": MagicMock(), "databricks.sdk": MagicMock()}),
            patch("databricks.sdk.WorkspaceClient", return_value=mock_client),
        ):
            role = mgr._resolve_role()

        assert role == GREEN
        assert mgr._other_run_id == str(other_run_id)

    def test_earlier_start_is_blue(self, tmp_path):
        """I started before the other run -> I am Blue (tiebreaker)."""
        from bluegreen import BLUE

        mgr = make_manager(str(tmp_path))

        my_run_id = 200
        other_run_id = 300
        runs = [
            MockRun(my_run_id, start_time=1000),  # I started first
            MockRun(other_run_id, start_time=2000),  # other started later
        ]
        mock_client = MockWorkspaceClient(runs)

        mgr.spark.conf._values["spark.databricks.job.id"] = "42"
        mgr.spark.conf._values["spark.databricks.job.runId"] = str(my_run_id)
        mgr.job_id = "42"
        mgr.run_id = str(my_run_id)

        with (
            patch.dict("sys.modules", {"databricks": MagicMock(), "databricks.sdk": MagicMock()}),
            patch("databricks.sdk.WorkspaceClient", return_value=mock_client),
        ):
            role = mgr._resolve_role()

        assert role == BLUE
        assert mgr._other_run_id == str(other_run_id)

    def test_same_start_time_lower_run_id_is_blue(self, tmp_path):
        """Same start_time, my run_id < other -> I am BLUE (run_id tiebreaker)."""
        from bluegreen import BLUE

        mgr = make_manager(str(tmp_path))

        my_run_id = 200
        other_run_id = 300
        runs = [
            MockRun(my_run_id, start_time=1000),
            MockRun(other_run_id, start_time=1000),
        ]
        mock_client = MockWorkspaceClient(runs)

        mgr.spark.conf._values["spark.databricks.job.id"] = "42"
        mgr.spark.conf._values["spark.databricks.job.runId"] = str(my_run_id)
        mgr.job_id = "42"
        mgr.run_id = str(my_run_id)

        with (
            patch.dict("sys.modules", {"databricks": MagicMock(), "databricks.sdk": MagicMock()}),
            patch("databricks.sdk.WorkspaceClient", return_value=mock_client),
        ):
            role = mgr._resolve_role()

        assert role == BLUE
        assert mgr._other_run_id == str(other_run_id)

    def test_same_start_time_higher_run_id_is_green(self, tmp_path):
        """Same start_time, my run_id > other -> I am GREEN (run_id tiebreaker)."""
        from bluegreen import GREEN

        mgr = make_manager(str(tmp_path))

        my_run_id = 300
        other_run_id = 200
        runs = [
            MockRun(my_run_id, start_time=1000),
            MockRun(other_run_id, start_time=1000),
        ]
        mock_client = MockWorkspaceClient(runs)

        mgr.spark.conf._values["spark.databricks.job.id"] = "42"
        mgr.spark.conf._values["spark.databricks.job.runId"] = str(my_run_id)
        mgr.job_id = "42"
        mgr.run_id = str(my_run_id)

        with (
            patch.dict("sys.modules", {"databricks": MagicMock(), "databricks.sdk": MagicMock()}),
            patch("databricks.sdk.WorkspaceClient", return_value=mock_client),
        ):
            role = mgr._resolve_role()

        assert role == GREEN
        assert mgr._other_run_id == str(other_run_id)

    def test_local_dev_fallback_is_blue(self, tmp_path):
        """When Jobs API is unavailable (local dev), default to Blue."""
        from bluegreen import BLUE

        mgr = make_manager(str(tmp_path))
        role = mgr._resolve_role()
        assert role == BLUE


class TestRunIdResolution:
    """Run ID is resolved from CLI arg, then spark conf, then local PID."""

    def test_cli_arg_takes_priority(self, tmp_path):
        """--databricks-job-run-id from sys.argv is used first."""
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {
                "signal_directory": str(tmp_path),
                "bluegreen.mode": "hot-restart",
                "spark.databricks.job.runId": "spark_conf_value",
            }
        )

        with patch("sys.argv", ["script.py", "--databricks-job-run-id", "cli_42"]):
            mgr = StreamOperator(spark=spark, poll_seconds=0.1)  # type: ignore[invalid-argument-type]

        assert mgr.run_id == "cli_42"

    def test_spark_conf_fallback(self, tmp_path):
        """Without CLI arg, spark conf runId is used."""
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {
                "signal_directory": str(tmp_path),
                "bluegreen.mode": "hot-restart",
                "spark.databricks.job.runId": "spark_99",
            }
        )

        with patch("sys.argv", ["script.py"]):
            mgr = StreamOperator(spark=spark, poll_seconds=0.1)  # type: ignore[invalid-argument-type]

        assert mgr.run_id == "spark_99"

    def test_local_pid_fallback(self, tmp_path):
        """Without CLI arg or spark conf, falls back to local_<pid>."""
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {
                "signal_directory": str(tmp_path),
                "bluegreen.mode": "hot-restart",
            }
        )

        with patch("sys.argv", ["script.py"]):
            mgr = StreamOperator(spark=spark, poll_seconds=0.1)  # type: ignore[invalid-argument-type]

        assert mgr.run_id.startswith("local_")

    def test_explicit_run_id_skips_resolution(self, tmp_path):
        """Passing run_id to the constructor bypasses all resolution."""
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {
                "signal_directory": str(tmp_path),
                "bluegreen.mode": "hot-restart",
                "spark.databricks.job.runId": "should_not_use",
            }
        )

        with patch("sys.argv", ["script.py", "--databricks-job-run-id", "also_not"]):
            mgr = StreamOperator(spark=spark, run_id="explicit_123", poll_seconds=0.1)  # type: ignore[invalid-argument-type]

        assert mgr.run_id == "explicit_123"


class TestSignalShutdown:
    """3 & 4: Signal received -> graceful shutdown."""

    def test_signal_stops_all_streams(self, tmp_path):
        """Write a signal file, verify all streams stopped and green signal written."""
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="run_1", poll_seconds=0.05)
        mgr.role = "blue"

        s1 = make_stream("stream_a")
        s2 = make_stream("stream_b")
        s3 = make_stream("stream_c")
        mgr.add(s1).add(s2).add(s3)

        # Write the signal file after a short delay
        def write_signal():
            time.sleep(0.1)
            signal_path = os.path.join(signal_dir, "blue_run_1")
            with open(signal_path, "w") as f:
                f.write("switchover_v2")

        writer = threading.Thread(target=write_signal)
        writer.start()

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        # All streams should be stopped
        assert not s1._query.isActive
        assert not s2._query.isActive
        assert not s3._query.isActive

        # Green signal file should exist with correct payload
        green_path = os.path.join(signal_dir, "green_run_1")
        assert os.path.exists(green_path)
        with open(green_path) as f:
            payload = json.loads(f.read())
        assert payload["signal_payload"] == "switchover_v2"
        assert payload["stopped_streams"] == ["stream_a", "stream_b", "stream_c"]
        assert payload["run_id"] == "run_1"

        writer.join()

    def test_signal_only_stops_active_streams(self, tmp_path):
        """Streams that are already inactive should not be stopped again."""
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="run_2", poll_seconds=0.05)
        mgr.role = "blue"

        active = make_stream("active_one")
        inactive = make_stream("already_dead", active=False)
        mgr.add(active).add(inactive)

        # Write signal immediately
        signal_path = os.path.join(signal_dir, "blue_run_2")
        with open(signal_path, "w") as f:
            f.write("switch")

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        assert not active._query.isActive
        green_path = os.path.join(signal_dir, "green_run_2")
        with open(green_path) as f:
            payload = json.loads(f.read())
        assert payload["stopped_streams"] == ["active_one"]


class TestListenerResilience:
    """5 & 6: Listener retry and poison flag."""

    def test_transient_errors_recover(self, tmp_path):
        """Listener retries on transient errors and recovers when the error clears."""
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="run_r", poll_seconds=0.01, max_listener_failures=5)
        mgr.role = "blue"
        mgr.add(make_stream("s1"))

        call_count = 0

        def flaky_file_exists(path):
            nonlocal call_count
            call_count += 1
            if call_count <= 3:
                raise OSError("transient DBFS error")
            # After 3 failures, write the signal and let it find it
            signal_path = os.path.join(signal_dir, "blue_run_r")
            if not os.path.exists(signal_path):
                with open(signal_path, "w") as f:
                    f.write("recovered")
            return os.path.exists(path)

        mgr._file_exists = flaky_file_exists

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        # Should have recovered and shut down gracefully (not poisoned)
        assert not mgr._listener_failed.is_set()
        assert os.path.exists(os.path.join(signal_dir, "green_run_r"))

    def test_persistent_failures_poison_main(self, tmp_path):
        """After max consecutive failures, listener poisons the main thread."""
        signal_dir = str(tmp_path)
        max_failures = 3
        mgr = make_manager(
            signal_dir,
            run_id="run_p",
            poll_seconds=0.01,
            max_listener_failures=max_failures,
        )
        mgr.role = "blue"
        mgr.add(make_stream("s1"))

        def always_fail(path):
            raise OSError("persistent DBFS failure")

        mgr._file_exists = always_fail

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()

        with pytest.raises(RuntimeError, match="Signal listener died"):
            mgr._await_termination()

        assert mgr._listener_failed.is_set()

    def test_backoff_increases(self, tmp_path):
        """Verify that backoff increases on consecutive failures."""
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="run_b", poll_seconds=0.01, max_listener_failures=20)
        mgr.role = "blue"

        wait_times = []
        original_wait = mgr._shutdown.wait

        def recording_wait(timeout=None):
            wait_times.append(timeout)
            original_wait(timeout)

        mgr._shutdown.wait = recording_wait

        fail_count = 0

        def fail_then_signal(path):
            nonlocal fail_count
            fail_count += 1
            if fail_count <= 5:
                raise OSError("error")
            # Stop after 5 failures by writing signal
            sp = os.path.join(signal_dir, "blue_run_b")
            if not os.path.exists(sp):
                with open(sp, "w") as f:
                    f.write("done")
            return os.path.exists(path)

        mgr._file_exists = fail_then_signal

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._listener.join(timeout=10)

        # First 5 waits should have increasing backoff (1, 2, 4, 8, 16)
        backoff_waits = wait_times[:5]
        assert len(backoff_waits) >= 3
        for i in range(1, len(backoff_waits)):
            assert backoff_waits[i] >= backoff_waits[i - 1]


class TestListenerMonitoring:
    """7: Main thread detects dead listener."""

    def test_main_detects_dead_listener(self, tmp_path):
        """If listener thread dies unexpectedly, main thread raises."""
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="run_d", poll_seconds=0.05)
        mgr.role = "blue"
        mgr.add(make_stream("s1"))

        def die_immediately():
            return  # thread exits without setting shutdown event

        mgr._listener = threading.Thread(target=die_immediately, daemon=True)
        mgr._listener.start()

        with pytest.raises(RuntimeError, match="Signal listener died"):
            mgr._await_termination()


class TestStreamsTerminate:
    """8: All streams die on their own -> clean exit."""

    def test_streams_die_clean_exit(self, tmp_path):
        """When all streams terminate naturally, run() exits without error."""
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="run_t", poll_seconds=0.05)
        mgr.role = "blue"

        s1 = make_stream("dying_1", active=True)
        s2 = make_stream("dying_2", active=True)
        mgr.add(s1).add(s2)

        # Simulate streams dying after a short delay
        def kill_streams():
            time.sleep(0.1)
            s1._query.stop()
            s2._query.stop()

        killer = threading.Thread(target=kill_streams)
        killer.start()

        # Listener that never finds a signal (but streams will die first)
        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        # Should exit cleanly, no exception
        assert not mgr._listener_failed.is_set()
        killer.join()


class TestLocalDevFallback:
    """9: Local dev mode — no dbutils, no Databricks conf."""

    def test_filesystem_uses_os_when_no_dbutils(self, tmp_path):
        """Without dbutils, filesystem operations fall back to os module."""
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="run_local")

        # _file_exists should work via os.path.exists
        assert not mgr._file_exists(os.path.join(signal_dir, "nonexistent"))

        # _write_file should work via open()
        test_file = os.path.join(signal_dir, "test_write")
        mgr._write_file(test_file, "hello")
        assert os.path.exists(test_file)

        # _read_file should work via open()
        content = mgr._read_file(test_file)
        assert content == "hello"

    def test_run_id_fallback_to_pid(self, tmp_path):
        """When no CLI arg or Databricks conf, run_id falls back to local_<pid>."""
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {"signal_directory": str(tmp_path), "bluegreen.mode": "hot-restart"}
        )
        with patch("sys.argv", ["script.py"]):
            mgr = StreamOperator(spark=spark, poll_seconds=0.1)  # type: ignore[invalid-argument-type]
        assert mgr.run_id.startswith("local_")

    def test_role_defaults_blue_without_databricks(self, tmp_path):
        """Without Databricks SDK / conf, role defaults to Blue."""
        from bluegreen import BLUE

        mgr = make_manager(str(tmp_path))
        role = mgr._resolve_role()
        assert role == BLUE


class TestGreenSignalsBlue:
    """2 (extended): Green writes signal to old Blue on startup."""

    def test_green_writes_blue_signal(self, tmp_path):
        """When role is Green in hot-restart mode, run() writes a stop signal
        for the old Blue instance BEFORE starting streams."""
        from bluegreen import GREEN

        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="green_200")

        mgr._resolve_role = lambda: GREEN
        mgr._other_run_id = "100"

        # Pre-create BLUE's ack so _wait_for_blue_ack doesn't block
        blue_ack = os.path.join(signal_dir, "green_100")
        Path(blue_ack).write_text('{"stopped": true}')

        call_order = []

        s = make_stream("s1", active=False)

        def recording_start():
            call_order.append("start")
            return None

        s.start = recording_start
        mgr.add(s)

        original_signal = mgr._signal_blue_stop

        def recording_signal(span):
            call_order.append("signal_blue")
            original_signal(span)

        mgr._signal_blue_stop = recording_signal

        mgr.run()

        expected_path = os.path.join(signal_dir, "blue_100")
        assert os.path.exists(expected_path)
        with open(expected_path) as f:
            payload = json.loads(f.read())
        assert payload["new_run_id"] == "green_200"

        # Signal must happen BEFORE stream start
        assert call_order.index("signal_blue") < call_order.index("start"), (
            "Hot-restart GREEN must signal BLUE before starting streams"
        )

    def test_hot_restart_role_recheck_recovers_sole_run_race(self, tmp_path):
        """If first role lookup sees sole run, hot-restart recheck should recover."""
        from bluegreen import BLUE, GREEN

        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="200", mode="hot-restart")
        mgr.job_id = "42"

        resolve_calls = {"count": 0}

        def resolve_role():
            resolve_calls["count"] += 1
            if resolve_calls["count"] == 1:
                mgr._other_run_id = None
                return BLUE
            mgr._other_run_id = "100"
            return GREEN

        mgr._resolve_role = resolve_role

        # Pre-create BLUE's ack so handoff wait doesn't block
        Path(os.path.join(signal_dir, "green_100")).write_text('{"stopped": true}')

        call_order = []
        original_handoff = mgr._hot_restart_handoff

        def recording_handoff():
            call_order.append("handoff")
            original_handoff()

        mgr._hot_restart_handoff = recording_handoff

        s = make_stream("orders", active=False)

        def recording_start():
            call_order.append("start")
            return None

        s.start = recording_start
        mgr.add(s)
        mgr.run()

        assert resolve_calls["count"] >= 2
        assert call_order.index("handoff") < call_order.index("start")
        assert os.path.exists(os.path.join(signal_dir, "blue_100"))

    def test_hot_restart_green_missing_other_run_fails_fast(self, tmp_path):
        """GREEN must not start streams if hot-restart peer BLUE run_id is unknown."""
        from bluegreen import GREEN

        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="200", mode="hot-restart")
        mgr._resolve_role = lambda: GREEN

        started = {"value": False}
        s = make_stream("orders", active=False)

        def recording_start():
            started["value"] = True
            return None

        s.start = recording_start
        mgr.add(s)

        with patch("time.sleep", return_value=None):
            with pytest.raises(RuntimeError, match="BG-E017"):
                mgr.run()

        assert started["value"] is False


class TestBlueAckWait:
    """Hot-restart handoff wait behavior."""

    def test_wait_for_blue_ack_times_out_raises(self, tmp_path):
        """Timeout with no ack/termination must fail loudly."""
        mgr = make_manager(str(tmp_path), run_id="green_200")
        mgr._other_run_id = "100"
        mgr.cutover_timeout_seconds = 0.01
        mgr._file_exists = lambda _path: False

        span = MagicMock()
        with patch("time.sleep", return_value=None):
            with pytest.raises(RuntimeError, match="Timed out after"):
                mgr._wait_for_blue_ack(span)

        span.set_attribute.assert_any_call("bluegreen.blue_wait_result", "timeout")

    def test_wait_for_blue_ack_accepts_blue_termination(self, tmp_path):
        """If BLUE is already terminated, handoff wait should succeed without ack."""
        mgr = make_manager(str(tmp_path), run_id="green_200")
        mgr._other_run_id = "100"
        mgr._file_exists = lambda _path: False

        mock_run = MagicMock()
        mock_run.state.life_cycle_state.value = "TERMINATED"
        mock_ws = MagicMock()
        mock_ws.jobs.get_run.return_value = mock_run

        span = MagicMock()
        with (
            patch.dict("sys.modules", {"databricks": MagicMock(), "databricks.sdk": MagicMock()}),
            patch("databricks.sdk.WorkspaceClient", return_value=mock_ws),
        ):
            mgr._wait_for_blue_ack(span)

        span.set_attribute.assert_any_call("bluegreen.blue_wait_result", "terminated")

    def test_handoff_timeout_resolves_from_spark_conf(self, tmp_path):
        spark_conf = {
            "signal_directory": str(tmp_path),
            "bluegreen.mode": "hot-restart",
            "bluegreen.handoff_timeout_seconds": "42",
        }
        mgr = make_manager(str(tmp_path), spark_conf=spark_conf)
        assert mgr.handoff_timeout_seconds == 42

    def test_kill_blue_on_timeout_resolves_from_spark_conf(self, tmp_path):
        spark_conf = {
            "signal_directory": str(tmp_path),
            "bluegreen.mode": "hot-restart",
            "bluegreen.kill_blue_on_timeout": "true",
        }
        mgr = make_manager(str(tmp_path), spark_conf=spark_conf)
        assert mgr.kill_blue_on_timeout is True

    def test_wait_for_blue_ack_timeout_kills_blue_when_enabled(self, tmp_path):
        mgr = make_manager(str(tmp_path), run_id="green_200")
        mgr._other_run_id = "100"
        mgr.handoff_timeout_seconds = 0.01
        mgr.kill_blue_on_timeout = True
        mgr._file_exists = lambda _path: False

        mock_run = MagicMock()
        mock_run.state.life_cycle_state.value = "RUNNING"
        mock_ws = MagicMock()
        mock_ws.jobs.get_run.return_value = mock_run

        span = MagicMock()
        with (
            patch("time.sleep", return_value=None),
            patch.dict("sys.modules", {"databricks": MagicMock(), "databricks.sdk": MagicMock()}),
            patch("databricks.sdk.WorkspaceClient", return_value=mock_ws),
        ):
            with pytest.raises(RuntimeError, match="Timed out after"):
                mgr._wait_for_blue_ack(span)

        mock_ws.jobs.cancel_run.assert_called_once_with(run_id=100)


class TestBlueShutdownCheckpointPolling:
    """BLUE stop-signal checkpoint polling behavior."""

    def test_graceful_shutdown_polls_checkpoint_before_stop(self, tmp_path):
        from bluegreen import BLUE

        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="blue_100", mode="hot-restart")
        mgr.role = BLUE

        s = make_stream("orders", active=True)
        s.checkpoint_location = str(tmp_path / "cp" / "orders")
        mgr.streams = [s]

        poll_calls = []

        def record_poll(stream):
            poll_calls.append(stream.name)

        mgr._poll_checkpoint_for_new_batch = record_poll
        mgr._graceful_shutdown('{"new_run_id": "green_200"}')
        assert poll_calls == ["orders"]

    def test_checkpoint_poll_detects_new_numeric_file(self, tmp_path):
        from bluegreen import BLUE

        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="blue_100", mode="hot-restart")
        mgr.role = BLUE
        mgr.blue_ack_checkpoint_poll_seconds = 1

        cp = tmp_path / "cp" / "orders"
        (cp / "offsets").mkdir(parents=True)
        (cp / "commits").mkdir(parents=True)
        (cp / "offsets" / "0").write_text("{}")
        (cp / "commits" / "0").write_text("{}")

        s = make_stream("orders", active=True)
        s.checkpoint_location = str(cp)

        call_count = {"n": 0}
        original_markers = mgr._checkpoint_markers

        def markers_with_progress(path):
            call_count["n"] += 1
            if call_count["n"] == 2:
                (cp / "offsets" / "1").write_text("{}")
            return original_markers(path)

        mgr._checkpoint_markers = markers_with_progress
        with patch("time.sleep", return_value=None):
            mgr._poll_checkpoint_for_new_batch(s)


class TestCheckpointIsolation:
    """Checkpoint forking: Blue as-is, Green clones into green dir."""

    def test_blue_unchanged(self, tmp_path):
        """Blue uses checkpoint_location exactly as provided — no mutation."""
        from bluegreen import BLUE

        signal_dir = str(tmp_path / "signals")
        cp = str(tmp_path / "cp" / "orders")
        green_cp = str(tmp_path / "cp_green")
        mgr = make_manager(signal_dir, run_id="run_100", green_checkpoint_base=green_cp)
        mgr.role = BLUE

        s = make_stream("orders")
        s.checkpoint_location = cp
        mgr.streams = [s]

        mgr._isolate_green()

        assert s.checkpoint_location == cp  # untouched

    def test_green_clones_into_green_dir(self, tmp_path):
        """Green clones Blue's checkpoint into the auto-derived green dir (blue-green mode)."""
        from bluegreen import GREEN

        signal_dir = str(tmp_path / "signals")
        blue_cp = tmp_path / "cp" / "orders"
        green_base = str(tmp_path / "cp_green")

        # Simulate Blue's existing checkpoint
        blue_cp.mkdir(parents=True)
        (blue_cp / "offsets").mkdir()
        (blue_cp / "offsets" / "0").write_text('{"kafka":{"topic":{"0":1000}}}')

        mgr = make_manager(
            signal_dir, run_id="run_200", mode="blue-green", green_checkpoint_base=green_base
        )
        mgr.role = GREEN
        mgr._create_shallow_clone = lambda src, tgt: None  # no real Spark

        s = make_stream("orders")
        s.checkpoint_location = str(blue_cp)
        mgr.streams = [s]

        mgr._isolate_green()

        expected = tmp_path / "cp_green" / "orders" / "local_run_200_orders__green"
        assert s.checkpoint_location == str(expected)
        assert expected.exists()
        assert (expected / "offsets" / "0").read_text() == '{"kafka":{"topic":{"0":1000}}}'

    def test_green_no_source_starts_fresh(self, tmp_path):
        """If Blue has no checkpoint yet, Green points at green dir (Spark creates it)."""
        from bluegreen import GREEN

        signal_dir = str(tmp_path / "signals")
        green_base = str(tmp_path / "cp_green")

        mgr = make_manager(
            signal_dir, run_id="run_200", mode="blue-green", green_checkpoint_base=green_base
        )
        mgr.role = GREEN
        mgr._create_shallow_clone = lambda src, tgt: None  # no real Spark

        s = make_stream("orders")
        s.checkpoint_location = str(tmp_path / "cp" / "orders")  # doesn't exist
        mgr.streams = [s]

        mgr._isolate_green()

        expected = str(tmp_path / "cp_green" / "orders" / "local_run_200_orders__green")
        assert s.checkpoint_location == expected
        assert not Path(expected).exists()  # Spark will create it

    def test_green_without_green_base_raises(self, tmp_path):
        """If no green_checkpoint_base is set, _isolate_green raises ValueError (blue-green mode)."""
        from bluegreen import GREEN

        signal_dir = str(tmp_path / "signals")
        mgr = make_manager(signal_dir, run_id="run_200", mode="blue-green")
        mgr.role = GREEN
        mgr.green_checkpoint_base = None

        s = make_stream("orders")
        s.checkpoint_location = str(tmp_path / "cp" / "orders")
        s.green_checkpoint_location = ""
        mgr.streams = [s]

        with pytest.raises(ValueError, match="GREEN requires checkpoint isolation"):
            mgr._isolate_green()

    def test_multiple_streams_green_all_forked(self, tmp_path):
        """Every stream gets its own checkpoint clone via green_checkpoint_base (blue-green mode)."""
        from bluegreen import GREEN

        signal_dir = str(tmp_path / "signals")
        green_base = str(tmp_path / "cp_green")
        mgr = make_manager(
            signal_dir, run_id="run_50", mode="blue-green", green_checkpoint_base=green_base
        )
        mgr.role = GREEN
        mgr._create_shallow_clone = lambda src, tgt: None  # no real Spark

        s1 = make_stream("orders")
        s1.checkpoint_location = str(tmp_path / "cp" / "orders")
        s2 = make_stream("inventory")
        s2.checkpoint_location = str(tmp_path / "cp" / "inventory")
        mgr.streams = [s1, s2]

        mgr._isolate_green()

        assert s1.checkpoint_location.endswith("local_run_50_orders__green")
        assert s2.checkpoint_location.endswith("local_run_50_inventory__green")
        assert "cp_green/orders" in s1.checkpoint_location
        assert "cp_green/inventory" in s2.checkpoint_location

    def test_hot_restart_green_does_not_clone(self, tmp_path):
        """In hot-restart mode, _isolate_green is a no-op — no checkpoint cloning."""
        from bluegreen import GREEN

        signal_dir = str(tmp_path / "signals")
        blue_cp = tmp_path / "cp" / "orders"
        green_base = str(tmp_path / "cp_green")

        blue_cp.mkdir(parents=True)
        (blue_cp / "offsets").mkdir()
        (blue_cp / "offsets" / "0").write_text('{"offset": 42}')

        mgr = make_manager(
            signal_dir, run_id="run_200", mode="hot-restart", green_checkpoint_base=green_base
        )
        mgr.role = GREEN

        s = make_stream("orders")
        s.checkpoint_location = str(blue_cp)
        mgr.streams = [s]

        mgr._isolate_green()

        # Checkpoint should remain unchanged — no clone created
        assert s.checkpoint_location == str(blue_cp)
        green_dir = tmp_path / "cp_green" / "orders"
        assert not green_dir.exists(), "No green checkpoint should be created in hot-restart mode"

    def test_graceful_shutdown_writes_done_marker(self, tmp_path):
        """After graceful shutdown, each checkpoint dir gets a blank _DONE file."""
        from bluegreen import BLUE

        signal_dir = str(tmp_path / "signals")
        mgr = make_manager(signal_dir, run_id="run_100")
        mgr.role = BLUE

        cp1 = tmp_path / "cp" / "orders"
        cp2 = tmp_path / "cp" / "inventory"
        cp1.mkdir(parents=True)
        cp2.mkdir(parents=True)

        s1 = make_stream("orders", active=True)
        s1.checkpoint_location = str(cp1)
        s1.stop = lambda timeout=30: None
        s2 = make_stream("inventory", active=True)
        s2.checkpoint_location = str(cp2)
        s2.stop = lambda timeout=30: None
        mgr.streams = [s1, s2]

        mgr._graceful_shutdown('{"new_run_id": "run_200"}')

        assert (cp1 / "_DONE").exists()
        assert (cp1 / "_DONE").read_text() == ""
        assert (cp2 / "_DONE").exists()
        assert (cp2 / "_DONE").read_text() == ""


# ---------------------------------------------------------------------------
# Mode detection
# ---------------------------------------------------------------------------


class TestModeDetection:
    """_is_blue_green returns True when mode is 'blue-green'."""

    def test_hot_restart_mode(self, tmp_path):
        mgr = make_manager(str(tmp_path), mode="hot-restart")
        assert not mgr._is_blue_green

    def test_blue_green_mode(self, tmp_path):
        mgr = make_manager(str(tmp_path), mode="blue-green")
        assert mgr._is_blue_green

    def test_mode_from_spark_conf(self, tmp_path):
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {
                "signal_directory": str(tmp_path),
                "bluegreen.mode": "blue-green",
            }
        )
        mgr = StreamOperator(spark=spark, run_id="test")  # type: ignore[invalid-argument-type]
        assert mgr.mode == "blue-green"
        assert mgr._is_blue_green

    def test_missing_mode_raises(self, tmp_path):
        from bluegreen import StreamOperator

        spark = MockSparkSession({"signal_directory": str(tmp_path)})
        with pytest.raises(ValueError, match="requires a deployment mode"):
            StreamOperator(spark=spark, run_id="test")  # type: ignore[invalid-argument-type]

    def test_invalid_mode_in_conf_raises(self, tmp_path):
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {
                "signal_directory": str(tmp_path),
                "bluegreen.mode": "invalid",
            }
        )
        with pytest.raises(
            ValueError, match="bluegreen.mode must be 'blue-green' or 'hot-restart'"
        ):
            StreamOperator(spark=spark, run_id="test")  # type: ignore[invalid-argument-type]

    def test_invalid_mode_in_constructor_raises(self, tmp_path):
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {
                "signal_directory": str(tmp_path),
                "bluegreen.mode": "hot-restart",
            }
        )
        with pytest.raises(ValueError, match="mode must be 'blue-green' or 'hot-restart'"):
            StreamOperator(spark=spark, run_id="test", mode="invalid")  # type: ignore[invalid-argument-type]

    def test_constructor_mode_overrides_conf(self, tmp_path):
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {
                "signal_directory": str(tmp_path),
                "bluegreen.mode": "hot-restart",
            }
        )
        mgr = StreamOperator(spark=spark, run_id="test", mode="blue-green")  # type: ignore[invalid-argument-type]
        assert mgr.mode == "blue-green"


class TestPromoteSignalPath:
    """promote_signal_path uses the operator's own run_id."""

    def test_promote_path(self, tmp_path):
        mgr = make_manager(str(tmp_path), run_id="run_42")
        assert mgr.promote_signal_path == f"{tmp_path}/promote_run_42"


class TestBlueGreenDoesNotAutoSignalBlue:
    """In blue-green mode GREEN must NOT signal BLUE on startup."""

    def test_no_stop_file_on_startup(self, tmp_path):
        from bluegreen import GREEN

        signal_dir = str(tmp_path)
        green_cp = str(tmp_path / "cp_green")
        mgr = make_manager(
            signal_dir, run_id="green_200", mode="blue-green", green_checkpoint_base=green_cp
        )
        mgr._resolve_role = lambda: GREEN
        mgr._other_run_id = "100"
        mgr._create_shallow_clone = lambda src, tgt: None

        s = make_stream("orders", active=False)
        s.start = lambda: None
        mgr.add(s)

        mgr.run()

        # BLUE's stop file should NOT exist — GREEN waits for promote
        stop_path = os.path.join(signal_dir, "blue_100")
        assert not os.path.exists(stop_path)

    def test_hot_restart_auto_signals(self, tmp_path):
        """In hot-restart mode, GREEN auto-signals BLUE before starting streams."""
        from bluegreen import GREEN

        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="green_200", mode="hot-restart")
        mgr._resolve_role = lambda: GREEN
        mgr._other_run_id = "100"

        # Pre-create BLUE's ack so _wait_for_blue_ack doesn't block
        blue_ack = os.path.join(signal_dir, "green_100")
        Path(blue_ack).write_text('{"stopped": true}')

        s = make_stream("orders", active=False)
        s.start = lambda: None
        mgr.add(s)

        mgr.run()

        stop_path = os.path.join(signal_dir, "blue_100")
        assert os.path.exists(stop_path)


class TestOutputIsolation:
    """In blue-green mode, _isolate_green swaps output to green tables."""

    def test_green_output_replaces_output(self, tmp_path):
        from bluegreen import GREEN

        signal_dir = str(tmp_path / "signals")
        green_cp = str(tmp_path / "cp_green")
        mgr = make_manager(
            signal_dir, run_id="run_200", mode="blue-green", green_checkpoint_base=green_cp
        )
        mgr.role = GREEN

        s = make_stream("orders")
        s.checkpoint_location = str(tmp_path / "cp" / "orders")
        s.output = "catalog.silver.orders"
        mgr.streams = [s]

        clones = []
        mgr._create_shallow_clone = lambda src, tgt: clones.append((src, tgt))

        mgr._isolate_green()

        expected_green = "catalog.silver.orders_local_run_200__green"
        assert s.output == expected_green
        assert s.green_output == expected_green
        assert clones == [("catalog.silver.orders", expected_green)]
        assert mgr._blue_output_map["orders"] == "catalog.silver.orders"

    def test_blue_output_unchanged(self, tmp_path):
        from bluegreen import BLUE

        signal_dir = str(tmp_path / "signals")
        green_cp = str(tmp_path / "cp_green")
        mgr = make_manager(
            signal_dir, run_id="run_100", mode="blue-green", green_checkpoint_base=green_cp
        )
        mgr.role = BLUE

        s = make_stream("orders")
        s.output = "catalog.silver.orders"
        mgr.streams = [s]

        mgr._isolate_green()

        assert s.output == "catalog.silver.orders"

    def test_non_delta_skips_shallow_clone(self, tmp_path):
        from bluegreen import GREEN

        signal_dir = str(tmp_path / "signals")
        green_cp = str(tmp_path / "cp_green")
        mgr = make_manager(
            signal_dir, run_id="run_200", mode="blue-green", green_checkpoint_base=green_cp
        )
        mgr.role = GREEN

        s = make_stream("events")
        s.checkpoint_location = str(tmp_path / "cp" / "events")
        s.output = "some_topic"
        s.write_format = "kafka"
        mgr.streams = [s]

        clones = []
        mgr._create_shallow_clone = lambda src, tgt: clones.append((src, tgt))

        mgr._isolate_green()

        assert s.output == "some_topic_local_run_200__green"
        assert clones == [], "Shallow clone is only for delta format"

    def test_hot_restart_does_not_isolate_output(self, tmp_path):
        """In hot-restart mode, output stays unchanged (shared sinks)."""
        from bluegreen import GREEN

        signal_dir = str(tmp_path / "signals")
        green_cp = str(tmp_path / "cp_green")
        mgr = make_manager(
            signal_dir, run_id="run_200", mode="hot-restart", green_checkpoint_base=green_cp
        )
        mgr.role = GREEN

        s = make_stream("orders")
        s.checkpoint_location = str(tmp_path / "cp" / "orders")
        s.output = "catalog.silver.orders"
        mgr.streams = [s]

        mgr._isolate_green()

        assert s.output == "catalog.silver.orders"  # unchanged


class TestPromoteFlow:
    """Full promote signal flow: promote file → signal BLUE → write ack."""

    def test_promote_signals_blue_and_writes_ack(self, tmp_path):
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="green_200", poll_seconds=0.02, mode="blue-green")
        mgr.role = "green"
        mgr._other_run_id = "100"

        # Simulate state after _isolate_green: output swapped, blue map populated
        green_orders = "catalog.silver.orders_local_green_200__green"
        green_inv = "catalog.silver.inventory_local_green_200__green"

        blue_orders_cp = "/tmp/blue_cp/orders"
        blue_inv_cp = "/tmp/blue_cp/inventory"

        s1 = make_stream("orders")
        s1.green_output = green_orders
        s1.output = green_orders
        s1.checkpoint_location = "/tmp/green_cp/orders"
        s2 = make_stream("inventory")
        s2.green_output = green_inv
        s2.output = green_inv
        s2.checkpoint_location = "/tmp/green_cp/inventory"
        mgr.add(s1).add(s2)
        mgr._blue_output_map = {
            "orders": "catalog.silver.orders",
            "inventory": "catalog.silver.inventory",
        }
        mgr._blue_checkpoint_map = {
            "orders": blue_orders_cp,
            "inventory": blue_inv_cp,
        }

        # Patch start() so restart after promote re-activates mock queries
        from bluegreen import StructuredStream

        original_start = StructuredStream.start
        _start_called = {"orders": False, "inventory": False}

        def mock_start(self_stream):
            _start_called[self_stream.name] = True
            self_stream._query = MockStreamingQuery(name=self_stream.name, active=True)
            return self_stream._query

        StructuredStream.start = mock_start  # type: ignore[invalid-assignment]

        try:
            # Pre-create BLUE's ack file so _handle_promote doesn't wait
            blue_ack = os.path.join(signal_dir, "green_100")
            Path(blue_ack).write_text('{"stopped": true}')

            def write_promote():
                time.sleep(0.1)
                promote_path = os.path.join(signal_dir, "promote_green_200")
                Path(promote_path).write_text('{"operator": "chris"}')

            def write_stop_for_green():
                """Wait for promote ack, then write a stop signal so the listener exits."""
                for _ in range(400):
                    time.sleep(0.05)
                    ack = os.path.join(signal_dir, "promote_ack_green_200")
                    if os.path.exists(ack):
                        stop = os.path.join(signal_dir, "blue_green_200")
                        Path(stop).write_text('{"new_run_id": "green_300"}')
                        return

            promoter = threading.Thread(target=write_promote)
            stopper = threading.Thread(target=write_stop_for_green)
            promoter.start()
            stopper.start()

            mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
            mgr._listener.start()
            mgr._await_termination()

            promoter.join()
            stopper.join()

            # BLUE's stop signal should exist
            blue_stop = os.path.join(signal_dir, "blue_100")
            assert os.path.exists(blue_stop)
            stop_payload = json.loads(Path(blue_stop).read_text())
            assert stop_payload["new_run_id"] == "green_200"

            # Promote ack should exist with correct blue→green table mappings
            ack_path = os.path.join(signal_dir, "promote_ack_green_200")
            assert os.path.exists(ack_path)
            ack = json.loads(Path(ack_path).read_text())
            assert ack["run_id"] == "green_200"
            assert ack["blue_run_id"] == "100"
            assert ack["promoted"] is True
            assert "orders" in ack["table_mappings"]
            assert "inventory" in ack["table_mappings"]
            assert ack["table_mappings"]["orders"]["blue"] == "catalog.silver.orders"
            assert ack["table_mappings"]["orders"]["green"] == green_orders
            assert ack["table_mappings"]["inventory"]["blue"] == "catalog.silver.inventory"
            assert ack["table_mappings"]["inventory"]["green"] == green_inv

            # Streams should have been swapped to BLUE sinks and restarted
            assert s1.output == "catalog.silver.orders"
            assert s1.checkpoint_location == blue_orders_cp
            assert s2.output == "catalog.silver.inventory"
            assert s2.checkpoint_location == blue_inv_cp
            assert _start_called["orders"]
            assert _start_called["inventory"]
        finally:
            StructuredStream.start = original_start

    def test_promote_idempotent(self, tmp_path):
        """_handle_promote sets _promoted so it only fires once."""
        from bluegreen import StructuredStream

        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="green_200", mode="blue-green")
        mgr.role = "green"
        mgr._other_run_id = "100"

        s = make_stream("orders")
        s.green_output = "catalog.silver.orders_local_green_200__green"
        s.output = "catalog.silver.orders_local_green_200__green"
        s.checkpoint_location = "/tmp/green_cp/orders"
        mgr.add(s)
        mgr._blue_output_map = {"orders": "catalog.silver.orders"}
        mgr._blue_checkpoint_map = {"orders": "/tmp/blue_cp/orders"}

        # Pre-create BLUE ack so wait doesn't block
        Path(os.path.join(signal_dir, "green_100")).write_text('{"stopped": true}')

        # Patch start so restart works
        original_start = StructuredStream.start

        def mock_start(self_s):
            self_s._query = MockStreamingQuery(name=self_s.name, active=True)
            return self_s._query

        StructuredStream.start = mock_start  # type: ignore[invalid-assignment]

        try:
            mgr._handle_promote('{"operator": "chris"}')
            assert mgr._promoted.is_set()

            # Second call — _promoted is already set, but should not raise
            mgr._handle_promote('{"operator": "chris"}')

            # Only one stop file
            blue_stop = os.path.join(signal_dir, "blue_100")
            assert os.path.exists(blue_stop)
        finally:
            StructuredStream.start = original_start


# ---------------------------------------------------------------------------
# on_incompatible parameter
# ---------------------------------------------------------------------------


class TestOnIncompatible:
    """Tests for the on_incompatible parameter in _isolate_green."""

    def test_invalid_value_raises(self, tmp_path):
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {"signal_directory": str(tmp_path), "bluegreen.mode": "hot-restart"}
        )
        with pytest.raises(ValueError, match="on_incompatible must be"):
            StreamOperator(spark=spark, run_id="test", on_incompatible="invalid")  # type: ignore[invalid-argument-type]

    def test_accepts_fresh(self, tmp_path):
        mgr = make_manager(
            str(tmp_path),
            spark_conf={"signal_directory": str(tmp_path), "bluegreen.mode": "hot-restart"},
        )
        assert mgr.on_incompatible == "fresh"  # default

    def test_accepts_fail(self, tmp_path):
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {"signal_directory": str(tmp_path), "bluegreen.mode": "hot-restart"}
        )
        mgr = StreamOperator(spark=spark, run_id="test", on_incompatible="fail")  # type: ignore[invalid-argument-type]
        assert mgr.on_incompatible == "fail"

    def test_accepts_force(self, tmp_path):
        from bluegreen import StreamOperator

        spark = MockSparkSession(
            {"signal_directory": str(tmp_path), "bluegreen.mode": "hot-restart"}
        )
        mgr = StreamOperator(spark=spark, run_id="test", on_incompatible="force")  # type: ignore[invalid-argument-type]
        assert mgr.on_incompatible == "force"

    def test_fresh_copies_offsets_only(self, tmp_path):
        """on_incompatible='fresh' copies offsets but skips state/."""
        from bluegreen import GREEN
        from bluegreen.state_compat import Verdict

        signal_dir = str(tmp_path / "signals")
        blue_cp = tmp_path / "cp" / "orders"
        green_base = str(tmp_path / "cp_green")

        (blue_cp / "offsets").mkdir(parents=True)
        (blue_cp / "offsets" / "0").write_text('{"offset": 100}')
        (blue_cp / "commits").mkdir(parents=True)
        (blue_cp / "commits" / "0").write_text("")
        (blue_cp / "state" / "0" / "0").mkdir(parents=True)
        (blue_cp / "state" / "0" / "0" / "1.delta").write_text("state_data")

        mgr = make_manager(
            signal_dir, run_id="run_200", mode="blue-green", green_checkpoint_base=green_base
        )
        mgr.on_incompatible = "fresh"
        mgr.role = GREEN
        mgr._create_shallow_clone = lambda src, tgt: None

        mock_advice = MagicMock()
        mock_advice.verdict = Verdict.NO_GO
        mock_advice.reasons = ["incompatible state schema"]
        mock_recommender = MagicMock()
        mock_recommender.check.return_value = mock_advice

        s = make_stream("orders")
        s.checkpoint_location = str(blue_cp)
        mgr.streams = [s]

        with patch("bluegreen.state_compat.MigrationRecommender", return_value=mock_recommender):
            mgr._isolate_green()

        green_cp = Path(s.checkpoint_location)
        assert (green_cp / "offsets" / "0").exists()
        assert (green_cp / "commits" / "0").exists()
        assert not (green_cp / "state").exists()

    def test_fail_raises_runtime_error(self, tmp_path):
        """on_incompatible='fail' raises RuntimeError on NO_GO."""
        from bluegreen import GREEN
        from bluegreen.state_compat import Verdict

        signal_dir = str(tmp_path / "signals")
        blue_cp = tmp_path / "cp" / "orders"
        green_base = str(tmp_path / "cp_green")
        (blue_cp / "offsets").mkdir(parents=True)

        mgr = make_manager(
            signal_dir, run_id="run_200", mode="blue-green", green_checkpoint_base=green_base
        )
        mgr.on_incompatible = "fail"
        mgr.role = GREEN
        mgr._create_shallow_clone = lambda src, tgt: None

        mock_advice = MagicMock()
        mock_advice.verdict = Verdict.NO_GO
        mock_advice.reasons = ["state schema changed"]
        mock_recommender = MagicMock()
        mock_recommender.check.return_value = mock_advice

        s = make_stream("orders")
        s.checkpoint_location = str(blue_cp)
        mgr.streams = [s]

        with patch("bluegreen.state_compat.MigrationRecommender", return_value=mock_recommender):
            with pytest.raises(RuntimeError, match="state_migration_blocked"):
                mgr._isolate_green()

    def test_force_copies_everything(self, tmp_path):
        """on_incompatible='force' copies full checkpoint including state/."""
        from bluegreen import GREEN
        from bluegreen.state_compat import Verdict

        signal_dir = str(tmp_path / "signals")
        blue_cp = tmp_path / "cp" / "orders"
        green_base = str(tmp_path / "cp_green")

        (blue_cp / "offsets").mkdir(parents=True)
        (blue_cp / "offsets" / "0").write_text('{"offset": 100}')
        (blue_cp / "state" / "0" / "0").mkdir(parents=True)
        (blue_cp / "state" / "0" / "0" / "1.delta").write_text("state_data")

        mgr = make_manager(
            signal_dir, run_id="run_200", mode="blue-green", green_checkpoint_base=green_base
        )
        mgr.on_incompatible = "force"
        mgr.role = GREEN
        mgr._create_shallow_clone = lambda src, tgt: None

        mock_advice = MagicMock()
        mock_advice.verdict = Verdict.NO_GO
        mock_advice.reasons = ["incompatible"]
        mock_recommender = MagicMock()
        mock_recommender.check.return_value = mock_advice

        s = make_stream("orders")
        s.checkpoint_location = str(blue_cp)
        mgr.streams = [s]

        with patch("bluegreen.state_compat.MigrationRecommender", return_value=mock_recommender):
            mgr._isolate_green()

        green_cp = Path(s.checkpoint_location)
        assert (green_cp / "offsets" / "0").exists()
        assert (green_cp / "state" / "0" / "0" / "1.delta").exists()

    def test_go_verdict_copies_everything(self, tmp_path):
        """When verdict is GO, copies full checkpoint regardless of on_incompatible."""
        from bluegreen import GREEN
        from bluegreen.state_compat import Verdict

        signal_dir = str(tmp_path / "signals")
        blue_cp = tmp_path / "cp" / "orders"
        green_base = str(tmp_path / "cp_green")

        (blue_cp / "offsets").mkdir(parents=True)
        (blue_cp / "offsets" / "0").write_text('{"offset": 100}')
        (blue_cp / "state" / "0" / "0").mkdir(parents=True)
        (blue_cp / "state" / "0" / "0" / "1.delta").write_text("state_data")

        mgr = make_manager(
            signal_dir, run_id="run_200", mode="blue-green", green_checkpoint_base=green_base
        )
        mgr.on_incompatible = "fresh"
        mgr.role = GREEN
        mgr._create_shallow_clone = lambda src, tgt: None

        mock_advice = MagicMock()
        mock_advice.verdict = Verdict.GO
        mock_advice.reasons = ["compatible"]
        mock_recommender = MagicMock()
        mock_recommender.check.return_value = mock_advice

        s = make_stream("orders")
        s.checkpoint_location = str(blue_cp)
        mgr.streams = [s]

        with patch("bluegreen.state_compat.MigrationRecommender", return_value=mock_recommender):
            mgr._isolate_green()

        green_cp = Path(s.checkpoint_location)
        assert (green_cp / "offsets" / "0").exists()
        assert (green_cp / "state" / "0" / "0" / "1.delta").exists()


# ---------------------------------------------------------------------------
# _copy_offsets_only
# ---------------------------------------------------------------------------


class TestCopyOffsetsOnly:
    """Tests for the offsets-only checkpoint copy (used by on_incompatible='fresh')."""

    def test_copies_offsets_and_commits(self, tmp_path):
        """Copies offsets/ and commits/ but not state/."""
        src = tmp_path / "src_cp"
        (src / "offsets").mkdir(parents=True)
        (src / "offsets" / "0").write_text("offset_0")
        (src / "offsets" / "1").write_text("offset_1")
        (src / "commits").mkdir(parents=True)
        (src / "commits" / "0").write_text("commit_0")
        (src / "sources").mkdir(parents=True)
        (src / "sources" / "0").write_text("source_0")
        (src / "metadata").write_text("meta")
        (src / "state" / "0" / "0").mkdir(parents=True)
        (src / "state" / "0" / "0" / "1.delta").write_text("state")

        dest = tmp_path / "dest_cp"
        mgr = make_manager(str(tmp_path / "signals"), run_id="r")
        mgr._copy_offsets_only(str(src), str(dest))

        assert (dest / "offsets" / "0").read_text() == "offset_0"
        assert (dest / "offsets" / "1").read_text() == "offset_1"
        assert (dest / "commits" / "0").read_text() == "commit_0"
        assert (dest / "sources" / "0").read_text() == "source_0"
        assert (dest / "metadata").read_text() == "meta"
        assert not (dest / "state").exists()

    def test_copies_metadata_crc(self, tmp_path):
        """Copies .metadata.crc files."""
        src = tmp_path / "src_cp"
        (src / "offsets").mkdir(parents=True)
        (src / ".metadata.crc").write_text("crc")

        dest = tmp_path / "dest_cp"
        mgr = make_manager(str(tmp_path / "signals"), run_id="r")
        mgr._copy_offsets_only(str(src), str(dest))

        assert (dest / ".metadata.crc").read_text() == "crc"

    def test_overwrites_existing_dest(self, tmp_path):
        """Clears existing dest before copying."""
        src = tmp_path / "src_cp"
        (src / "offsets").mkdir(parents=True)
        (src / "offsets" / "0").write_text("new")

        dest = tmp_path / "dest_cp"
        dest.mkdir(parents=True)
        (dest / "stale_file").write_text("old")

        mgr = make_manager(str(tmp_path / "signals"), run_id="r")
        mgr._copy_offsets_only(str(src), str(dest))

        assert (dest / "offsets" / "0").read_text() == "new"
        assert not (dest / "stale_file").exists()

    def test_empty_source_copies_nothing(self, tmp_path):
        """If source has no recognized entries, nothing is copied."""
        src = tmp_path / "src_cp"
        src.mkdir()
        (src / "unknown_dir").mkdir()
        dest = tmp_path / "dest_cp"

        mgr = make_manager(str(tmp_path / "signals"), run_id="r")
        mgr._copy_offsets_only(str(src), str(dest))

        # dest was created (rmtree + mkdir) but should have no recognized subdirs
        assert dest.exists()
        assert not (dest / "offsets").exists()
        assert not (dest / "state").exists()


# ---------------------------------------------------------------------------
# sink_fn / green_sink_fn tests
# ---------------------------------------------------------------------------


def _make_mock_df():
    """Create a MagicMock DataFrame whose writeStream chain returns MagicMocks."""
    df = MagicMock()
    df.sparkSession = MockSparkSession()
    return df


class TestSinkFn:
    """Tests for the sink_fn custom sink escape hatch."""

    def test_sink_fn_called_on_start(self):
        """sink_fn receives the DataStreamWriter and its return is used as _query."""
        from bluegreen import StructuredStream

        mock_query = MockStreamingQuery(name="custom")
        sink = MagicMock(return_value=mock_query)
        df = _make_mock_df()

        s = StructuredStream(
            name="custom_sink",
            stream=df,
            checkpoint_location="/tmp/cp",
            sink_fn=sink,
        )
        result = s.start()

        sink.assert_called_once()
        assert result is mock_query
        assert s._query is mock_query

    def test_sink_fn_receives_writer_with_checkpoint_and_trigger(self):
        """The writer passed to sink_fn should have queryName, checkpoint, trigger set."""
        from bluegreen import StructuredStream

        captured = {}

        def capture_sink(writer):
            captured["writer"] = writer
            return MockStreamingQuery()

        df = _make_mock_df()
        s = StructuredStream(
            name="kafka_pipe",
            stream=df,
            checkpoint_location="/tmp/cp",
            sink_fn=capture_sink,
        )
        s.start()

        # The writer should be the result of chaining queryName -> option -> trigger
        # on the mock's writeStream.  Verify the chain was called.
        ws = df.writeStream
        ws.queryName.assert_called_once_with("kafka_pipe")

    def test_sink_fn_does_not_apply_format_or_output_mode(self):
        """When sink_fn is set, format/outputMode/write_options are NOT pre-applied."""
        from bluegreen import StructuredStream

        df = _make_mock_df()
        s = StructuredStream(
            name="test",
            stream=df,
            checkpoint_location="/tmp/cp",
            write_format="delta",
            output_mode="complete",
            write_options={"maxFilesPerTrigger": "100"},
            sink_fn=lambda w: MockStreamingQuery(),
        )
        s.start()

        # The chain should be: writeStream.queryName().option().trigger()
        # Then sink_fn is called.  outputMode / format / options should NOT
        # appear in the chain before sink_fn.
        chain = df.writeStream.queryName.return_value
        writer = chain.option.return_value.trigger.return_value
        # outputMode should never have been called on the chain
        writer.outputMode.assert_not_called()
        writer.format.assert_not_called()

    def test_output_not_required_when_sink_fn_set(self):
        """output can be omitted when sink_fn is provided."""
        from bluegreen import StructuredStream

        df = _make_mock_df()
        s = StructuredStream(
            name="test",
            stream=df,
            checkpoint_location="/tmp/cp",
            sink_fn=lambda w: MockStreamingQuery(),
        )
        assert s.output == ""

    def test_validation_requires_output_or_sink_fn(self):
        """StructuredStream raises if neither output nor sink_fn is given."""
        from bluegreen import StructuredStream

        with pytest.raises(ValueError, match="'output'.*'sink_fn'"):
            StructuredStream(
                name="bad",
                stream=MagicMock(),
                checkpoint_location="/tmp/cp",
            )

    def test_output_is_table_false_when_output_empty(self):
        """_output_is_table returns False when output is empty string."""
        from bluegreen import StructuredStream

        df = _make_mock_df()
        s = StructuredStream(
            name="test",
            stream=df,
            checkpoint_location="/tmp/cp",
            sink_fn=lambda w: MockStreamingQuery(),
        )
        assert s._output_is_table is False

    def test_existing_table_output_still_works(self):
        """Backwards compat: output with a UC table name still detects as table."""
        from bluegreen import StructuredStream

        df = _make_mock_df()
        s = StructuredStream(
            name="test",
            stream=df,
            checkpoint_location="/tmp/cp",
            output="catalog.schema.table",
        )
        assert s._output_is_table is True

    def test_existing_path_output_still_works(self):
        """Backwards compat: output with a path still detects as non-table."""
        from bluegreen import StructuredStream

        df = _make_mock_df()
        s = StructuredStream(
            name="test",
            stream=df,
            checkpoint_location="/tmp/cp",
            output="/mnt/data/output",
        )
        assert s._output_is_table is False


class TestGreenSinkFn:
    """Tests for green_sink_fn swapping in blue-green mode."""

    def test_green_sink_fn_swapped_in_isolate_green(self, tmp_path):
        """In blue-green mode, _isolate_green swaps sink_fn -> green_sink_fn."""
        from bluegreen import StructuredStream

        blue_sink = MagicMock(return_value=MockStreamingQuery())
        green_sink = MagicMock(return_value=MockStreamingQuery())
        df = _make_mock_df()

        s = StructuredStream(
            name="kafka_pipe",
            stream=df,
            checkpoint_location=str(tmp_path / "cp"),
            sink_fn=blue_sink,
            green_sink_fn=green_sink,
        )

        mgr = make_manager(
            str(tmp_path / "signals"),
            mode="blue-green",
            green_checkpoint_base=str(tmp_path / "green_cp"),
        )
        mgr.streams = [s]
        from bluegreen import GREEN

        mgr.role = GREEN
        mgr._other_run_id = "blue_run_42"

        mgr._isolate_green()

        # After isolation, sink_fn should have been swapped to green_sink_fn
        assert s.sink_fn is green_sink

    def test_green_sink_fn_not_swapped_in_hot_restart(self, tmp_path):
        """In hot-restart mode, green_sink_fn is not swapped."""
        from bluegreen import GREEN, StructuredStream

        blue_sink = MagicMock(return_value=MockStreamingQuery())
        green_sink = MagicMock(return_value=MockStreamingQuery())
        df = _make_mock_df()

        s = StructuredStream(
            name="kafka_pipe",
            stream=df,
            checkpoint_location=str(tmp_path / "cp"),
            sink_fn=blue_sink,
            green_sink_fn=green_sink,
        )

        mgr = make_manager(
            str(tmp_path / "signals"),
            mode="hot-restart",
            green_checkpoint_base=str(tmp_path / "green_cp"),
        )
        mgr.streams = [s]
        mgr.role = GREEN
        mgr._other_run_id = "blue_run_42"

        mgr._isolate_green()

        # hot-restart does not swap sink_fn
        assert s.sink_fn is blue_sink

    def test_shallow_clone_skipped_when_sink_fn_set(self, tmp_path):
        """In blue-green mode, shallow clone is skipped for sink_fn streams."""
        from bluegreen import GREEN, StructuredStream

        df = _make_mock_df()
        s = StructuredStream(
            name="custom",
            stream=df,
            checkpoint_location=str(tmp_path / "cp"),
            output="catalog.schema.table",
            sink_fn=lambda w: MockStreamingQuery(),
            green_sink_fn=lambda w: MockStreamingQuery(),
        )

        mgr = make_manager(
            str(tmp_path / "signals"),
            mode="blue-green",
            green_checkpoint_base=str(tmp_path / "green_cp"),
        )
        mgr.streams = [s]
        mgr.role = GREEN
        mgr._other_run_id = "blue_run_42"

        # Patch _create_shallow_clone — it should NOT be called
        with patch.object(mgr, "_create_shallow_clone") as mock_clone:
            mgr._isolate_green()
            mock_clone.assert_not_called()

    def test_apply_green_defaults_skips_empty_output(self, tmp_path):
        """_apply_green_defaults does not derive green_output when output is empty."""
        from bluegreen import StructuredStream

        df = _make_mock_df()
        s = StructuredStream(
            name="custom",
            stream=df,
            checkpoint_location=str(tmp_path / "cp"),
            sink_fn=lambda w: MockStreamingQuery(),
        )

        mgr = make_manager(
            str(tmp_path / "signals"),
            mode="blue-green",
            green_checkpoint_base=str(tmp_path / "green_cp"),
        )
        mgr.streams = [s]

        mgr._apply_green_defaults()

        # green_output should remain empty — no auto-derivation from empty output
        assert s.green_output == ""
