"""
Tests derived from BlueGreen.tla safety and liveness properties.

Each test class maps to a named invariant or temporal property in the TLA+
specification.  Where the existing unit tests exercise individual methods,
these tests verify *protocol-level* guarantees — ordering, mutual exclusion,
and multi-cycle correctness.

TLA+ safety invariants tested:
  - DeadNotWriting
  - CheckpointBeforeStream
  - BlueStopsOnlyWithSignal
  - AckBeforeSoleWriter
  - NoOrphanedStop

TLA+ liveness properties tested:
  - CutoverEventuallyCompletes  (dual-instance end-to-end)
  - BlueEventuallyStops
  - GreenEventuallySoleWriter   (via consecutive cutovers)

Additional protocol edge cases:
  - Stale signal for wrong run_id is ignored
  - Dual-instance concurrent cutover with shared signal directory
"""

import json
import os
import threading
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# ---------------------------------------------------------------------------
# Shared mocks (duplicated from test_operator for independence)
# ---------------------------------------------------------------------------


class MockSparkConf:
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


class MockStreamingQuery:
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


def make_stream(
    name, active=True, checkpoint_location="/tmp/fake_cp", green_checkpoint_location=""
):
    from bluegreen import StructuredStream

    s = StructuredStream(
        name=name,
        stream=MagicMock(),
        checkpoint_location=checkpoint_location,
        output="/tmp/fake_output",
        green_checkpoint_location=green_checkpoint_location,
    )
    s._query = MockStreamingQuery(name=name, active=active)  # type: ignore[invalid-assignment]
    return s


def make_manager(signal_dir, run_id="test_run", poll_seconds=0.05, max_listener_failures=10):
    from bluegreen import StreamOperator

    spark = MockSparkSession(
        {
            "signal_directory": signal_dir,
            "bluegreen.mode": "hot-restart",
        }
    )
    mgr = StreamOperator(
        spark=spark,  # type: ignore[invalid-argument-type]
        run_id=run_id,
        poll_seconds=poll_seconds,
        max_listener_failures=max_listener_failures,
    )
    mgr._dbutils = None  # force local filesystem in tests
    return mgr


# ===========================================================================
# Safety: DeadNotWriting
#   (blueState = "stopped") => (writers ⊆ {"green"})
# ===========================================================================


class TestDeadNotWriting:
    """After BLUE shuts down, it must not remain in the set of active writers."""

    def test_blue_removed_from_writers_after_shutdown(self, tmp_path):
        """
        Simulate the overlap period (both streaming), then signal BLUE.
        After BLUE's graceful shutdown, only GREEN's streams should be active.
        """
        signal_dir = str(tmp_path)

        blue = make_manager(signal_dir, run_id="blue_1", poll_seconds=0.02)
        blue.role = "blue"
        blue_s1 = make_stream("orders")
        blue_s2 = make_stream("inventory")
        blue.add(blue_s1).add(blue_s2)

        # Both blue streams are "writing" (active)
        assert blue_s1.is_active and blue_s2.is_active

        # GREEN is also streaming (separate operator, same signal dir)
        green = make_manager(signal_dir, run_id="green_2", poll_seconds=0.02)
        green.role = "green"
        green_s1 = make_stream("orders")
        green.add(green_s1)

        # GREEN signals BLUE to stop
        stop_path = os.path.join(signal_dir, "blue_blue_1")
        Path(stop_path).parent.mkdir(parents=True, exist_ok=True)
        Path(stop_path).write_text(json.dumps({"new_run_id": "green_2"}))

        # BLUE detects signal and shuts down
        blue._listener = threading.Thread(target=blue._signal_listener, daemon=True)
        blue._listener.start()
        blue._await_termination()

        # TLA+ invariant: after blue stopped, only green should be active
        assert not blue_s1.is_active, "BLUE stream should be stopped"
        assert not blue_s2.is_active, "BLUE stream should be stopped"
        assert green_s1.is_active, "GREEN stream should still be active"

    def test_no_active_blue_streams_after_graceful_shutdown(self, tmp_path):
        """_graceful_shutdown stops every stream — none remain active."""
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="run_1")
        mgr.role = "blue"

        streams = [make_stream(f"s{i}") for i in range(5)]
        for s in streams:
            mgr.add(s)

        mgr._graceful_shutdown('{"new_run_id": "run_2"}')

        for s in streams:
            assert not s.is_active, f"{s.name} should be inactive after shutdown"


# ===========================================================================
# Safety: CheckpointBeforeStream
#   (greenState = "streaming") => greenCheckpoint
# ===========================================================================


class TestCheckpointBeforeStream:
    """GREEN must acquire checkpoint access before starting any streams.

    In blue-green mode, this means cloning checkpoints.
    In hot-restart mode, this means BLUE has stopped and released the checkpoint.
    """

    def test_isolate_called_before_start_in_blue_green(self, tmp_path):
        """
        Instrument run() to verify _isolate_green is called
        before any stream's start() in blue-green mode.
        """
        from bluegreen import GREEN, StreamOperator

        signal_dir = str(tmp_path)
        spark = MockSparkSession(
            {
                "signal_directory": signal_dir,
                "bluegreen.mode": "blue-green",
            }
        )
        mgr = StreamOperator(
            spark=spark,  # type: ignore[invalid-argument-type]
            run_id="green_1",
            poll_seconds=0.05,
            max_listener_failures=10,
        )
        mgr._dbutils = None
        mgr._resolve_role = lambda: GREEN
        mgr.green_checkpoint_base = str(tmp_path / "green_cp")
        mgr._create_shallow_clone = lambda src, tgt: None

        call_order = []

        original_isolate = mgr._isolate_green

        def recording_isolate():
            call_order.append("isolate_green")
            original_isolate()

        mgr._isolate_green = recording_isolate

        s = make_stream("orders", active=False)

        def recording_start():
            call_order.append(f"start_{s.name}")
            return None

        s.start = recording_start

        mgr.add(s)
        mgr.run()

        assert "isolate_green" in call_order
        assert f"start_{s.name}" in call_order
        assert call_order.index("isolate_green") < call_order.index(f"start_{s.name}"), (
            "Green isolation must happen before stream start"
        )

    def test_hot_restart_signals_blue_before_start(self, tmp_path):
        """
        In hot-restart mode, GREEN must signal BLUE and wait for ack
        before starting streams (checkpoint acquired by BLUE stopping).
        """
        from bluegreen import GREEN

        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="green_1")
        mgr._resolve_role = lambda: GREEN
        mgr._other_run_id = "blue_1"

        # Pre-create BLUE's ack so wait doesn't block
        blue_ack = os.path.join(signal_dir, "green_blue_1")
        Path(blue_ack).write_text('{"stopped": true}')

        call_order = []

        original_handoff = mgr._hot_restart_handoff

        def recording_handoff():
            call_order.append("handoff")
            original_handoff()

        mgr._hot_restart_handoff = recording_handoff

        s = make_stream("orders", active=False)

        def recording_start():
            call_order.append(f"start_{s.name}")
            return None

        s.start = recording_start

        mgr.add(s)
        mgr.run()

        assert "handoff" in call_order
        assert f"start_{s.name}" in call_order
        assert call_order.index("handoff") < call_order.index(f"start_{s.name}"), (
            "Hot-restart handoff (signal+wait) must happen before stream start"
        )

    def test_green_checkpoint_actually_exists_before_start(self, tmp_path):
        """
        For a blue-green GREEN run with an existing BLUE checkpoint, the cloned
        checkpoint directory must exist on disk before start() is called.
        """
        from bluegreen import GREEN, StreamOperator

        signal_dir = str(tmp_path / "signals")
        blue_cp = tmp_path / "cp" / "orders"
        green_base = tmp_path / "cp_green" / "orders"
        blue_cp.mkdir(parents=True)
        (blue_cp / "offsets").mkdir()
        (blue_cp / "offsets" / "0").write_text('{"offset": 42}')

        spark = MockSparkSession(
            {
                "signal_directory": str(signal_dir),
                "bluegreen.mode": "blue-green",
            }
        )
        mgr = StreamOperator(
            spark=spark,  # type: ignore[invalid-argument-type]
            run_id="green_1",
            poll_seconds=0.05,
            max_listener_failures=10,
        )
        mgr._dbutils = None
        mgr._resolve_role = lambda: GREEN
        mgr._create_shallow_clone = lambda src, tgt: None

        s = make_stream(
            "orders",
            active=False,
            checkpoint_location=str(blue_cp),
            green_checkpoint_location=str(green_base),
        )

        checkpoint_existed_at_start = []

        def recording_start():
            checkpoint_existed_at_start.append(Path(s.checkpoint_location).exists())
            return None

        s.start = recording_start

        mgr.add(s)
        mgr.run()

        assert checkpoint_existed_at_start == [True], (
            "Cloned checkpoint must exist on disk when start() is called"
        )


# ===========================================================================
# Safety: BlueStopsOnlyWithSignal
#   (blueState ∈ {"stopping", "stopped"}) => stopSignal
# ===========================================================================


class TestBlueStopsOnlyWithSignal:
    """BLUE must not shut down unless a stop signal file exists."""

    def test_blue_stays_streaming_without_signal(self, tmp_path):
        """
        With no signal file, BLUE's listener keeps polling and streams
        remain active until we manually stop.
        """
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="blue_1", poll_seconds=0.02)
        mgr.role = "blue"

        s = make_stream("orders")
        mgr.add(s)

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()

        # Let the listener poll several cycles without a signal
        time.sleep(0.15)

        assert s.is_active, "BLUE streams must stay active without a signal"
        assert not mgr._shutdown.is_set(), "Shutdown must not be triggered"

        # Clean up: kill the listener
        mgr._shutdown.set()
        mgr._listener.join(timeout=2)

    def test_graceful_shutdown_always_writes_ack(self, tmp_path):
        """
        When _graceful_shutdown is invoked (signal received), it must
        write the ack signal file — confirming the signal existed.
        """
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="blue_1")
        mgr.role = "blue"

        s = make_stream("s1")
        mgr.add(s)

        mgr._graceful_shutdown('{"new_run_id": "green_2"}')

        ack_path = os.path.join(signal_dir, "green_blue_1")
        assert os.path.exists(ack_path), "Ack signal must be written on shutdown"


# ===========================================================================
# Safety: AckBeforeSoleWriter
#   (checkpoint = "green") => ackSignal
# ===========================================================================


class TestAckBeforeSoleWriter:
    """BLUE's ack must be on disk before the shutdown event is set."""

    def test_ack_written_before_shutdown_event(self, tmp_path):
        """
        Instrument _graceful_shutdown to verify the ack file is written
        before the _shutdown event is set (which lets GREEN proceed).
        """
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="blue_1")
        mgr.role = "blue"

        s = make_stream("s1")
        mgr.add(s)

        ack_existed_before_shutdown = []

        original_set = mgr._shutdown.set

        def recording_set():
            ack_path = os.path.join(signal_dir, "green_blue_1")
            ack_existed_before_shutdown.append(os.path.exists(ack_path))
            original_set()

        mgr._shutdown.set = recording_set

        mgr._graceful_shutdown('{"new_run_id": "green_2"}')

        assert ack_existed_before_shutdown == [True], (
            "Ack file must exist before shutdown event is set"
        )

    def test_ack_payload_contains_all_stopped_streams(self, tmp_path):
        """Ack payload must list every stream that was active at signal time."""
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="blue_1")
        mgr.role = "blue"

        s1 = make_stream("orders", active=True)
        s2 = make_stream("inventory", active=True)
        s3 = make_stream("sessions", active=False)  # already dead
        mgr.add(s1).add(s2).add(s3)

        mgr._graceful_shutdown('{"new_run_id": "green_2"}')

        ack_path = os.path.join(signal_dir, "green_blue_1")
        payload = json.loads(Path(ack_path).read_text())
        assert set(payload["stopped_streams"]) == {"orders", "inventory"}
        assert "sessions" not in payload["stopped_streams"]


# ===========================================================================
# Safety: NoOrphanedStop
#   ~(blueState = "stopped" ∧ greenState = "idle" ∧ cutoverCount = 0)
# ===========================================================================


class TestNoOrphanedStop:
    """BLUE cannot reach 'stopped' without a GREEN having driven the cutover."""

    def test_blue_without_signal_never_enters_stopped(self, tmp_path):
        """
        Without a signal file, _signal_listener never calls
        _graceful_shutdown — so BLUE can only exit via stream death
        or listener failure, never via the 'stopped' (ack-written) path.
        """
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="blue_1", poll_seconds=0.02)
        mgr.role = "blue"

        s = make_stream("orders", active=True)
        mgr.add(s)

        # Let listener run briefly with no signal
        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        time.sleep(0.1)

        # No ack file should exist (BLUE never went through graceful shutdown)
        ack_path = os.path.join(signal_dir, "green_blue_1")
        assert not os.path.exists(ack_path), (
            "BLUE must not write ack without receiving a stop signal"
        )

        mgr._shutdown.set()
        mgr._listener.join(timeout=2)


# ===========================================================================
# Liveness: CutoverEventuallyCompletes + dual-instance handshake
#   (greenState = "starting") ~> (blueState = "stopped")
# ===========================================================================


class TestDualInstanceCutover:
    """
    Run BLUE and GREEN managers concurrently with a shared signal directory.

    Hot-restart protocol:
      GreenStart → GreenSignalBlue → BlueDetectStop → BlueShutdown (ack) →
      GreenStream → GreenBecomeSoleWriter

    GREEN uses BLUE's checkpoint directly — no clone.
    """

    def test_full_protocol_hot_restart(self, tmp_path):
        """Two independent StreamOperators execute the hot-restart handshake.
        GREEN signals BLUE, waits for ack, then starts streaming on BLUE's checkpoint."""
        from bluegreen import BLUE, GREEN

        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)

        blue_cp = tmp_path / "cp" / "orders"
        blue_cp.mkdir(parents=True)
        (blue_cp / "offsets").mkdir()
        (blue_cp / "offsets" / "0").write_text('{"offset": 500}')

        # -- BLUE operator (incumbent) --
        blue = make_manager(signal_dir, run_id="run_100", poll_seconds=0.02)
        blue.role = BLUE
        blue_stream = make_stream("orders", checkpoint_location=str(blue_cp))
        blue.add(blue_stream)

        # -- GREEN operator (replacement) --
        green = make_manager(signal_dir, run_id="run_200", poll_seconds=0.02)
        green.role = GREEN
        green._other_run_id = "run_100"

        green_stream = make_stream(
            "orders",
            active=False,
            checkpoint_location=str(blue_cp),
        )
        green_stream.start = lambda: None
        green.add(green_stream)

        # GREEN does NOT clone in hot-restart mode
        green._isolate_green()
        assert green_stream.checkpoint_location == str(blue_cp), (
            "Hot-restart GREEN uses BLUE's checkpoint directly"
        )

        # GREEN signals BLUE (writes stop file for run_100)
        stop_path = os.path.join(signal_dir, "blue_run_100")
        green._write_file(
            stop_path, json.dumps({"new_run_id": "run_200", "timestamp": time.time()})
        )

        # BLUE detects signal, shuts down, writes ack
        blue._listener = threading.Thread(target=blue._signal_listener, daemon=True)
        blue._listener.start()
        blue._await_termination()

        assert not blue_stream.is_active, "BLUE must have stopped"

        # BLUE's ack must exist
        ack_path = os.path.join(signal_dir, "green_run_100")
        assert os.path.exists(ack_path), "BLUE must write ack after shutdown"

        ack = json.loads(Path(ack_path).read_text())
        assert ack["stopped_streams"] == ["orders"]
        assert ack["run_id"] == "run_100"

        # _DONE marker in BLUE's checkpoint
        assert (blue_cp / "_DONE").exists()

        # GREEN can now stream from BLUE's checkpoint — no green clone directory
        green_clone_dir = tmp_path / "cp_green"
        assert not green_clone_dir.exists(), "No green checkpoint clone should exist"

    def test_green_ack_contains_blue_signal_payload(self, tmp_path):
        """
        BLUE's ack must echo back the signal payload GREEN sent,
        so GREEN can correlate the acknowledgement.
        """
        signal_dir = str(tmp_path)
        blue = make_manager(signal_dir, run_id="blue_50", poll_seconds=0.02)
        blue.role = "blue"

        s = make_stream("orders")
        blue.add(s)

        # GREEN's signal payload
        signal_payload = json.dumps({"new_run_id": "green_51", "timestamp": 1234567890.0})
        stop_path = os.path.join(signal_dir, "blue_blue_50")
        Path(stop_path).write_text(signal_payload)

        blue._listener = threading.Thread(target=blue._signal_listener, daemon=True)
        blue._listener.start()
        blue._await_termination()

        ack_path = os.path.join(signal_dir, "green_blue_50")
        ack = json.loads(Path(ack_path).read_text())
        # Payload may be stored as raw string or parsed dict — verify content
        got = ack["signal_payload"]
        if isinstance(got, str):
            got = json.loads(got)
        assert got["new_run_id"] == "green_51"
        assert got["timestamp"] == 1234567890.0


# ===========================================================================
# Edge case: stale signal for a different run_id
# ===========================================================================


class TestStaleSignalIgnored:
    """A signal file targeting a different run_id must not trigger shutdown."""

    def test_signal_for_other_run_does_not_stop_blue(self, tmp_path):
        """
        Write a signal file for run_id=old_999 into the signal dir.
        BLUE with run_id=blue_1 must ignore it.
        """
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="blue_1", poll_seconds=0.02)
        mgr.role = "blue"

        s = make_stream("orders")
        mgr.add(s)

        # Stale signal for a *different* run
        stale_path = os.path.join(signal_dir, "blue_old_999")
        Path(stale_path).write_text('{"leftover": true}')

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()

        time.sleep(0.15)

        assert s.is_active, "BLUE must ignore signals for other run IDs"
        assert not mgr._shutdown.is_set()

        mgr._shutdown.set()
        mgr._listener.join(timeout=2)


# ===========================================================================
# Liveness: consecutive cutovers (CutoverComplete → reset → repeat)
# ===========================================================================


class TestConsecutiveCutovers:
    """
    TLA+ CutoverComplete resets GREEN→BLUE for the next cycle.
    Verify two full cutover cycles execute cleanly.
    """

    def test_two_cutovers_same_signal_dir(self, tmp_path):
        """
        Cycle 1: BLUE=run_1, GREEN=run_2 → cutover → run_2 becomes BLUE.
        Cycle 2: BLUE=run_2, GREEN=run_3 → cutover → run_3 becomes BLUE.
        Both cycles use the same signal directory.
        """
        signal_dir = str(tmp_path)

        for cycle, (blue_id, green_id) in enumerate(
            [
                ("run_1", "run_2"),
                ("run_2", "run_3"),
            ],
            start=1,
        ):
            blue = make_manager(signal_dir, run_id=blue_id, poll_seconds=0.02)
            blue.role = "blue"
            blue_s = make_stream(f"orders_cycle{cycle}")
            blue.add(blue_s)

            # GREEN signals BLUE
            stop_path = os.path.join(signal_dir, f"blue_{blue_id}")
            Path(stop_path).write_text(json.dumps({"new_run_id": green_id}))

            blue._listener = threading.Thread(target=blue._signal_listener, daemon=True)
            blue._listener.start()
            blue._await_termination()

            assert not blue_s.is_active, f"Cycle {cycle}: BLUE must stop"
            ack_path = os.path.join(signal_dir, f"green_{blue_id}")
            assert os.path.exists(ack_path), f"Cycle {cycle}: ack must exist"

            ack = json.loads(Path(ack_path).read_text())
            assert ack["run_id"] == blue_id
            assert ack["stopped_streams"] == [f"orders_cycle{cycle}"]


# ===========================================================================
# Edge case: listener failure during overlap still stops BLUE streams
# ===========================================================================


class TestListenerFailureDuringOverlap:
    """
    If the signal listener dies (max failures), _await_termination must
    still stop all streams before raising — preventing zombie writers.
    """

    def test_streams_stopped_even_on_listener_failure(self, tmp_path):
        """
        Persistent listener errors → RuntimeError, but all streams must
        be stopped (no orphaned writers).
        """
        signal_dir = str(tmp_path)
        mgr = make_manager(signal_dir, run_id="blue_1", poll_seconds=0.01, max_listener_failures=3)
        mgr.role = "blue"

        s1 = make_stream("orders")
        s2 = make_stream("inventory")
        mgr.add(s1).add(s2)

        def always_fail(path):
            raise OSError("DBFS unavailable")

        mgr._file_exists = always_fail

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()

        with pytest.raises(RuntimeError, match="Signal listener died"):
            mgr._await_termination()

        # TLA+ DeadNotWriting: even on failure, no orphaned writers
        assert not s1.is_active, "Streams must be stopped on listener failure"
        assert not s2.is_active, "Streams must be stopped on listener failure"
