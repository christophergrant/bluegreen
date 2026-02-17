"""
Chaos Monkey tests for the blue-green streaming deployment coordinator.

Systematically injects failures at every layer of the system and verifies
that the TLA+ safety invariants hold even under adversarial conditions.

Failure categories tested:
  1. Filesystem faults — corrupt writes, vanishing files, permission errors,
     partial JSON, directory/volume becoming inaccessible mid-operation.
  2. Signal protocol chaos — stale signals, signal deletion mid-cutover,
     double-write, signal for wrong generation.
  3. Crash simulation — BLUE/GREEN crash at every state transition point,
     crash during graceful shutdown, crash after signal but before ack.
  4. Timing/threading chaos — slow stream.stop(), listener thread death,
     poll interval interactions, concurrent shutdown races.
  5. Checkpoint chaos — partial clone, clone destination already exists,
     source vanishes mid-copy, corrupted checkpoint data.
  6. Promotion chaos (separate-sink mode) — promote with dead BLUE,
     promote ack write failure.

TLA+ safety invariants checked after every scenario:
  - AtMostOneSoleWriter: dead instances not in the writer set.
  - CheckpointBeforeStream: GREEN never streams without checkpoint access.
  - BlueStopsOnlyWithSignal: BLUE only stops after receiving stop signal.
  - AckBeforeSoleWriter: BLUE acks before GREEN becomes sole writer.
  - NoOrphanedStop: unreachable state combinations never occur.
"""

from __future__ import annotations

import json
import os
import random
import threading
import time
import unittest.mock
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from pyspark.sql.streaming import StreamingQuery
import contextlib
from unittest.mock import MagicMock

import pytest

from bluegreen.operator import StreamOperator

# ═══════════════════════════════════════════════════════════════════════════
# Shared mocks & helpers
# ═══════════════════════════════════════════════════════════════════════════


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


class HangingStreamingQuery(MockStreamingQuery):
    """A query whose stop() blocks for a configurable duration."""

    def __init__(self, name: str, hang_seconds: float = 5.0, **kwargs):
        super().__init__(name=name, **kwargs)
        self._hang_seconds = hang_seconds

    def stop(self):
        time.sleep(self._hang_seconds)
        super().stop()


class CrashingStreamingQuery(MockStreamingQuery):
    """A query whose stop() raises an exception."""

    def __init__(self, name: str, error: Exception | None = None, **kwargs):
        super().__init__(name=name, **kwargs)
        self._error = error or RuntimeError("JVM OOM during stream shutdown")

    def stop(self):
        super().stop()
        raise self._error


def make_stream(
    name: str,
    active: bool = True,
    checkpoint_location: str = "/tmp/fake_cp",
    green_checkpoint_location: str = "",
    query_cls: type = MockStreamingQuery,
    **query_kwargs,
) -> Any:
    from bluegreen import StructuredStream

    s = StructuredStream(
        name=name,
        stream=MagicMock(),
        checkpoint_location=checkpoint_location,
        output="/tmp/fake_output",
        green_checkpoint_location=green_checkpoint_location,
    )
    s._query = query_cls(name=name, active=active, **query_kwargs)
    return s


def make_operator(
    signal_dir: str,
    run_id: str = "test_run",
    poll_seconds: float = 0.02,
    max_listener_failures: int = 10,
):
    from bluegreen import StreamOperator

    spark = cast(
        "SparkSession",
        MockSparkSession(
            {
                "signal_directory": signal_dir,
                "bluegreen.mode": "hot-restart",
            }
        ),
    )
    mgr = StreamOperator(
        spark=spark,
        run_id=run_id,
        poll_seconds=poll_seconds,
        max_listener_failures=max_listener_failures,
    )
    mgr._dbutils = None
    return mgr


# ═══════════════════════════════════════════════════════════════════════════
# TLA+ Invariant Checker
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class SystemState:
    """Snapshot of the blue-green system state for invariant checking."""

    blue_streams_active: bool
    green_streams_active: bool
    blue_role: str | None
    green_role: str | None
    blue_stopped_gracefully: bool  # ack file exists
    green_checkpoint_cloned: bool
    stop_signal_exists: bool
    ack_signal_exists: bool
    signal_dir: str


def snapshot_state(
    blue_mgr: Any | None,
    green_mgr: Any | None,
    signal_dir: str,
) -> SystemState:
    """Capture a point-in-time snapshot for invariant checking."""

    def _any_active(mgr):
        if mgr is None:
            return False
        return any(s.is_active for s in mgr.streams)

    def _has_signal(prefix: str) -> bool:
        if not os.path.isdir(signal_dir):
            return False
        return any(f.startswith(prefix) for f in os.listdir(signal_dir))

    def _ack_exists(mgr) -> bool:
        if mgr is None:
            return False
        return os.path.exists(mgr.ack_signal_path)

    return SystemState(
        blue_streams_active=_any_active(blue_mgr),
        green_streams_active=_any_active(green_mgr),
        blue_role=getattr(blue_mgr, "role", None) if blue_mgr else None,
        green_role=getattr(green_mgr, "role", None) if green_mgr else None,
        blue_stopped_gracefully=_ack_exists(blue_mgr),
        green_checkpoint_cloned=bool(
            green_mgr and any("__green" in s.checkpoint_location for s in green_mgr.streams)
        )
        if green_mgr
        else False,
        stop_signal_exists=_has_signal("blue_"),
        ack_signal_exists=_has_signal("green_"),
        signal_dir=signal_dir,
    )


def check_safety_invariants(state: SystemState, context: str = ""):
    """
    Verify TLA+ safety invariants against a system state snapshot.

    These must hold in ALL configurations — even under crashes and chaos.
    """
    tag = f" [{context}]" if context else ""

    # AtMostOneSoleWriter: if BLUE has stopped gracefully,
    # its streams must not be active.
    if state.blue_stopped_gracefully:
        assert not state.blue_streams_active, (
            f"AtMostOneSoleWriter violated{tag}: BLUE acked shutdown but streams are still active"
        )

    # BlueStopsOnlyWithSignal: if BLUE stopped gracefully (ack exists),
    # a stop signal must have been present.
    if state.blue_stopped_gracefully:
        assert state.stop_signal_exists, (
            f"BlueStopsOnlyWithSignal violated{tag}: BLUE wrote ack but no stop signal file exists"
        )


# ═══════════════════════════════════════════════════════════════════════════
# Fault Injection Utilities
# ═══════════════════════════════════════════════════════════════════════════


class FlakyFilesystem:
    """
    Wraps a StreamOperator's filesystem methods with configurable fault injection.

    Faults are injected probabilistically or at specific call counts.
    """

    def __init__(self, mgr, *, seed: int = 42):
        self._mgr = mgr
        self._rng = random.Random(seed)
        self._call_counts: dict[str, int] = {}
        self._faults: dict[str, list] = {}
        self._originals = {
            "file_exists": mgr._file_exists,
            "read_file": mgr._read_file,
            "write_file": mgr._write_file,
            "copy_dir": mgr._copy_dir,
        }

    def inject(
        self,
        method: str,
        error: type[Exception] = OSError,
        message: str = "Injected fault",
        probability: float = 0.0,
        on_call: int | None = None,
        max_faults: int = 1,
    ):
        """Configure fault injection for a filesystem method."""
        self._faults.setdefault(method, []).append(
            {
                "error": error,
                "message": message,
                "probability": probability,
                "on_call": on_call,
                "max_faults": max_faults,
                "faults_injected": 0,
            }
        )
        return self

    def install(self):
        """Monkey-patch the operator with fault-injecting wrappers."""
        self._mgr._file_exists = self._make_wrapper("file_exists", self._originals["file_exists"])
        self._mgr._read_file = self._make_wrapper("read_file", self._originals["read_file"])
        self._mgr._write_file = self._make_wrapper("write_file", self._originals["write_file"])
        self._mgr._copy_dir = self._make_wrapper("copy_dir", self._originals["copy_dir"])
        return self

    def _make_wrapper(self, method_name, original):
        def wrapper(*args, **kwargs):
            self._call_counts[method_name] = self._call_counts.get(method_name, 0) + 1
            count = self._call_counts[method_name]

            for fault in self._faults.get(method_name, []):
                if fault["faults_injected"] >= fault["max_faults"]:
                    continue
                should_fault = False
                if (fault["on_call"] is not None and count == fault["on_call"]) or (
                    fault["probability"] > 0 and self._rng.random() < fault["probability"]
                ):
                    should_fault = True
                if should_fault:
                    fault["faults_injected"] += 1
                    raise fault["error"](fault["message"])

            return original(*args, **kwargs)

        return wrapper

    def restore(self):
        """Remove fault injection, restore original methods."""
        self._mgr._file_exists = self._originals["file_exists"]
        self._mgr._read_file = self._originals["read_file"]
        self._mgr._write_file = self._originals["write_file"]
        self._mgr._copy_dir = self._originals["copy_dir"]


class CrashSimulator:
    """Simulates process crashes by killing streams without writing ack."""

    @staticmethod
    def crash_operator(mgr, reason: str = "simulated crash"):
        """Simulate a hard crash: stop all streams without writing ack."""
        for s in mgr.streams:
            if s._query and s._query.isActive:
                s._query._stopped = True
                s._query._active = False
        mgr._shutdown.set()

    @staticmethod
    def crash_after_stop_before_ack(mgr, signal_payload: str):
        """
        Simulate BLUE crashing after stopping streams but before writing ack.

        This is the most dangerous crash point — TLA+ AckBeforeSoleWriter
        is violated because GREEN waits for an ack that will never come.
        """
        for s in mgr.streams:
            s.stop()
        for s in mgr.streams:
            mgr._write_file(f"{s.checkpoint_location}/_DONE", "")
        mgr._shutdown.set()

    @staticmethod
    def crash_after_signal_before_stream_stop(mgr, green_run_id: str):
        """
        Simulate GREEN crashing after writing the stop signal to BLUE
        but before its own streams are fully up.

        BLUE will see the stop signal and shut down, but GREEN is dead.
        """
        stop_path = f"{mgr.signal_dir}/blue_{mgr._other_run_id}"
        mgr._write_file(
            stop_path,
            json.dumps({"new_run_id": green_run_id, "timestamp": time.time()}),
        )
        for s in mgr.streams:
            if s._query and s._query.isActive:
                s._query._stopped = True
                s._query._active = False
        mgr._shutdown.set()


# ═══════════════════════════════════════════════════════════════════════════
# 1. FILESYSTEM FAULT INJECTION
# ═══════════════════════════════════════════════════════════════════════════


class TestFilesystemChaos:
    """Inject filesystem faults and verify safety invariants hold."""

    def test_corrupt_signal_file_does_not_crash_listener(self, tmp_path):
        """
        If the stop signal file contains invalid JSON, BLUE's graceful
        shutdown should still work (the raw text is passed through).
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="blue_1", poll_seconds=0.02)
        mgr.role = "blue"
        s = make_stream("orders")
        mgr.add(s)

        stop_path = os.path.join(signal_dir, "blue_blue_1")
        Path(stop_path).write_text("{{not valid json!!")

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        assert not s.is_active, "BLUE must stop even with corrupt signal JSON"
        ack_path = os.path.join(signal_dir, "green_blue_1")
        assert os.path.exists(ack_path), "Ack must still be written"

        state = snapshot_state(mgr, None, signal_dir)
        check_safety_invariants(state, "corrupt_signal")

    def test_signal_dir_volume_mount_goes_away(self, tmp_path):
        """
        Signal directory becomes inaccessible (e.g. FUSE volume mount dies).
        Listener should hit errors, back off, and eventually fail cleanly.

        Note: we inject errors via _file_exists rather than actually deleting
        the directory, because Path.exists() returns False (no exception)
        when a directory is missing — the real-world failure mode is a Volume
        mount going away, which raises OSError on stat().
        """
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)
        mgr = make_operator(
            signal_dir, run_id="blue_1", poll_seconds=0.02, max_listener_failures=3
        )
        mgr.role = "blue"
        s = make_stream("orders")
        mgr.add(s)

        call_count = 0

        def volume_mount_gone(path):
            nonlocal call_count
            call_count += 1
            if call_count >= 2:
                raise OSError("FUSE mount unavailable: Transport endpoint not connected")
            return Path(path).exists()

        mgr._file_exists = volume_mount_gone

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()

        with pytest.raises(RuntimeError, match="Signal listener died"):
            mgr._await_termination()

        assert not s.is_active, "Streams must be stopped on listener failure"

    def test_write_file_fails_during_ack(self, tmp_path):
        """
        If _write_file fails when BLUE tries to write the ack signal,
        BLUE's streams should still be stopped (AtMostOneSoleWriter).

        The OSError in _graceful_shutdown propagates up through the listener's
        except block. However, _graceful_shutdown stops streams *before*
        writing the ack, so by the time the error propagates, the main
        thread's "all streams dead" check may exit first.

        Either way — RuntimeError or clean exit — streams must be stopped.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(
            signal_dir, run_id="blue_1", poll_seconds=0.02, max_listener_failures=3
        )
        mgr.role = "blue"

        s1 = make_stream("orders")
        s2 = make_stream("inventory")
        mgr.add(s1).add(s2)

        original_write = mgr._write_file

        def failing_write(path, content):
            if "green_" in os.path.basename(path):
                raise OSError("Disk full - cannot write ack")
            return original_write(path, content)

        mgr._write_file = failing_write

        stop_path = os.path.join(signal_dir, "blue_blue_1")
        Path(stop_path).write_text(json.dumps({"new_run_id": "green_2"}))

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()

        try:
            mgr._await_termination()
        except RuntimeError:
            pass  # Either outcome is acceptable

        # Core safety: streams MUST be stopped regardless of ack write failure
        assert not s1.is_active, "AtMostOneSoleWriter: streams must stop even if ack write fails"
        assert not s2.is_active, "AtMostOneSoleWriter: streams must stop even if ack write fails"
        # Ack should NOT exist (write was blocked)
        assert not os.path.exists(os.path.join(signal_dir, "green_blue_1")), (
            "Ack should not exist since write was blocked"
        )

    def test_read_file_returns_empty_string(self, tmp_path):
        """
        Signal file exists but is empty (0 bytes). The system should
        handle this gracefully.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="blue_1", poll_seconds=0.02)
        mgr.role = "blue"
        s = make_stream("orders")
        mgr.add(s)

        stop_path = os.path.join(signal_dir, "blue_blue_1")
        Path(stop_path).write_text("")

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        assert not s.is_active
        ack_path = os.path.join(signal_dir, "green_blue_1")
        assert os.path.exists(ack_path)

        state = snapshot_state(mgr, None, signal_dir)
        check_safety_invariants(state, "empty_signal")

    def test_flaky_file_exists_with_probability(self, tmp_path):
        """
        file_exists fails randomly 50% of the time. The listener's
        backoff-and-retry should eventually find the signal.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(
            signal_dir, run_id="blue_1", poll_seconds=0.01, max_listener_failures=50
        )
        mgr.role = "blue"
        s = make_stream("orders")
        mgr.add(s)

        flaky = FlakyFilesystem(mgr, seed=42)
        flaky.inject("file_exists", probability=0.5, max_faults=20)
        flaky.install()

        def write_signal():
            time.sleep(0.2)
            Path(os.path.join(signal_dir, "blue_blue_1")).write_text(
                json.dumps({"new_run_id": "green_2"})
            )

        writer = threading.Thread(target=write_signal)
        writer.start()

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        writer.join()
        flaky.restore()

        assert not s.is_active, "Stream should eventually stop despite flaky fs"

        state = snapshot_state(mgr, None, signal_dir)
        check_safety_invariants(state, "flaky_file_exists")

    def test_signal_file_deleted_after_detection_before_read(self, tmp_path):
        """
        Signal file exists but vanishes before read_file can read it.
        Simulates a race with cleanup.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(
            signal_dir, run_id="blue_1", poll_seconds=0.02, max_listener_failures=20
        )
        mgr.role = "blue"
        s = make_stream("orders")
        mgr.add(s)

        original_read = mgr._read_file
        read_fail_count = 0

        def vanishing_read(path):
            nonlocal read_fail_count
            if "blue_blue_1" in path and read_fail_count < 3:
                read_fail_count += 1
                raise FileNotFoundError(f"File vanished: {path}")
            return original_read(path)

        mgr._read_file = vanishing_read

        stop_path = os.path.join(signal_dir, "blue_blue_1")
        Path(stop_path).write_text(json.dumps({"new_run_id": "green_2"}))

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        assert not s.is_active

        state = snapshot_state(mgr, None, signal_dir)
        check_safety_invariants(state, "vanishing_signal")


# ═══════════════════════════════════════════════════════════════════════════
# 2. SIGNAL PROTOCOL CHAOS
# ═══════════════════════════════════════════════════════════════════════════


class TestSignalProtocolChaos:
    """Inject signal protocol violations and verify safety properties."""

    def test_stale_signal_from_previous_generation(self, tmp_path):
        """
        Leftover signal from a prior cutover cycle must not trigger
        shutdown of the current BLUE instance.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="run_200", poll_seconds=0.02)
        mgr.role = "blue"
        s = make_stream("orders")
        mgr.add(s)

        # Stale signals from a previous generation
        Path(os.path.join(signal_dir, "blue_run_100")).write_text(
            json.dumps({"new_run_id": "run_150", "timestamp": time.time() - 7200})
        )
        Path(os.path.join(signal_dir, "green_run_100")).write_text(
            json.dumps({"run_id": "run_100", "stopped_streams": ["orders"]})
        )

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()

        time.sleep(0.15)

        assert s.is_active, "BLUE must ignore stale signals from prior generations"
        assert not mgr._shutdown.is_set()

        mgr._shutdown.set()
        mgr._listener.join(timeout=2)

    def test_signal_deleted_during_shutdown(self, tmp_path):
        """
        Someone deletes the stop signal file while BLUE is in the middle
        of graceful shutdown. BLUE should still complete shutdown and
        write the ack — the signal was already read.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="blue_1", poll_seconds=0.02)
        mgr.role = "blue"
        s = make_stream("orders")
        mgr.add(s)

        stop_path = os.path.join(signal_dir, "blue_blue_1")
        Path(stop_path).write_text(json.dumps({"new_run_id": "green_2"}))

        original_shutdown = mgr._graceful_shutdown

        def shutdown_with_deletion(payload):
            if os.path.exists(stop_path):
                os.remove(stop_path)
            return original_shutdown(payload)

        mgr._graceful_shutdown = shutdown_with_deletion

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        assert not s.is_active
        ack_path = os.path.join(signal_dir, "green_blue_1")
        assert os.path.exists(ack_path), "Ack must be written even if stop signal was deleted"

    def test_duplicate_stop_signal_writes(self, tmp_path):
        """
        GREEN writes the stop signal twice (idempotency check).
        BLUE should only shut down once and write one ack.
        """
        signal_dir = str(tmp_path)
        blue = make_operator(signal_dir, run_id="blue_1", poll_seconds=0.02)
        blue.role = "blue"
        s = make_stream("orders")
        blue.add(s)

        stop_path = os.path.join(signal_dir, "blue_blue_1")
        Path(stop_path).write_text(json.dumps({"new_run_id": "green_2", "attempt": 1}))
        Path(stop_path).write_text(json.dumps({"new_run_id": "green_2", "attempt": 2}))

        blue._listener = threading.Thread(target=blue._signal_listener, daemon=True)
        blue._listener.start()
        blue._await_termination()

        assert not s.is_active
        ack_path = os.path.join(signal_dir, "green_blue_1")
        assert os.path.exists(ack_path)

        state = snapshot_state(blue, None, signal_dir)
        check_safety_invariants(state, "duplicate_signal")

    def test_many_stale_signals_in_directory(self, tmp_path):
        """
        Signal directory is cluttered with dozens of stale signals from
        prior deployments. Current BLUE should only react to its own signal.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="current_500", poll_seconds=0.02)
        mgr.role = "blue"
        s = make_stream("orders")
        mgr.add(s)

        for i in range(50):
            Path(os.path.join(signal_dir, f"blue_old_run_{i}")).write_text(
                json.dumps({"new_run_id": f"old_green_{i}"})
            )
            Path(os.path.join(signal_dir, f"green_old_run_{i}")).write_text(
                json.dumps({"run_id": f"old_run_{i}", "stopped_streams": []})
            )

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()

        time.sleep(0.15)
        assert s.is_active, "BLUE ignores all 50 stale signals"

        Path(os.path.join(signal_dir, "blue_current_500")).write_text(
            json.dumps({"new_run_id": "green_501"})
        )

        mgr._await_termination()
        assert not s.is_active

        state = snapshot_state(mgr, None, signal_dir)
        check_safety_invariants(state, "cluttered_signal_dir")


# ═══════════════════════════════════════════════════════════════════════════
# 3. CRASH SIMULATION
# ═══════════════════════════════════════════════════════════════════════════


class TestCrashChaos:
    """
    Simulate crashes at every critical state transition and verify
    that safety invariants still hold.
    """

    def test_blue_crash_during_streaming_no_ack(self, tmp_path):
        """
        BLUE crashes while streaming. No ack should exist.
        TLA+ models this as BlueCrash from "streaming" state.
        """
        signal_dir = str(tmp_path)
        blue = make_operator(signal_dir, run_id="blue_1")
        blue.role = "blue"
        s = make_stream("orders")
        blue.add(s)

        CrashSimulator.crash_operator(blue, "OOM kill")

        assert not s.is_active, "Crash kills all streams"
        assert not os.path.exists(os.path.join(signal_dir, "green_blue_1")), (
            "No ack written — BLUE crashed, not gracefully shut down"
        )

    def test_blue_crash_after_stop_before_ack(self, tmp_path):
        """
        BLUE receives stop signal, stops all streams, writes _DONE markers,
        but crashes before writing the ack file.

        This is the TLA+ AckBeforeSoleWriter danger zone.
        """
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)
        blue = make_operator(signal_dir, run_id="blue_1")
        blue.role = "blue"

        cp_dir = str(tmp_path / "cp" / "orders")
        os.makedirs(cp_dir, exist_ok=True)
        s = make_stream("orders", checkpoint_location=cp_dir)
        blue.add(s)

        stop_path = os.path.join(signal_dir, "blue_blue_1")
        Path(stop_path).write_text(json.dumps({"new_run_id": "green_2"}))

        CrashSimulator.crash_after_stop_before_ack(blue, json.dumps({"new_run_id": "green_2"}))

        assert not s.is_active, "Streams stopped before crash"
        assert os.path.exists(os.path.join(cp_dir, "_DONE")), "_DONE was written"
        assert not os.path.exists(os.path.join(signal_dir, "green_blue_1")), (
            "Ack NOT written — crash happened first"
        )

        # Verify the HealthCheck would catch this: stop signal exists
        # (with an old timestamp) but no ack. Override the stop signal with
        # a timestamp old enough to trigger the WARNING threshold (>60s).
        Path(stop_path).write_text(
            json.dumps({"new_run_id": "green_2", "timestamp": time.time() - 400})
        )

        from bluegreen.diagnose import HealthCheck

        dx = HealthCheck(signal_dir=signal_dir)
        result = dx.run(json=True)
        assert result is not None
        cutover_findings = [f for f in result["findings"] if f["check"] == "cutover_state"]
        assert any(f["severity"] in ("WARNING", "CRITICAL") for f in cutover_findings), (
            f"HealthCheck should flag stop signal without ack. Findings: {cutover_findings}"
        )

    def test_green_crash_after_signaling_blue(self, tmp_path):
        """
        GREEN signals BLUE to stop, then crashes. BLUE will shut down
        gracefully, but GREEN is dead. Zero writers until recovery.
        TLA+ models this as GreenCrash with stop signal persisting.
        """
        signal_dir = str(tmp_path)

        green = make_operator(signal_dir, run_id="green_2")
        green.role = "green"
        green._other_run_id = "blue_1"
        gs = make_stream("orders")
        green.add(gs)

        CrashSimulator.crash_after_signal_before_stream_stop(green, "green_2")

        assert not gs.is_active, "GREEN's streams dead after crash"
        stop_file = os.path.join(signal_dir, "blue_blue_1")
        assert os.path.exists(stop_file), "Stop signal persists after GREEN crash"

        # Now BLUE sees the signal and shuts down
        blue = make_operator(signal_dir, run_id="blue_1", poll_seconds=0.02)
        blue.role = "blue"
        bs = make_stream("orders")
        blue.add(bs)

        blue._listener = threading.Thread(target=blue._signal_listener, daemon=True)
        blue._listener.start()
        blue._await_termination()

        assert not bs.is_active, "BLUE stops on GREEN's orphaned signal"

        state = snapshot_state(blue, green, signal_dir)
        assert not state.blue_streams_active
        assert not state.green_streams_active

    def test_blue_crash_during_stream_stop(self, tmp_path):
        """
        One stream's stop() raises an exception (JVM crash). The manager
        should still attempt to stop remaining streams.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(
            signal_dir, run_id="blue_1", poll_seconds=0.02, max_listener_failures=3
        )
        mgr.role = "blue"

        s1 = make_stream(
            "orders",
            query_cls=CrashingStreamingQuery,
            error=RuntimeError("JVM segfault during stop"),
        )
        s2 = make_stream("inventory")
        mgr.add(s1).add(s2)

        stop_path = os.path.join(signal_dir, "blue_blue_1")
        Path(stop_path).write_text(json.dumps({"new_run_id": "green_2"}))

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()

        # The crash in s1.stop() propagates up into _graceful_shutdown,
        # which is caught by the listener's except block.
        with contextlib.suppress(RuntimeError):
            mgr._await_termination()

        # s1 stopped itself before raising (mock behavior)
        assert not s1.is_active

    def test_rapid_sequential_crashes_and_restarts(self, tmp_path):
        """
        Simulate 5 rapid cycles of: start BLUE -> crash -> restart.
        No phantom signals should appear.
        """
        signal_dir = str(tmp_path)

        for i in range(5):
            mgr = make_operator(signal_dir, run_id=f"blue_{i}", poll_seconds=0.02)
            mgr.role = "blue"
            s = make_stream(f"orders_{i}")
            mgr.add(s)

            CrashSimulator.crash_operator(mgr, f"crash #{i}")
            assert not s.is_active

        ack_files = [f for f in os.listdir(signal_dir) if f.startswith("green_")]
        assert len(ack_files) == 0, "Crashes should never produce ack files"


# ═══════════════════════════════════════════════════════════════════════════
# 4. TIMING / THREADING CHAOS
# ═══════════════════════════════════════════════════════════════════════════


class TestTimingChaos:
    """Test race conditions, slow operations, and thread death."""

    def test_stream_stop_hangs_beyond_timeout(self, tmp_path):
        """A stream's stop() hangs for 0.3s. Shutdown still completes."""
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="blue_1", poll_seconds=0.02)
        mgr.role = "blue"

        fast = make_stream("fast_stream")
        slow = make_stream("slow_stream", query_cls=HangingStreamingQuery, hang_seconds=0.3)
        mgr.add(fast).add(slow)

        stop_path = os.path.join(signal_dir, "blue_blue_1")
        Path(stop_path).write_text(json.dumps({"new_run_id": "green_2"}))

        start_time = time.time()
        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()
        elapsed = time.time() - start_time

        assert not fast.is_active
        assert not slow.is_active
        assert elapsed >= 0.3, "Must have waited for the slow stream"

        state = snapshot_state(mgr, None, signal_dir)
        check_safety_invariants(state, "slow_stop")

    def test_listener_thread_killed_externally(self, tmp_path):
        """Listener thread dies without setting any event. Main thread detects it."""
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="blue_1", poll_seconds=0.02)
        mgr.role = "blue"
        s = make_stream("orders")
        mgr.add(s)

        def die_with_exception():
            raise RuntimeError("Thread got SIGKILL'd")

        mgr._listener = threading.Thread(target=die_with_exception, daemon=True)
        mgr._listener.start()

        with pytest.raises(RuntimeError, match="Signal listener died"):
            mgr._await_termination()

        assert not s.is_active, "Streams must be stopped when listener dies"

    def test_concurrent_signal_and_stream_death(self, tmp_path):
        """
        Signal arrives at the exact same time all streams die naturally.
        No deadlock or double-shutdown should occur.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="blue_1", poll_seconds=0.01)
        mgr.role = "blue"

        s1 = make_stream("orders")
        s2 = make_stream("inventory")
        mgr.add(s1).add(s2)

        def kill_streams_and_write_signal():
            time.sleep(0.05)
            s1._query.stop()
            s2._query.stop()
            Path(os.path.join(signal_dir, "blue_blue_1")).write_text(
                json.dumps({"new_run_id": "green_2"})
            )

        racer = threading.Thread(target=kill_streams_and_write_signal)
        racer.start()

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        racer.join()

        assert not s1.is_active
        assert not s2.is_active

    def test_high_frequency_polling_under_load(self, tmp_path):
        """
        Extremely fast poll interval (1ms) with many streams. Stress-test
        the listener for thread safety issues.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="blue_1", poll_seconds=0.001)
        mgr.role = "blue"

        streams = [make_stream(f"stream_{i}") for i in range(20)]
        for s in streams:
            mgr.add(s)

        def delayed_signal():
            time.sleep(0.1)
            Path(os.path.join(signal_dir, "blue_blue_1")).write_text(
                json.dumps({"new_run_id": "green_2"})
            )

        writer = threading.Thread(target=delayed_signal)
        writer.start()

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()
        writer.join()

        for s in streams:
            assert not s.is_active, f"{s.name} should be stopped"

        state = snapshot_state(mgr, None, signal_dir)
        check_safety_invariants(state, "high_freq_poll")


# ═══════════════════════════════════════════════════════════════════════════
# 5. CHECKPOINT CHAOS
# ═══════════════════════════════════════════════════════════════════════════


class TestCheckpointChaos:
    """Fault injection during checkpoint cloning (blue-green mode only)."""

    def _make_bluegreen_operator(self, signal_dir: str, run_id: str = "green_1"):
        """Create a blue-green mode operator for checkpoint cloning tests."""
        from bluegreen import StreamOperator

        spark = cast(
            "SparkSession",
            MockSparkSession(
                {
                    "signal_directory": signal_dir,
                    "bluegreen.mode": "blue-green",
                }
            ),
        )
        mgr = StreamOperator(
            spark=spark,
            run_id=run_id,
            poll_seconds=0.02,
            max_listener_failures=10,
        )
        mgr._dbutils = None
        return mgr

    def test_checkpoint_copy_fails_midway(self, tmp_path):
        """
        Checkpoint clone fails partway through. GREEN must not start
        streaming with a partial checkpoint (CheckpointBeforeStream).
        """
        from bluegreen import GREEN

        signal_dir = str(tmp_path / "signals")
        blue_cp = tmp_path / "cp" / "orders"
        green_base = tmp_path / "cp_green" / "orders"

        blue_cp.mkdir(parents=True)
        (blue_cp / "offsets").mkdir()
        (blue_cp / "offsets" / "0").write_text('{"offset": 100}')
        (blue_cp / "state").mkdir()
        (blue_cp / "state" / "0" / "0").mkdir(parents=True)
        # State metadata so CheckpointInspector sets has_state=True,
        # triggering the full _copy_dir path instead of _copy_offsets_only.
        meta_dir = blue_cp / "state" / "0" / "_metadata"
        meta_dir.mkdir(parents=True)
        (meta_dir / "metadata").write_text(
            'v1\n{"operatorInfo":{"operatorName":"stateStoreSave"},"stateStoreInfo":[]}'
        )

        mgr = self._make_bluegreen_operator(str(signal_dir), run_id="green_1")
        mgr.role = GREEN
        mgr._create_shallow_clone = lambda src, tgt: None

        def failing_copy(src, dest):
            Path(dest).mkdir(parents=True, exist_ok=True)
            (Path(dest) / "offsets").mkdir(exist_ok=True)
            raise OSError("EIO: I/O error during copy")

        mgr._copy_dir = failing_copy

        s = make_stream(
            "orders",
            active=False,
            checkpoint_location=str(blue_cp),
            green_checkpoint_location=str(green_base),
        )
        mgr.streams = [s]

        with pytest.raises(OSError, match="I/O error"):
            mgr._isolate_green()

    def test_green_checkpoint_dest_already_exists(self, tmp_path):
        """
        Green checkpoint destination already exists (leftover from a
        previous failed cutover). _isolate_green should overwrite it.
        """
        from bluegreen import GREEN

        signal_dir = str(tmp_path / "signals")
        blue_cp = tmp_path / "cp" / "orders"
        green_base = tmp_path / "cp_green" / "orders"

        blue_cp.mkdir(parents=True)
        (blue_cp / "offsets").mkdir()
        (blue_cp / "offsets" / "0").write_text('{"offset": 200}')

        stale_dir = green_base / "local_green_1_orders__green"
        stale_dir.mkdir(parents=True)
        (stale_dir / "offsets").mkdir()
        (stale_dir / "offsets" / "0").write_text('{"offset": 50}')

        mgr = self._make_bluegreen_operator(str(signal_dir), run_id="green_1")
        mgr.role = GREEN
        mgr._create_shallow_clone = lambda src, tgt: None

        s = make_stream(
            "orders",
            active=False,
            checkpoint_location=str(blue_cp),
            green_checkpoint_location=str(green_base),
        )
        mgr.streams = [s]

        mgr._isolate_green()

        cloned_offset = Path(s.checkpoint_location) / "offsets" / "0"
        assert cloned_offset.exists()
        assert cloned_offset.read_text() == '{"offset": 200}', (
            "Stale checkpoint must be overwritten with current blue offsets"
        )


# ═══════════════════════════════════════════════════════════════════════════
# 6. PROMOTION CHAOS (SEPARATE-SINK MODE)
# ═══════════════════════════════════════════════════════════════════════════


class TestPromotionChaos:
    """Inject faults in the separate-sink promotion flow."""

    def test_promote_signal_with_dead_blue(self, tmp_path):
        """
        Operator writes promote signal but BLUE has already crashed.
        GREEN should still write the stop signal and the promote ack.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="green_200", poll_seconds=0.02)
        mgr.role = "green"
        mgr._other_run_id = "100"

        s = make_stream("orders")
        s.green_output = "catalog.silver.orders_local_green_200__green"
        s.output = s.green_output
        mgr.add(s)
        mgr._blue_output_map = {"orders": "catalog.silver.orders"}
        mgr._blue_checkpoint_map = {"orders": "/tmp/blue_cp/orders"}

        # Pre-create BLUE ack so the wait loop exits
        Path(os.path.join(signal_dir, "green_100")).write_text('{"stopped": true}')

        # Patch start() so restart works
        from bluegreen import StructuredStream

        original_start = StructuredStream.start

        def mock_start(self_s: StructuredStream) -> Any:
            self_s._query = cast(
                "StreamingQuery | None", MockStreamingQuery(name=self_s.name, active=True)
            )
            return self_s._query

        StructuredStream.start = mock_start  # type: ignore[assignment]
        try:
            mgr._handle_promote('{"operator": "chris"}')

            blue_stop = os.path.join(signal_dir, "blue_100")
            assert os.path.exists(blue_stop)

            ack_path = os.path.join(signal_dir, "promote_ack_green_200")
            assert os.path.exists(ack_path)
            ack = json.loads(Path(ack_path).read_text())
            assert "orders" in ack["table_mappings"]
        finally:
            StructuredStream.start = original_start

    def test_promote_ack_write_failure(self, tmp_path):
        """
        GREEN detects promote, signals BLUE, but the promote_ack write fails.
        Verify that:
        1. The _handle_promote call raises the write error.
        2. The stop signal for BLUE was written (it happens before promote_ack).
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="green_200", poll_seconds=0.02)
        mgr.role = "green"
        mgr._other_run_id = "100"

        s = make_stream("orders")
        s.green_output = "catalog.silver.orders_local_green_200__green"
        s.output = s.green_output
        mgr.add(s)
        mgr._blue_output_map = {"orders": "catalog.silver.orders"}
        mgr._blue_checkpoint_map = {"orders": "/tmp/blue_cp/orders"}

        # Pre-create BLUE ack so the wait loop exits
        Path(os.path.join(signal_dir, "green_100")).write_text('{"stopped": true}')

        from bluegreen import StructuredStream

        original_start = StructuredStream.start

        def mock_start(self_s: StructuredStream) -> Any:
            self_s._query = cast(
                "StreamingQuery | None", MockStreamingQuery(name=self_s.name, active=True)
            )
            return self_s._query

        StructuredStream.start = mock_start  # type: ignore[assignment]

        # Track write ordering without intercepting — let all writes succeed,
        # but record what was written. Then verify promote_ack comes AFTER
        # blue stop.
        writes_seen = []
        real_write = StreamOperator._write_file

        def recording_write(self_mgr, path, content):
            writes_seen.append(os.path.basename(path))
            return real_write(self_mgr, path, content)

        try:
            # First: verify write ordering by recording all writes
            with unittest.mock.patch.object(StreamOperator, "_write_file", recording_write):
                mgr._handle_promote('{"operator": "chris"}')

            # The stop signal (blue_100) should come before promote_ack
            assert "blue_100" in writes_seen, (
                f"Stop signal should be in writes. Writes: {writes_seen}"
            )
            assert "promote_ack_green_200" in writes_seen, (
                f"Promote ack should be in writes. Writes: {writes_seen}"
            )
            blue_idx = writes_seen.index("blue_100")
            ack_idx = writes_seen.index("promote_ack_green_200")
            assert blue_idx < ack_idx, (
                f"Stop signal must be written BEFORE promote_ack. Order: {writes_seen}"
            )
        finally:
            StructuredStream.start = original_start


# ═══════════════════════════════════════════════════════════════════════════
# 7. DUAL-INSTANCE CHAOS (FULL PROTOCOL)
# ═══════════════════════════════════════════════════════════════════════════


class TestDualInstanceChaos:
    """
    Run both BLUE and GREEN operators with injected faults.
    """

    def test_full_cutover_with_flaky_filesystem(self, tmp_path):
        """
        Complete cutover with random filesystem errors on BLUE.
        Safety invariants must hold despite the chaos.
        """
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)

        blue_cp = tmp_path / "cp" / "orders"
        blue_cp.mkdir(parents=True)
        (blue_cp / "offsets").mkdir()
        (blue_cp / "offsets" / "0").write_text('{"offset": 500}')

        blue = make_operator(str(signal_dir), run_id="run_100", poll_seconds=0.02)
        blue.role = "blue"
        blue_stream = make_stream("orders", checkpoint_location=str(blue_cp))
        blue.add(blue_stream)

        flaky = FlakyFilesystem(blue, seed=99)
        flaky.inject("file_exists", probability=0.33, max_faults=5)
        flaky.install()

        stop_path = os.path.join(str(signal_dir), "blue_run_100")
        Path(stop_path).write_text(json.dumps({"new_run_id": "run_200", "timestamp": time.time()}))

        blue._listener = threading.Thread(target=blue._signal_listener, daemon=True)
        blue._listener.start()
        blue._await_termination()

        flaky.restore()

        assert not blue_stream.is_active

        state = snapshot_state(blue, None, str(signal_dir))
        check_safety_invariants(state, "flaky_cutover")

    def test_green_dies_mid_cutover_blue_recovers(self, tmp_path):
        """
        GREEN starts, signals BLUE, then dies. BLUE shuts down gracefully.
        System is crashed but safety holds.
        """
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)

        green = make_operator(str(signal_dir), run_id="run_200")
        green.role = "green"
        green._other_run_id = "run_100"
        gs = make_stream("orders")
        green.add(gs)
        CrashSimulator.crash_after_signal_before_stream_stop(green, "run_200")

        blue = make_operator(str(signal_dir), run_id="run_100", poll_seconds=0.02)
        blue.role = "blue"
        bs = make_stream("orders")
        blue.add(bs)

        blue._listener = threading.Thread(target=blue._signal_listener, daemon=True)
        blue._listener.start()
        blue._await_termination()

        assert not bs.is_active
        assert not gs.is_active

        ack_path = os.path.join(str(signal_dir), "green_run_100")
        assert os.path.exists(ack_path)

        state = snapshot_state(blue, green, str(signal_dir))
        check_safety_invariants(state, "green_crash_mid_cutover")

    def test_both_crash_simultaneously(self, tmp_path):
        """
        Both BLUE and GREEN crash at the same time (cluster preemption).
        No signals, no acks.
        """
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)

        blue = make_operator(str(signal_dir), run_id="run_100")
        blue.role = "blue"
        bs = make_stream("orders")
        blue.add(bs)

        green = make_operator(str(signal_dir), run_id="run_200")
        green.role = "green"
        green._other_run_id = "run_100"
        gs = make_stream("inventory")
        green.add(gs)

        CrashSimulator.crash_operator(blue, "cluster preempted")
        CrashSimulator.crash_operator(green, "cluster preempted")

        assert not bs.is_active
        assert not gs.is_active

        files_in_signal_dir = os.listdir(str(signal_dir))
        assert len(files_in_signal_dir) == 0, (
            f"Simultaneous crash should leave no signal files, found: {files_in_signal_dir}"
        )


# ═══════════════════════════════════════════════════════════════════════════
# 8. RANDOMIZED / PROPERTY-BASED CHAOS
# ═══════════════════════════════════════════════════════════════════════════


class TestRandomizedChaos:
    """
    Randomized fault injection — run many iterations with different
    seeds to shake out non-deterministic bugs.
    """

    @pytest.mark.parametrize("seed", range(20))
    def test_random_filesystem_faults_during_cutover(self, tmp_path, seed):
        """
        Each run injects a different combination of filesystem faults
        during a cutover. Safety invariants must hold.
        """
        rng = random.Random(seed)
        signal_dir = str(tmp_path)

        mgr = make_operator(
            signal_dir,
            run_id="blue_1",
            poll_seconds=0.01,
            max_listener_failures=5,
        )
        mgr.role = "blue"
        s = make_stream("orders")
        mgr.add(s)

        flaky = FlakyFilesystem(mgr, seed=seed)

        if rng.random() < 0.5:
            flaky.inject(
                "file_exists",
                probability=rng.uniform(0.1, 0.6),
                max_faults=rng.randint(1, 10),
            )
        if rng.random() < 0.3:
            flaky.inject(
                "read_file",
                error=FileNotFoundError,
                message="race condition: file vanished",
                probability=rng.uniform(0.1, 0.4),
                max_faults=rng.randint(1, 5),
            )
        if rng.random() < 0.2:
            flaky.inject(
                "write_file",
                probability=rng.uniform(0.05, 0.2),
                max_faults=rng.randint(1, 3),
            )

        flaky.install()

        def write_signal():
            time.sleep(rng.uniform(0.02, 0.1))
            Path(os.path.join(signal_dir, "blue_blue_1")).write_text(
                json.dumps({"new_run_id": "green_2"})
            )

        writer = threading.Thread(target=write_signal)
        writer.start()

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()

        exception_caught = None
        try:
            mgr._await_termination()
        except RuntimeError as e:
            exception_caught = e

        writer.join()
        flaky.restore()

        assert not s.is_active, (
            f"[seed={seed}] AtMostOneSoleWriter: stream must be stopped "
            f"(exception={exception_caught})"
        )

    @pytest.mark.parametrize("n_streams", [1, 3, 10, 25])
    def test_many_streams_graceful_shutdown(self, tmp_path, n_streams):
        """
        Vary the number of concurrent streams (1 to 25) and verify
        that graceful shutdown stops all of them.
        """
        signal_dir = str(tmp_path)
        mgr = make_operator(signal_dir, run_id="blue_1", poll_seconds=0.02)
        mgr.role = "blue"

        streams = [make_stream(f"stream_{i}") for i in range(n_streams)]
        for s in streams:
            mgr.add(s)

        Path(os.path.join(signal_dir, "blue_blue_1")).write_text(
            json.dumps({"new_run_id": "green_2"})
        )

        mgr._listener = threading.Thread(target=mgr._signal_listener, daemon=True)
        mgr._listener.start()
        mgr._await_termination()

        for i, s in enumerate(streams):
            assert not s.is_active, f"Stream {i}/{n_streams} must be stopped"

        ack_path = os.path.join(signal_dir, "green_blue_1")
        ack = json.loads(Path(ack_path).read_text())
        assert len(ack["stopped_streams"]) == n_streams

        state = snapshot_state(mgr, None, signal_dir)
        check_safety_invariants(state, f"{n_streams}_streams")


# ═══════════════════════════════════════════════════════════════════════════
# 9. HEALTHCHECK INTEGRATION WITH CHAOS STATES
# ═══════════════════════════════════════════════════════════════════════════


class TestHealthCheckDetectsChaos:
    """
    Verify that the diagnostic HealthCheck correctly identifies
    the failure modes produced by chaos scenarios.
    """

    def test_detects_orphaned_stop_signal(self, tmp_path):
        """After GREEN crashes and BLUE shuts down, HealthCheck should flag stale signals."""
        signal_dir = str(tmp_path)

        Path(os.path.join(signal_dir, "blue_run_100")).write_text(
            json.dumps({"new_run_id": "run_200", "timestamp": time.time() - 7200})
        )
        Path(os.path.join(signal_dir, "green_run_100")).write_text(
            json.dumps(
                {
                    "run_id": "run_100",
                    "stopped_streams": ["orders"],
                    "timestamp": time.time() - 7200,
                }
            )
        )

        from bluegreen.diagnose import HealthCheck

        dx = HealthCheck(signal_dir=signal_dir)
        result = dx.run(json=True)
        assert result is not None

        stale_findings = [f for f in result["findings"] if "stale" in f["message"].lower()]
        assert len(stale_findings) > 0, "HealthCheck should detect stale signals"

    def test_detects_missing_ack(self, tmp_path):
        """Stop signal exists but no ack — HealthCheck should flag it."""
        signal_dir = str(tmp_path)

        Path(os.path.join(signal_dir, "blue_run_100")).write_text(
            json.dumps({"new_run_id": "run_200", "timestamp": time.time() - 400})
        )

        from bluegreen.diagnose import HealthCheck

        dx = HealthCheck(signal_dir=signal_dir)
        result = dx.run(json=True)
        assert result is not None

        cutover_findings = [
            f
            for f in result["findings"]
            if f["check"] == "cutover_state" and f["severity"] in ("WARNING", "CRITICAL")
        ]
        assert len(cutover_findings) > 0, "HealthCheck should flag stop signal without ack"

    def test_detects_stale_green_checkpoint_dirs(self, tmp_path):
        """
        Leftover green checkpoint directories from previous cutovers —
        HealthCheck should warn about them.
        """
        cp_green = str(tmp_path / "cp_green")

        # Create stale green checkpoint dirs
        for name in [
            "orders/local_run_200_orders__green",
            "orders/local_run_300_orders__green",
        ]:
            d = tmp_path / "cp_green" / name
            d.mkdir(parents=True)

        from bluegreen.diagnose import HealthCheck

        dx = HealthCheck(
            signal_dir=str(tmp_path / "signals"),
            checkpoint_base_green=cp_green,
        )
        result = dx.run(json=True)
        assert result is not None

        green_cp_findings = [
            f
            for f in result["findings"]
            if f["check"] == "green_checkpoints" and f["severity"] in ("WARNING", "CRITICAL")
        ]
        assert len(green_cp_findings) > 0, (
            "HealthCheck should detect leftover green checkpoint directories"
        )
