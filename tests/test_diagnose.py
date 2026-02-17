"""
Unit tests for bluegreen.diagnose.HealthCheck.

All checks use local filesystem (tmp_path) and mock the Databricks SDK
when needed.  No Spark or cluster required.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from unittest.mock import MagicMock, PropertyMock, patch

from bluegreen.diagnose import (
    CRITICAL,
    INFO,
    OK,
    WARNING,
    Finding,
    HealthCheck,
    SignalSnapshot,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class FakeFileInfo:
    """Minimal stand-in for dbutils FileInfo."""

    def __init__(self, path, name, size=0, is_dir=False):
        self.path = path
        self.name = name
        self.size = size
        self._is_dir = is_dir

    def isDir(self):
        return self._is_dir


class LocalDbutils:
    """Lightweight dbutils mock that delegates to the local filesystem.

    Provides ``fs.ls`` and ``fs.head`` so HealthCheck can inspect local
    checkpoint directories without skipping them.
    """

    class _FS:
        def ls(self, path):
            p = Path(path)
            if not p.exists():
                raise FileNotFoundError(path)
            return [
                FakeFileInfo(
                    path=str(child),
                    name=child.name + ("/" if child.is_dir() else ""),
                    size=child.stat().st_size if child.is_file() else 0,
                    is_dir=child.is_dir(),
                )
                for child in p.iterdir()
            ]

        def head(self, path):
            return Path(path).read_text()

    def __init__(self):
        self.fs = self._FS()


def make_hc(tmp_path, **kwargs):
    """Create a HealthCheck wired to a local temp signal dir."""
    signal_dir = str(tmp_path / "signals")
    os.makedirs(signal_dir, exist_ok=True)
    defaults = {"signal_dir": signal_dir}
    defaults.update(kwargs)
    hc = HealthCheck(**defaults)
    hc._dbutils = LocalDbutils()
    hc._ws_client = None
    return hc


def write_signal(signal_dir, name, content=None):
    """Write a signal file with optional JSON content."""
    path = os.path.join(signal_dir, name)
    if content is None:
        content = json.dumps({"timestamp": time.time()})
    elif isinstance(content, dict):
        content = json.dumps(content)
    Path(path).write_text(content)
    return path


# ===========================================================================
# Data model
# ===========================================================================


class TestFinding:
    def test_finding_defaults(self):
        f = Finding(check="test", severity=OK, message="all good")
        assert f.remediation == ""
        assert f.details == {}

    def test_finding_with_details(self):
        f = Finding(
            check="test",
            severity=WARNING,
            message="something off",
            remediation="fix it",
            details={"key": "value"},
        )
        assert f.details == {"key": "value"}
        assert f.remediation == "fix it"


class TestSignalSnapshot:
    def test_empty_snapshot(self):
        snap = SignalSnapshot()
        assert snap.stop_signals == []
        assert snap.ack_signals == []
        assert snap.promote_signals == []
        assert snap.promote_ack_signals == []
        assert snap.unknown_files == []


# ===========================================================================
# _is_remote
# ===========================================================================


class TestIsRemote:
    def test_volumes_path_is_remote(self):
        assert HealthCheck._is_remote("/Volumes/catalog/schema/vol/data")

    def test_dbfs_path_is_remote(self):
        assert HealthCheck._is_remote("dbfs:/mnt/data")

    def test_local_path_is_not_remote(self):
        assert not HealthCheck._is_remote("/tmp/signals")
        assert not HealthCheck._is_remote("/home/user/data")


# ===========================================================================
# Signal snapshot parsing
# ===========================================================================


class TestSnapshotSignals:
    def test_empty_signal_dir(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = hc._snapshot_signals()
        assert snap.stop_signals == []
        assert snap.ack_signals == []
        assert snap.promote_signals == []

    def test_stop_signal_parsed(self, tmp_path):
        hc = make_hc(tmp_path)
        payload = {"new_run_id": "200", "timestamp": time.time()}
        write_signal(hc.signal_dir, "blue_100", payload)
        snap = hc._snapshot_signals()
        assert len(snap.stop_signals) == 1
        assert snap.stop_signals[0]["file"] == "blue_100"
        assert snap.stop_signals[0]["content"]["new_run_id"] == "200"

    def test_ack_signal_parsed(self, tmp_path):
        hc = make_hc(tmp_path)
        write_signal(hc.signal_dir, "green_100", {"run_id": "100"})
        snap = hc._snapshot_signals()
        assert len(snap.ack_signals) == 1

    def test_promote_signal_parsed(self, tmp_path):
        hc = make_hc(tmp_path)
        write_signal(hc.signal_dir, "promote_200", {"operator": "ci"})
        snap = hc._snapshot_signals()
        assert len(snap.promote_signals) == 1

    def test_promote_ack_signal_parsed(self, tmp_path):
        hc = make_hc(tmp_path)
        write_signal(hc.signal_dir, "promote_ack_200", {"promoted": True})
        snap = hc._snapshot_signals()
        assert len(snap.promote_ack_signals) == 1

    def test_unknown_file_captured(self, tmp_path):
        hc = make_hc(tmp_path)
        write_signal(hc.signal_dir, "random_file", "not a signal")
        snap = hc._snapshot_signals()
        assert "random_file" in snap.unknown_files

    def test_no_signal_dir(self, tmp_path):
        hc = HealthCheck(signal_dir=None)
        hc._dbutils = None
        snap = hc._snapshot_signals()
        assert snap == SignalSnapshot()

    def test_mixed_signals(self, tmp_path):
        hc = make_hc(tmp_path)
        write_signal(hc.signal_dir, "blue_100", {"timestamp": time.time()})
        write_signal(hc.signal_dir, "green_100", {"timestamp": time.time()})
        write_signal(hc.signal_dir, "promote_200", {"operator": "ci"})
        write_signal(hc.signal_dir, "promote_ack_200", {"promoted": True})
        write_signal(hc.signal_dir, "something_else", "data")

        snap = hc._snapshot_signals()
        assert len(snap.stop_signals) == 1
        assert len(snap.ack_signals) == 1
        assert len(snap.promote_signals) == 1
        assert len(snap.promote_ack_signals) == 1
        assert len(snap.unknown_files) == 1


# ===========================================================================
# Individual checks
# ===========================================================================


class TestCheckSignalDir:
    def test_signal_dir_exists(self, tmp_path):
        hc = make_hc(tmp_path)
        hc._check_signal_dir()
        assert hc.findings[-1].severity == OK

    def test_signal_dir_missing(self, tmp_path):
        hc = HealthCheck(signal_dir=str(tmp_path / "nonexistent"))
        hc._dbutils = None
        hc._check_signal_dir()
        assert hc.findings[-1].severity == CRITICAL
        assert "does not exist" in hc.findings[-1].message

    def test_signal_dir_none(self):
        hc = HealthCheck(signal_dir=None)
        hc._dbutils = None
        hc._check_signal_dir()
        assert hc.findings[-1].severity == CRITICAL
        assert "No signal directory" in hc.findings[-1].message


class TestCheckActiveRuns:
    def test_no_job_id_skips(self, tmp_path):
        hc = make_hc(tmp_path, job_id=None)
        hc._check_active_runs()
        assert hc.findings[-1].severity == INFO
        assert "No job_id" in hc.findings[-1].message

    def test_no_sdk_warns(self, tmp_path):
        hc = make_hc(tmp_path, job_id=123)
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=None):
            hc._check_active_runs()
        assert hc.findings[-1].severity == WARNING
        assert "SDK not available" in hc.findings[-1].message

    def test_zero_runs(self, tmp_path):
        hc = make_hc(tmp_path, job_id=123)
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = []
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_active_runs()
        assert hc.findings[-1].severity == OK
        assert "No active runs" in hc.findings[-1].message

    def test_one_run(self, tmp_path):
        hc = make_hc(tmp_path, job_id=123)
        mock_run = MagicMock()
        mock_run.run_id = 456
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = [mock_run]
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_active_runs()
        assert hc.findings[-1].severity == OK
        assert "1 active run" in hc.findings[-1].message

    def test_two_runs(self, tmp_path):
        hc = make_hc(tmp_path, job_id=123)
        runs = [MagicMock(run_id=100), MagicMock(run_id=200)]
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = runs
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_active_runs()
        assert hc.findings[-1].severity == INFO
        assert "2 active runs" in hc.findings[-1].message

    def test_three_or_more_runs(self, tmp_path):
        hc = make_hc(tmp_path, job_id=123)
        runs = [MagicMock(run_id=i) for i in range(3)]
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = runs
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_active_runs()
        assert hc.findings[-1].severity == CRITICAL
        assert "at most 2" in hc.findings[-1].message

    def test_api_error_warns(self, tmp_path):
        hc = make_hc(tmp_path, job_id=123)
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.side_effect = Exception("403 forbidden")
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_active_runs()
        assert hc.findings[-1].severity == WARNING
        assert "Could not query" in hc.findings[-1].message


class TestCheckOrphanedSignals:
    def test_no_signals_is_ok(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = SignalSnapshot()
        hc._check_orphaned_signals(snap)
        assert hc.findings[-1].severity == OK
        assert "clean state" in hc.findings[-1].message

    def test_fresh_signals_are_ok(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = SignalSnapshot(
            stop_signals=[
                {
                    "file": "blue_100",
                    "path": "/tmp/blue_100",
                    "content": {"timestamp": time.time()},
                }
            ]
        )
        hc._check_orphaned_signals(snap)
        assert hc.findings[-1].severity == OK

    def test_stale_signals_warn(self, tmp_path):
        hc = make_hc(tmp_path)
        old_ts = time.time() - 7200  # 2 hours ago
        snap = SignalSnapshot(
            stop_signals=[
                {
                    "file": "blue_100",
                    "path": "/tmp/blue_100",
                    "content": {"timestamp": old_ts},
                }
            ]
        )
        hc._check_orphaned_signals(snap)
        assert hc.findings[-1].severity == WARNING
        assert "stale" in hc.findings[-1].message

    def test_signal_without_timestamp_is_ok(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = SignalSnapshot(
            stop_signals=[
                {
                    "file": "blue_100",
                    "path": "/tmp/blue_100",
                    "content": {"no_ts": True},
                }
            ]
        )
        hc._check_orphaned_signals(snap)
        assert hc.findings[-1].severity == OK

    def test_non_dict_content_is_ok(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = SignalSnapshot(
            stop_signals=[
                {
                    "file": "blue_100",
                    "path": "/tmp/blue_100",
                    "content": "plain text",
                }
            ]
        )
        hc._check_orphaned_signals(snap)
        assert hc.findings[-1].severity == OK


class TestCheckCutoverState:
    def test_steady_state(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = SignalSnapshot()
        hc._check_cutover_state(snap)
        assert hc.findings[-1].severity == OK
        assert "steady-state" in hc.findings[-1].message

    def test_promote_no_ack_warns(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = SignalSnapshot(promote_signals=[{"file": "promote_200", "content": {}}])
        hc._check_cutover_state(snap)
        assert hc.findings[-1].severity == WARNING
        assert "GREEN has not written promote_ack" in hc.findings[-1].message

    def test_stop_no_ack_recent_is_info(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = SignalSnapshot(
            stop_signals=[
                {
                    "file": "blue_100",
                    "content": {"timestamp": time.time()},
                }
            ]
        )
        hc._check_cutover_state(snap)
        assert hc.findings[-1].severity == INFO
        assert "waiting for ack" in hc.findings[-1].message

    def test_stop_no_ack_medium_age_warns(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = SignalSnapshot(
            stop_signals=[
                {
                    "file": "blue_100",
                    "content": {"timestamp": time.time() - 120},
                }
            ]
        )
        hc._check_cutover_state(snap)
        assert hc.findings[-1].severity == WARNING
        assert "slow to drain" in hc.findings[-1].message

    def test_stop_no_ack_very_old_critical(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = SignalSnapshot(
            stop_signals=[
                {
                    "file": "blue_100",
                    "content": {"timestamp": time.time() - 600},
                }
            ]
        )
        hc._check_cutover_state(snap)
        assert hc.findings[-1].severity == CRITICAL
        assert "stuck or crashed" in hc.findings[-1].message

    def test_stop_and_ack_warns_cleanup(self, tmp_path):
        hc = make_hc(tmp_path)
        snap = SignalSnapshot(
            stop_signals=[{"file": "blue_100", "content": {}}],
            ack_signals=[{"file": "green_100", "content": {}}],
        )
        hc._check_cutover_state(snap)
        assert hc.findings[-1].severity == WARNING
        assert "cleaned up" in hc.findings[-1].message

    def test_promote_ack_stop_no_blue_ack_recent(self, tmp_path):
        """Separate-sink cutover in progress: promote_ack + recent stop, no BLUE ack."""
        hc = make_hc(tmp_path)
        snap = SignalSnapshot(
            promote_signals=[{"file": "promote_200", "content": {}}],
            promote_ack_signals=[{"file": "promote_ack_200", "content": {}}],
            stop_signals=[
                {
                    "file": "blue_100",
                    "content": {"timestamp": time.time()},
                }
            ],
        )
        hc._check_cutover_state(snap)
        # Multiple findings fire; find the one from the separate-sink check
        sep_findings = [f for f in hc.findings if "Streams are draining" in f.message]
        assert len(sep_findings) == 1
        assert sep_findings[0].severity == INFO

    def test_promote_ack_stop_no_blue_ack_old_critical(self, tmp_path):
        """Separate-sink: stop signal old + BLUE hasn't acked → CRITICAL."""
        hc = make_hc(tmp_path)
        snap = SignalSnapshot(
            promote_signals=[{"file": "promote_200", "content": {}}],
            promote_ack_signals=[{"file": "promote_ack_200", "content": {}}],
            stop_signals=[
                {
                    "file": "blue_100",
                    "content": {"timestamp": time.time() - 300},
                }
            ],
        )
        hc._check_cutover_state(snap)
        sep_findings = [f for f in hc.findings if "BLUE" in f.message and "hung" in f.message]
        assert len(sep_findings) == 1
        assert sep_findings[0].severity == CRITICAL


class TestCheckCheckpoints:
    def test_no_checkpoint_base_skips(self, tmp_path):
        hc = make_hc(tmp_path, checkpoint_base=None)
        hc._check_checkpoints()
        assert hc.findings[-1].severity == INFO
        assert "No checkpoint_base" in hc.findings[-1].message

    def test_checkpoint_base_missing(self, tmp_path):
        hc = make_hc(tmp_path, checkpoint_base=str(tmp_path / "missing_cp"))
        hc._check_checkpoints()
        assert hc.findings[-1].severity == WARNING
        assert "does not exist" in hc.findings[-1].message

    def test_checkpoint_base_empty(self, tmp_path):
        cp = tmp_path / "cp"
        cp.mkdir()
        hc = make_hc(tmp_path, checkpoint_base=str(cp))
        hc._check_checkpoints()
        assert hc.findings[-1].severity == WARNING
        assert "empty" in hc.findings[-1].message

    def test_healthy_checkpoints(self, tmp_path):
        cp = tmp_path / "cp"
        (cp / "orders" / "offsets").mkdir(parents=True)
        (cp / "orders" / "commits").mkdir(parents=True)
        hc = make_hc(tmp_path, checkpoint_base=str(cp))
        hc._check_checkpoints()
        assert hc.findings[-1].severity == OK

    def test_missing_offsets_warns(self, tmp_path):
        cp = tmp_path / "cp"
        (cp / "orders" / "commits").mkdir(parents=True)
        hc = make_hc(tmp_path, checkpoint_base=str(cp))
        hc._check_checkpoints()
        assert hc.findings[-1].severity == WARNING
        assert "missing 'offsets'" in hc.findings[-1].message

    def test_offsets_no_commits_warns(self, tmp_path):
        cp = tmp_path / "cp"
        (cp / "orders" / "offsets").mkdir(parents=True)
        hc = make_hc(tmp_path, checkpoint_base=str(cp))
        hc._check_checkpoints()
        assert hc.findings[-1].severity == WARNING
        assert "no commits" in hc.findings[-1].message

    def test_done_marker_warns(self, tmp_path):
        cp = tmp_path / "cp"
        (cp / "orders" / "offsets").mkdir(parents=True)
        (cp / "orders" / "commits").mkdir(parents=True)
        (cp / "orders" / "_DONE").write_text("")
        hc = make_hc(tmp_path, checkpoint_base=str(cp))
        hc._check_checkpoints()
        assert hc.findings[-1].severity == WARNING
        assert "_DONE" in hc.findings[-1].message

    def test_multiple_streams_mixed(self, tmp_path):
        """One healthy, one with issues."""
        cp = tmp_path / "cp"
        (cp / "orders" / "offsets").mkdir(parents=True)
        (cp / "orders" / "commits").mkdir(parents=True)
        (cp / "events" / "offsets").mkdir(parents=True)
        hc = make_hc(tmp_path, checkpoint_base=str(cp))
        hc._check_checkpoints()
        assert hc.findings[-1].severity == WARNING


class TestCheckGreenCheckpoints:
    def test_no_green_base_skips(self, tmp_path):
        hc = make_hc(tmp_path, checkpoint_base_green=None)
        hc._check_green_checkpoints()
        assert hc.findings[-1].severity == INFO

    def test_green_base_does_not_exist(self, tmp_path):
        hc = make_hc(tmp_path, checkpoint_base_green=str(tmp_path / "missing"))
        hc._check_green_checkpoints()
        assert hc.findings[-1].severity == OK
        assert "No green checkpoints" in hc.findings[-1].message

    def test_stale_green_dirs_warn(self, tmp_path):
        green_base = tmp_path / "cp_green"
        (green_base / "run_100" / "orders__green").mkdir(parents=True)
        hc = make_hc(tmp_path, checkpoint_base_green=str(green_base))
        hc._check_green_checkpoints()
        assert hc.findings[-1].severity == WARNING
        assert "green checkpoint dir" in hc.findings[-1].message

    def test_no_green_subdirs_is_ok(self, tmp_path):
        green_base = tmp_path / "cp_green"
        (green_base / "run_100" / "orders_blue").mkdir(parents=True)
        hc = make_hc(tmp_path, checkpoint_base_green=str(green_base))
        hc._check_green_checkpoints()
        assert hc.findings[-1].severity == OK


class TestCheckGreenTables:
    def test_no_output_base_skips(self, tmp_path):
        hc = make_hc(tmp_path, output_base=None)
        hc._check_green_tables()
        assert hc.findings[-1].severity == INFO

    def test_bad_format_skips(self, tmp_path):
        hc = make_hc(tmp_path, output_base="just_a_catalog")
        hc._check_green_tables()
        assert hc.findings[-1].severity == INFO
        assert "not in catalog.schema format" in hc.findings[-1].message

    def test_no_sdk_warns(self, tmp_path):
        hc = make_hc(tmp_path, output_base="catalog.schema")
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=None):
            hc._check_green_tables()
        assert hc.findings[-1].severity == WARNING
        assert "SDK not available" in hc.findings[-1].message

    def test_no_green_tables_ok(self, tmp_path):
        hc = make_hc(tmp_path, output_base="catalog.schema")
        mock_ws = MagicMock()
        mock_ws.tables.list.return_value = []
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_green_tables()
        assert hc.findings[-1].severity == OK

    def test_green_tables_found_warns(self, tmp_path):
        hc = make_hc(tmp_path, output_base="catalog.schema")
        mock_table = MagicMock()
        mock_table.name = "orders__green"
        mock_ws = MagicMock()
        mock_ws.tables.list.return_value = [mock_table]
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_green_tables()
        assert hc.findings[-1].severity == WARNING
        assert "leftover green table" in hc.findings[-1].message

    def test_api_error_warns(self, tmp_path):
        hc = make_hc(tmp_path, output_base="catalog.schema")
        mock_ws = MagicMock()
        mock_ws.tables.list.side_effect = Exception("permission denied")
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_green_tables()
        assert hc.findings[-1].severity == WARNING
        assert "Could not list tables" in hc.findings[-1].message


class TestCheckJobConfig:
    def test_no_job_id_skips(self, tmp_path):
        hc = make_hc(tmp_path, job_id=None)
        hc._check_job_config()
        assert hc.findings[-1].severity == INFO

    def test_correct_mcr(self, tmp_path):
        hc = make_hc(tmp_path, job_id=123)
        mock_job = MagicMock()
        mock_job.settings.max_concurrent_runs = 2
        mock_ws = MagicMock()
        mock_ws.jobs.get.return_value = mock_job
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_job_config()
        assert hc.findings[-1].severity == OK
        assert "max_concurrent_runs=2" in hc.findings[-1].message

    def test_wrong_mcr(self, tmp_path):
        hc = make_hc(tmp_path, job_id=123)
        mock_job = MagicMock()
        mock_job.settings.max_concurrent_runs = 1
        mock_ws = MagicMock()
        mock_ws.jobs.get.return_value = mock_job
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_job_config()
        assert hc.findings[-1].severity == CRITICAL
        assert "expected 2" in hc.findings[-1].message

    def test_no_sdk_warns(self, tmp_path):
        hc = make_hc(tmp_path, job_id=123)
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=None):
            hc._check_job_config()
        assert hc.findings[-1].severity == WARNING
        assert "SDK not available" in hc.findings[-1].message

    def test_api_error_warns(self, tmp_path):
        hc = make_hc(tmp_path, job_id=123)
        mock_ws = MagicMock()
        mock_ws.jobs.get.side_effect = Exception("not found")
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_job_config()
        assert hc.findings[-1].severity == WARNING
        assert "Could not fetch" in hc.findings[-1].message


class TestCheckRunSignalCoherence:
    def test_no_job_id_is_noop(self, tmp_path):
        hc = make_hc(tmp_path, job_id=None)
        snap = SignalSnapshot()
        hc._check_run_signal_coherence(snap)
        assert len(hc.findings) == 0

    def test_blue_crashed_without_ack(self, tmp_path):
        """Stop signal present, no ack, only GREEN running — BLUE crashed."""
        hc = make_hc(tmp_path, job_id=123)
        snap = SignalSnapshot(stop_signals=[{"file": "blue_100", "content": {}}])
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = [MagicMock(run_id=200)]
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_run_signal_coherence(snap)
        assert hc.findings[-1].severity == CRITICAL
        assert "BLUE likely crashed" in hc.findings[-1].message

    def test_dual_writer_overlap(self, tmp_path):
        """2 runs active but no signals — prolonged dual writer."""
        hc = make_hc(tmp_path, job_id=123)
        snap = SignalSnapshot()
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = [
            MagicMock(run_id=100),
            MagicMock(run_id=200),
        ]
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_run_signal_coherence(snap)
        assert hc.findings[-1].severity == WARNING
        assert "writing simultaneously" in hc.findings[-1].message

    def test_stale_signals_no_runs(self, tmp_path):
        """No runs active but ack signals remain — stale (not a BLUE-crash scenario)."""
        hc = make_hc(tmp_path, job_id=123)
        # Use ack signals only (stop + ack = completed cutover, not a crash)
        snap = SignalSnapshot(
            stop_signals=[{"file": "blue_100", "content": {}}],
            ack_signals=[{"file": "green_100", "content": {}}],
        )
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = []
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_run_signal_coherence(snap)
        assert hc.findings[-1].severity == WARNING
        assert "Stale signals" in hc.findings[-1].message

    def test_stop_no_ack_zero_runs_is_critical(self, tmp_path):
        """Stop signal present, no ack, no runs → BLUE crashed without acking."""
        hc = make_hc(tmp_path, job_id=123)
        snap = SignalSnapshot(stop_signals=[{"file": "blue_100", "content": {}}])
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = []
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_run_signal_coherence(snap)
        assert hc.findings[-1].severity == CRITICAL
        assert "BLUE likely crashed" in hc.findings[-1].message

    def test_consistent_state_ok(self, tmp_path):
        """1 run active, no signals — consistent."""
        hc = make_hc(tmp_path, job_id=123)
        snap = SignalSnapshot()
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = [MagicMock(run_id=100)]
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=mock_ws):
            hc._check_run_signal_coherence(snap)
        assert hc.findings[-1].severity == OK

    def test_no_sdk_is_noop(self, tmp_path):
        """Without SDK, coherence check is silently skipped."""
        hc = make_hc(tmp_path, job_id=123)
        snap = SignalSnapshot()
        with patch.object(type(hc), "_ws", new_callable=PropertyMock, return_value=None):
            hc._check_run_signal_coherence(snap)
        assert len(hc.findings) == 0


class TestCheckGreenCheckpointIntegrity:
    def test_both_bases_required(self, tmp_path):
        """No findings when either checkpoint base is missing."""
        hc = make_hc(tmp_path, checkpoint_base=None, checkpoint_base_green=None)
        hc._check_green_checkpoint_integrity()
        assert len(hc.findings) == 0

    def test_green_base_not_exists_is_noop(self, tmp_path):
        hc = make_hc(
            tmp_path,
            checkpoint_base=str(tmp_path / "blue_cp"),
            checkpoint_base_green=str(tmp_path / "green_cp_missing"),
        )
        hc._check_green_checkpoint_integrity()
        assert len(hc.findings) == 0

    def test_green_clone_with_offsets_is_ok(self, tmp_path):
        blue_cp = tmp_path / "blue_cp"
        (blue_cp / "orders" / "offsets").mkdir(parents=True)
        green_cp = tmp_path / "green_cp"
        (green_cp / "run_100" / "orders__green" / "offsets").mkdir(parents=True)
        hc = make_hc(
            tmp_path,
            checkpoint_base=str(blue_cp),
            checkpoint_base_green=str(green_cp),
        )
        hc._check_green_checkpoint_integrity()
        assert hc.findings[-1].severity == OK

    def test_green_clone_missing_offsets_warns(self, tmp_path):
        blue_cp = tmp_path / "blue_cp"
        (blue_cp / "orders" / "offsets").mkdir(parents=True)
        green_cp = tmp_path / "green_cp"
        (green_cp / "run_100" / "orders__green").mkdir(parents=True)
        hc = make_hc(
            tmp_path,
            checkpoint_base=str(blue_cp),
            checkpoint_base_green=str(green_cp),
        )
        hc._check_green_checkpoint_integrity()
        assert hc.findings[-1].severity == WARNING
        assert "no offsets" in hc.findings[-1].message


class TestCheckListenerHealth:
    def test_always_info(self, tmp_path):
        hc = make_hc(tmp_path)
        hc._check_listener_health()
        assert hc.findings[-1].severity == INFO
        assert "cannot be checked externally" in hc.findings[-1].message


# ===========================================================================
# Full run
# ===========================================================================


class TestHealthCheckRun:
    def test_run_json_returns_dict(self, tmp_path):
        hc = make_hc(tmp_path)
        result = hc.run(json=True)
        assert isinstance(result, dict)
        assert "overall" in result
        assert "findings" in result
        assert "summary" in result

    def test_run_print_returns_none(self, tmp_path, capsys):
        hc = make_hc(tmp_path)
        result = hc.run(json=False)
        assert result is None
        captured = capsys.readouterr()
        assert "BLUE-GREEN DIAGNOSIS" in captured.out

    def test_overall_severity_propagates(self, tmp_path):
        """If any check is CRITICAL, overall is CRITICAL."""
        hc = make_hc(tmp_path, signal_dir=str(tmp_path / "nonexistent"))
        result = hc.run(json=True)
        assert result["overall"] == CRITICAL

    def test_clean_system_is_ok_or_info(self, tmp_path):
        """Healthy system with no job_id produces OK or INFO overall."""
        hc = make_hc(tmp_path, job_id=None)
        result = hc.run(json=True)
        assert result["overall"] in (OK, INFO)

    def test_run_clears_previous_findings(self, tmp_path):
        hc = make_hc(tmp_path)
        hc.run(json=True)
        first_count = len(hc.findings)
        hc.run(json=True)
        assert len(hc.findings) == first_count

    def test_job_id_string_converted_to_int(self, tmp_path):
        hc = make_hc(tmp_path, job_id="123")
        assert hc.job_id == 123

    def test_findings_contain_all_checks(self, tmp_path):
        """At minimum, signal_directory check should be present."""
        hc = make_hc(tmp_path)
        result = hc.run(json=True)
        check_names = [f["check"] for f in result["findings"]]
        assert "signal_directory" in check_names


# ===========================================================================
# Utility methods
# ===========================================================================


class TestSignalAge:
    def test_age_from_timestamp(self, tmp_path):
        hc = make_hc(tmp_path)
        ts = time.time() - 120
        sig = {"content": {"timestamp": ts}}
        age = hc._signal_age(sig)
        assert age is not None
        assert 119 < age < 125

    def test_age_missing_timestamp(self, tmp_path):
        hc = make_hc(tmp_path)
        sig = {"content": {"no_ts": True}}
        assert hc._signal_age(sig) is None

    def test_age_non_dict_content(self, tmp_path):
        hc = make_hc(tmp_path)
        sig = {"content": "just a string"}
        assert hc._signal_age(sig) is None


class TestOverallSummary:
    def test_ok(self):
        assert "healthy" in HealthCheck._overall_summary(OK).lower()

    def test_info(self):
        assert "manual verification" in HealthCheck._overall_summary(INFO).lower()

    def test_warning(self):
        s = HealthCheck._overall_summary(WARNING).lower()
        assert "warning" in s or "issues" in s

    def test_critical(self):
        s = HealthCheck._overall_summary(CRITICAL).lower()
        assert "critical" in s or "action required" in s


class TestParseJsonSafe:
    def test_valid_json(self, tmp_path):
        hc = make_hc(tmp_path)
        assert hc._parse_json_safe('{"key": "value"}') == {"key": "value"}

    def test_invalid_json(self, tmp_path):
        hc = make_hc(tmp_path)
        assert hc._parse_json_safe("not json") == "not json"

    def test_empty_string(self, tmp_path):
        hc = make_hc(tmp_path)
        assert hc._parse_json_safe("") == ""
