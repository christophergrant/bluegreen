"""
Unit tests for bluegreen.cli commands.

All tests use local filesystem paths.  SDK-dependent features are mocked
or skipped.
"""

from __future__ import annotations

import json
import os
import sys
import time
from argparse import Namespace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from bluegreen._fs import FileIO
from bluegreen._fs import is_remote as _is_remote
from bluegreen.cli import (
    cmd_cleanup,
    cmd_promote,
    cmd_wait,
    main,
)

# Thin wrappers matching the old module-level function signatures used by tests
_local_fs = FileIO()


def _write_file(path, content, ws=None):
    FileIO(ws=ws).write_file(path, content)


def _read_file(path, ws=None):
    return FileIO(ws=ws).read_file(path)


def _file_exists(path, ws=None):
    return FileIO(ws=ws).file_exists(path)


def _list_dir(path, ws=None):
    return FileIO(ws=ws).list_dir(path)


def _delete_file(path, ws=None):
    FileIO(ws=ws).delete_file(path)


# ===========================================================================
# File I/O helpers
# ===========================================================================


class TestFileIO:
    def test_is_remote_volumes(self):
        assert _is_remote("/Volumes/cat/sch/vol/data")

    def test_is_remote_dbfs(self):
        assert _is_remote("dbfs:/mnt/data")

    def test_is_remote_local(self):
        assert not _is_remote("/tmp/signals")

    def test_write_and_read_local(self, tmp_path):
        path = str(tmp_path / "test_file")
        _write_file(path, "hello world")
        assert _read_file(path) == "hello world"

    def test_write_creates_parents(self, tmp_path):
        path = str(tmp_path / "a" / "b" / "c" / "file.txt")
        _write_file(path, "nested")
        assert Path(path).read_text() == "nested"

    def test_file_exists_local(self, tmp_path):
        p = str(tmp_path / "exists.txt")
        Path(p).write_text("yes")
        assert _file_exists(p)
        assert not _file_exists(str(tmp_path / "nope.txt"))

    def test_list_dir_local(self, tmp_path):
        (tmp_path / "a.txt").write_text("a")
        (tmp_path / "b.txt").write_text("b")
        result = _list_dir(str(tmp_path))
        assert sorted(result) == ["a.txt", "b.txt"]

    def test_list_dir_empty(self, tmp_path):
        empty = tmp_path / "empty"
        empty.mkdir()
        assert _list_dir(str(empty)) == []

    def test_list_dir_nonexistent(self, tmp_path):
        assert _list_dir(str(tmp_path / "nope")) == []

    def test_write_remote_without_ws_raises(self):
        with pytest.raises(OSError, match="Cannot write remote path without.*SDK"):
            _write_file("/Volumes/cat/sch/vol/file", "data", ws=None)

    def test_read_remote_without_ws_raises(self):
        with pytest.raises(OSError, match="Cannot read remote path without.*SDK"):
            _read_file("/Volumes/cat/sch/vol/file", ws=None)

    def test_delete_file_local(self, tmp_path):
        p = str(tmp_path / "to_delete.txt")
        Path(p).write_text("bye")
        _delete_file(p)
        assert not Path(p).exists()

    def test_delete_file_missing_is_noop(self, tmp_path):
        _delete_file(str(tmp_path / "nope.txt"))  # should not raise

    def test_file_exists_remote_no_ws(self):
        assert not _file_exists("/Volumes/cat/sch/vol/data", ws=None)

    def test_file_exists_remote_uses_file_metadata(self):
        ws = MagicMock()
        ws.files.get_metadata.return_value = object()
        assert _file_exists("/Volumes/cat/sch/vol/data/promote_ack_123", ws=ws)
        ws.files.get_metadata.assert_called_once_with("/Volumes/cat/sch/vol/data/promote_ack_123")

    def test_file_exists_remote_uses_directory_metadata(self):
        ws = MagicMock()
        ws.files.get_metadata.side_effect = Exception("not found")
        ws.files.get_directory_metadata.return_value = None
        assert _file_exists("/Volumes/cat/sch/vol/data", ws=ws)
        ws.files.get_directory_metadata.assert_called_once_with("/Volumes/cat/sch/vol/data")

    def test_file_exists_remote_uses_parent_listing_fallback(self):
        ws = MagicMock()
        ws.files.get_metadata.side_effect = AttributeError("unsupported")
        ws.files.get_directory_metadata.side_effect = AttributeError("unsupported")
        ws.files.list_directory_contents.return_value = [
            SimpleNamespace(name="promote_ack_123"),
            SimpleNamespace(name="other_file"),
        ]
        assert _file_exists("/Volumes/cat/sch/vol/data/promote_ack_123", ws=ws)
        ws.files.list_directory_contents.assert_called_once_with("/Volumes/cat/sch/vol/data")

    def test_file_exists_remote_returns_false_when_missing(self):
        ws = MagicMock()
        ws.files.get_metadata.side_effect = Exception("not found")
        ws.files.get_directory_metadata.side_effect = Exception("not found")
        ws.files.list_directory_contents.return_value = [SimpleNamespace(name="other_file")]
        assert not _file_exists("/Volumes/cat/sch/vol/data/missing_file", ws=ws)


# ===========================================================================
# cmd_promote
# ===========================================================================


class TestCmdPromote:
    def test_promote_with_run_id(self, tmp_path, capsys):
        signal_dir = str(tmp_path)
        args = Namespace(
            signal_dir=signal_dir,
            run_id="green_200",
            job_id=None,
            operator="ci",
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_promote(args)
        assert rc == 0
        promote_path = tmp_path / "promote_green_200"
        assert promote_path.exists()
        payload = json.loads(promote_path.read_text())
        assert payload["operator"] == "ci"
        assert "timestamp" in payload

    def test_promote_without_run_id_or_job_id(self, tmp_path, capsys):
        args = Namespace(
            signal_dir=str(tmp_path),
            run_id=None,
            job_id=None,
            operator=None,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_promote(args)
        assert rc == 1
        captured = capsys.readouterr()
        assert "BG-C001" in captured.err
        assert "promote_missing_identity" in captured.err

    def test_promote_auto_detect_run_id(self, tmp_path, capsys):
        """With --job-id, auto-detects GREEN as the run with the highest ID."""
        args = Namespace(
            signal_dir=str(tmp_path),
            run_id=None,
            job_id="42",
            operator=None,
        )
        mock_ws = MagicMock()
        runs = [MagicMock(run_id=100), MagicMock(run_id=200)]
        mock_ws.jobs.list_runs.return_value = runs
        with patch("bluegreen.cli._get_ws_client", return_value=mock_ws):
            rc = cmd_promote(args)
        assert rc == 0
        promote_path = tmp_path / "promote_200"
        assert promote_path.exists()

    def test_promote_auto_detect_too_few_runs(self, tmp_path, capsys):
        args = Namespace(
            signal_dir=str(tmp_path),
            run_id=None,
            job_id="42",
            operator=None,
        )
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = [MagicMock(run_id=100)]
        with patch("bluegreen.cli._get_ws_client", return_value=mock_ws):
            rc = cmd_promote(args)
        assert rc == 1
        assert "Expected 2 active runs" in capsys.readouterr().err

    def test_promote_auto_detect_too_many_runs(self, tmp_path, capsys):
        args = Namespace(
            signal_dir=str(tmp_path),
            run_id=None,
            job_id="42",
            operator=None,
        )
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = [MagicMock(run_id=i) for i in range(3)]
        with patch("bluegreen.cli._get_ws_client", return_value=mock_ws):
            rc = cmd_promote(args)
        assert rc == 1
        assert "exactly 2" in capsys.readouterr().err

    def test_promote_no_sdk_with_job_id(self, tmp_path, capsys):
        args = Namespace(
            signal_dir=str(tmp_path),
            run_id=None,
            job_id="42",
            operator=None,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_promote(args)
        assert rc == 1
        assert "BG-C002" in capsys.readouterr().err

    def test_promote_default_operator(self, tmp_path):
        args = Namespace(
            signal_dir=str(tmp_path),
            run_id="green_300",
            job_id=None,
            operator=None,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            cmd_promote(args)
        payload = json.loads((tmp_path / "promote_green_300").read_text())
        assert payload["operator"] == "ci"


# ===========================================================================
# cmd_wait
# ===========================================================================


class TestCmdWait:
    def test_wait_succeeds(self, tmp_path, capsys):
        """Pre-stage both promote_ack and BLUE ack → wait returns 0."""
        signal_dir = str(tmp_path)
        ack = {"blue_run_id": "100", "table_mappings": {}}
        (tmp_path / "promote_ack_200").write_text(json.dumps(ack))
        blue_ack = {"stopped_streams": ["orders", "inventory"]}
        (tmp_path / "green_100").write_text(json.dumps(blue_ack))

        args = Namespace(
            signal_dir=signal_dir,
            run_id="200",
            job_id=None,
            timeout=10,
            poll_interval=0.05,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_wait(args)
        assert rc == 0
        captured = capsys.readouterr()
        assert "Cutover complete" in captured.out

    def test_wait_hot_restart_auto_succeeds_without_promote_ack(self, tmp_path, capsys):
        """Auto mode should complete via stop/ack files in hot-restart mode."""
        signal_dir = str(tmp_path)
        (tmp_path / "blue_100").write_text(
            json.dumps({"new_run_id": "200", "timestamp": time.time()})
        )
        (tmp_path / "green_100").write_text(
            json.dumps(
                {
                    "signal_payload": {"new_run_id": "200", "timestamp": time.time()},
                    "stopped_streams": ["orders"],
                    "timestamp": time.time(),
                }
            )
        )

        args = Namespace(
            signal_dir=signal_dir,
            run_id="200",
            mode="auto",
            job_id=None,
            timeout=10,
            poll_interval=0.05,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_wait(args)
        assert rc == 0
        out = capsys.readouterr().out
        assert "Mode detected: hot-restart" in out
        assert "Cutover complete" in out

    def test_wait_hot_restart_mode_timeout(self, tmp_path, capsys):
        """Explicit hot-restart mode should time out when no handoff signals appear."""
        args = Namespace(
            signal_dir=str(tmp_path),
            run_id="200",
            mode="hot-restart",
            job_id=None,
            timeout=0.2,
            poll_interval=0.05,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_wait(args)
        assert rc == 1
        err = capsys.readouterr().err
        assert "wait_handoff_signal_timeout" in err
        assert "Timed out" in err

    def test_wait_timeout(self, tmp_path, capsys):
        """No ack file → times out."""
        args = Namespace(
            signal_dir=str(tmp_path),
            run_id="200",
            job_id=None,
            timeout=0.2,
            poll_interval=0.05,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_wait(args)
        assert rc == 1
        assert "Timed out" in capsys.readouterr().err

    def test_wait_with_table_mappings(self, tmp_path, capsys):
        """Promote ack with table_mappings prints them."""
        ack = {
            "blue_run_id": "100",
            "table_mappings": {
                "orders": {"blue": "cat.sch.orders", "green": "cat.sch.orders__green"}
            },
        }
        (tmp_path / "promote_ack_200").write_text(json.dumps(ack))
        (tmp_path / "green_100").write_text(json.dumps({"stopped_streams": ["orders"]}))

        args = Namespace(
            signal_dir=str(tmp_path),
            run_id="200",
            job_id=None,
            timeout=10,
            poll_interval=0.05,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_wait(args)
        assert rc == 0
        out = capsys.readouterr().out
        assert "cat.sch.orders" in out

    def test_wait_blue_ack_timeout(self, tmp_path, capsys):
        """Promote ack arrives but BLUE ack never does → times out."""
        ack = {"blue_run_id": "100", "table_mappings": {}}
        (tmp_path / "promote_ack_200").write_text(json.dumps(ack))

        args = Namespace(
            signal_dir=str(tmp_path),
            run_id="200",
            job_id=None,
            timeout=0.3,
            poll_interval=0.05,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_wait(args)
        assert rc == 1
        assert "Timed out" in capsys.readouterr().err

    def test_wait_succeeds_when_blue_terminated_without_ack(self, tmp_path, capsys):
        """With --job-id, BLUE termination is accepted even if ack file is not visible."""
        ack = {"blue_run_id": "100", "table_mappings": {}}
        (tmp_path / "promote_ack_200").write_text(json.dumps(ack))

        args = Namespace(
            signal_dir=str(tmp_path),
            run_id="200",
            job_id="42",
            timeout=10,
            poll_interval=0.05,
        )
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = [MagicMock(run_id=200)]  # BLUE 100 not active
        mock_ws.jobs.get_run.return_value = SimpleNamespace(
            state=SimpleNamespace(
                life_cycle_state="TERMINATED",
                result_state="SUCCESS",
                state_message=None,
            )
        )
        with patch("bluegreen.cli._get_ws_client", return_value=mock_ws):
            rc = cmd_wait(args)
        assert rc == 0
        out = capsys.readouterr().out
        assert "BLUE run 100 terminated successfully" in out

    def test_wait_fails_when_blue_terminated_with_failure_without_ack(self, tmp_path, capsys):
        """With --job-id, BLUE failure state should fail wait even if run is no longer active."""
        ack = {"blue_run_id": "100", "table_mappings": {}}
        (tmp_path / "promote_ack_200").write_text(json.dumps(ack))

        args = Namespace(
            signal_dir=str(tmp_path),
            run_id="200",
            job_id="42",
            timeout=10,
            poll_interval=0.05,
        )
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = [MagicMock(run_id=200)]  # BLUE 100 not active
        mock_ws.jobs.get_run.return_value = SimpleNamespace(
            state=SimpleNamespace(
                life_cycle_state="TERMINATED",
                result_state="FAILED",
                state_message="boom",
            )
        )
        with patch("bluegreen.cli._get_ws_client", return_value=mock_ws):
            rc = cmd_wait(args)
        assert rc == 1
        err = capsys.readouterr().err
        assert "BG-C010" in err
        assert "result_state=FAILED" in err

    def test_wait_with_job_id_times_out_if_blue_still_active(self, tmp_path, capsys):
        """With --job-id, timeout still fails when BLUE remains active."""
        ack = {"blue_run_id": "100", "table_mappings": {}}
        (tmp_path / "promote_ack_200").write_text(json.dumps(ack))

        args = Namespace(
            signal_dir=str(tmp_path),
            run_id="200",
            job_id="42",
            timeout=0.3,
            poll_interval=0.05,
        )
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = [MagicMock(run_id=100), MagicMock(run_id=200)]
        with patch("bluegreen.cli._get_ws_client", return_value=mock_ws):
            rc = cmd_wait(args)
        assert rc == 1
        err = capsys.readouterr().err
        assert "BLUE ack or BLUE termination" in err

    def test_wait_fails_if_blue_errors_after_ack_during_termination_check(self, tmp_path, capsys):
        """If ack is visible but BLUE run ended failed, wait still fails."""
        ack = {"blue_run_id": "100", "table_mappings": {}}
        (tmp_path / "promote_ack_200").write_text(json.dumps(ack))
        (tmp_path / "green_100").write_text(json.dumps({"stopped_streams": ["orders"]}))

        args = Namespace(
            signal_dir=str(tmp_path),
            run_id="200",
            job_id="42",
            timeout=10,
            poll_interval=0.05,
        )
        mock_ws = MagicMock()
        mock_ws.jobs.list_runs.return_value = [MagicMock(run_id=200)]  # BLUE 100 not active
        mock_ws.jobs.get_run.return_value = SimpleNamespace(
            state=SimpleNamespace(
                life_cycle_state="TERMINATED",
                result_state="INTERNAL_ERROR",
                state_message="driver lost",
            )
        )
        with patch("bluegreen.cli._get_ws_client", return_value=mock_ws):
            rc = cmd_wait(args)
        assert rc == 1
        err = capsys.readouterr().err
        assert "BG-C010" in err
        assert "result_state=INTERNAL_ERROR" in err


# ===========================================================================
# cmd_cleanup
# ===========================================================================


class TestCmdCleanup:
    def test_cleanup_signal_files(self, tmp_path, capsys):
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)
        Path(os.path.join(signal_dir, "blue_100")).write_text("{}")
        Path(os.path.join(signal_dir, "green_100")).write_text("{}")
        Path(os.path.join(signal_dir, "promote_200")).write_text("{}")

        args = Namespace(
            signal_dir=signal_dir,
            output_base=None,
            checkpoint_base_green=None,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_cleanup(args)
        assert rc == 0
        assert len(os.listdir(signal_dir)) == 0
        captured = capsys.readouterr()
        assert "3 file(s) removed" in captured.out

    def test_cleanup_empty_signals(self, tmp_path, capsys):
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)
        args = Namespace(
            signal_dir=signal_dir,
            output_base=None,
            checkpoint_base_green=None,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_cleanup(args)
        assert rc == 0
        assert "(no signal files)" in capsys.readouterr().out

    def test_cleanup_local_green_checkpoints(self, tmp_path, capsys):
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)
        cp_green = tmp_path / "cp_green"
        (cp_green / "run_100" / "orders__green").mkdir(parents=True)
        args = Namespace(
            signal_dir=signal_dir,
            output_base=None,
            checkpoint_base_green=str(cp_green),
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_cleanup(args)
        assert rc == 0
        assert not cp_green.exists()

    def test_cleanup_green_tables_with_sdk(self, tmp_path, capsys):
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)
        mock_table = MagicMock()
        mock_table.name = "orders__green"
        mock_ws = MagicMock()
        mock_ws.tables.list.return_value = [mock_table]

        args = Namespace(
            signal_dir=signal_dir,
            output_base="catalog.schema",
            checkpoint_base_green=None,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=mock_ws):
            rc = cmd_cleanup(args)
        assert rc == 0
        mock_ws.tables.delete.assert_called_once()

    def test_cleanup_no_green_tables(self, tmp_path, capsys):
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)
        mock_ws = MagicMock()
        mock_ws.tables.list.return_value = []

        args = Namespace(
            signal_dir=signal_dir,
            output_base="catalog.schema",
            checkpoint_base_green=None,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=mock_ws):
            rc = cmd_cleanup(args)
        assert rc == 0
        assert "(no green tables)" in capsys.readouterr().out

    def test_cleanup_bad_output_base_format(self, tmp_path, capsys):
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)
        mock_ws = MagicMock()

        args = Namespace(
            signal_dir=signal_dir,
            output_base="just_a_catalog",
            checkpoint_base_green=None,
        )
        with patch("bluegreen.cli._get_ws_client", return_value=mock_ws):
            rc = cmd_cleanup(args)
        assert rc == 0
        assert "catalog.schema" in capsys.readouterr().err

    def test_cleanup_nonexistent_green_checkpoints(self, tmp_path, capsys):
        signal_dir = str(tmp_path / "signals")
        os.makedirs(signal_dir)
        args = Namespace(
            signal_dir=signal_dir,
            output_base=None,
            checkpoint_base_green=str(tmp_path / "nonexistent"),
        )
        with patch("bluegreen.cli._get_ws_client", return_value=None):
            rc = cmd_cleanup(args)
        assert rc == 0
        assert "(does not exist)" in capsys.readouterr().out


# ===========================================================================
# Argument parsing
# ===========================================================================


class TestArgParsing:
    def test_promote_args(self):
        with (
            patch.object(
                sys,
                "argv",
                [
                    "bluegreen",
                    "promote",
                    "--signal-dir",
                    "/tmp/signals",
                    "--run-id",
                    "200",
                    "--operator",
                    "chris",
                ],
            ),
            patch("bluegreen.cli.cmd_promote", return_value=0) as mock_handler,
        ):
            with pytest.raises(SystemExit) as exc_info:
                main()
            assert exc_info.value.code == 0
            args = mock_handler.call_args[0][0]
            assert args.signal_dir == "/tmp/signals"
            assert args.run_id == "200"
            assert args.operator == "chris"

    def test_wait_args(self):
        with (
            patch.object(
                sys,
                "argv",
                [
                    "bluegreen",
                    "wait",
                    "--signal-dir",
                    "/tmp/signals",
                    "--run-id",
                    "200",
                    "--mode",
                    "hot-restart",
                    "--timeout",
                    "60",
                    "--poll-interval",
                    "5",
                ],
            ),
            patch("bluegreen.cli.cmd_wait", return_value=0) as mock_handler,
        ):
            with pytest.raises(SystemExit) as exc_info:
                main()
            assert exc_info.value.code == 0
            args = mock_handler.call_args[0][0]
            assert args.mode == "hot-restart"
            assert args.timeout == 60
            assert args.poll_interval == 5

    def test_cleanup_args(self):
        with (
            patch.object(
                sys,
                "argv",
                [
                    "bluegreen",
                    "cleanup",
                    "--signal-dir",
                    "/tmp/signals",
                    "--output-base",
                    "catalog.schema",
                    "--checkpoint-base-green",
                    "/tmp/cp_green",
                ],
            ),
            patch("bluegreen.cli.cmd_cleanup", return_value=0) as mock_handler,
        ):
            with pytest.raises(SystemExit) as exc_info:
                main()
            assert exc_info.value.code == 0
            args = mock_handler.call_args[0][0]
            assert args.output_base == "catalog.schema"
            assert args.checkpoint_base_green == "/tmp/cp_green"

    def test_missing_command_exits(self):
        with patch.object(sys, "argv", ["bluegreen"]):
            with pytest.raises(SystemExit) as exc_info:
                main()
            assert exc_info.value.code != 0

    def test_cp_args(self):
        with (
            patch.object(
                sys,
                "argv",
                [
                    "bluegreen",
                    "cp",
                    "/src",
                    "/dst",
                    "-p",
                    "64",
                    "--strategy",
                    "spark",
                    "--dry-run",
                    "--exclude",
                    "*.tmp",
                    "--exclude",
                    "*.log",
                    "--include",
                    "*.important",
                ],
            ),
            patch("bluegreen.cli.cmd_cp", return_value=0) as mock_handler,
        ):
            with pytest.raises(SystemExit) as exc_info:
                main()
            assert exc_info.value.code == 0
            args = mock_handler.call_args[0][0]
            assert args.src == "/src"
            assert args.dst == "/dst"
            assert args.partitions == 64
            assert args.strategy == "spark"
            assert args.dry_run is True
            assert args.exclude == ["*.tmp", "*.log"]
            assert args.include == ["*.important"]

    def test_sync_args(self):
        with (
            patch.object(
                sys,
                "argv",
                ["bluegreen", "sync", "/src", "/dst", "--delete", "--ignore-existing", "-n"],
            ),
            patch("bluegreen.cli.cmd_sync", return_value=0) as mock_handler,
        ):
            with pytest.raises(SystemExit) as exc_info:
                main()
            assert exc_info.value.code == 0
            args = mock_handler.call_args[0][0]
            assert args.delete is True
            assert args.ignore_existing is True
            assert args.dry_run is True

    def test_diagnose_args(self):
        with (
            patch.object(
                sys,
                "argv",
                [
                    "bluegreen",
                    "diagnose",
                    "--job-id",
                    "42",
                    "--signal-dir",
                    "/tmp/signals",
                    "--json",
                ],
            ),
            patch("bluegreen.cli.cmd_diagnose", return_value=0) as mock_handler,
        ):
            with pytest.raises(SystemExit) as exc_info:
                main()
            assert exc_info.value.code == 0
            args = mock_handler.call_args[0][0]
            assert args.job_id == 42
            assert args.json is True

    def test_check_migration_args(self):
        with (
            patch.object(
                sys,
                "argv",
                [
                    "bluegreen",
                    "check-migration",
                    "--checkpoint",
                    "/tmp/cp/orders",
                    "--provider",
                    "my.Provider",
                    "--encoding",
                    "avro",
                    "--force-migration",
                    "--json",
                ],
            ),
            patch("bluegreen.cli.cmd_check_migration", return_value=0) as mock_handler,
        ):
            with pytest.raises(SystemExit) as exc_info:
                main()
            assert exc_info.value.code == 0
            args = mock_handler.call_args[0][0]
            assert args.checkpoint == "/tmp/cp/orders"
            assert args.provider == "my.Provider"
            assert args.encoding == "avro"
            assert args.force is True
            assert args.json is True

    def test_wait_default_timeout(self):
        with (
            patch.object(
                sys,
                "argv",
                ["bluegreen", "wait", "--signal-dir", "/tmp/s", "--run-id", "1"],
            ),
            patch("bluegreen.cli.cmd_wait", return_value=0) as mock_handler,
        ):
            with pytest.raises(SystemExit):
                main()
            args = mock_handler.call_args[0][0]
            assert args.mode == "auto"
            assert args.timeout == 300
            assert args.poll_interval == 15

    def test_cp_default_partitions(self):
        with (
            patch.object(
                sys,
                "argv",
                ["bluegreen", "cp", "/src", "/dst"],
            ),
            patch("bluegreen.cli.cmd_cp", return_value=0) as mock_handler,
        ):
            with pytest.raises(SystemExit):
                main()
            args = mock_handler.call_args[0][0]
            assert args.partitions == 32
            assert args.strategy == "auto"


# ===========================================================================
# _get_spark
# ===========================================================================


class TestGetSpark:
    def test_active_session_returned(self, tmp_path):
        """If an active SparkSession exists, it's returned directly."""
        from bluegreen.cli import _get_spark

        mock_spark = MagicMock()
        with patch("pyspark.sql.SparkSession") as mock_cls:
            mock_cls.getActiveSession.return_value = mock_spark
            result = _get_spark(Namespace())
        assert result is mock_spark

    def test_no_session_no_connect_exits(self, tmp_path):
        """Without active session or databricks-connect, exits."""
        from bluegreen.cli import _get_spark

        with patch("pyspark.sql.SparkSession") as mock_cls:
            mock_cls.getActiveSession.return_value = None
            with patch.dict(sys.modules, {"databricks.connect": None}):
                with pytest.raises((SystemExit, ImportError)):
                    _get_spark(Namespace())
