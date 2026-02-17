"""
Unit tests for bluegreen.fileops pure functions.

These test _glob_to_regex, CopyResult (including to_dict / JSON output),
_timing_stats, and SourceFileVanishedError without requiring a SparkSession.
"""

from __future__ import annotations

import json
import re

import pytest

from bluegreen.fileops import CopyResult, SourceFileVanishedError, _glob_to_regex, _timing_stats

# ===========================================================================
# _glob_to_regex
# ===========================================================================


class TestGlobToRegex:
    def test_literal_match(self):
        pattern = _glob_to_regex("file.txt")
        assert re.match(pattern, "file.txt")
        assert re.match(pattern, "/file.txt")
        assert not re.match(pattern, "other.txt")

    def test_star_matches_any(self):
        pattern = _glob_to_regex("*.txt")
        assert re.match(pattern, "file.txt")
        assert re.match(pattern, "/deep/nested/file.txt")
        assert not re.match(pattern, "file.csv")

    def test_question_mark_matches_one(self):
        pattern = _glob_to_regex("file?.txt")
        assert re.match(pattern, "file1.txt")
        assert re.match(pattern, "/fileA.txt")
        assert not re.match(pattern, "file12.txt")

    def test_dot_is_escaped(self):
        pattern = _glob_to_regex("*.log")
        assert re.match(pattern, "app.log")
        assert not re.match(pattern, "appXlog")

    def test_special_chars_escaped(self):
        pattern = _glob_to_regex("file[1].txt")
        assert re.match(pattern, "file[1].txt")
        assert not re.match(pattern, "file1.txt")

    def test_double_star(self):
        """** becomes .*.* which matches multi-level paths."""
        pattern = _glob_to_regex("**/*.txt")
        assert re.match(pattern, "dir/file.txt")
        assert re.match(pattern, "/a/b/c/file.txt")

    def test_exact_match(self):
        pattern = _glob_to_regex("exact_match")
        assert re.match(pattern, "exact_match")
        assert re.match(pattern, "/exact_match")
        assert not re.match(pattern, "exact_match_extra")

    def test_optional_leading_slash(self):
        pattern = _glob_to_regex("data/*.csv")
        assert re.match(pattern, "data/file.csv")
        assert re.match(pattern, "/data/file.csv")

    def test_anchored_start_and_end(self):
        """Regex is anchored: partial matches should fail."""
        pattern = _glob_to_regex("*.txt")
        assert not re.match(pattern, "file.txt.bak")

    def test_empty_pattern(self):
        pattern = _glob_to_regex("")
        assert re.match(pattern, "")
        assert re.match(pattern, "/")

    def test_backslash_escaped(self):
        pattern = _glob_to_regex("a\\b.txt")
        assert re.match(pattern, "a\\b.txt")

    def test_caret_escaped(self):
        pattern = _glob_to_regex("^prefix")
        assert re.match(pattern, "^prefix")

    def test_dollar_escaped(self):
        pattern = _glob_to_regex("suffix$")
        assert re.match(pattern, "suffix$")

    def test_pipe_escaped(self):
        pattern = _glob_to_regex("a|b")
        assert re.match(pattern, "a|b")
        assert not re.match(pattern, "a")
        assert not re.match(pattern, "b")


# ===========================================================================
# CopyResult
# ===========================================================================


class TestCopyResult:
    def test_defaults(self):
        r = CopyResult()
        assert r.files_found == 0
        assert r.files_copied == 0
        assert r.files_skipped == 0
        assert r.files_failed == 0
        assert r.files_deleted == 0
        assert r.bytes_copied == 0
        assert r.elapsed_seconds == 0.0
        assert r.dry_run is False

    def test_throughput_calculation(self):
        r = CopyResult(bytes_copied=1024, elapsed_seconds=2.0, files_copied=10)
        assert r.throughput_bytes_per_sec == 512.0
        assert r.files_per_sec == 5.0

    def test_throughput_zero_elapsed(self):
        r = CopyResult(bytes_copied=1024, elapsed_seconds=0.0)
        assert r.throughput_bytes_per_sec == 0.0

    def test_files_per_sec_zero_elapsed(self):
        r = CopyResult(files_copied=10, elapsed_seconds=0.0)
        assert r.files_per_sec == 0.0

    def test_failures_field(self):
        r = CopyResult(failures=[{"src": "/a/b", "error": "not found"}])
        assert r.failures is not None
        assert len(r.failures) == 1

    # ── __str__ is JSON ─────────────────────────────────────────────────

    def test_str_is_valid_json(self):
        r = CopyResult(
            files_found=100,
            files_copied=95,
            files_failed=2,
            bytes_copied=1024 * 1024,
            elapsed_seconds=5.0,
            strategy="mapInArrow",
        )
        d = json.loads(str(r))
        assert d["files_found"] == 100
        assert d["files_copied"] == 95
        assert d["files_failed"] == 2
        assert d["strategy"] == "mapInArrow"

    def test_str_not_pretty_printed(self):
        r = CopyResult(strategy="mapInArrow")
        s = str(r)
        assert "\n" not in s

    # ── to_dict compact ─────────────────────────────────────────────────

    def test_to_dict_compact_cp(self):
        r = CopyResult(
            files_found=100,
            files_copied=95,
            files_skipped=3,
            files_failed=2,
            bytes_copied=1024 * 1024,
            elapsed_seconds=5.0,
            strategy="mapInArrow",
        )
        d = r.to_dict()
        assert d["status"] == "completed"
        assert d["operation"] == "cp"
        assert d["files_found"] == 100
        assert d["files_copied"] == 95
        assert d["files_failed"] == 2
        assert d["bytes"] == 1024 * 1024
        assert d["elapsed_seconds"] == 5.0
        assert "throughput_mb_per_sec" in d
        assert "files_per_sec" in d
        # compact mode should NOT include verbose fields
        assert "p50_ms" not in d
        assert "min_file_bytes" not in d
        assert "partitions" not in d
        assert "failures" not in d

    def test_to_dict_compact_rm(self):
        r = CopyResult(
            files_found=50,
            files_deleted=50,
            bytes_copied=2048,
            elapsed_seconds=1.0,
            strategy="rm/mapInArrow",
        )
        d = r.to_dict()
        assert d["operation"] == "rm"
        assert d["files_deleted"] == 50
        # delete-only: files_copied omitted
        assert "files_copied" not in d

    def test_to_dict_compact_sync(self):
        r = CopyResult(
            files_found=10,
            files_copied=5,
            files_deleted=3,
            elapsed_seconds=2.0,
            strategy="sync/mapInArrow",
        )
        d = r.to_dict()
        assert d["operation"] == "sync"
        assert d["files_copied"] == 5
        assert d["files_deleted"] == 3

    def test_to_dict_dry_run(self):
        r = CopyResult(
            files_found=10,
            files_copied=10,
            dry_run=True,
            strategy="mapInArrow",
        )
        d = r.to_dict()
        assert d["status"] == "dry_run"
        # no throughput on dry run
        assert "throughput_mb_per_sec" not in d
        assert "files_per_sec" not in d

    def test_to_dict_no_throughput_zero_bytes(self):
        r = CopyResult(
            files_copied=10,
            bytes_copied=0,
            elapsed_seconds=1.0,
            strategy="mapInArrow",
        )
        d = r.to_dict()
        assert "throughput_mb_per_sec" not in d
        assert "files_per_sec" in d

    # ── to_dict verbose ─────────────────────────────────────────────────

    def test_to_dict_verbose_includes_stats(self):
        r = CopyResult(
            files_found=100,
            files_copied=100,
            files_skipped=2,
            bytes_copied=1024 * 1024,
            elapsed_seconds=5.0,
            strategy="mapInArrow",
        )
        r._stats.update(
            partitions=32,
            min_file_bytes=128,
            max_file_bytes=26214400,
            avg_file_bytes=1572864.0,
            p50_ms=1.2,
            p99_ms=15.3,
            avg_ms=2.1,
            total_io_ms=6420.0,
        )
        d = r.to_dict(verbose=True)
        assert d["partitions"] == 32
        assert d["min_file_bytes"] == 128
        assert d["max_file_bytes"] == 26214400
        assert d["avg_file_bytes"] == 1572864.0
        assert d["p50_ms"] == 1.2
        assert d["p99_ms"] == 15.3
        assert d["avg_ms"] == 2.1
        assert d["total_io_ms"] == 6420.0
        assert d["parallelism_factor"] > 0
        assert d["files_skipped"] == 2

    def test_to_dict_verbose_includes_failures(self):
        r = CopyResult(
            files_found=10,
            files_failed=2,
            failures=[
                {"src": "/a/b", "error": "Permission denied"},
                {"src": "/c/d", "error": "Disk full"},
            ],
            elapsed_seconds=1.0,
            strategy="mapInArrow",
        )
        d = r.to_dict(verbose=True)
        assert len(d["failures"]) == 2
        assert d["failures"][0]["error"] == "Permission denied"

    def test_to_dict_verbose_no_failures_key_when_none(self):
        r = CopyResult(
            files_found=10,
            files_copied=10,
            elapsed_seconds=1.0,
            strategy="mapInArrow",
        )
        d = r.to_dict(verbose=True)
        assert "failures" not in d

    def test_to_dict_verbose_empty_stats(self):
        """Verbose mode with no _stats populated still works."""
        r = CopyResult(
            files_found=10,
            files_copied=10,
            elapsed_seconds=1.0,
            strategy="mapInArrow",
        )
        d = r.to_dict(verbose=True)
        assert "partitions" not in d
        assert "p50_ms" not in d


# ===========================================================================
# _timing_stats
# ===========================================================================


class TestTimingStats:
    def test_empty_list(self):
        assert _timing_stats([]) == {}

    def test_single_value(self):
        s = _timing_stats([5.0])
        assert s["p50_ms"] == 5.0
        assert s["p99_ms"] == 5.0
        assert s["avg_ms"] == 5.0
        assert s["total_io_ms"] == 5.0

    def test_multiple_values(self):
        vals = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
        s = _timing_stats(vals)
        assert s["p50_ms"] == 6.0  # index 10//2 = 5 → 6.0
        assert s["p99_ms"] == 10.0  # ~99th percentile
        assert s["avg_ms"] == pytest.approx(5.5)
        assert s["total_io_ms"] == pytest.approx(55.0)

    def test_sorts_input(self):
        vals = [10.0, 1.0, 5.0]
        s = _timing_stats(vals)
        assert s["p50_ms"] == 5.0

    def test_large_list(self):
        vals = [float(i) for i in range(1000)]
        s = _timing_stats(vals)
        assert s["p50_ms"] == 500.0
        assert s["p99_ms"] == 990.0
        assert s["avg_ms"] == pytest.approx(499.5)


# ===========================================================================
# SourceFileVanishedError
# ===========================================================================


class TestSourceFileVanishedError:
    def test_basic(self):
        err = SourceFileVanishedError(5)
        assert err.vanished_count == 5
        assert "5 source file(s) vanished" in str(err)

    def test_with_examples(self):
        err = SourceFileVanishedError(3, ["/a/b.txt", "/c/d.txt", "/e/f.txt"])
        assert err.vanished_count == 3
        assert err.examples == ["/a/b.txt", "/c/d.txt", "/e/f.txt"]
        s = str(err)
        assert "/a/b.txt" in s
        assert "/c/d.txt" in s

    def test_truncated_examples(self):
        examples = [f"/file_{i}.txt" for i in range(10)]
        err = SourceFileVanishedError(10, examples)
        s = str(err)
        assert "and 5 more" in s

    def test_is_runtime_error(self):
        err = SourceFileVanishedError(1)
        assert isinstance(err, RuntimeError)

    def test_zero_vanished(self):
        err = SourceFileVanishedError(0)
        assert err.vanished_count == 0
        assert "0 source file(s) vanished" in str(err)

    def test_empty_examples(self):
        err = SourceFileVanishedError(2, [])
        assert err.examples == []
        s = str(err)
        assert "2 source file(s) vanished" in s
