"""
Blue-green deployment diagnostic utility.

Inspects signal files, active runs, checkpoints, and stream state to
root-cause problems and suggest remediation steps.

**No Spark dependency** — only the Databricks SDK is needed for remote
checks (Jobs API, Volumes file access, Unity Catalog tables).  For
purely local paths, even the SDK is optional.

Usage — from a Databricks notebook or any Python environment::

    from bluegreen.diagnose import HealthCheck
    dx = HealthCheck(
        job_id=123456789,
        signal_dir="/Volumes/catalog/schema/vol/signals/rtm",
        checkpoint_base="/Volumes/catalog/schema/vol/checkpoints/rtm",
    )
    dx.run()           # prints a full report
    dx.run(json=True)  # returns dict instead of printing

Usage — CLI (CI, local dev, anywhere)::

    python -m bluegreen.diagnose --job-id 123456789 \\
                                 --signal-dir /Volumes/.../signals/rtm

    # Local paths work without any SDK/Spark:
    python -m bluegreen.diagnose --signal-dir /tmp/signals
"""

from __future__ import annotations

import json as _json
import logging
import time
from dataclasses import dataclass, field

from bluegreen._fs import FileIO, is_remote

log = logging.getLogger("bluegreen.diagnose")

# ── severity ────────────────────────────────────────────────────────────────

CRITICAL = "CRITICAL"
WARNING = "WARNING"
INFO = "INFO"
OK = "OK"

_SEVERITY_ORDER = {OK: 0, INFO: 1, WARNING: 2, CRITICAL: 3}
_SEVERITY_ICON = {OK: "✓", INFO: "i", WARNING: "⚠", CRITICAL: "✗"}


# ── data model ──────────────────────────────────────────────────────────────


@dataclass
class Finding:
    """A single diagnostic finding."""

    check: str
    severity: str
    message: str
    remediation: str = ""
    details: dict = field(default_factory=dict)


@dataclass
class SignalSnapshot:
    """Parsed view of all signal files currently in the signal directory."""

    stop_signals: list[dict] = field(default_factory=list)
    ack_signals: list[dict] = field(default_factory=list)
    promote_signals: list[dict] = field(default_factory=list)
    promote_ack_signals: list[dict] = field(default_factory=list)
    unknown_files: list[str] = field(default_factory=list)


# ── core diagnostic engine ──────────────────────────────────────────────────


class HealthCheck:
    """
    Run all diagnostic checks against a blue-green job.

    No Spark dependency.  Uses the Databricks SDK (``databricks-sdk``)
    for Jobs API calls and remote file access (Volumes / DBFS).  Local
    paths are handled via ``pathlib`` with no external deps at all.

    Parameters
    ----------
    job_id : int or str or None
        The Databricks job ID to diagnose.  When provided, the utility
        queries the Jobs API for active runs, job config, etc.
    signal_dir : str or None
        Path to the signal directory (local or /Volumes/...).
    checkpoint_base : str or None
        Path to the checkpoint base directory.
    checkpoint_base_green : str or None
        Path to the green checkpoint base directory.
    output_base : str or None
        Unity Catalog ``catalog.schema`` prefix used to check for
        leftover ``__green`` tables.
    """

    def __init__(
        self,
        job_id: int | str | None = None,
        signal_dir: str | None = None,
        checkpoint_base: str | None = None,
        checkpoint_base_green: str | None = None,
        output_base: str | None = None,
    ):
        self.job_id = int(job_id) if job_id is not None else None
        self.signal_dir = signal_dir
        self.checkpoint_base = checkpoint_base
        self.checkpoint_base_green = checkpoint_base_green
        self.output_base = output_base
        self.findings: list[Finding] = []
        self._ws_client = None
        self._dbutils = self._resolve_dbutils()
        self._fs: FileIO | None = None  # lazy-init via _get_fs()

    # ── SDK / dbutils access (lazy) ──────────────────────────────────────

    @property
    def _ws(self):
        """Lazy-init a WorkspaceClient.  Returns None if SDK is missing."""
        if self._ws_client is None:
            try:
                from databricks.sdk import WorkspaceClient

                self._ws_client = WorkspaceClient()
            except Exception:
                return None
        return self._ws_client

    @staticmethod
    def _resolve_dbutils():
        """Try to grab dbutils from the Databricks Runtime environment."""
        # In Databricks notebooks, dbutils is injected as a global.
        import builtins

        dbu = getattr(builtins, "dbutils", None)
        if dbu is not None:
            return dbu
        # Fallback: construct from SparkSession if pyspark is around.
        try:
            from pyspark.dbutils import DBUtils
            from pyspark.sql import SparkSession

            spark = SparkSession.getActiveSession()
            if spark:
                return DBUtils(spark)
        except Exception:
            pass
        return None

    # ── helpers ──────────────────────────────────────────────────────────

    def _get_fs(self) -> FileIO:
        """Lazy-create a :class:`FileIO` wired to ws + dbutils."""
        if self._fs is None:
            self._fs = FileIO(dbutils=self._dbutils, ws=self._ws)
        return self._fs

    @staticmethod
    def _is_remote(path: str) -> bool:
        """True if the path lives on Databricks (Volumes or DBFS)."""
        return is_remote(path)

    @property
    def _can_access_cluster_fs(self) -> bool:
        """True if we can inspect paths on the cluster (SDK or dbutils)."""
        return self._dbutils is not None or self._ws is not None

    def _file_exists(self, path: str) -> bool:
        return self._get_fs().file_exists(path)

    def _read_file(self, path: str) -> str:
        return self._get_fs().read_file(path)

    def _list_dir(self, path: str) -> list[str]:
        return self._get_fs().list_dir(path)

    def _parse_json_safe(self, text: str) -> dict | str:
        try:
            return _json.loads(text)
        except (_json.JSONDecodeError, ValueError):
            return text

    def _add(self, check: str, severity: str, message: str, remediation: str = "", **details):
        self.findings.append(
            Finding(
                check=check,
                severity=severity,
                message=message,
                remediation=remediation,
                details=details,
            )
        )

    # ── signal snapshot ─────────────────────────────────────────────────

    def _snapshot_signals(self) -> SignalSnapshot:
        snap = SignalSnapshot()
        if not self.signal_dir:
            return snap

        for name in self._list_dir(self.signal_dir):
            full = f"{self.signal_dir}/{name}"
            content = self._parse_json_safe(self._read_file(full))
            entry = {"file": name, "path": full, "content": content}

            if name.startswith("blue_"):
                snap.stop_signals.append(entry)
            elif name.startswith("green_"):
                snap.ack_signals.append(entry)
            elif name.startswith("promote_ack_"):
                snap.promote_ack_signals.append(entry)
            elif name.startswith("promote_"):
                snap.promote_signals.append(entry)
            else:
                snap.unknown_files.append(name)

        return snap

    # ── individual checks ───────────────────────────────────────────────

    def _check_signal_dir(self):
        """Verify signal directory exists and is accessible."""
        check = "signal_directory"
        if not self.signal_dir:
            self._add(
                check,
                CRITICAL,
                "No signal directory configured.",
                "Pass signal_dir= to HealthCheck() or --signal-dir on the CLI.",
            )
            return
        if not self._file_exists(self.signal_dir):
            self._add(
                check,
                CRITICAL,
                f"Signal directory does not exist: {self.signal_dir}",
                "Create the directory (e.g. dbutils.fs.mkdirs()) and ensure the cluster "
                "has read/write access to it.",
            )
            return
        self._add(check, OK, f"Signal directory exists: {self.signal_dir}")

    def _check_active_runs(self):
        """Query the Jobs API for concurrent runs and validate role assignment."""
        check = "active_runs"
        if self.job_id is None:
            self._add(
                check,
                INFO,
                "No job_id provided — skipping active run check.",
                "Pass job_id= to HealthCheck() or --job-id on the CLI.",
            )
            return

        ws = self._ws
        if not ws:
            self._add(
                check,
                WARNING,
                "Databricks SDK not available — cannot check active runs.",
                "Install databricks-sdk and configure auth.",
            )
            return

        try:
            runs = list(ws.jobs.list_runs(job_id=self.job_id, active_only=True))
        except Exception as e:
            self._add(
                check,
                WARNING,
                f"Could not query Jobs API for job {self.job_id}: {e}",
                "Verify you have permissions to call the Jobs API "
                "(jobs.list_runs). Check the service principal / PAT token.",
            )
            return

        if len(runs) == 0:
            self._add(
                check, OK, f"No active runs for job {self.job_id}. Nothing is running right now."
            )
        elif len(runs) == 1:
            r = runs[0]
            self._add(
                check,
                OK,
                f"1 active run for job {self.job_id}: "
                f"run_id={r.run_id} (BLUE). No cutover in progress.",
                details={"active_runs": [r.run_id]},
            )
        elif len(runs) == 2:
            run_ids = sorted(r.run_id for r in runs)
            self._add(
                check,
                INFO,
                f"2 active runs for job {self.job_id}: "
                f"{run_ids[0]} (BLUE) and {run_ids[1]} (GREEN). "
                "Cutover is in progress.",
                details={"active_runs": run_ids},
            )
        else:
            run_ids = [r.run_id for r in runs]
            self._add(
                check,
                CRITICAL,
                f"Found {len(runs)} active runs for job {self.job_id}: "
                f"{run_ids}. Blue-green expects at most 2.",
                "Cancel extra runs manually via the Databricks Jobs UI, "
                "then verify the job has max_concurrent_runs=2.",
            )

    def _check_orphaned_signals(self, snap: SignalSnapshot):
        """Detect stale signals left behind by previous runs."""
        check = "orphaned_signals"
        if not snap.stop_signals and not snap.ack_signals and not snap.promote_signals:
            self._add(check, OK, "No signal files present — clean state.")
            return

        now = time.time()
        stale_threshold = 3600  # signals older than 1 hour are suspicious

        stale = []
        all_signals = (
            snap.stop_signals + snap.ack_signals + snap.promote_signals + snap.promote_ack_signals
        )
        for sig in all_signals:
            ts = None
            if isinstance(sig["content"], dict):
                ts = sig["content"].get("timestamp")
            if ts and (now - ts) > stale_threshold:
                age_h = round((now - ts) / 3600, 1)
                stale.append(f"{sig['file']} ({age_h}h old)")

        if stale:
            self._add(
                check,
                WARNING,
                f"Found {len(stale)} stale signal(s) older than 1h: {', '.join(stale)}",
                f"Clean up with: dbutils.fs.rm('{self.signal_dir}', recurse=True) — "
                f"but only if no cutover is in progress. Then recreate the directory.",
                stale_files=stale,
            )
        else:
            self._add(
                check,
                OK,
                f"{len(snap.stop_signals)} stop, {len(snap.ack_signals)} ack, "
                f"{len(snap.promote_signals)} promote signal(s) present and recent.",
            )

    def _check_cutover_state(self, snap: SignalSnapshot):
        """Determine whether a cutover is in progress, completed, or stuck."""
        check = "cutover_state"

        has_stop = len(snap.stop_signals) > 0
        has_ack = len(snap.ack_signals) > 0
        has_promote = len(snap.promote_signals) > 0
        has_promote_ack = len(snap.promote_ack_signals) > 0

        if not has_stop and not has_ack and not has_promote:
            self._add(check, OK, "No cutover in progress. System is steady-state.")
            return

        # ── Blue-green mode checks ────────────────────────────────────────
        if has_promote and not has_promote_ack and not has_stop:
            self._add(
                check,
                WARNING,
                "Promote signal found but GREEN has not written promote_ack yet. "
                "Cutover may be in early stages, or GREEN's listener is not running.",
                "1) Check that GREEN is running and its signal listener is alive.\n"
                "2) Look at GREEN's driver logs for listener errors.\n"
                "3) If GREEN is dead, cancel it and restart the job — "
                "a new GREEN will detect the promote file.",
            )

        if has_promote_ack and has_stop and not has_ack:
            # GREEN promoted, told BLUE to stop, but BLUE hasn't acked
            stop_age = self._signal_age(snap.stop_signals[0])
            if stop_age and stop_age > 120:
                self._add(
                    check,
                    CRITICAL,
                    f"BLUE was told to stop {round(stop_age)}s ago but has "
                    "not acknowledged. BLUE may be hung or the listener is dead.",
                    "1) Check BLUE's driver logs for errors or hangs.\n"
                    "2) If BLUE is unresponsive, cancel it from the Jobs UI.\n"
                    "3) After BLUE is stopped, manually write the ack file:\n"
                    f"   dbutils.fs.put('{self.signal_dir}/green_<blue_run_id>', "
                    "'{{\"manual_ack\": true}}', overwrite=True)",
                )
            else:
                self._add(
                    check,
                    INFO,
                    "Cutover in progress: BLUE received stop signal, waiting for ack. "
                    "Streams are draining.",
                )

        # ── Hot-restart mode checks ──────────────────────────────────────
        if has_stop and not has_ack and not has_promote:
            stop_age = self._signal_age(snap.stop_signals[0])
            if stop_age and stop_age > 300:
                self._add(
                    check,
                    CRITICAL,
                    f"Stop signal sent {round(stop_age)}s ago with no ack. "
                    f"BLUE is likely stuck or crashed.",
                    "1) Check BLUE's driver logs for errors.\n"
                    "2) If BLUE is not running, cancel the run from the Jobs UI.\n"
                    "3) Clean up signals:\n"
                    f"   dbutils.fs.rm('{self.signal_dir}', recurse=True)",
                )
            elif stop_age and stop_age > 60:
                self._add(
                    check,
                    WARNING,
                    f"Stop signal has been pending for {round(stop_age)}s. "
                    f"BLUE streams may be slow to drain.",
                    "Give BLUE more time (streams call stop(timeout=30) per stream). "
                    "If it still doesn't ack, check driver logs.",
                )
            else:
                self._add(
                    check, INFO, "Cutover in progress: BLUE received stop signal, waiting for ack."
                )

        if has_stop and has_ack:
            self._add(
                check,
                WARNING,
                "Cutover completed: both stop and ack signals present. "
                "Signals should be cleaned up before the next deployment.",
                f"Clean up: dbutils.fs.rm('{self.signal_dir}', recurse=True)\n"
                "Then recreate the directory before the next run.",
            )

    def _check_checkpoints(self):
        """Verify checkpoint directories exist and contain data."""
        check = "checkpoints"
        if not self.checkpoint_base:
            self._add(check, INFO, "No checkpoint_base configured — skipping.")
            return

        if not self._is_remote(self.checkpoint_base) and not self._dbutils:
            self._add(
                check,
                WARNING,
                f"checkpoint_base is a local path: "
                f"{self.checkpoint_base} — skipping. "
                "Cannot inspect checkpoints on the cluster "
                "from here.",
                "Re-run with a /Volumes/... or dbfs:/ path, "
                "or run the health check from within the "
                "Databricks workspace.",
            )
            return

        if not self._file_exists(self.checkpoint_base):
            self._add(
                check,
                WARNING,
                f"Checkpoint base does not exist: {self.checkpoint_base}",
                "This is expected on the very first run. If this is not the first run, "
                "checkpoints may have been accidentally deleted — the stream will replay "
                "from the beginning.",
            )
            return

        streams = self._list_dir(self.checkpoint_base)
        if not streams:
            self._add(
                check,
                WARNING,
                f"Checkpoint base exists but is empty: {self.checkpoint_base}",
                "Streams have not created any checkpoints yet. "
                "Verify that streams have started successfully.",
            )
            return

        issues = []
        for stream_name in streams:
            cp_path = f"{self.checkpoint_base}/{stream_name}"
            files = self._list_dir(cp_path)
            has_offsets = "offsets" in files
            has_commits = "commits" in files
            has_done = "_DONE" in files

            if not has_offsets:
                issues.append(f"{stream_name}: missing 'offsets' directory")
            if not has_commits and has_offsets:
                issues.append(
                    f"{stream_name}: has offsets but no commits — "
                    "stream may have started but never completed a batch"
                )
            if has_done:
                issues.append(
                    f"{stream_name}: _DONE marker present — "
                    "this stream was gracefully shut down by bluegreen"
                )

        if issues:
            self._add(
                check,
                WARNING,
                "Checkpoint issues found:\n  - " + "\n  - ".join(issues),
                "• Missing offsets: stream never started or checkpoint was deleted.\n"
                "• No commits: stream started but no micro-batch completed. "
                "Check for source/transform errors in driver logs.\n"
                "• _DONE marker: expected after graceful shutdown. "
                "Remove the marker if you need to restart from where it left off.",
            )
        else:
            self._add(check, OK, f"Checkpoints healthy: {', '.join(streams)}")

    def _check_green_checkpoints(self):
        """Check for leftover green checkpoint directories."""
        check = "green_checkpoints"
        if not self.checkpoint_base_green:
            self._add(check, INFO, "No checkpoint_base_green configured — skipping.")
            return

        if not self._is_remote(self.checkpoint_base_green) and not self._dbutils:
            self._add(
                check,
                WARNING,
                f"checkpoint_base_green is a local path: "
                f"{self.checkpoint_base_green} — skipping. "
                "Cannot inspect green checkpoints on the "
                "cluster from here.",
                "Re-run with a /Volumes/... or dbfs:/ path, "
                "or run the health check from within the "
                "Databricks workspace.",
            )
            return

        if not self._file_exists(self.checkpoint_base_green):
            self._add(check, OK, "No green checkpoints present.")
            return

        entries = self._list_dir(self.checkpoint_base_green)
        green_dirs = []
        for entry in entries:
            sub_entries = self._list_dir(f"{self.checkpoint_base_green}/{entry}")
            for sub in sub_entries:
                if sub.endswith("__green"):
                    green_dirs.append(f"{entry}/{sub}")

        if green_dirs:
            self._add(
                check,
                WARNING,
                f"Found {len(green_dirs)} green checkpoint dir(s) from previous cutovers: "
                f"{', '.join(green_dirs[:5])}{'...' if len(green_dirs) > 5 else ''}",
                "These are safe to delete after a successful cutover:\n"
                f"  dbutils.fs.rm('{self.checkpoint_base_green}', recurse=True)",
            )
        else:
            self._add(check, OK, "Green checkpoint base exists with no stale green dirs.")

    def _check_listener_health(self):
        """Heuristic check for signal listener failures from driver logs (if accessible)."""
        check = "listener_health"
        # We can only infer listener health from the signal state — if we're
        # running in-process we'd have the StreamOperator object, but this
        # utility is designed to be run standalone.
        #
        # Instead, we check for the telltale sign of a dead listener: a
        # green ack that was never written despite a stop signal being present
        # for a long time.  This is already covered by _check_cutover_state,
        # so here we just add a general note.
        self._add(
            check,
            INFO,
            "Listener health cannot be checked externally. "
            "Look for 'Listener error' or 'Signal listener died' in the driver logs.",
            "If the listener died:\n"
            "1) The job should have FAILED with a RuntimeError.\n"
            "2) Restart the job — it will start as BLUE if the previous run is gone.\n"
            "3) If listener errors are frequent, check connectivity to the signal "
            "directory (Volume mount health, permissions).",
        )

    def _check_green_tables(self):
        """Look for leftover green Delta tables from blue-green mode."""
        check = "green_tables"
        if not self.output_base:
            self._add(
                check,
                INFO,
                "No output_base provided — skipping green table check.",
                "Pass output_base='catalog.schema' to check for leftover __green tables.",
            )
            return

        parts = self.output_base.split(".")
        if len(parts) != 2:
            self._add(
                check,
                INFO,
                f"output_base '{self.output_base}' is not in "
                "catalog.schema format — skipping green table check.",
            )
            return

        catalog, schema = parts
        ws = self._ws
        if not ws:
            self._add(
                check,
                WARNING,
                "Databricks SDK not available — cannot check for leftover green tables.",
                "Install databricks-sdk and configure auth to enable this check.",
            )
            return

        try:
            tables = [
                t
                for t in ws.tables.list(catalog_name=catalog, schema_name=schema)
                if t.name and t.name.endswith("__green")
            ]
        except Exception as e:
            self._add(
                check,
                WARNING,
                f"Could not list tables in {catalog}.{schema}: {e}",
                "Verify your auth has access to the catalog/schema.",
            )
            return

        if tables:
            table_names = [t.name for t in tables]
            self._add(
                check,
                WARNING,
                f"Found {len(tables)} leftover green table(s): "
                f"{', '.join(table_names[:10])}"
                f"{'...' if len(tables) > 10 else ''}",
                "After verifying promotion is complete, drop these:\n"
                + "\n".join(
                    f"  DROP TABLE IF EXISTS {catalog}.{schema}.{t};" for t in table_names[:10]
                ),
            )
        else:
            self._add(check, OK, "No leftover green tables found.")

    def _check_job_config(self):
        """Validate that the job has max_concurrent_runs=2."""
        check = "job_config"
        if self.job_id is None:
            self._add(
                check,
                INFO,
                "No job_id provided — skipping job config check.",
                "Pass job_id= to HealthCheck() or --job-id on the CLI.",
            )
            return

        ws = self._ws
        if not ws:
            self._add(
                check,
                WARNING,
                "Databricks SDK not available — cannot check job config.",
                "Install databricks-sdk and configure auth.",
            )
            return

        try:
            job = ws.jobs.get(self.job_id)
        except Exception as e:
            self._add(
                check,
                WARNING,
                f"Could not fetch job {self.job_id} config: {e}",
                "Verify you have permissions to call jobs.get.",
            )
            return

        mcr = getattr(job.settings, "max_concurrent_runs", None)
        if mcr != 2:
            self._add(
                check,
                CRITICAL,
                f"Job {self.job_id} max_concurrent_runs is {mcr}, expected 2.",
                "Blue-green requires exactly 2 concurrent runs: "
                "one BLUE, one GREEN.\n"
                "Update the job config:\n"
                f"  databricks jobs update {self.job_id} "
                '--json \'{"settings": {"max_concurrent_runs": 2}}\'',
            )
        else:
            self._add(check, OK, f"Job {self.job_id} max_concurrent_runs=2 — correct.")

    def _check_run_signal_coherence(self, snap: SignalSnapshot):
        """Cross-reference active runs with signal state.

        Catches failures that neither check spots alone:
        - BLUE crashed without acking (TLA+ AckBeforeSoleWriter)
        - Prolonged dual-writer overlap (TLA+ fairness / liveness)
        - Signals present but no runs active (incomplete cleanup)
        """
        check = "run_signal_coherence"
        if self.job_id is None:
            return  # can't cross-reference without run data

        ws = self._ws
        if not ws:
            return

        try:
            runs = list(ws.jobs.list_runs(job_id=self.job_id, active_only=True))
        except Exception:
            return  # already reported by _check_active_runs

        n_runs = len(runs)
        has_stop = len(snap.stop_signals) > 0
        has_ack = len(snap.ack_signals) > 0
        has_promote = len(snap.promote_signals) > 0

        # ── BLUE crashed without acking ─────────────────────────────
        # Stop signal exists, no ack, but BLUE's run is already gone.
        # TLA+ safety: AckBeforeSoleWriter is violated in practice.
        if has_stop and not has_ack and n_runs <= 1:
            self._add(
                check,
                CRITICAL,
                "Stop signal present but BLUE's run is no longer active "
                "and no ack was written. BLUE likely crashed during "
                "shutdown (OOM, spot preemption, driver error).",
                "1) Check the terminated run's logs in the Jobs UI "
                "for the crash reason.\n"
                "2) If GREEN is still running, it is now the sole "
                "writer — but signals are dirty.\n"
                "3) Clean up signals:\n"
                f"   dbutils.fs.rm('{self.signal_dir}', recurse=True)"
                "\n4) If BLUE's checkpoint has a _DONE marker, the "
                "streams stopped cleanly despite the missing ack — "
                "the crash happened between stream stop and ack write.",
            )
            return

        # ── BLUE crashed before promote (blue-green mode) ──────────
        # One run is active, no signals at all.  Check if a recently
        # terminated run exists — if so, the active run is likely GREEN
        # waiting for promote while BLUE is dead.  With the auto-promote
        # feature (BG-E016), GREEN should detect this automatically, but
        # surface it in diagnostics regardless.
        if n_runs == 1 and not has_stop and not has_ack and not has_promote:
            try:
                all_runs = list(
                    ws.jobs.list_runs(
                        job_id=self.job_id,
                        active_only=False,
                        limit=5,
                    )
                )
                terminated = [
                    r
                    for r in all_runs
                    if r.run_id != runs[0].run_id
                    and r.state
                    and r.state.life_cycle_state
                    and r.state.life_cycle_state.value
                    in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED")
                    and r.start_time is not None
                    and runs[0].start_time is not None
                    and r.start_time < runs[0].start_time
                ]
                if terminated:
                    dead = terminated[0]
                    self._add(
                        check,
                        WARNING,
                        f"1 active run ({runs[0].run_id}) and a recently "
                        f"terminated run ({dead.run_id}, "
                        f"state={dead.state.life_cycle_state.value}). "
                        "The active run may be GREEN awaiting promote "
                        "while BLUE is dead.",
                        "With bluegreen >= this version, GREEN auto-promotes "
                        "when it detects BLUE has crashed (BG-E016). Check "
                        "GREEN's driver logs for '[BG-E016] blue_crashed_auto_promote'.\n"
                        "If GREEN is an older version without auto-promote:\n"
                        "1) Write the promote signal manually:\n"
                        f"   bluegreen promote --job-id {self.job_id} "
                        f"--signal-dir {self.signal_dir}\n"
                        "2) Do NOT restart the job — a new run would resolve "
                        "as GREEN (start-time tiebreaker), creating two GREENs "
                        "with no production writer.",
                        active_run=runs[0].run_id,
                        terminated_run=dead.run_id,
                    )
                    return
            except Exception:
                pass  # best-effort; fall through to normal checks

        # ── Prolonged dual-writer overlap ───────────────────────────
        # Two runs active but no signals written yet. In hot-restart
        # mode GREEN should signal immediately; in blue-green mode
        # it waits for promote — but either way, no signal at all
        # after GREEN has been running for a while is suspicious.
        if n_runs == 2 and not has_stop and not has_promote:
            run_ids = sorted(r.run_id for r in runs)
            self._add(
                check,
                WARNING,
                f"2 runs active ({run_ids[0]}, {run_ids[1]}) but no "
                "stop or promote signal has been written. Both "
                "instances may be writing simultaneously.",
                "Hot-restart mode: GREEN should have signaled BLUE "
                "immediately on startup. Check GREEN's driver logs "
                "for signal write errors.\n"
                "Blue-green mode: GREEN is waiting for an operator "
                "to write the promote signal. If this is expected, "
                "no action needed.\n"
                "If neither applies, one of the runs may have failed "
                "role detection — check both drivers' logs for "
                "'defaulting to BLUE'.",
            )
            return

        # ── Signals present but nothing running ─────────────────────
        # Both runs terminated but signals weren't cleaned up. Next
        # run may misinterpret stale signals.
        if n_runs == 0 and (has_stop or has_ack or has_promote):
            self._add(
                check,
                WARNING,
                "No active runs but signal files still present. "
                "Stale signals will confuse the next deployment.",
                "Clean up before starting the next run:\n"
                f"  dbutils.fs.rm('{self.signal_dir}', recurse=True)",
            )
            return

        self._add(check, OK, "Active run state is consistent with signal files.")

    def _check_green_checkpoint_integrity(self):
        """Verify GREEN checkpoint clones have actual data.

        TLA+ CheckpointBeforeStream: GREEN must have a valid cloned
        checkpoint before streaming. If the clone failed silently,
        GREEN starts from offset zero and replays all data.
        """
        check = "green_checkpoint_integrity"
        if not self.checkpoint_base or not self.checkpoint_base_green:
            return  # need both to compare

        has_local = not self._is_remote(self.checkpoint_base) or not self._is_remote(
            self.checkpoint_base_green
        )
        if not self._dbutils and has_local:
            return  # local paths, no dbutils — already warned

        if not self._file_exists(self.checkpoint_base_green):
            return  # no green checkpoints to check

        blue_streams = self._list_dir(self.checkpoint_base)
        if not blue_streams:
            return  # no BLUE checkpoints to compare against

        issues = []
        for entry in self._list_dir(self.checkpoint_base_green):
            green_subs = self._list_dir(f"{self.checkpoint_base_green}/{entry}")
            for sub in green_subs:
                if not sub.endswith("__green"):
                    continue
                green_cp = f"{self.checkpoint_base_green}/{entry}/{sub}"
                contents = self._list_dir(green_cp)
                has_offsets = "offsets" in contents
                if not has_offsets:
                    issues.append(
                        f"{entry}/{sub}: cloned checkpoint has no "
                        "offsets — GREEN may have started from "
                        "scratch instead of resuming from BLUE"
                    )

        if issues:
            self._add(
                check,
                WARNING,
                "Green checkpoint clone issues:\n  - " + "\n  - ".join(issues),
                "This means GREEN did not resume from BLUE's offsets "
                "and may have replayed the entire source. Possible "
                "causes:\n"
                "• BLUE had no checkpoint when GREEN cloned "
                "(first-ever run).\n"
                "• The checkpoint copy (dbutils.fs.cp) failed "
                "silently.\n"
                "• Permissions issue on the checkpoint Volume.\n"
                "Check GREEN's driver logs for 'No existing "
                "checkpoint' or copy errors.",
            )
        elif self._file_exists(self.checkpoint_base_green):
            self._add(check, OK, "Green checkpoint clones contain offsets.")

    # ── utility ──────────────────────────────────────────────────────────

    def _signal_age(self, signal: dict) -> float | None:
        """Return the age of a signal in seconds, or None if unknown."""
        if isinstance(signal.get("content"), dict):
            ts = signal["content"].get("timestamp")
            if ts:
                return time.time() - ts
        return None

    # ── run all checks ──────────────────────────────────────────────────

    def run(self, *, json: bool = False) -> dict | None:
        """
        Execute all diagnostic checks.

        Parameters
        ----------
        json : bool
            If True, return a dict instead of printing.  Useful for
            programmatic consumption (e.g. in a notebook cell).

        Returns
        -------
        dict or None
            When ``json=True``, returns ``{"overall": ..., "findings": [...]}``.
        """
        self.findings.clear()

        # 1. Pre-flight
        self._check_signal_dir()
        self._check_job_config()
        self._check_active_runs()

        # 2. Signal state
        snap = self._snapshot_signals()
        self._check_orphaned_signals(snap)
        self._check_cutover_state(snap)

        # 3. Cross-reference runs + signals (TLA+ coherence checks)
        self._check_run_signal_coherence(snap)

        # 4. Checkpoints
        self._check_checkpoints()
        self._check_green_checkpoints()
        self._check_green_checkpoint_integrity()

        # 5. Tables
        self._check_green_tables()

        # 6. Listener
        self._check_listener_health()

        result = self._build_result()
        if json:
            return result
        self._print_report(result)
        return None

    def _build_result(self) -> dict:
        worst = OK
        for f in self.findings:
            if _SEVERITY_ORDER[f.severity] > _SEVERITY_ORDER[worst]:
                worst = f.severity

        return {
            "job_id": self.job_id,
            "overall": worst,
            "summary": self._overall_summary(worst),
            "findings": [
                {
                    "check": f.check,
                    "severity": f.severity,
                    "message": f.message,
                    **({"remediation": f.remediation} if f.remediation else {}),
                    **({"details": f.details} if f.details else {}),
                }
                for f in self.findings
            ],
        }

    @staticmethod
    def _overall_summary(severity: str) -> str:
        return {
            OK: "All checks passed. System is healthy.",
            INFO: "System looks healthy. Some checks require manual verification.",
            WARNING: "Potential issues detected. Review warnings and remediation steps.",
            CRITICAL: "Critical issue(s) found. Immediate action required.",
        }[severity]

    def _print_report(self, result: dict):
        sev = result["overall"]
        icon = _SEVERITY_ICON[sev]
        border = "═" * 60

        job_label = f" (job {self.job_id})" if self.job_id else ""
        print(f"\n{border}")
        print(f"  {icon}  BLUE-GREEN DIAGNOSIS{job_label}: {sev}")
        print(f"  {result['summary']}")
        print(f"{border}\n")

        for f in result["findings"]:
            icon = _SEVERITY_ICON[f["severity"]]
            print(f"  {icon} [{f['severity']}] {f['check']}")
            print(f"    {f['message']}")
            if f.get("remediation"):
                print("    ► Remediation:")
                for line in f["remediation"].split("\n"):
                    print(f"      {line}")
            print()


# ── CLI entry point ─────────────────────────────────────────────────────────


def _cli():
    import argparse

    parser = argparse.ArgumentParser(
        description="Diagnose blue-green deployment state.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Examples:\n"
        "  python -m bluegreen.diagnose --job-id 123456789 "
        "--signal-dir /tmp/signals\n"
        "  python -m bluegreen.diagnose --job-id 123456789 "
        "--signal-dir dbfs:/Volumes/.../signals/rtm",
    )
    parser.add_argument(
        "--job-id",
        type=int,
        default=None,
        help="Databricks job ID to diagnose",
    )
    parser.add_argument(
        "--signal-dir",
        required=True,
        help="Path to signal directory",
    )
    parser.add_argument(
        "--checkpoint-base",
        default=None,
        help="Path to checkpoint base",
    )
    parser.add_argument(
        "--checkpoint-base-green",
        default=None,
        help="Path to green checkpoint base",
    )
    parser.add_argument(
        "--output-base",
        default=None,
        help="catalog.schema to check for leftover __green tables",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output as JSON",
    )
    args = parser.parse_args()

    dx = HealthCheck(
        job_id=args.job_id,
        signal_dir=args.signal_dir,
        checkpoint_base=args.checkpoint_base,
        checkpoint_base_green=args.checkpoint_base_green,
        output_base=args.output_base,
    )
    result = dx.run(json=args.json)
    if args.json and result:
        print(_json.dumps(result, indent=2))


if __name__ == "__main__":
    _cli()
