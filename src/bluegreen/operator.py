"""
Blue-green deployment coordinator for Spark Structured Streaming.

Supports two deployment modes:

- **Blue-green** (``mode="blue-green"``):
  GREEN writes to isolated Delta shallow-clone tables.  An operator validates
  the green output, then drops a ``promote`` signal file.  GREEN detects it,
  signals BLUE to stop, and writes a promote ack with table mappings.

- **Hot restart** (``mode="hot-restart"``):
  Both BLUE and GREEN write to the same output tables.  GREEN signals BLUE
  to stop immediately on startup.

Signal flow — hot restart
--------------------------
  1. New instance starts, queries Jobs API for other active runs.
  2. If alone → BLUE.  If another run exists → GREEN.
  3. GREEN signals BLUE to stop immediately.
  4. BLUE sees stop file → gracefully stops → writes ack.
  5. GREEN starts streaming using BLUE's checkpoint directly (no clone).

Signal flow — blue-green
--------------------------
  1-2. Same role detection.
  3. GREEN creates shallow clones of BLUE's Delta output tables, clones
     checkpoints, starts streaming to the green tables.
  4. Operator validates green output, writes ``promote_{green_run_id}``.
  5. GREEN detects promote signal → writes stop signal to BLUE → writes
     promote ack containing ``table_mappings``.
  6. BLUE sees stop file → gracefully stops → writes ack.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import sys
import threading
import time
import warnings
from contextlib import suppress
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING

from opentelemetry import trace

from bluegreen._fs import FileIO

if TYPE_CHECKING:
    from collections.abc import Callable

    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming import DataStreamWriter, StreamingQuery

log = logging.getLogger("bluegreen")
_tracer = trace.get_tracer("bluegreen.operator")

# ── Error codes ──────────────────────────────────────────────────────────────
#
# Each error is tagged [BG-Exxx] in log output for searchability.
# All errors include a `hint:` with recommended next steps.
#
#   BG-E001   too_many_active_runs       More than 2 concurrent runs detected
#   BG-E002   invalid_state_transition   State machine violated expected flow
#   BG-E003   cutover_timeout            Cutover deadline expired
#   BG-E004   listener_error             Signal listener hit a transient error
#   BG-E005   listener_died              Signal listener exhausted retries
#   BG-E006   listener_thread_crash      Listener thread exited unexpectedly
#   BG-E007   state_migration_blocked    Checkpoint state incompatible
#   BG-E008   checkpoint_clone_failed    Checkpoint copy did not complete
#   BG-E009   green_crash                GREEN instance crashed
#   BG-E010   blue_crash                 BLUE instance crashed
#   BG-E011   signal_write_failed        Could not write signal/ack file
#   BG-E012   stream_start_failed        One or more streams failed to start
#   BG-E013   shallow_clone_failed       Delta SHALLOW CLONE SQL failed
#   BG-E014   jobs_api_error             Jobs API call failed during role resolution
#   BG-E015   shutdown_interrupted       Exception during graceful shutdown
#   BG-E016   blue_crashed_auto_promote BLUE crashed, GREEN auto-promoting
#   BG-E017   hot_restart_missing_blue_run GREEN could not resolve BLUE run id
#
# ─────────────────────────────────────────────────────────────────────────────


def _fmt_error(code: str, error_type: str, message: str, hint: str, **ctx: object) -> str:
    """Format a structured error message.

    Produces a compact, readable block::

        [BG-E001] too_many_active_runs
        Found 3 active runs for job 12345 — expected at most 2.
        hint: Cancel extra runs from the Jobs UI and set max_concurrent_runs=2.
        | job_id=12345 run_ids=[100, 200, 300]
    """
    lines = [f"[{code}] {error_type}"]
    lines.append(message)
    lines.append(f"hint: {hint}")
    if ctx:
        ctx_str = " ".join(f"{k}={v}" for k, v in ctx.items())
        lines.append(f"| {ctx_str}")
    return "\n".join(lines)


BLUE = "blue"
GREEN = "green"


class CutoverState(str, Enum):
    """Lifecycle state of a blue-green deployment instance.

    The state machine captures the full transition lifecycle so that
    diagnostics, telemetry, and timeout logic can reason about exactly
    where an instance is in the cutover sequence.

    BLUE progression (both modes)::

        INITIALIZING → RESOLVING_ROLE → STARTING_STREAMS → STREAMING → STOPPING → STOPPED

    Hot-restart GREEN::

        INITIALIZING → RESOLVING_ROLE → STARTING_STREAMS → STREAMING → …

    Blue-green GREEN::

        INITIALIZING → RESOLVING_ROLE → ISOLATING_GREEN → STARTING_STREAMS
            → AWAITING_PROMOTE → PROMOTING → STREAMING → …
    """

    INITIALIZING = "initializing"
    RESOLVING_ROLE = "resolving_role"
    ISOLATING_GREEN = "isolating_green"
    STARTING_STREAMS = "starting_streams"
    STREAMING = "streaming"
    AWAITING_PROMOTE = "awaiting_promote"
    PROMOTING = "promoting"
    STOPPING = "stopping"
    STOPPED = "stopped"
    FAILED = "failed"


# States where a cutover timeout is active — the instance is waiting for
# an external event (promote signal, BLUE ack, etc.) and progress is not
# guaranteed without intervention.
_TRANSITIONAL_STATES = frozenset(
    {
        CutoverState.AWAITING_PROMOTE,
        CutoverState.PROMOTING,
        CutoverState.STOPPING,
    }
)

# Valid state transitions.  Any transition to FAILED is always allowed
# (handled separately in _set_state).  This mirrors the TLA+ spec.
_VALID_TRANSITIONS: dict[CutoverState, frozenset[CutoverState]] = {
    CutoverState.INITIALIZING: frozenset({CutoverState.RESOLVING_ROLE}),
    CutoverState.RESOLVING_ROLE: frozenset(
        {CutoverState.ISOLATING_GREEN, CutoverState.STARTING_STREAMS}
    ),
    CutoverState.ISOLATING_GREEN: frozenset({CutoverState.STARTING_STREAMS}),
    CutoverState.STARTING_STREAMS: frozenset(
        {CutoverState.STREAMING, CutoverState.AWAITING_PROMOTE}
    ),
    CutoverState.STREAMING: frozenset({CutoverState.STOPPING}),
    CutoverState.AWAITING_PROMOTE: frozenset({CutoverState.PROMOTING}),
    CutoverState.PROMOTING: frozenset({CutoverState.STREAMING}),
    CutoverState.STOPPING: frozenset({CutoverState.STOPPED}),
    CutoverState.STOPPED: frozenset(),
    CutoverState.FAILED: frozenset(),
}


@dataclass
class StructuredStream:
    """Wraps a Spark writeStream with start/stop lifecycle.

    The stream can write to a Unity Catalog table, a file path, or an
    arbitrary sink via ``sink_fn``.

    Table / path sinks (default)
    ----------------------------
    Set ``output`` to a UC table name (``catalog.schema.table``) or a file
    path.  The library builds the full ``DataStreamWriter`` from the
    declared fields (``write_format``, ``output_mode``, ``write_options``,
    etc.) and calls ``.toTable()`` or ``.start()`` automatically.

    Custom sinks (``sink_fn``)
    --------------------------
    For sinks that the built-in table/path logic does not cover — Kafka,
    ``foreachBatch``, ``foreach``, or any other Spark sink — pass a
    ``sink_fn``.  The function receives a ``DataStreamWriter`` that already
    has ``queryName``, ``checkpointLocation``, and ``trigger`` configured
    and must return a started ``StreamingQuery``::

        def kafka_sink(writer: DataStreamWriter) -> StreamingQuery:
            return (
                writer
                .outputMode("append")
                .format("kafka")
                .option("kafka.bootstrap.servers", "broker:9092")
                .option("topic", "out-topic")
                .start()
            )

        stream = StructuredStream(
            name="kafka_pipe",
            stream=df,
            checkpoint_location="/Volumes/.../checkpoints/kafka_pipe",
            sink_fn=kafka_sink,
        )

    For **blue-green** mode, provide ``green_sink_fn`` to write to an
    isolated green destination (e.g. a different Kafka topic or cluster).
    The operator swaps ``sink_fn`` → ``green_sink_fn`` when running as
    GREEN, mirroring how ``output`` is swapped to ``green_output`` for
    table sinks.
    """

    name: str
    stream: DataFrame
    checkpoint_location: str
    output: str = ""
    green_checkpoint_location: str = ""
    green_output: str = ""
    output_mode: str = "append"
    trigger: dict = field(default_factory=lambda: {"processingTime": "10 seconds"})
    write_options: dict = field(default_factory=dict)
    write_format: str = "delta"
    spark_conf: dict = field(default_factory=dict)
    sink_fn: Callable[[DataStreamWriter], StreamingQuery] | None = None
    green_sink_fn: Callable[[DataStreamWriter], StreamingQuery] | None = None
    _query: StreamingQuery | None = field(default=None, init=False, repr=False)

    def __post_init__(self):
        if not self.output and self.sink_fn is None:
            raise ValueError("StructuredStream requires either 'output' (table/path) or 'sink_fn'")

    @property
    def is_active(self) -> bool:
        return bool(self._query and self._query.isActive)

    @property
    def _output_is_table(self) -> bool:
        """True when output looks like a Unity Catalog table (catalog.schema.table)."""
        return bool(self.output) and "." in self.output and not self.output.startswith("/")

    def start(self) -> StreamingQuery:
        reserved = {"checkpointLocation", "path"}
        conflicts = reserved & self.write_options.keys()
        if conflicts:
            raise ValueError(f"write_options cannot override reserved keys: {conflicts}")

        # Apply per-stream Spark conf.  These remain set for the lifetime of
        # the query — some settings (e.g. state store encoding format) are
        # read during batch execution, not just at query start.
        spark = self.stream.sparkSession
        for k, v in self.spark_conf.items():
            spark.conf.set(k, v)

        writer = (
            self.stream.writeStream.queryName(self.name)
            .option("checkpointLocation", self.checkpoint_location)
            .trigger(**self.trigger)
        )
        if self.sink_fn is not None:
            self._query = self.sink_fn(writer)
            return self._query

        writer = (
            writer.outputMode(self.output_mode)
            .format(self.write_format)
            .options(**self.write_options)
        )
        if self._output_is_table:
            self._query = writer.toTable(self.output)
        else:
            self._query = writer.option("path", self.output).start()
        return self._query

    def stop(self, timeout: float = 30.0):
        if self._query and self._query.isActive:
            self._query.stop()
            self._query.awaitTermination(timeout=int(timeout))


class StreamOperator:
    """
    Coordinates blue-green cutover for one or more streaming queries.

    Deployment modes
    ----------------
    Two modes are available, selected via the ``mode`` parameter or the
    ``bluegreen.mode`` Spark conf:

    - **``"blue-green"``** — GREEN writes to isolated copies of BLUE's output
      tables (Delta shallow clones).  An operator validates the green output,
      then triggers promotion.  Safest for production changes.

    - **``"hot-restart"``** — GREEN signals BLUE to stop, waits for BLUE
      to finish, then starts streaming using BLUE's checkpoint directly.
      No cloning, fastest rollout, no validation step.

    Checkpoint isolation (blue-green mode only)
    --------------------------------------------
    In blue-green mode, GREEN clones BLUE's checkpoint into
    ``{green_checkpoint_base}/{job_id}_{run_id}_{stream_name}__green``
    so it can stream concurrently without touching BLUE's directory.

    In hot-restart mode, GREEN uses BLUE's checkpoint directly after
    BLUE has stopped — no cloning is needed.

    Green output naming (blue-green mode only)
    -------------------------------------------
    In blue-green mode the operator auto-generates green table names as
    ``{output}_{job_id}_{run_id}__green`` (Delta tables get a shallow clone;
    other sinks just get the redirect).

    Mode resolution (first match wins):
      1. ``mode`` constructor arg.
      2. Spark conf ``bluegreen.mode``.

    Green checkpoint base resolution (first match wins):
      1. ``green_checkpoint_base`` constructor arg.
      2. Spark conf ``checkpoint_base_green``.
      3. Per-stream ``green_checkpoint_location`` (deprecated).

    Job ID resolution:
      1. Spark conf key ``spark.databricks.job.id``.
      2. Falls back to ``local`` for local development.

    Run ID resolution (first match wins):
      1. Explicit ``run_id`` passed to the constructor.
      2. ``--databricks-job-run-id`` CLI arg (dynamic value reference).
      3. Spark conf keys (``spark.databricks.job.runId``, etc.).
      4. Falls back to ``local_<pid>`` for local development.

    Safety guarantees:
      - Listener self-heals with exponential backoff on transient errors.
      - After *max_listener_failures* consecutive errors, the listener sets
        ``_listener_failed`` and the main thread raises RuntimeError
        (visible in Databricks job alerts).
      - If the listener thread dies unexpectedly, the main thread detects it
        and raises RuntimeError.
    """

    _VALID_MODES = ("blue-green", "hot-restart")
    _DEFAULT_HANDOFF_TIMEOUT_SECONDS = 1800.0
    _DEFAULT_BLUE_ACK_CHECKPOINT_POLL_SECONDS = 30.0
    _DEFAULT_BLUE_ACK_CHECKPOINT_POLL_INTERVAL_SECONDS = 5.0
    _DEFAULT_KILL_BLUE_ON_TIMEOUT = False
    _HOT_RESTART_ROLE_RECHECK_ATTEMPTS = 2
    _HOT_RESTART_ROLE_RECHECK_SECONDS = 1.0

    def __init__(
        self,
        spark: SparkSession,
        mode: str | None = None,
        green_checkpoint_base: str | None = None,
        run_id: str | None = None,
        poll_seconds: float = 5.0,
        max_listener_failures: int = 10,
        on_incompatible: str = "fresh",
        cutover_timeout_seconds: float | None = None,
        handoff_timeout_seconds: float | None = None,
        blue_ack_checkpoint_poll_seconds: float | None = None,
        kill_blue_on_timeout: bool | None = None,
    ):
        """
        Parameters
        ----------
        mode : str or None
            Deployment mode: ``"blue-green"`` (validated promotion) or
            ``"hot-restart"`` (immediate takeover).  Falls back to Spark
            conf ``bluegreen.mode`` if not provided.
        green_checkpoint_base : str or None
            Base path where GREEN clones BLUE's checkpoints.  Falls back
            to Spark conf ``checkpoint_base_green``.  Required for both
            modes (GREEN always needs checkpoint isolation).
        on_incompatible : str
            What to do when the state migration recommender says NO_GO:
            - ``"fresh"`` (default): skip state copy, start GREEN from scratch
              (offsets are still copied so GREEN resumes from the same position).
            - ``"fail"``: raise ``RuntimeError`` so the operator can investigate.
            - ``"force"``: copy state anyway (user override — GREEN may crash).
        cutover_timeout_seconds : float or None
            Wall-clock timeout for the cutover transition to complete.
            Applies when the instance enters a transitional state
            (``AWAITING_PROMOTE``, ``PROMOTING``, or ``STOPPING``) — if the
            state machine hasn't moved to ``STREAMING`` or ``STOPPED`` by
            the deadline, the instance aborts: all streams are stopped and
            a ``RuntimeError`` is raised for alerting.

            ``None`` (default) disables the timeout.
        handoff_timeout_seconds : float or None
            Timeout for hot-restart handoff wait (GREEN waiting for BLUE
            ack/termination). If not provided, resolves from Spark conf key
            ``bluegreen.handoff_timeout_seconds`` and falls back to 1800s.
        blue_ack_checkpoint_poll_seconds : float or None
            On BLUE stop-signal handling, poll each active stream checkpoint
            for a new file under ``offsets/`` or ``commits/`` for this many
            seconds before stopping streams. If not provided, resolves from
            Spark conf key ``bluegreen.blue_ack_checkpoint_poll_seconds`` and
            falls back to 30s. Set to 0 to disable.
        kill_blue_on_timeout : bool or None
            If true, GREEN will cancel BLUE via Jobs API when hot-restart
            handoff times out. Defaults to false. Can also be set with Spark
            conf key ``bluegreen.kill_blue_on_timeout``.
        """
        if on_incompatible not in ("fresh", "fail", "force"):
            raise ValueError(
                f"on_incompatible must be 'fresh', 'fail', or 'force', got {on_incompatible!r}"
            )

        from bluegreen import telemetry

        telemetry.init(spark)

        self.spark = spark
        self._dbutils = self._resolve_dbutils(spark)
        self._fs = FileIO(dbutils=self._dbutils)
        self.on_incompatible = on_incompatible
        self.run_id = run_id or self._resolve_run_id()
        self.job_id = self._resolve_job_id()
        log.info("Resolved identity: job_id=%s run_id=%s", self.job_id, self.run_id)

        import bluegreen as _bg

        log.info(
            "Code provenance: bluegreen=%s (git=%s)",
            _bg.__version__,
            _bg.__git_sha__,
        )
        try:
            import rtm as _rtm  # type: ignore[unresolved-import]

            log.info(
                "Code provenance: rtm-pipeline=%s (git=%s)",
                _rtm.__version__,
                _rtm.__git_sha__,
            )
        except ImportError:
            pass

        # ── mode resolution ──────────────────────────────────────────────
        self.mode = self._resolve_mode(mode)
        self.green_checkpoint_base = self._resolve_green_checkpoint_base(green_checkpoint_base)
        log.info("Deployment mode: %s", self.mode)

        self.signal_dir = spark.conf.get("signal_directory")
        self.poll_seconds = poll_seconds
        self.max_listener_failures = max_listener_failures
        self.cutover_timeout_seconds = cutover_timeout_seconds
        self.handoff_timeout_seconds = self._resolve_handoff_timeout_seconds(
            handoff_timeout_seconds
        )
        self.blue_ack_checkpoint_poll_seconds = self._resolve_blue_ack_checkpoint_poll_seconds(
            blue_ack_checkpoint_poll_seconds
        )
        self.kill_blue_on_timeout = self._resolve_kill_blue_on_timeout(kill_blue_on_timeout)
        log.info(
            "Resolved handoff controls: handoff_timeout_seconds=%.0f "
            "blue_ack_checkpoint_poll_seconds=%.0f kill_blue_on_timeout=%s",
            self.handoff_timeout_seconds,
            self.blue_ack_checkpoint_poll_seconds,
            self.kill_blue_on_timeout,
        )
        self.streams: list[StructuredStream] = []
        self.role: str | None = None
        self._shutdown = threading.Event()
        self._listener_failed = threading.Event()
        self._listener: threading.Thread | None = None
        self._other_run_id: str | None = None
        self._promoted = threading.Event()
        self._promoting = (
            threading.Event()
        )  # set while promote is in-flight (streams temporarily stopped)
        self._blue_output_map: dict[str, str] = {}  # stream_name → original blue output
        self._blue_checkpoint_map: dict[str, str] = {}  # stream_name → original blue checkpoint

        # ── state machine ────────────────────────────────────────────────
        self._state: CutoverState = CutoverState.INITIALIZING
        self._state_changed_at: float = time.monotonic()
        self._cutover_deadline: float | None = None

    def _resolve_mode(self, mode: str | None) -> str:
        """Resolve deployment mode from constructor arg or Spark conf."""
        if mode is not None:
            if mode not in self._VALID_MODES:
                raise ValueError(f"mode must be 'blue-green' or 'hot-restart', got {mode!r}")
            return mode

        conf_mode = None
        with suppress(Exception):
            conf_mode = self.spark.conf.get("bluegreen.mode")

        if conf_mode:
            if conf_mode not in self._VALID_MODES:
                raise ValueError(
                    f"Spark conf bluegreen.mode must be 'blue-green' or "
                    f"'hot-restart', got {conf_mode!r}"
                )
            return conf_mode

        raise ValueError(
            "StreamOperator() requires a deployment mode.\n\n"
            "Set bluegreen.mode in your Spark conf:\n"
            "    spark_conf:\n"
            "      bluegreen.mode: blue-green\n\n"
            "Or pass it directly:\n"
            '    StreamOperator(spark, mode="blue-green")\n\n'
            "Options:\n"
            "  blue-green   — GREEN writes to isolated tables; validate and\n"
            "                 promote before it takes over production.\n"
            "  hot-restart  — GREEN takes over from BLUE immediately.\n"
            "                 No validation step, fastest rollout."
        )

    def _resolve_green_checkpoint_base(self, green_checkpoint_base: str | None) -> str | None:
        """Resolve green checkpoint base from constructor arg or Spark conf.

        Returns None if not set — validation against per-stream fields
        happens later in ``_isolate_green()`` once streams are available.
        """
        if green_checkpoint_base is not None:
            return green_checkpoint_base

        with suppress(Exception):
            conf_val = self.spark.conf.get("checkpoint_base_green")
            if conf_val:
                return conf_val

        return None

    def _resolve_float_conf(
        self,
        *,
        explicit: float | None,
        spark_keys: tuple[str, ...],
        default: float,
        allow_zero: bool = False,
    ) -> float:
        """Resolve a positive float setting from arg, Spark conf, then default."""
        if explicit is not None:
            if explicit < 0 or (explicit == 0 and not allow_zero):
                raise ValueError(f"Expected a positive value, got {explicit!r}")
            return float(explicit)

        for key in spark_keys:
            with suppress(Exception):
                raw = self.spark.conf.get(key)
                if raw is None or raw == "":
                    continue
                value = float(raw)
                if value < 0 or (value == 0 and not allow_zero):
                    raise ValueError(f"Spark conf {key} must be > 0, got {raw!r}")
                return value

        return default

    def _resolve_handoff_timeout_seconds(self, handoff_timeout_seconds: float | None) -> float:
        return self._resolve_float_conf(
            explicit=handoff_timeout_seconds,
            spark_keys=("bluegreen.handoff_timeout_seconds", "handoff_timeout_seconds"),
            default=self._DEFAULT_HANDOFF_TIMEOUT_SECONDS,
            allow_zero=False,
        )

    def _resolve_blue_ack_checkpoint_poll_seconds(
        self, blue_ack_checkpoint_poll_seconds: float | None
    ) -> float:
        return self._resolve_float_conf(
            explicit=blue_ack_checkpoint_poll_seconds,
            spark_keys=(
                "bluegreen.blue_ack_checkpoint_poll_seconds",
                "blue_ack_checkpoint_poll_seconds",
            ),
            default=self._DEFAULT_BLUE_ACK_CHECKPOINT_POLL_SECONDS,
            allow_zero=True,
        )

    def _resolve_bool_conf(
        self,
        *,
        explicit: bool | None,
        spark_keys: tuple[str, ...],
        default: bool,
    ) -> bool:
        if explicit is not None:
            return bool(explicit)

        for key in spark_keys:
            with suppress(Exception):
                raw = self.spark.conf.get(key)
                if raw is None:
                    continue
                text = str(raw).strip().lower()
                if text in {"1", "true", "yes", "on"}:
                    return True
                if text in {"0", "false", "no", "off"}:
                    return False

        return default

    def _resolve_kill_blue_on_timeout(self, kill_blue_on_timeout: bool | None) -> bool:
        return self._resolve_bool_conf(
            explicit=kill_blue_on_timeout,
            spark_keys=("bluegreen.kill_blue_on_timeout", "kill_blue_on_timeout"),
            default=self._DEFAULT_KILL_BLUE_ON_TIMEOUT,
        )

    # ── identity ───────────────────────────────────────────────────────────

    @staticmethod
    def _resolve_dbutils(spark: SparkSession):
        """Return dbutils if available (Databricks runtime), else None (local)."""
        try:
            from pyspark.dbutils import DBUtils

            return DBUtils(spark)
        except Exception:
            log.debug("dbutils not available (not running on Databricks)", exc_info=True)
            return None

    def _get_notebook_context(self) -> dict:
        """Extract the Databricks notebook context as a dict.

        Works on all DBR versions where dbutils is available.
        Returns {} if not running on Databricks.
        """
        if not self._dbutils:
            return {}
        try:
            ctx_json = (
                self._dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson()
            )
            return json.loads(ctx_json)
        except Exception:
            log.debug("Could not extract notebook context", exc_info=True)
        return {}

    def _resolve_run_id(self) -> str:
        for i, arg in enumerate(sys.argv):
            if arg == "--databricks-job-run-id" and i + 1 < len(sys.argv):
                return sys.argv[i + 1]
        # Spark conf keys
        for key in ("spark.databricks.job.runId", "spark.databricks.task.runId"):
            with suppress(Exception):
                v = self.spark.conf.get(key)
                if v:
                    return v
        # Notebook context (works on all DBR versions)
        ctx = self._get_notebook_context()
        for ctx_key in ("currentRunId", "rootRunId", "jobRunId"):
            v = ctx.get("tags", {}).get(ctx_key) or ctx.get("attributes", {}).get(ctx_key)
            if v:
                log.info("Resolved run_id from notebook context key '%s': %s", ctx_key, v)
                return str(v)
        # Env var fallback
        for env_key in ("DATABRICKS_RUN_ID", "DB_JOB_RUN_ID"):
            v = os.environ.get(env_key)
            if v:
                return v
        return f"local_{os.getpid()}"

    def _resolve_job_id(self) -> str:
        with suppress(Exception):
            v = self.spark.conf.get("spark.databricks.job.id")
            if v:
                return v
        # Notebook context
        ctx = self._get_notebook_context()
        v = ctx.get("tags", {}).get("jobId") or ctx.get("attributes", {}).get("jobId")
        if v:
            log.info("Resolved job_id from notebook context: %s", v)
            return str(v)
        # Env var fallback
        for env_key in ("DATABRICKS_JOB_ID", "DB_JOB_ID"):
            v = os.environ.get(env_key)
            if v:
                return v
        return "local"

    def _resolve_role(self) -> str:
        with _tracer.start_as_current_span(
            "resolve_role",
            attributes={"bluegreen.run_id": self.run_id, "bluegreen.job_id": self.job_id},
        ) as span:
            try:
                from databricks.sdk import WorkspaceClient
            except ImportError as exc:
                log.info("Databricks SDK not available — defaulting to BLUE: %s", exc)
                span.set_attribute("bluegreen.role", BLUE)
                span.set_attribute("bluegreen.role_reason", "no_sdk")
                return BLUE

            # Resolve job_id and run_id from any available source
            job_id_str = self.job_id  # already resolved in __init__
            my_run_str = self.run_id
            if job_id_str == "local" or my_run_str.startswith("local_"):
                log.info("Databricks job context unavailable — defaulting to BLUE (local dev)")
                span.set_attribute("bluegreen.role", BLUE)
                span.set_attribute("bluegreen.role_reason", "no_job_context")
                return BLUE

            try:
                job_id = int(job_id_str)
                my_run = int(my_run_str)
            except (ValueError, TypeError) as exc:
                log.info("Cannot parse job/run IDs — defaulting to BLUE: %s", exc)
                span.set_attribute("bluegreen.role", BLUE)
                span.set_attribute("bluegreen.role_reason", "bad_ids")
                span.set_attribute("bluegreen.role_error", str(exc))
                return BLUE

            span.set_attribute("bluegreen.databricks_job_id", job_id)
            span.set_attribute("bluegreen.databricks_run_id", my_run)

            try:
                all_runs = list(WorkspaceClient().jobs.list_runs(job_id=job_id, active_only=True))
            except Exception as exc:
                msg = _fmt_error(
                    "BG-E014",
                    "jobs_api_error",
                    f"Jobs API list_runs failed for job {job_id}: {exc}",
                    "Check auth (PAT / service principal), network connectivity, "
                    "and permissions on the job. The instance cannot determine its "
                    "role without the Jobs API.",
                    job_id=job_id,
                )
                log.critical(msg)
                raise RuntimeError(msg) from exc
            others = [r for r in all_runs if r.run_id != my_run]
            span.set_attribute("bluegreen.other_active_runs", len(others))
            if len(others) > 1:
                span.set_attribute("bluegreen.error", "too_many_active_runs")
                run_ids = [r.run_id for r in others]
                msg = _fmt_error(
                    "BG-E001",
                    "too_many_active_runs",
                    f"Found {len(others) + 1} active runs for job {job_id} — expected at most 2.",
                    "Cancel extra runs from the Jobs UI and set max_concurrent_runs=2 on the job.",
                    job_id=job_id,
                    run_ids=run_ids,
                )
                log.critical(msg)
                raise RuntimeError(msg)
            if not others:
                span.set_attribute("bluegreen.role", BLUE)
                span.set_attribute("bluegreen.role_reason", "sole_run")
                return BLUE

            # Tiebreaker: the run that started first is BLUE.
            # Equal start_time → lower run_id wins (deterministic, matches TLA+ spec).
            other = others[0]
            my_info = next((r for r in all_runs if r.run_id == my_run), None)
            my_start: int = my_info.start_time if my_info and my_info.start_time is not None else 0
            other_start: int = other.start_time if other.start_time is not None else 0
            span.set_attribute("bluegreen.my_start_time", my_start)
            span.set_attribute("bluegreen.other_start_time", other_start)
            span.set_attribute("bluegreen.other_run_id", str(other.run_id))

            if my_start < other_start:
                log.info(
                    "I started at %s, other at %s — I am BLUE",
                    my_start,
                    other_start,
                )
                span.set_attribute("bluegreen.role", BLUE)
                span.set_attribute("bluegreen.role_reason", "started_first")
                self._other_run_id = str(other.run_id)
                return BLUE
            elif my_start == other_start:
                # Same start_time — fall back to run_id for deterministic tiebreak.
                if my_run < other.run_id:
                    log.info(
                        "Same start_time %s, my run_id %s < other %s — I am BLUE",
                        my_start,
                        my_run,
                        other.run_id,
                    )
                    span.set_attribute("bluegreen.role", BLUE)
                    span.set_attribute("bluegreen.role_reason", "lower_run_id")
                    self._other_run_id = str(other.run_id)
                    return BLUE
                else:
                    log.info(
                        "Same start_time %s, my run_id %s >= other %s — I am GREEN",
                        my_start,
                        my_run,
                        other.run_id,
                    )
                    span.set_attribute("bluegreen.role", GREEN)
                    span.set_attribute("bluegreen.role_reason", "higher_run_id")
                    self._other_run_id = str(other.run_id)
                    return GREEN
            else:
                log.info(
                    "I started at %s, other at %s — I am GREEN",
                    my_start,
                    other_start,
                )
                span.set_attribute("bluegreen.role", GREEN)
                span.set_attribute("bluegreen.role_reason", "started_later")
                self._other_run_id = str(other.run_id)
                return GREEN

    def _reconcile_hot_restart_role(self) -> None:
        """Re-check role briefly to absorb transient "sole run" API views.

        In hot-restart mode, a just-launched GREEN can momentarily see itself
        as the only active run and resolve as BLUE. A short second lookup
        reduces false BLUE classifications before streams start.
        """
        if self._is_blue_green:
            return
        if self.role not in {BLUE, GREEN}:
            return
        if self.job_id == "local" or self.run_id.startswith("local_"):
            return
        if self._other_run_id:
            return

        for attempt in range(1, self._HOT_RESTART_ROLE_RECHECK_ATTEMPTS + 1):
            if attempt > 1:
                time.sleep(self._HOT_RESTART_ROLE_RECHECK_SECONDS)
            previous_role = self.role
            previous_other_run = self._other_run_id
            refreshed_role = self._resolve_role()
            self.role = refreshed_role
            if self.role != previous_role or self._other_run_id != previous_other_run:
                log.info(
                    "[HOT-RESTART] Role reconciliation updated role=%s other_run_id=%s "
                    "(attempt %d/%d)",
                    self.role,
                    self._other_run_id,
                    attempt,
                    self._HOT_RESTART_ROLE_RECHECK_ATTEMPTS,
                )
            if self._other_run_id:
                return

    # ── state machine ──────────────────────────────────────────────────────

    @property
    def state(self) -> CutoverState:
        """Current lifecycle state of this deployment instance."""
        return self._state

    def _set_state(self, new_state: CutoverState) -> None:
        """Transition to *new_state*, validating against the TLA+ spec.

        Any state may transition to ``FAILED``; all other transitions are
        checked against ``_VALID_TRANSITIONS``.  Invalid transitions log
        a warning (rather than raising) to avoid masking the root cause
        during error handling.
        """
        old = self._state
        if old == new_state:
            return

        if new_state != CutoverState.FAILED:
            valid = _VALID_TRANSITIONS.get(old, frozenset())
            if new_state not in valid:
                log.warning(
                    _fmt_error(
                        "BG-E002",
                        "invalid_state_transition",
                        f"{old.value} → {new_state.value} is not a valid transition.",
                        "Check the driver log for the root-cause error. "
                        "Restart the job to reset the state machine.",
                        from_state=old.value,
                        to_state=new_state.value,
                        valid=[s.value for s in valid],
                    )
                )

        self._state = new_state
        self._state_changed_at = time.monotonic()

        log.info(
            "[%s] State: %s → %s",
            self.role or "?",
            old.value,
            new_state.value,
        )

        # Arm the cutover timeout when entering a transitional state.
        if (
            self.cutover_timeout_seconds
            and new_state in _TRANSITIONAL_STATES
            and self._cutover_deadline is None
        ):
            self._cutover_deadline = time.monotonic() + self.cutover_timeout_seconds
            log.info(
                "Cutover timeout armed: %.0fs from now",
                self.cutover_timeout_seconds,
            )

        # Clear the deadline when reaching a stable state.
        if new_state in (CutoverState.STREAMING, CutoverState.STOPPED):
            if self._cutover_deadline is not None:
                log.info("Cutover timeout cleared (reached %s)", new_state.value)
            self._cutover_deadline = None

        # Record on the active span if one exists.
        current_span = trace.get_current_span()
        if current_span and current_span.is_recording():
            current_span.set_attribute("bluegreen.state", new_state.value)

    def _check_cutover_timeout(self) -> None:
        """Raise ``RuntimeError`` if the cutover deadline has elapsed.

        Called from the signal listener loop and from ``_await_termination``
        so that stuck transitions are caught even when the listener itself
        is healthy (no errors, just no progress).
        """
        if self._cutover_deadline is None:
            return
        remaining = self._cutover_deadline - time.monotonic()
        if remaining <= 0:
            elapsed = self.cutover_timeout_seconds
            state_name = self._state.value
            _timeout_hints = {
                CutoverState.AWAITING_PROMOTE.value: (
                    "Promote signal never arrived. Write it manually with "
                    f"dbutils.fs.put('{self.signal_dir}/promote_<green_run_id>', "
                    "'{}', overwrite=True), or increase cutover_timeout_seconds."
                ),
                CutoverState.PROMOTING.value: (
                    "BLUE has not acked shutdown. Check BLUE's driver log "
                    "for a hung stream.stop() or cancel BLUE from the Jobs UI."
                ),
                CutoverState.STOPPING.value: (
                    "Streams are slow to drain. Check for output sink "
                    "backpressure or stuck batches in the Spark UI."
                ),
            }
            hint = _timeout_hints.get(
                state_name,
                "Increase cutover_timeout_seconds or check the driver log "
                "for why the cutover stalled.",
            )
            msg = _fmt_error(
                "BG-E003",
                "cutover_timeout",
                f"Deadline expired after {elapsed:.0f}s in state '{state_name}'. "
                "All streams will be stopped.",
                hint,
                state=state_name,
                timeout=f"{elapsed:.0f}s",
                role=self.role or "unknown",
            )
            log.critical(msg)
            self._set_state(CutoverState.FAILED)
            for s in self.streams:
                with suppress(Exception):
                    s.stop()
            self._listener_failed.set()
            self._shutdown.set()
            raise RuntimeError(msg)

    # ── mode detection ─────────────────────────────────────────────────────

    @property
    def _is_blue_green(self) -> bool:
        """True when the operator is running in blue-green mode."""
        return self.mode == "blue-green"

    # ── green isolation (checkpoints + output) ─────────────────────────────

    def _clone_checkpoint(
        self, stream: StructuredStream, source: str, dest: str, recommender, cp_span
    ) -> None:
        """Clone a single checkpoint from BLUE to GREEN with migration checks.

        Decides whether to do a full copy (state included) or offsets-only
        based on the migration recommender's verdict and ``on_incompatible``.
        """
        from bluegreen.state_compat import Verdict

        if not self._file_exists(source):
            log.info("[GREEN] No existing checkpoint at %s — starting fresh", source)
            cp_span.set_attribute("bluegreen.checkpoint.cloned", False)
            return

        log.info("[GREEN] Running state migration check for '%s'...", stream.name)
        advice = recommender.check(
            checkpoint_path=source,
            new_stream_df=stream.stream,
            new_spark_conf=stream.spark_conf or None,
        )
        cp_span.set_attribute("bluegreen.compat.verdict", advice.verdict.value)
        for i, r in enumerate(advice.reasons):
            cp_span.set_attribute(f"bluegreen.compat.reason.{i}", r)

        has_state = advice.checkpoint_info is not None and advice.checkpoint_info.has_state
        log.info(
            "[GREEN] Migration verdict for '%s': %s, has_state=%s, reasons=%s",
            stream.name,
            advice.verdict.value,
            has_state,
            advice.reasons,
        )

        # Decide: full copy (with state) or offsets-only
        full_copy = False
        if advice.verdict == Verdict.NO_GO:
            reasons = "; ".join(advice.reasons)
            log.warning(
                _fmt_error(
                    "BG-E007",
                    "state_migration_blocked",
                    f"Stream '{stream.name}' has incompatible checkpoint state: {reasons}",
                    "Set on_incompatible='fresh' to skip state copy (keeps offsets), "
                    "or 'force' to copy anyway (GREEN may crash).",
                    stream=stream.name,
                    on_incompatible=self.on_incompatible,
                )
            )
            if self.on_incompatible == "fail":
                raise RuntimeError(
                    _fmt_error(
                        "BG-E007",
                        "state_migration_blocked",
                        f"Stream '{stream.name}': {reasons}",
                        "Set on_incompatible='fresh' to skip state copy, "
                        "or 'force' to copy anyway.",
                    )
                )
            full_copy = self.on_incompatible == "force"
            if full_copy:
                log.warning("[GREEN] on_incompatible='force' — full copy for '%s'", stream.name)
            else:
                log.info("[GREEN] on_incompatible='fresh' — offsets only for '%s'", stream.name)
        else:
            log.info("State migration OK for %s: %s", stream.name, "; ".join(advice.reasons))
            full_copy = has_state
            if full_copy:
                log.info("[GREEN] State present — full Spark copy for '%s'", stream.name)
            else:
                log.info("[GREEN] No state in checkpoint — offsets only for '%s'", stream.name)

        if full_copy:
            self._copy_dir(source, dest)
        else:
            self._copy_offsets_only(source, dest)
        cp_span.set_attribute("bluegreen.checkpoint.cloned", True)
        cp_span.set_attribute("bluegreen.checkpoint.state_skipped", not full_copy)

    def _isolate_green(self):
        """Isolate GREEN's checkpoints and output tables (blue-green mode only).

        In hot-restart mode this is a no-op — GREEN uses BLUE's checkpoint
        directly after BLUE has stopped.

        Before cloning each checkpoint, the state migration recommender checks
        whether the new query is compatible with the existing state.  Behaviour
        on incompatibility is controlled by ``self.on_incompatible``:

          - ``"fresh"``: copy offsets/commits/sources but skip ``state/``.
          - ``"fail"``: raise ``RuntimeError``.
          - ``"force"``: copy everything anyway (user override).

        Naming conventions (all include job_id + run_id for traceability):
          - Checkpoint: ``{green_cp_base}/{job_id}_{run_id}_{stream_name}__green``
          - Green table: ``{output}_{job_id}_{run_id}__green``

        BLUE is unaffected — its checkpoint and output paths stay as-is.
        """
        if self.role != GREEN:
            return
        if not self._is_blue_green:
            return

        self._apply_green_defaults()

        from bluegreen.state_compat import MigrationRecommender

        recommender = MigrationRecommender(dbutils=self._dbutils)
        tag = f"{self.job_id}_{self.run_id}"

        log.info(
            "[GREEN] ── isolate_green starting for %d stream(s) (mode=%s) ──",
            len(self.streams),
            self.mode,
        )
        with _tracer.start_as_current_span(
            "isolate_green",
            attributes=self._span_attrs(),
        ) as span:
            for s in self.streams:
                # Checkpoint isolation
                if s.green_checkpoint_location:
                    dest = f"{s.green_checkpoint_location}/{tag}_{s.name}__green"
                    source = s.checkpoint_location
                    self._blue_checkpoint_map[s.name] = source
                    log.info("[GREEN] Cloning checkpoint for '%s': %s → %s", s.name, source, dest)
                    with _tracer.start_as_current_span(
                        "clone_checkpoint",
                        attributes={
                            "bluegreen.stream": s.name,
                            "bluegreen.checkpoint.source": source,
                            "bluegreen.checkpoint.dest": dest,
                        },
                    ) as cp_span:
                        self._clone_checkpoint(s, source, dest, recommender, cp_span)
                    s.checkpoint_location = dest

                # Output isolation (blue-green mode only)
                if self._is_blue_green and s.green_output:
                    blue_output = s.output
                    green_table = f"{blue_output}_{tag}__green"
                    s.green_output = green_table
                    self._blue_output_map[s.name] = blue_output
                    if s.write_format == "delta" and s.sink_fn is None:
                        with _tracer.start_as_current_span(
                            "shallow_clone",
                            attributes={
                                "bluegreen.stream": s.name,
                                "bluegreen.clone.source": blue_output,
                                "bluegreen.clone.target": green_table,
                            },
                        ):
                            self._create_shallow_clone(blue_output, green_table)
                    s.output = green_table

                # Sink function isolation (blue-green mode only)
                if self._is_blue_green and s.green_sink_fn is not None:
                    log.info("[GREEN] Swapping sink_fn to green_sink_fn for '%s'", s.name)
                    s.sink_fn = s.green_sink_fn

            span.set_attribute(
                "bluegreen.green_tables",
                json.dumps({s.name: s.output for s in self.streams}),
            )

    def _apply_green_defaults(self) -> None:
        """Fill in green checkpoint and output fields from operator-level config.

        Called once at the start of ``_isolate_green()`` so that streams
        defined without per-stream green fields get proper isolation paths
        derived from ``self.green_checkpoint_base`` and ``self.mode``.

        Also emits deprecation warnings when per-stream fields are used
        alongside the operator-level ``green_checkpoint_base``.
        """
        has_per_stream_cp = any(s.green_checkpoint_location for s in self.streams)
        has_per_stream_output = any(s.green_output for s in self.streams)
        has_legacy_fields = has_per_stream_cp or has_per_stream_output

        if has_legacy_fields and self.green_checkpoint_base:
            warnings.warn(
                "Per-stream green_checkpoint_location / green_output fields are "
                "deprecated when green_checkpoint_base is set on StreamOperator. "
                "The operator-level green_checkpoint_base takes precedence. "
                "Remove per-stream green fields to silence this warning.",
                DeprecationWarning,
                stacklevel=3,
            )

        if has_legacy_fields and not self.green_checkpoint_base:
            warnings.warn(
                "Per-stream green_checkpoint_location / green_output fields are "
                "deprecated. Set green_checkpoint_base on StreamOperator (or "
                "checkpoint_base_green in Spark conf) instead:\n\n"
                '    StreamOperator(spark, mode="...", '
                'green_checkpoint_base="/Volumes/.../checkpoints_green")',
                DeprecationWarning,
                stacklevel=3,
            )

        # Auto-derive green checkpoint locations from the operator-level base.
        if self.green_checkpoint_base:
            for s in self.streams:
                if not s.green_checkpoint_location:
                    s.green_checkpoint_location = f"{self.green_checkpoint_base}/{s.name}"
                    log.debug(
                        "Auto-derived green_checkpoint_location for '%s': %s",
                        s.name,
                        s.green_checkpoint_location,
                    )

        # In blue-green mode, ensure every stream has green_output set
        # so output isolation kicks in.  Skip when output is empty
        # (sink_fn streams handle their own output).
        if self._is_blue_green:
            for s in self.streams:
                if not s.green_output and s.output:
                    s.green_output = f"{s.output}__green"
                    log.debug(
                        "Auto-derived green_output for '%s': %s",
                        s.name,
                        s.green_output,
                    )

        # Validate: GREEN needs checkpoint isolation to resume from BLUE's offsets.
        missing_cp = [s.name for s in self.streams if not s.green_checkpoint_location]
        if missing_cp:
            raise ValueError(
                f"GREEN requires checkpoint isolation but no green checkpoint "
                f"base was configured for stream(s): {', '.join(missing_cp)}.\n\n"
                f"Set checkpoint_base_green in your Spark conf:\n"
                f"    spark_conf:\n"
                f"      checkpoint_base_green: /Volumes/.../checkpoints_green\n\n"
                f"Or pass it directly:\n"
                f'    StreamOperator(spark, mode="{self.mode}", '
                f'green_checkpoint_base="/Volumes/.../checkpoints_green")'
            )

    @staticmethod
    def _quote_table_name(name: str) -> str:
        """Backtick-quote a Unity Catalog table name (``catalog.schema.table``).

        Each dot-separated part is individually quoted so that special
        characters (hyphens, leading digits, etc.) are handled correctly
        and injection via crafted table names is prevented.
        """
        parts = name.split(".")
        return ".".join(f"`{p.replace('`', '``')}`" for p in parts)

    def _create_shallow_clone(self, source_table: str, target_table: str):
        """Create a Delta shallow clone of *source_table* as *target_table*.

        Shallow clones are metadata-only: fast, cheap, and give GREEN a
        full copy of BLUE's historical data to write new rows on top of.
        """
        log.info("Creating shallow clone: %s → %s", source_table, target_table)
        quoted_target = self._quote_table_name(target_table)
        quoted_source = self._quote_table_name(source_table)
        try:
            self.spark.sql(
                f"CREATE OR REPLACE TABLE {quoted_target} SHALLOW CLONE {quoted_source}"
            )
        except Exception as exc:
            log.critical(
                _fmt_error(
                    "BG-E013",
                    "shallow_clone_failed",
                    f"SHALLOW CLONE of '{source_table}' → '{target_table}' failed: {exc}",
                    "Verify the source table exists, the target catalog/schema is writable, "
                    "and the principal has CREATE TABLE + SELECT on the source. "
                    "For Unity Catalog tables, check grants with SHOW GRANTS ON TABLE.",
                    source_table=source_table,
                    target_table=target_table,
                )
            )
            raise

    # ── filesystem (delegates to _fs) ───────────────────────────────────

    def _file_exists(self, path: str) -> bool:
        return self._fs.file_exists(path)

    def _read_file(self, path: str) -> str:
        return self._fs.read_file(path)

    def _write_file(self, path: str, content: str):
        self._fs.write_file(path, content)

    def _list_dir(self, path: str) -> list[str]:
        return self._fs.list_dir(path)

    @staticmethod
    def _max_numeric_entry(entries: list[str]) -> int | None:
        vals = [int(name) for name in entries if name.isdigit()]
        return max(vals) if vals else None

    def _checkpoint_markers(self, checkpoint_location: str) -> tuple[int | None, int | None]:
        offsets = self._max_numeric_entry(self._list_dir(f"{checkpoint_location}/offsets"))
        commits = self._max_numeric_entry(self._list_dir(f"{checkpoint_location}/commits"))
        return offsets, commits

    @staticmethod
    def _marker_advanced(prev: int | None, curr: int | None) -> bool:
        if prev is None:
            return curr is not None
        if curr is None:
            return False
        return curr > prev

    def _poll_checkpoint_for_new_batch(self, stream: StructuredStream) -> None:
        """After stop signal, poll checkpoint offsets/commits for new files."""
        timeout = self.blue_ack_checkpoint_poll_seconds
        if timeout <= 0:
            return
        baseline_offsets, baseline_commits = self._checkpoint_markers(stream.checkpoint_location)
        log.info(
            "[BLUE] Stop signal received for '%s'; polling checkpoint for new files "
            "(timeout=%.0fs, offsets=%s, commits=%s)",
            stream.name,
            timeout,
            baseline_offsets,
            baseline_commits,
        )
        deadline = time.monotonic() + timeout
        poll_interval = min(
            self.poll_seconds, self._DEFAULT_BLUE_ACK_CHECKPOINT_POLL_INTERVAL_SECONDS
        )
        while time.monotonic() < deadline and not self._shutdown.is_set():
            offsets_now, commits_now = self._checkpoint_markers(stream.checkpoint_location)
            if self._marker_advanced(baseline_offsets, offsets_now) or self._marker_advanced(
                baseline_commits, commits_now
            ):
                log.info(
                    "[BLUE] Checkpoint progressed for '%s': offsets %s→%s, commits %s→%s",
                    stream.name,
                    baseline_offsets,
                    offsets_now,
                    baseline_commits,
                    commits_now,
                )
                return
            time.sleep(poll_interval)
        log.info(
            "[BLUE] No new offsets/commits files observed for '%s' within %.0fs "
            "(offsets=%s, commits=%s)",
            stream.name,
            timeout,
            baseline_offsets,
            baseline_commits,
        )

    def _copy_offsets_only(self, src: str, dest: str):
        """Copy checkpoint metadata (offsets, commits, sources, metadata) but skip state/.

        Uses ``fileops.cp`` with include filters to distribute the copy
        across Spark workers, falling back to pathlib for local paths.
        """
        log.info("[CHECKPOINT] Offsets-only copy: %s → %s (skipping state/)", src, dest)

        from bluegreen.fileops import cp as fileops_cp

        include = ["offsets/*", "commits/*", "sources/*", "metadata", ".metadata*"]
        try:
            result = fileops_cp(
                self.spark,
                src,
                dest,
                include=include,
                strategy="spark",
            )
            log.info("[CHECKPOINT] Offsets-only copy done: %s", result)
            return
        except Exception as e:
            if not Path(src).exists():
                log.critical(
                    _fmt_error(
                        "BG-E008",
                        "checkpoint_clone_failed",
                        f"Source checkpoint does not exist: {src}",
                        "Verify BLUE has completed at least one micro-batch, "
                        "or confirm the checkpoint path in your stream config.",
                        source=src,
                        dest=dest,
                    )
                )
                raise
            log.warning(
                _fmt_error(
                    "BG-E008",
                    "checkpoint_clone_failed",
                    f"Offsets-only copy failed: {e}. Falling back to local copy.",
                    "If this is a remote path, check Volume mount health and permissions.",
                    source=src,
                    dest=dest,
                )
            )

        # Fallback: pathlib (local development only)
        keep = {"offsets", "commits", "sources", "metadata", ".metadata.crc"}
        src_p = Path(src)
        dest_p = Path(dest)
        if dest_p.exists():
            shutil.rmtree(dest_p)
        dest_p.mkdir(parents=True, exist_ok=True)
        for entry in src_p.iterdir():
            if entry.name in keep or entry.name.startswith(".metadata"):
                target = dest_p / entry.name
                if entry.is_dir():
                    shutil.copytree(entry, target)
                else:
                    shutil.copy2(entry, target)

        log.info("[CHECKPOINT] Offsets-only copy complete: %s → %s (state/ skipped)", src, dest)

    def _copy_dir(self, src: str, dest: str):
        """Recursively copy *src* to *dest* using Spark-parallelised fileops.cp.

        Uses ``binaryFile + mapInArrow`` to distribute the copy across Spark
        workers, which is orders of magnitude faster than single-threaded
        ``dbutils.fs.cp`` for large checkpoint directories (thousands of
        RocksDB state files).
        """
        log.info("[CHECKPOINT] Full copy (Spark-parallel): %s → %s", src, dest)

        from bluegreen.fileops import cp as fileops_cp

        try:
            result = fileops_cp(self.spark, src, dest, strategy="spark")
            log.info("[CHECKPOINT] Copy complete: %s", result)
        except Exception as e:
            if not Path(src).exists():
                log.critical(
                    _fmt_error(
                        "BG-E008",
                        "checkpoint_clone_failed",
                        f"Source checkpoint does not exist: {src}",
                        "Verify BLUE has completed at least one micro-batch, "
                        "or confirm the checkpoint path in your stream config.",
                        source=src,
                        dest=dest,
                    )
                )
                raise
            log.warning(
                _fmt_error(
                    "BG-E008",
                    "checkpoint_clone_failed",
                    f"Full copy failed: {e}. Falling back to local copy.",
                    "If this is a remote path, check Volume mount health and permissions.",
                    source=src,
                    dest=dest,
                )
            )
            if Path(dest).exists():
                shutil.rmtree(dest)
            shutil.copytree(src, dest)

    # ── signal paths ───────────────────────────────────────────────────────

    @property
    def stop_signal_path(self) -> str:
        """Path that GREEN writes to tell this BLUE instance to stop.

        File naming convention: ``blue_{run_id}`` — the prefix identifies
        the *target* role, not the writer.
        """
        return f"{self.signal_dir}/{BLUE}_{self.run_id}"

    @property
    def ack_signal_path(self) -> str:
        """Path that BLUE writes after graceful shutdown to acknowledge it stopped.

        File naming convention: ``green_{run_id}`` — the prefix identifies
        the *target* role, not the writer.
        """
        return f"{self.signal_dir}/{GREEN}_{self.run_id}"

    @property
    def promote_signal_path(self) -> str:
        """Operator writes this file to trigger promotion of this GREEN instance.

        Only used in blue-green mode.
        """
        return f"{self.signal_dir}/promote_{self.run_id}"

    # ── public API ─────────────────────────────────────────────────────────

    def add(self, stream: StructuredStream):
        self.streams.append(stream)
        return self

    def _span_attrs(self) -> dict:
        """Common span attributes for every bluegreen span."""
        attrs: dict = {
            "bluegreen.run_id": self.run_id,
            "bluegreen.job_id": self.job_id,
        }
        if self.role:
            attrs["bluegreen.role"] = self.role
        if self._other_run_id:
            attrs["bluegreen.other_run_id"] = self._other_run_id
        return attrs

    def run(self, streams: list[StructuredStream] | None = None):
        if streams is not None:
            self.streams = list(streams)
        if not self.streams:
            raise ValueError("No streams to run — pass a list to run() or call add() first.")

        from opentelemetry.context import attach, detach
        from opentelemetry.trace import set_span_in_context

        import bluegreen as _bg

        run_attrs: dict = {
            "bluegreen.run_id": self.run_id,
            "bluegreen.job_id": self.job_id,
            "bluegreen.version": _bg.__version__,
            "bluegreen.git_sha": _bg.__git_sha__,
        }
        try:
            import rtm as _rtm  # type: ignore[unresolved-import]

            run_attrs["rtm.version"] = _rtm.__version__
            run_attrs["rtm.git_sha"] = _rtm.__git_sha__
        except ImportError:
            pass

        self._run_span = _tracer.start_span("bluegreen.run", attributes=run_attrs)
        ctx = set_span_in_context(self._run_span)
        token = attach(ctx)

        try:
            self._set_state(CutoverState.RESOLVING_ROLE)
            self.role = self._resolve_role()
            self._reconcile_hot_restart_role()
            log.info(
                "[BLUEGREEN] Role resolved: %s (run_id=%s, job_id=%s)",
                self.role,
                self.run_id,
                self.job_id,
            )
            self._run_span.set_attribute("bluegreen.role", self.role)
            if self._other_run_id:
                self._run_span.set_attribute("bluegreen.other_run_id", self._other_run_id)
            self._run_span.set_attribute(
                "bluegreen.streams", json.dumps([s.name for s in self.streams])
            )
            self._run_span.set_attribute("bluegreen.mode", self.mode)

            _green_start_t0 = time.perf_counter() if self.role == GREEN else None
            _isolate_elapsed: float | None = None

            if self.role == GREEN and self._is_blue_green:
                # Blue-green mode: clone checkpoints + create isolated output tables.
                self._set_state(CutoverState.ISOLATING_GREEN)
                self._isolate_green()
                _isolate_elapsed = (
                    time.perf_counter() - _green_start_t0 if _green_start_t0 is not None else None
                )
                if _isolate_elapsed is not None:
                    log.info(
                        "[GREEN] Checkpoint isolation completed in %.2fs",
                        _isolate_elapsed,
                    )
                    self._run_span.set_attribute(
                        "bluegreen.green_startup.isolate_seconds",
                        round(_isolate_elapsed, 3),
                    )
            elif self.role == GREEN and not self._is_blue_green:
                # Hot-restart mode: signal BLUE to stop and wait for it to
                # finish before starting streams on BLUE's checkpoint directly.
                if not self._other_run_id:
                    msg = _fmt_error(
                        "BG-E017",
                        "hot_restart_missing_blue_run",
                        "GREEN could not resolve BLUE run_id in hot-restart mode, "
                        "so handoff cannot be completed safely.",
                        "This is usually an active-run race or stale Jobs API view. "
                        "Verify exactly two active runs for the job, then retry the "
                        "deployment. If the issue persists, inspect role-resolution "
                        "logs for 'sole_run'.",
                        job_id=self.job_id,
                        green_run_id=self.run_id,
                        mode=self.mode,
                    )
                    log.critical(msg)
                    raise RuntimeError(msg)
                self._hot_restart_handoff()

            log.info(
                "[BLUEGREEN] [%s] run_id=%s streams=%s mode=%s",
                self.role.upper(),
                self.run_id,
                [s.name for s in self.streams],
                self.mode,
            )

            _streams_start_t0 = time.perf_counter()
            self._set_state(CutoverState.STARTING_STREAMS)
            for s in self.streams:
                with _tracer.start_as_current_span(
                    "start_stream",
                    attributes={
                        "bluegreen.stream": s.name,
                        "bluegreen.stream.output": s.output,
                        "bluegreen.stream.checkpoint": s.checkpoint_location,
                        "bluegreen.stream.format": s.write_format,
                        **self._span_attrs(),
                    },
                ):
                    try:
                        s.start()
                    except Exception as exc:
                        log.critical(
                            _fmt_error(
                                "BG-E012",
                                "stream_start_failed",
                                f"Stream '{s.name}' failed to start: {exc}",
                                "Check that the output table/path exists and is writable, "
                                "the checkpoint is valid, and the query definition compiles. "
                                "Look for AnalysisException or schema mismatch in the error above.",
                                stream=s.name,
                                output=s.output,
                                checkpoint=s.checkpoint_location,
                            )
                        )
                        raise
            _streams_elapsed = time.perf_counter() - _streams_start_t0

            if _green_start_t0 is not None:
                _green_total = time.perf_counter() - _green_start_t0
                _handoff_or_isolate = _isolate_elapsed if _isolate_elapsed is not None else 0.0
                log.info(
                    "[GREEN] ── startup complete ── "
                    "total=%.2fs (handoff=%.2fs, streams=%.2fs, streams_count=%d)",
                    _green_total,
                    _handoff_or_isolate,
                    _streams_elapsed,
                    len(self.streams),
                )
                self._run_span.set_attribute(
                    "bluegreen.green_startup.streams_start_seconds", round(_streams_elapsed, 3)
                )
                self._run_span.set_attribute(
                    "bluegreen.green_startup.total_seconds", round(_green_total, 3)
                )

            # In blue-green mode, GREEN waits for an external promote signal;
            # in hot-restart mode, GREEN is immediately streaming.
            if self.role == GREEN and self._is_blue_green:
                self._set_state(CutoverState.AWAITING_PROMOTE)
            else:
                self._set_state(CutoverState.STREAMING)

            self._listener = threading.Thread(
                target=self._signal_listener, daemon=True, name="signal-listener"
            )
            self._listener.start()
            self._await_termination()
        except Exception as exc:
            crash_state = self._state
            if crash_state != CutoverState.FAILED:
                self._set_state(CutoverState.FAILED)
            role = self.role or "unknown"
            if role == GREEN:
                log.critical(
                    _fmt_error(
                        "BG-E009",
                        "green_crash",
                        f"GREEN crashed in state '{crash_state.value}': {exc}",
                        "If GREEN already wrote a stop signal, BLUE may shut down "
                        "leaving zero writers. Monitor BLUE, then restart the job. "
                        f"Clean up signals first: dbutils.fs.rm('{self.signal_dir}', recurse=True)",
                        state=crash_state.value,
                        run_id=self.run_id,
                    )
                )
            else:
                log.critical(
                    _fmt_error(
                        "BG-E010",
                        "blue_crash",
                        f"BLUE crashed in state '{crash_state.value}': {exc}",
                        "No ack was written. If GREEN is running, it will detect "
                        "termination via the Jobs API and take over. Otherwise, "
                        f"restart the job. Clean signals: dbutils.fs.rm('{self.signal_dir}', recurse=True)",
                        state=crash_state.value,
                        run_id=self.run_id,
                    )
                )
            self._run_span.set_status(trace.StatusCode.ERROR, str(exc))
            self._run_span.record_exception(exc)
            raise
        finally:
            from bluegreen import telemetry

            self._run_span.end()
            detach(token)
            telemetry.shutdown()

    # ── internals ──────────────────────────────────────────────────────────

    def _signal_listener(self):
        """Poll for incoming signals: stop (all modes) and promote (blue-green mode)."""
        failures, backoff = 0, 1.0
        poll_count = 0
        while not self._shutdown.is_set():
            try:
                self._check_cutover_timeout()

                poll_count += 1
                # Promote signal (blue-green GREEN only)
                if (
                    self._is_blue_green
                    and self.role == GREEN
                    and not self._promoted.is_set()
                    and self._file_exists(self.promote_signal_path)
                ):
                    self._handle_promote(self._read_file(self.promote_signal_path))

                # Auto-promote on BLUE crash (blue-green mode only).
                # If GREEN is awaiting promote and BLUE has crashed, no
                # production writer exists.  GREEN auto-promotes to
                # restore data flow.  TLA+ action: GreenAutoPromote.
                if (
                    self._is_blue_green
                    and self.role == GREEN
                    and not self._promoted.is_set()
                    and self._other_run_id
                    and self._check_blue_health() is False
                ):
                    log.critical(
                        _fmt_error(
                            "BG-E016",
                            "blue_crashed_auto_promote",
                            f"BLUE run {self._other_run_id} has crashed/terminated "
                            "while GREEN was awaiting promotion. No production "
                            "writer is active. GREEN is auto-promoting to restore "
                            "data flow.",
                            "Investigate BLUE's crash cause in the terminated "
                            "run's logs (OOM, spot preemption, uncaught exception). "
                            "GREEN will complete the cutover automatically.",
                            blue_run_id=self._other_run_id,
                            green_run_id=self.run_id,
                        )
                    )
                    with _tracer.start_as_current_span(
                        "auto_promote_blue_crash",
                        attributes={
                            "bluegreen.blue_run_id": self._other_run_id,
                            "bluegreen.reason": "blue_crashed",
                            **self._span_attrs(),
                        },
                    ):
                        self._handle_promote(
                            json.dumps(
                                {
                                    "auto_promote": True,
                                    "reason": "blue_crashed",
                                    "blue_run_id": self._other_run_id,
                                    "timestamp": time.time(),
                                }
                            )
                        )

                # Stop signal (all roles)
                if self._file_exists(self.stop_signal_path):
                    with _tracer.start_as_current_span(
                        "stop_signal_detected",
                        attributes={
                            "bluegreen.signal_path": self.stop_signal_path,
                            "bluegreen.poll_count": poll_count,
                            **self._span_attrs(),
                        },
                    ):
                        self._graceful_shutdown(self._read_file(self.stop_signal_path))
                    return

                failures, backoff = 0, 1.0
            except Exception as e:
                failures += 1
                log.warning(
                    _fmt_error(
                        "BG-E004",
                        "listener_error",
                        f"{e}",
                        f"Retrying in {backoff:.0f}s ({failures}/{self.max_listener_failures}).",
                        attempt=f"{failures}/{self.max_listener_failures}",
                        backoff=f"{backoff:.0f}s",
                    )
                )
                span = _tracer.start_span(
                    "listener_error",
                    attributes={
                        "bluegreen.listener.failure_count": failures,
                        "bluegreen.listener.backoff": backoff,
                        **self._span_attrs(),
                    },
                )
                span.record_exception(e)
                span.set_status(trace.StatusCode.ERROR, str(e))
                span.end()
                if failures >= self.max_listener_failures:
                    log.critical(
                        _fmt_error(
                            "BG-E005",
                            "listener_died",
                            f"Signal listener exhausted all {self.max_listener_failures} retries. "
                            "No ack will be written.",
                            f"Check errors above for root cause (usually Volume mount / permissions). "
                            f"Verify signal dir: dbutils.fs.ls('{self.signal_dir}'). "
                            "Restart the job.",
                            signal_dir=self.signal_dir,
                        )
                    )
                    self._set_state(CutoverState.FAILED)
                    self._listener_failed.set()
                    self._shutdown.set()
                    return
                backoff = min(backoff * 2, 60)
            self._shutdown.wait(backoff if failures else self.poll_seconds)

    def _signal_blue_stop(self, span) -> None:
        """Write a stop signal file telling BLUE to shut down."""
        if not self._other_run_id:
            return
        stop_path = f"{self.signal_dir}/{BLUE}_{self._other_run_id}"
        try:
            self._write_file(
                stop_path,
                json.dumps({"new_run_id": self.run_id, "timestamp": time.time()}),
            )
        except Exception as exc:
            log.critical(
                _fmt_error(
                    "BG-E011",
                    "signal_write_failed",
                    f"Could not write stop signal to BLUE: {exc}",
                    f"Signal dir may be read-only or unmounted. "
                    f"Check permissions on {self.signal_dir} and retry. "
                    f"BLUE will keep running until stopped manually.",
                    path=stop_path,
                )
            )
            raise
        span.set_attribute("bluegreen.blue_stop_path", stop_path)
        log.info("[GREEN] Wrote stop signal for BLUE run %s", self._other_run_id)

    def _hot_restart_handoff(self) -> None:
        """Signal BLUE to stop and wait for acknowledgement (hot-restart only).

        In hot-restart mode GREEN uses BLUE's checkpoint directly — no clone.
        This means GREEN cannot start streaming until BLUE has released the
        checkpoint by finishing its in-flight micro-batch and writing its ack.
        """
        with _tracer.start_as_current_span(
            "hot_restart_handoff",
            attributes=self._span_attrs(),
        ) as span:
            log.info(
                "[GREEN] Hot-restart handoff: signaling BLUE run %s to stop "
                "and waiting for ack before starting streams",
                self._other_run_id,
            )
            self._signal_blue_stop(span)
            self._wait_for_blue_ack(span)
            log.info("[GREEN] BLUE handoff complete — checkpoint is free")

    def _check_blue_health(self) -> bool | None:
        """Check whether BLUE's run is still active via the Jobs API.

        Returns
        -------
        True  — BLUE is still running.
        False — BLUE has terminated (TERMINATED, INTERNAL_ERROR, SKIPPED).
        None  — could not determine (SDK unavailable, API error, etc.).
        """
        if not self._other_run_id:
            return None
        try:
            from databricks.sdk import WorkspaceClient

            run = WorkspaceClient().jobs.get_run(int(self._other_run_id))
            state = (
                run.state.life_cycle_state.value
                if run.state and run.state.life_cycle_state
                else ""
            )
            return state not in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED")
        except Exception:
            log.debug("Could not check BLUE run status via SDK", exc_info=True)
            return None

    def _wait_for_blue_ack(self, span) -> None:
        """Poll until BLUE acknowledges shutdown or its run terminates.

        The wait budget is derived from the cutover deadline (if set),
        otherwise from ``handoff_timeout_seconds`` (default 1800s).
        """
        if not self._other_run_id:
            return
        blue_ack_path = f"{self.signal_dir}/{GREEN}_{self._other_run_id}"
        if self._cutover_deadline is not None:
            max_wait = max(self._cutover_deadline - time.monotonic(), 0)
        else:
            max_wait = self.handoff_timeout_seconds
        waited = 0
        wait_result = "timeout"
        last_blue_state = "unknown"
        while waited < max_wait:
            if self._file_exists(blue_ack_path):
                log.info("[GREEN] BLUE ack detected at %s", blue_ack_path)
                wait_result = "ack"
                break
            try:
                from databricks.sdk import WorkspaceClient

                run = WorkspaceClient().jobs.get_run(int(self._other_run_id))
                state = (
                    run.state.life_cycle_state.value
                    if run.state and run.state.life_cycle_state
                    else ""
                )
                if state:
                    last_blue_state = state
                if state in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
                    log.info("[GREEN] BLUE run %s terminated (%s)", self._other_run_id, state)
                    wait_result = "terminated"
                    break
            except Exception:
                log.debug("Could not check BLUE run status via SDK", exc_info=True)
            time.sleep(self.poll_seconds)
            waited += self.poll_seconds
        span.set_attribute("bluegreen.blue_wait_seconds", waited)
        span.set_attribute("bluegreen.blue_wait_result", wait_result)
        if wait_result == "timeout":
            kill_attempted = False
            kill_succeeded = False
            kill_error = ""
            if self.kill_blue_on_timeout:
                kill_attempted = True
                try:
                    from databricks.sdk import WorkspaceClient

                    WorkspaceClient().jobs.cancel_run(run_id=int(self._other_run_id))
                    kill_succeeded = True
                    log.warning(
                        "[GREEN] Handoff timed out; cancel_run requested for BLUE run %s",
                        self._other_run_id,
                    )
                except Exception as exc:
                    kill_error = str(exc)
                    log.warning(
                        "[GREEN] Failed to cancel BLUE run %s after handoff timeout: %s",
                        self._other_run_id,
                        exc,
                    )
            msg = _fmt_error(
                "BG-E003",
                "cutover_timeout",
                f"Timed out after {int(max_wait)}s waiting for BLUE run "
                f"{self._other_run_id} to ack or terminate.",
                "BLUE may be hung in stream stop. Check BLUE driver logs for "
                "'graceful_shutdown'/'stop_stream' activity or cancel BLUE "
                "from the Jobs UI.",
                blue_run_id=self._other_run_id,
                ack_path=blue_ack_path,
                waited_seconds=waited,
                last_blue_state=last_blue_state,
                kill_blue_on_timeout=self.kill_blue_on_timeout,
                kill_attempted=kill_attempted,
                kill_succeeded=kill_succeeded,
                kill_error=kill_error or "none",
            )
            span.set_attribute("bluegreen.blue_kill_attempted", kill_attempted)
            span.set_attribute("bluegreen.blue_kill_succeeded", kill_succeeded)
            if kill_error:
                span.set_attribute("bluegreen.blue_kill_error", kill_error)
            log.critical(msg)
            raise RuntimeError(msg)

    def _swap_to_blue_sinks(self, span) -> None:
        """Point GREEN streams at BLUE's original checkpoints and output tables."""
        for s in self.streams:
            blue_cp = self._blue_checkpoint_map.get(s.name)
            blue_out = self._blue_output_map.get(s.name)
            if blue_cp:
                log.info(
                    "[GREEN→BLUE] %s checkpoint: %s → %s",
                    s.name,
                    s.checkpoint_location,
                    blue_cp,
                )
                s.checkpoint_location = blue_cp
            if blue_out:
                log.info("[GREEN→BLUE] %s output: %s → %s", s.name, s.output, blue_out)
                s.output = blue_out

        span.set_attribute(
            "bluegreen.swap",
            json.dumps(
                {
                    s.name: {"checkpoint": s.checkpoint_location, "output": s.output}
                    for s in self.streams
                }
            ),
        )

    def _handle_promote(self, promote_payload: str):
        """React to a promote signal: signal BLUE to stop, swap GREEN streams
        to BLUE's original checkpoints and output tables, then restart."""
        self._set_state(CutoverState.PROMOTING)
        with _tracer.start_as_current_span(
            "handle_promote",
            attributes={"bluegreen.promote_payload": promote_payload, **self._span_attrs()},
        ) as span:
            self._promoted.set()
            log.info("[GREEN] Promote signal detected")

            self._signal_blue_stop(span)

            # Build table mappings for the ack (before we overwrite s.output)
            mappings = {}
            for s in self.streams:
                if s.green_output:
                    blue_output = self._blue_output_map.get(s.name, s.output)
                    mappings[s.name] = {"blue": blue_output, "green": s.green_output}

            # Stop green streams
            self._promoting.set()
            log.info("[GREEN] Stopping green streams before switching to BLUE sinks")
            for s in self.streams:
                with _tracer.start_as_current_span(
                    "promote_stop_green_stream",
                    attributes={"bluegreen.stream": s.name, **self._span_attrs()},
                ):
                    s.stop()
            log.info("[GREEN] All green streams stopped")

            self._wait_for_blue_ack(span)
            self._swap_to_blue_sinks(span)

            # Restart streams on BLUE sinks
            log.info("[GREEN→BLUE] Restarting streams on BLUE checkpoints and tables")
            for s in self.streams:
                with _tracer.start_as_current_span(
                    "promote_restart_stream",
                    attributes={
                        "bluegreen.stream": s.name,
                        "bluegreen.stream.output": s.output,
                        "bluegreen.stream.checkpoint": s.checkpoint_location,
                        **self._span_attrs(),
                    },
                ):
                    s.start()
            self._promoting.clear()
            self._set_state(CutoverState.STREAMING)
            log.info("[GREEN→BLUE] All streams restarted on BLUE sinks")

            # Write promote ack with blue→green table mappings
            ack_path = f"{self.signal_dir}/promote_ack_{self.run_id}"
            try:
                self._write_file(
                    ack_path,
                    json.dumps(
                        {
                            "run_id": self.run_id,
                            "blue_run_id": self._other_run_id,
                            "table_mappings": mappings,
                            "promoted": True,
                            "timestamp": time.time(),
                        }
                    ),
                )
            except Exception as exc:
                log.critical(
                    _fmt_error(
                        "BG-E011",
                        "signal_write_failed",
                        f"Could not write promote ack: {exc}",
                        "GREEN has already been promoted and is writing to BLUE's tables. "
                        "The CI 'wait' command will time out. Write the ack manually or "
                        f"check file: {ack_path}",
                        path=ack_path,
                    )
                )
                raise
            span.set_attribute("bluegreen.promote_ack_path", ack_path)
            span.set_attribute("bluegreen.table_mappings", json.dumps(mappings))
            log.info("[GREEN] Promote ack written to %s — now running as BLUE", ack_path)

    def _graceful_shutdown(self, signal_payload: str):
        self._set_state(CutoverState.STOPPING)
        with _tracer.start_as_current_span(
            "graceful_shutdown",
            attributes={"bluegreen.signal_payload": signal_payload, **self._span_attrs()},
        ) as span:
            stopped = [s.name for s in self.streams if s.is_active]
            span.set_attribute("bluegreen.stopping_streams", json.dumps(stopped))
            try:
                for s in self.streams:
                    if self.role == BLUE and s.is_active:
                        with suppress(Exception):
                            self._poll_checkpoint_for_new_batch(s)
                    with _tracer.start_as_current_span(
                        "stop_stream",
                        attributes={"bluegreen.stream": s.name, **self._span_attrs()},
                    ):
                        s.stop()
            except Exception as exc:
                log.critical(
                    _fmt_error(
                        "BG-E015",
                        "shutdown_interrupted",
                        f"Stream stop failed during graceful shutdown: {exc}",
                        "Some streams may still be writing. Check Spark UI for "
                        "active queries and cancel them. GREEN will detect BLUE's "
                        "termination via the Jobs API.",
                        stopped_so_far=[
                            n
                            for n in stopped
                            if not any(s.is_active for s in self.streams if s.name == n)
                        ],
                    )
                )
                raise
            for s in self.streams:
                with suppress(Exception):
                    self._write_file(f"{s.checkpoint_location}/_DONE", "")
            try:
                parsed_payload = json.loads(signal_payload)
            except (json.JSONDecodeError, ValueError):
                parsed_payload = signal_payload
            try:
                self._write_file(
                    self.ack_signal_path,
                    json.dumps(
                        {
                            "signal_payload": parsed_payload,
                            "stopped_streams": stopped,
                            "run_id": self.run_id,
                            "timestamp": time.time(),
                        }
                    ),
                )
            except Exception as exc:
                log.critical(
                    _fmt_error(
                        "BG-E011",
                        "signal_write_failed",
                        f"Could not write ack signal after shutdown: {exc}",
                        "Streams are stopped but GREEN has no ack. GREEN will detect "
                        "BLUE's termination via the Jobs API and proceed. "
                        f"Manually clean up signals: dbutils.fs.rm('{self.signal_dir}', recurse=True)",
                        path=self.ack_signal_path,
                    )
                )
                raise
            span.set_attribute("bluegreen.ack_path", self.ack_signal_path)
            self._set_state(CutoverState.STOPPED)
            self._shutdown.set()

    def _await_termination(self):
        assert self._listener is not None
        while not self._shutdown.is_set():
            self._check_cutover_timeout()
            if not self._listener.is_alive() and not self._listener_failed.is_set():
                log.critical(
                    _fmt_error(
                        "BG-E006",
                        "listener_thread_crash",
                        "Signal listener thread exited without setting the failure event.",
                        "Check the driver log for unhandled exceptions in the "
                        "'signal-listener' thread. Restart the job.",
                    )
                )
                self._set_state(CutoverState.FAILED)
                self._listener_failed.set()
                self._shutdown.set()
                break
            # Don't exit while a promote is swapping streams
            if not self._promoting.is_set() and not any(s.is_active for s in self.streams):
                break
            self._shutdown.wait(self.poll_seconds)

        # Wait for the listener thread to finish (e.g. writing ack files)
        # so that all shutdown side-effects are visible to the caller.
        if self._listener.is_alive():
            self._listener.join(timeout=30)

        if self._listener_failed.is_set():
            for s in self.streams:
                with suppress(Exception):
                    s.stop()
            raise RuntimeError(
                _fmt_error(
                    "BG-E005",
                    "listener_died",
                    "Signal listener died. All streams stopped, no ack written.",
                    "See [BG-E004] / [BG-E006] errors above for root cause. "
                    "GREEN will detect termination via the Jobs API.",
                )
            )
