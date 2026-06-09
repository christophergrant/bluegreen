"""
CI/CD command-line interface for blue-green deployments.

Complements Databricks Asset Bundles (DABs) with the operational commands
that DABs doesn't provide: **promote**, **wait**, and **cleanup**.

Designed to run from CI servers (GitHub Actions, etc.) or developer
laptops — anywhere the Databricks CLI/SDK is configured.

Commands
--------
promote          Write a promote signal file to trigger cutover.
wait             Poll until the blue-green cutover completes.
cleanup          Remove signal files and leftover green tables/checkpoints.
diagnose         Run health checks (delegates to ``bluegreen.diagnose``).
check-migration  Inspect a checkpoint and recommend go/no-go for state migration.
cp               Parallel recursive file copy (Spark + mapInArrow).
sync             Incremental copy — only new or changed files.
rm               Parallel recursive file delete.

Examples
--------
After ``databricks bundle deploy -t prod`` and GREEN is running::

    python -m bluegreen promote  --signal-dir /Volumes/.../signals/rtm --run-id 12345
    python -m bluegreen wait     --signal-dir /Volumes/.../signals/rtm --run-id 12345
    python -m bluegreen cleanup  --signal-dir /Volumes/.../signals/rtm

Check if a checkpoint can be migrated safely::

    python -m bluegreen check-migration --checkpoint /Volumes/.../checkpoint
    python -m bluegreen check-migration --checkpoint /Volumes/.../checkpoint --force-migration
    python -m bluegreen check-migration --checkpoint /Volumes/.../checkpoint --json

Copy / sync / delete files in parallel using Spark::

    python -m bluegreen cp   /Volumes/cat/sch/vol/src /Volumes/cat/sch/vol/dst
    python -m bluegreen sync /Volumes/cat/sch/vol/src /Volumes/cat/sch/vol/dst -p 64
    python -m bluegreen rm   /Volumes/cat/sch/vol/old_data --exclude '*.parquet'
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

from bluegreen._fs import FileIO, is_remote

log = logging.getLogger("bluegreen.cli")


# ── Databricks SDK (optional) ───────────────────────────────────────────────


def _get_ws_client():
    """Lazy-create a WorkspaceClient.  Returns None if SDK is unavailable."""
    try:
        from databricks.sdk import WorkspaceClient

        return WorkspaceClient()
    except Exception:
        return None


def _get_fs(ws=None) -> FileIO:
    """Return a :class:`FileIO` wired to the given WorkspaceClient."""
    return FileIO(ws=ws)


# ── promote ──────────────────────────────────────────────────────────────────


def _fmt_cli_error(code: str, error_type: str, message: str, hint: str, **ctx: object) -> str:
    """Format a structured CLI error message (mirrors operator._fmt_error)."""
    lines = [f"[{code}] {error_type}"]
    lines.append(message)
    lines.append(f"hint: {hint}")
    if ctx:
        ctx_str = " ".join(f"{k}={v}" for k, v in ctx.items())
        lines.append(f"| {ctx_str}")
    return "\n".join(lines)


# ── CLI Error codes ──────────────────────────────────────────────────────────
#
#   BG-C001   promote_missing_identity   No run-id or job-id to identify GREEN
#   BG-C002   promote_no_sdk             Databricks SDK not available
#   BG-C003   promote_wrong_run_count    Active run count != 2 for promotion
#   BG-C004   promote_write_failed       Could not write promote signal file
#   BG-C005   promote_api_failed         Jobs API failed during run discovery
#   BG-C006   wait_promote_ack_timeout   Timed out waiting for promote_ack
#   BG-C007   wait_blue_ack_timeout      Timed out waiting for BLUE ack
#   BG-C008   cleanup_table_drop_failed  Could not drop leftover green table
#   BG-C009   cleanup_list_failed        Could not list tables for cleanup
#   BG-C010   wait_blue_run_failed       BLUE run terminated in non-success state
#
# ─────────────────────────────────────────────────────────────────────────────


def cmd_promote(args) -> int:
    """Write a promote signal file to trigger GREEN → BLUE cutover."""
    ws = _get_ws_client()
    fs = _get_fs(ws)
    signal_dir = args.signal_dir
    run_id = args.run_id

    if not run_id:
        if not args.job_id:
            print(
                _fmt_cli_error(
                    "BG-C001",
                    "promote_missing_identity",
                    "Cannot identify GREEN: no --run-id or --job-id provided.",
                    "Pass --run-id <green_run_id> or --job-id <job_id> to auto-detect.",
                ),
                file=sys.stderr,
            )
            return 1
        if not ws:
            print(
                _fmt_cli_error(
                    "BG-C002",
                    "promote_no_sdk",
                    "Databricks SDK is not available for auto-detecting GREEN run ID.",
                    "Install databricks-sdk: pip install databricks-sdk. "
                    "Or pass --run-id explicitly.",
                ),
                file=sys.stderr,
            )
            return 1
        try:
            runs = list(ws.jobs.list_runs(job_id=int(args.job_id), active_only=True))
        except Exception as exc:
            print(
                _fmt_cli_error(
                    "BG-C005",
                    "promote_api_failed",
                    f"Jobs API list_runs failed: {exc}",
                    "Check Databricks CLI auth (databricks auth login) and "
                    "permissions on the job. Or pass --run-id explicitly.",
                    job_id=args.job_id,
                ),
                file=sys.stderr,
            )
            return 1
        if len(runs) < 2:
            print(
                _fmt_cli_error(
                    "BG-C003",
                    "promote_wrong_run_count",
                    f"Expected 2 active runs (BLUE + GREEN), found {len(runs)}.",
                    "Ensure GREEN has started. Deploy with 'databricks bundle run' "
                    "and verify both runs are active in the Jobs UI.",
                    job_id=args.job_id,
                    active_runs=len(runs),
                ),
                file=sys.stderr,
            )
            return 1
        if len(runs) > 2:
            print(
                _fmt_cli_error(
                    "BG-C003",
                    "promote_wrong_run_count",
                    f"Found {len(runs)} active runs — expected exactly 2.",
                    "Cancel extra runs from the Jobs UI until only BLUE + GREEN remain. "
                    "Set max_concurrent_runs=2 on the job.",
                    job_id=args.job_id,
                    active_runs=len(runs),
                    run_ids=[r.run_id for r in runs],
                ),
                file=sys.stderr,
            )
            return 1
        run_id = str(max(r.run_id for r in runs))
        print(f"Auto-detected GREEN run_id: {run_id}")

    promote_path = f"{signal_dir}/promote_{run_id}"
    payload = json.dumps(
        {
            "operator": args.operator or "ci",
            "timestamp": time.time(),
        }
    )

    try:
        fs.write_file(promote_path, payload)
    except Exception as exc:
        print(
            _fmt_cli_error(
                "BG-C004",
                "promote_write_failed",
                f"Could not write promote signal: {exc}",
                f"Check permissions on '{signal_dir}'. If using Volumes, verify "
                "the Volume is mounted and writable. Try writing manually:\n"
                f"  dbutils.fs.put('{promote_path}', '{payload}', overwrite=True)",
                path=promote_path,
            ),
            file=sys.stderr,
        )
        return 1
    print(f"Promote signal written: {promote_path}")
    print(f"Payload: {payload}")
    return 0


# ── wait ─────────────────────────────────────────────────────────────────────


def cmd_wait(args) -> int:
    """Poll until cutover completes in blue-green or hot-restart mode."""
    ws = _get_ws_client()
    fs = _get_fs(ws)
    signal_dir = args.signal_dir
    run_id = str(args.run_id)
    timeout = args.timeout
    poll = args.poll_interval
    requested_mode = (getattr(args, "mode", "auto") or "auto").strip().lower()
    if requested_mode not in {"auto", "blue-green", "hot-restart"}:
        requested_mode = "auto"

    promote_ack_path = f"{signal_dir}/promote_ack_{run_id}"
    start = time.time()

    print(
        f"Waiting for cutover (timeout={timeout}s, poll={poll}s, requested_mode={requested_mode})"
    )
    print(f"  GREEN run_id: {run_id}")

    def _coerce_timestamp(payload: dict) -> float:
        raw = payload.get("timestamp", 0)
        try:
            return float(raw)
        except (TypeError, ValueError):
            return 0.0

    def _read_json_dict(path: str) -> dict | None:
        try:
            payload = json.loads(fs.read_file(path))
        except Exception:
            return None
        return payload if isinstance(payload, dict) else None

    def _discover_hot_restart_blue_run() -> tuple[str | None, str | None, dict | None]:
        names = fs.list_dir(signal_dir)
        latest_stop: tuple[float, str] | None = None
        latest_ack: tuple[float, str, dict] | None = None

        for name in names:
            if not name.startswith("blue_"):
                continue
            blue_id = name.removeprefix("blue_")
            if not blue_id:
                continue
            payload = _read_json_dict(f"{signal_dir}/{name}")
            if not payload:
                continue
            if str(payload.get("new_run_id")) != run_id:
                continue
            ts = _coerce_timestamp(payload)
            if latest_stop is None or ts >= latest_stop[0]:
                latest_stop = (ts, blue_id)

        for name in names:
            if not name.startswith("green_"):
                continue
            blue_id = name.removeprefix("green_")
            if not blue_id:
                continue
            payload = _read_json_dict(f"{signal_dir}/{name}")
            if not payload:
                continue
            signal_payload = payload.get("signal_payload")
            if isinstance(signal_payload, str):
                try:
                    signal_payload = json.loads(signal_payload)
                except Exception:
                    signal_payload = None
            if not isinstance(signal_payload, dict):
                continue
            if str(signal_payload.get("new_run_id")) != run_id:
                continue
            ts = _coerce_timestamp(payload)
            if latest_ack is None or ts >= latest_ack[0]:
                latest_ack = (ts, blue_id, payload)

        if latest_ack is not None:
            return (latest_ack[1], "ack", latest_ack[2])
        if latest_stop is not None:
            return (latest_stop[1], "stop", None)
        return (None, None, None)

    def _phase1_timeout(error_type: str, hint: str) -> int:
        print(
            "\n"
            + _fmt_cli_error(
                "BG-C006",
                error_type,
                f"Timed out after {timeout}s waiting for cutover signals.",
                hint,
                signal_dir=signal_dir,
                run_id=run_id,
                timeout=f"{timeout}s",
                requested_mode=requested_mode,
            ),
            file=sys.stderr,
        )
        return 1

    effective_mode: str | None = None
    blue_run_id: str | None = None
    blue_ack_payload: dict | None = None
    blue_ack_seen = False

    if requested_mode == "blue-green":
        print(f"  Watching: {promote_ack_path}")
    elif requested_mode == "hot-restart":
        print(
            "  Watching for hot-restart handoff signals: blue_<blue_run_id> / green_<blue_run_id>"
        )
    else:
        print(f"  Watching (blue-green): {promote_ack_path}")
        print("  Watching (hot-restart): blue_<blue_run_id> / green_<blue_run_id>")

    while blue_run_id is None:
        elapsed = time.time() - start
        if elapsed > timeout:
            if requested_mode == "blue-green":
                return _phase1_timeout(
                    "wait_promote_ack_timeout",
                    "GREEN may not have detected the promote signal. Check:\n"
                    f"  1. Promote signal exists: dbutils.fs.head('{signal_dir}/promote_{run_id}')\n"
                    "  2. GREEN driver log for listener errors (BG-E004, BG-E005)\n"
                    "  3. Increase --timeout if cutover is legitimately slow.",
                )
            if requested_mode == "hot-restart":
                return _phase1_timeout(
                    "wait_handoff_signal_timeout",
                    "GREEN may not have written the hot-restart stop signal yet. Check:\n"
                    "  1. GREEN driver log for handoff/role-resolution errors\n"
                    f"  2. Signal files under: {signal_dir}\n"
                    "  3. Increase --timeout if startup is legitimately slow.",
                )
            return _phase1_timeout(
                "wait_cutover_signal_timeout",
                "No promote_ack or hot-restart handoff signals were detected. Check:\n"
                "  1. GREEN driver log for role-resolution and listener errors\n"
                f"  2. Signal directory contents: {signal_dir}\n"
                "  3. Use --mode to force the expected path if needed.",
            )

        if requested_mode in {"auto", "blue-green"} and fs.file_exists(promote_ack_path):
            ack = _read_json_dict(promote_ack_path)
            if not ack:
                sys.stdout.write(
                    f"\r  [{int(elapsed)}s] Found promote_ack, waiting for valid JSON..."
                )
                sys.stdout.flush()
                time.sleep(poll)
                continue
            blue_value = ack.get("blue_run_id")
            if blue_value is None or str(blue_value) == "":
                print(
                    "\n"
                    + _fmt_cli_error(
                        "BG-C007",
                        "wait_blue_ack_timeout",
                        "promote_ack is missing blue_run_id; cannot continue wait flow.",
                        "Check GREEN logs for promote ack write errors and validate "
                        "promote_ack payload format.",
                        promote_ack_path=promote_ack_path,
                    ),
                    file=sys.stderr,
                )
                return 1
            blue_run_id = str(blue_value)
            effective_mode = "blue-green"
            print(f"\n  Mode detected: {effective_mode}")
            print(f"  Promote ack received ({int(elapsed)}s)")
            print(f"  BLUE run_id: {blue_run_id}")
            if ack.get("table_mappings"):
                for name, mapping in ack["table_mappings"].items():
                    print(f"  {name}: {mapping['blue']} -> {mapping['green']}")
            break

        if requested_mode in {"auto", "hot-restart"}:
            discovered_blue_run, source, ack_payload = _discover_hot_restart_blue_run()
            if discovered_blue_run:
                blue_run_id = discovered_blue_run
                effective_mode = "hot-restart"
                if source == "ack":
                    blue_ack_payload = ack_payload
                    blue_ack_seen = True
                print(f"\n  Mode detected: {effective_mode}")
                if source == "stop":
                    print(f"  Handoff signal detected ({int(elapsed)}s)")
                else:
                    print(f"  BLUE ack already present ({int(elapsed)}s)")
                print(f"  BLUE run_id: {blue_run_id}")
                break

        if requested_mode == "blue-green":
            label = "promote_ack"
        elif requested_mode == "hot-restart":
            label = "hot-restart handoff signal"
        else:
            label = "promote_ack or hot-restart handoff signal"
        sys.stdout.write(f"\r  [{int(elapsed)}s] Waiting for {label}...")
        sys.stdout.flush()
        time.sleep(poll)

    def _enum_name(value) -> str | None:
        if value is None:
            return None
        if hasattr(value, "name") and value.name:
            return str(value.name)
        if hasattr(value, "value") and value.value is not None:
            return str(value.value)
        return str(value)

    def _blue_run_state(blue_id: str):
        if not ws:
            return (None, None, None)
        run = ws.jobs.get_run(run_id=int(blue_id))
        state = getattr(run, "state", None)
        if not state:
            return (None, None, None)
        life_cycle = _enum_name(getattr(state, "life_cycle_state", None))
        result = _enum_name(getattr(state, "result_state", None))
        message = getattr(state, "state_message", None) or getattr(state, "message", None)
        return (life_cycle, result, message)

    def _blue_failed(result_state: str | None) -> bool:
        if not result_state:
            return False
        return result_state.upper() in {
            "FAILED",
            "TIMEDOUT",
            "INTERNAL_ERROR",
            "UPSTREAM_FAILED",
            "CANCELED",
            "CANCELLED",
        }

    if not blue_run_id:
        print(
            _fmt_cli_error(
                "BG-C007",
                "wait_blue_ack_timeout",
                "Could not determine BLUE run_id from signals.",
                "Provide --mode explicitly and verify signal files are being written.",
                requested_mode=requested_mode,
                signal_dir=signal_dir,
            ),
            file=sys.stderr,
        )
        return 1

    # Phase 2: wait for BLUE ack (preferred) or BLUE termination (Jobs API)
    blue_terminated = False
    if blue_run_id:
        blue_ack_path = f"{signal_dir}/green_{blue_run_id}"
        print(f"  Watching: {blue_ack_path}")
        if blue_ack_seen:
            elapsed = int(time.time() - start)
            print(f"  BLUE acked shutdown ({elapsed}s)")
            streams = (blue_ack_payload or {}).get("stopped_streams", [])
            if streams:
                print(f"  Stopped streams: {', '.join(streams)}")
        else:
            while True:
                elapsed = time.time() - start
                if elapsed > timeout:
                    if args.job_id and ws:
                        timeout_msg = (
                            f"Timed out after {timeout}s waiting for BLUE ack or BLUE termination."
                        )
                        timeout_hint = (
                            "GREEN sent the stop signal but BLUE is still active (or could not be "
                            "verified). Check:\n"
                            "  1. BLUE driver log for hung stream.stop() or errors\n"
                            f"  2. Stop signal exists: dbutils.fs.head('{signal_dir}/blue_{blue_run_id}')\n"
                            "  3. Databricks Jobs UI: confirm BLUE run state\n"
                            "  4. Increase --timeout if BLUE's streams need longer to drain."
                        )
                    else:
                        timeout_msg = (
                            f"Timed out after {timeout}s waiting for BLUE to ack shutdown."
                        )
                        timeout_hint = (
                            "GREEN sent the stop signal but BLUE hasn't acked. Check:\n"
                            f"  1. BLUE driver log for hung stream.stop() or errors\n"
                            f"  2. Stop signal exists: dbutils.fs.head('{signal_dir}/blue_{blue_run_id}')\n"
                            "  3. Cancel BLUE manually from the Jobs UI if stuck.\n"
                            "  4. Increase --timeout if BLUE's streams need longer to drain."
                        )
                    print(
                        "\n"
                        + _fmt_cli_error(
                            "BG-C007",
                            "wait_blue_ack_timeout",
                            timeout_msg,
                            timeout_hint,
                            mode=effective_mode,
                            blue_run_id=blue_run_id,
                            timeout=f"{timeout}s",
                        ),
                        file=sys.stderr,
                    )
                    return 1

                if fs.file_exists(blue_ack_path):
                    blue_ack = json.loads(fs.read_file(blue_ack_path))
                    print(f"\n  BLUE acked shutdown ({int(elapsed)}s)")
                    streams = blue_ack.get("stopped_streams", [])
                    if streams:
                        print(f"  Stopped streams: {', '.join(streams)}")
                    blue_ack_seen = True
                    blue_ack_payload = blue_ack
                    break

                # Off-cluster filesystem views can lag; treat BLUE termination as success
                # when a job_id is provided and the run is no longer active.
                if args.job_id and ws:
                    try:
                        runs = list(
                            ws.jobs.list_runs(
                                job_id=int(args.job_id),
                                active_only=True,
                            )
                        )
                        active_ids = {r.run_id for r in runs}
                        if int(blue_run_id) not in active_ids:
                            try:
                                life_cycle, result_state, state_message = _blue_run_state(
                                    blue_run_id
                                )
                            except Exception:
                                # Keep polling if state cannot be fetched yet.
                                life_cycle, result_state, state_message = (None, None, None)
                            if _blue_failed(result_state):
                                print(
                                    "\n"
                                    + _fmt_cli_error(
                                        "BG-C010",
                                        "wait_blue_run_failed",
                                        "BLUE terminated with a failure state.",
                                        "Check BLUE driver logs and run output for root cause.",
                                        blue_run_id=blue_run_id,
                                        lifecycle=life_cycle,
                                        result_state=result_state,
                                        state_message=state_message or "",
                                    ),
                                    file=sys.stderr,
                                )
                                return 1
                            if result_state and result_state.upper() == "SUCCESS":
                                print(
                                    f"\n  BLUE run {blue_run_id} terminated successfully "
                                    f"({int(elapsed)}s)"
                                )
                                blue_terminated = True
                                break
                    except Exception:
                        pass

                wait_label = "BLUE ack or termination" if args.job_id and ws else "BLUE ack"
                sys.stdout.write(f"\r  [{int(elapsed)}s] Waiting for {wait_label}...")
                sys.stdout.flush()
                time.sleep(poll)

    # Phase 3: confirm BLUE run terminated via Jobs API (if not already observed).
    if args.job_id and ws and blue_run_id and not blue_terminated:
        while True:
            elapsed = time.time() - start
            if elapsed > timeout:
                print("  WARNING: Timed out confirming BLUE termination", file=sys.stderr)
                break
            try:
                runs = list(
                    ws.jobs.list_runs(
                        job_id=int(args.job_id),
                        active_only=True,
                    )
                )
                active_ids = {r.run_id for r in runs}
                if int(blue_run_id) not in active_ids:
                    try:
                        life_cycle, result_state, state_message = _blue_run_state(blue_run_id)
                    except Exception as e:
                        print(f"  WARNING: Could not verify run state: {e}", file=sys.stderr)
                        break
                    if _blue_failed(result_state):
                        print(
                            _fmt_cli_error(
                                "BG-C010",
                                "wait_blue_run_failed",
                                "BLUE terminated with a failure state.",
                                "Check BLUE driver logs and run output for root cause.",
                                blue_run_id=blue_run_id,
                                lifecycle=life_cycle,
                                result_state=result_state,
                                state_message=state_message or "",
                            ),
                            file=sys.stderr,
                        )
                        return 1
                    if result_state and result_state.upper() == "SUCCESS":
                        print(f"  BLUE run {blue_run_id} terminated")
                        break
            except Exception as e:
                print(f"  WARNING: Could not verify run state: {e}", file=sys.stderr)
                break
            time.sleep(poll)

    print("\nCutover complete.")

    # Output machine-readable summary for CI
    summary = {
        "mode": effective_mode or requested_mode,
        "green_run_id": run_id,
        "blue_run_id": blue_run_id,
        "elapsed_seconds": int(time.time() - start),
    }
    summary_json = json.dumps(summary)

    # Write to $GITHUB_OUTPUT if running in GitHub Actions
    import os

    gh_output = os.environ.get("GITHUB_OUTPUT")
    if gh_output:
        with open(gh_output, "a") as f:
            f.write(f"cutover_summary={summary_json}\n")
    print(f"\ncutover_summary={summary_json}")
    return 0


# ── cleanup ──────────────────────────────────────────────────────────────────


def cmd_cleanup(args) -> int:
    """Remove signal files and optionally drop leftover green tables."""
    ws = _get_ws_client()
    fs = _get_fs(ws)
    signal_dir = args.signal_dir
    cleaned = 0

    # 1. Clean signal files
    print(f"Cleaning signals: {signal_dir}")
    for name in fs.list_dir(signal_dir):
        path = f"{signal_dir}/{name}"
        fs.delete_file(path)
        print(f"  deleted {name}")
        cleaned += 1

    if cleaned == 0:
        print("  (no signal files)")
    else:
        print(f"  {cleaned} file(s) removed")

    # 2. Drop leftover __green tables
    if args.output_base and ws:
        parts = args.output_base.split(".")
        if len(parts) == 2:
            catalog, schema = parts
            print(f"\nDropping __green tables in {catalog}.{schema}")
            try:
                tables = [
                    t
                    for t in ws.tables.list(catalog_name=catalog, schema_name=schema)
                    if t.name and t.name.endswith("__green")
                ]
                for t in tables:
                    fqn = f"{catalog}.{schema}.{t.name}"
                    try:
                        ws.tables.delete(full_name=fqn)
                        print(f"  dropped {fqn}")
                    except Exception as e:
                        print(
                            _fmt_cli_error(
                                "BG-C008",
                                "cleanup_table_drop_failed",
                                f"Could not drop {fqn}: {e}",
                                "Check DROP TABLE permissions. Drop manually:\n"
                                f"  DROP TABLE IF EXISTS {fqn}",
                                table=fqn,
                            ),
                            file=sys.stderr,
                        )
                if not tables:
                    print("  (no green tables)")
            except Exception as e:
                print(
                    _fmt_cli_error(
                        "BG-C009",
                        "cleanup_list_failed",
                        f"Could not list tables in {catalog}.{schema}: {e}",
                        "Check LIST permissions on the schema, or drop green tables manually.",
                        catalog=catalog,
                        schema=schema,
                    ),
                    file=sys.stderr,
                )
        else:
            print(
                f"  WARNING: --output-base should be catalog.schema, got '{args.output_base}'",
                file=sys.stderr,
            )

    # 3. Clean green checkpoints
    if args.checkpoint_base_green:
        cp = args.checkpoint_base_green
        print(f"\nCleaning green checkpoints: {cp}")
        if is_remote(cp) and ws:
            try:
                for name in fs.list_dir(cp):
                    child = f"{cp}/{name}"
                    for sub in fs.list_dir(child):
                        if sub.endswith("__green"):
                            target = f"{child}/{sub}"
                            fs.delete_file(target)
                            print(f"  deleted {name}/{sub}")
                print("  done")
            except Exception as e:
                print(f"  WARNING: could not clean checkpoints: {e}", file=sys.stderr)
        elif not is_remote(cp):
            import shutil

            if Path(cp).exists():
                shutil.rmtree(cp, ignore_errors=True)
                print(f"  deleted {cp}")
            else:
                print("  (does not exist)")

    print("\nCleanup complete.")
    return 0


# ── diagnose (delegate) ─────────────────────────────────────────────────────


def cmd_diagnose(args) -> int:
    """Run diagnostic health checks — delegates to bluegreen.diagnose."""
    from bluegreen.diagnose import HealthCheck

    dx = HealthCheck(
        job_id=args.job_id,
        signal_dir=args.signal_dir,
        checkpoint_base=args.checkpoint_base,
        checkpoint_base_green=args.checkpoint_base_green,
        output_base=args.output_base,
    )
    result = dx.run(json=args.json)
    if args.json and result:
        print(json.dumps(result, indent=2))
    return 0


# ── check-migration ──────────────────────────────────────────────────────────


def cmd_check_migration(args) -> int:
    """Check whether a checkpoint's state can be migrated safely."""
    from bluegreen.state_compat import MigrationRecommender, Verdict

    recommender = MigrationRecommender()

    conf: dict[str, str] = {}
    if args.provider:
        conf["spark.sql.streaming.stateStore.providerClass"] = args.provider
    if args.encoding:
        conf["spark.sql.streaming.stateStore.encodingFormat"] = args.encoding
    if args.checkpoint_format_version:
        conf["spark.sql.streaming.stateStore.checkpointFormatVersion"] = (
            args.checkpoint_format_version
        )

    advice = recommender.check(
        checkpoint_path=args.checkpoint,
        new_spark_conf=conf or None,
    )

    # Display
    print(advice.summary())

    if advice.checkpoint_info:
        ci = advice.checkpoint_info
        print(f"\nCheckpoint: {ci.path}")
        print(f"  Operator: {ci.primary_operator}")
        if ci.provider_class:
            short = ci.provider_class.rsplit(".", 1)[-1]
            print(f"  Provider: {short}")
        if ci.encoding_format:
            print(f"  Encoding: {ci.encoding_format}")
        print(f"  Checkpoint format: v{ci.checkpoint_format_version}")
        print(f"  Has state: {ci.has_state}")

    # JSON output
    if args.json:
        out = {
            "verdict": advice.verdict.value,
            "reasons": advice.reasons,
            "detected_changes": advice.detected_changes,
        }
        if advice.checkpoint_info:
            out["checkpoint"] = {
                "primary_operator": advice.checkpoint_info.primary_operator,
                "provider_class": advice.checkpoint_info.provider_class,
                "encoding_format": advice.checkpoint_info.encoding_format,
                "checkpoint_format_version": advice.checkpoint_info.checkpoint_format_version,
                "has_state": advice.checkpoint_info.has_state,
            }
        print(f"\n{json.dumps(out, indent=2)}")

    if advice.verdict == Verdict.NO_GO:
        if args.force:
            print(
                "\n--force-migration set: migration will proceed anyway. "
                "The streaming query may fail on restart."
            )
            return 0
        return 1
    return 0


# ── cp / sync ────────────────────────────────────────────────────────────────


def _get_spark(args):
    """Create a SparkSession via Databricks Connect or use the active one."""
    # If we're already in a notebook / job, use the existing session.
    try:
        from pyspark.sql import SparkSession

        active = SparkSession.getActiveSession()
        if active is not None:
            return active
    except Exception:
        pass

    # Otherwise, create via Databricks Connect.
    try:
        from databricks.connect import DatabricksSession

        builder = DatabricksSession.builder
        if getattr(args, "profile", None):
            builder = builder.profile(args.profile)
        if getattr(args, "serverless", False):
            builder = builder.serverless(True)
        return builder.getOrCreate()
    except ImportError:
        print(
            "ERROR: databricks-connect is required for cp/sync from the CLI.\n"
            "Install: pip install 'bluegreen[fileops]'",
            file=sys.stderr,
        )
        sys.exit(1)


def _add_fileops_args(p) -> None:
    """Add arguments common to all file operation subcommands (cp, sync, rm)."""
    p.add_argument(
        "-p", "--partitions", type=int, default=32, help="Spark partitions (default: 32)"
    )
    p.add_argument("--profile", default=None, help="Databricks CLI profile for Connect")
    p.add_argument("--serverless", action="store_true", help="Use serverless compute via Connect")
    p.add_argument(
        "-n",
        "--dry-run",
        action="store_true",
        help="Show what would happen without writing anything",
    )
    p.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Include extended stats (timing percentiles, file-size distribution, parallelism)",
    )
    p.add_argument(
        "--exclude",
        action="append",
        default=[],
        help="Glob pattern — skip matching files (repeatable)",
    )
    p.add_argument(
        "--include",
        action="append",
        default=[],
        help="Glob pattern — always keep matching files, overrides --exclude (repeatable)",
    )


def _print_result(result, *, verbose: bool = False) -> int:
    """Print a CopyResult as JSON and return an exit code."""
    print(json.dumps(result.to_dict(verbose=verbose)))
    return 1 if result.files_failed > 0 else 0


def cmd_cp(args) -> int:
    """Parallel recursive copy."""
    from bluegreen.fileops import cp

    spark = _get_spark(args)
    result = cp(
        spark,
        args.src,
        args.dst,
        partitions=args.partitions,
        strategy=getattr(args, "strategy", "auto"),
        error_on_vanished=getattr(args, "error_on_vanished", False),
        dry_run=getattr(args, "dry_run", False),
        exclude=getattr(args, "exclude", None) or None,
        include=getattr(args, "include", None) or None,
    )
    return _print_result(result, verbose=getattr(args, "verbose", False))


def cmd_sync(args) -> int:
    """Incremental sync — only new or changed files."""
    from bluegreen.fileops import sync

    spark = _get_spark(args)
    result = sync(
        spark,
        args.src,
        args.dst,
        partitions=args.partitions,
        strategy=getattr(args, "strategy", "auto"),
        error_on_vanished=getattr(args, "error_on_vanished", False),
        dry_run=getattr(args, "dry_run", False),
        delete=getattr(args, "delete", False),
        ignore_existing=getattr(args, "ignore_existing", False),
        exclude=getattr(args, "exclude", None) or None,
        include=getattr(args, "include", None) or None,
    )
    return _print_result(result, verbose=getattr(args, "verbose", False))


def cmd_rm(args) -> int:
    """Parallel recursive delete."""
    from bluegreen.fileops import rm

    spark = _get_spark(args)
    result = rm(
        spark,
        args.path,
        partitions=args.partitions,
        dry_run=getattr(args, "dry_run", False),
        exclude=getattr(args, "exclude", None) or None,
        include=getattr(args, "include", None) or None,
    )
    return _print_result(result, verbose=getattr(args, "verbose", False))


# ── Entry point ──────────────────────────────────────────────────────────────


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(name)s] %(message)s",
    )

    parser = argparse.ArgumentParser(
        prog="bluegreen",
        description=(
            "Blue-green deployment CLI for Databricks streaming jobs.\n\n"
            "Complements Databricks Asset Bundles (DABs) with promote,\n"
            "wait, and cleanup commands for the cutover lifecycle."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest="command")
    sub.required = True

    # ── promote ──────────────────────────────────────────────────────────
    p = sub.add_parser(
        "promote",
        help="Write a promote signal to trigger cutover",
        description=(
            "Write a promote signal file so GREEN detects it, signals\n"
            "BLUE to stop, and writes a promote_ack with table mappings."
        ),
    )
    p.add_argument("--signal-dir", required=True, help="Signal directory path")
    p.add_argument(
        "--run-id",
        default=None,
        help="GREEN run ID (auto-detected from --job-id if omitted)",
    )
    p.add_argument(
        "--job-id",
        default=None,
        help="Databricks job ID (used to auto-detect GREEN run ID)",
    )
    p.add_argument(
        "--operator",
        default=None,
        help="Operator name recorded in the signal (default: ci)",
    )

    # ── wait ─────────────────────────────────────────────────────────────
    p = sub.add_parser(
        "wait",
        help="Wait for cutover to complete",
        description=(
            "Poll until cutover signals appear, then wait for BLUE ack.\n"
            "In auto mode (default), supports both blue-green and hot-restart.\n"
            "With --job-id, BLUE run termination is also accepted as success."
        ),
    )
    p.add_argument("--signal-dir", required=True, help="Signal directory path")
    p.add_argument("--run-id", required=True, help="GREEN run ID")
    p.add_argument(
        "--mode",
        choices=["auto", "blue-green", "hot-restart"],
        default="auto",
        help="Wait strategy (default: auto)",
    )
    p.add_argument(
        "--job-id",
        default=None,
        help="Databricks job ID (to verify BLUE termination via Jobs API)",
    )
    p.add_argument("--timeout", type=int, default=300, help="Timeout in seconds (default: 300)")
    p.add_argument(
        "--poll-interval",
        type=int,
        default=15,
        help="Poll interval in seconds (default: 15)",
    )

    # ── cleanup ──────────────────────────────────────────────────────────
    p = sub.add_parser(
        "cleanup",
        help="Clean up signals, green tables, and checkpoints",
    )
    p.add_argument("--signal-dir", required=True, help="Signal directory path")
    p.add_argument(
        "--output-base",
        default=None,
        help="catalog.schema — drop leftover __green tables",
    )
    p.add_argument(
        "--checkpoint-base-green",
        default=None,
        help="Green checkpoint directory to delete",
    )

    # ── diagnose ─────────────────────────────────────────────────────────
    p = sub.add_parser(
        "diagnose",
        help="Run health checks on blue-green state",
    )
    p.add_argument("--job-id", type=int, default=None, help="Databricks job ID")
    p.add_argument("--signal-dir", default=None, help="Signal directory path")
    p.add_argument("--checkpoint-base", default=None)
    p.add_argument("--checkpoint-base-green", default=None)
    p.add_argument("--output-base", default=None, help="catalog.schema")
    p.add_argument("--json", action="store_true", help="Output as JSON")

    # ── check-migration ─────────────────────────────────────────────────
    p = sub.add_parser(
        "check-migration",
        help="Check if a checkpoint's state can be migrated",
        description=(
            "Inspect an existing Spark Structured Streaming checkpoint and\n"
            "determine whether its state can be safely reused by a new query.\n\n"
            "Returns exit code 0 for GO, 1 for NO_GO (unless --force-migration)."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument(
        "--checkpoint",
        required=True,
        help="Path to the checkpoint directory to inspect",
    )
    p.add_argument(
        "--provider",
        default=None,
        help="New state store provider class (to detect provider switching)",
    )
    p.add_argument(
        "--encoding",
        default=None,
        help="New encoding format (e.g. 'avro', 'unsaferow')",
    )
    p.add_argument(
        "--checkpoint-format-version",
        default=None,
        help="New checkpoint format version ('1' or '2')",
    )
    p.add_argument(
        "--force-migration",
        "--force",
        dest="force",
        action="store_true",
        help="Override NO_GO verdict — exit 0 even when migration is incompatible",
    )
    p.add_argument("--json", action="store_true", help="Include JSON output")

    # ── cp ────────────────────────────────────────────────────────────────
    _spark_args_help = "Requires a Spark session — uses Databricks Connect if not in a notebook."
    p = sub.add_parser(
        "cp",
        help="Parallel recursive file copy",
        description=(
            f"Parallel recursive copy.  {_spark_args_help}\n\n"
            "Strategy selection:\n"
            "  auto   — use dbutils parallel on clusters, mapInArrow elsewhere (default)\n"
            "  dbutils - force dbutils.fs.cp with parallel enabled (10-60x on clusters)\n"
            "  spark  — force binaryFile + mapInArrow (works on Connect/serverless)"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("src", help="Source directory (Volumes or DBFS path)")
    p.add_argument("dst", help="Destination directory")
    _add_fileops_args(p)
    p.add_argument(
        "--strategy",
        choices=["auto", "dbutils", "spark", "fuse"],
        default="auto",
        help="Copy strategy: auto, dbutils, spark, or fuse (default: auto)",
    )
    p.add_argument(
        "--error-on-vanished",
        action="store_true",
        help="Fail if source files disappear during copy (default: silently skip)",
    )

    # ── sync ─────────────────────────────────────────────────────────────
    p = sub.add_parser(
        "sync",
        help="Incremental copy — only new or changed files",
        description=f"Incremental sync (size + mtime diff).  {_spark_args_help}",
    )
    p.add_argument("src", help="Source directory (Volumes or DBFS path)")
    p.add_argument("dst", help="Destination directory")
    _add_fileops_args(p)
    p.add_argument(
        "--strategy",
        choices=["auto", "spark", "fuse"],
        default="auto",
        help="Copy strategy: auto/spark (content in DataFrame) or fuse (metadata-only, FUSE copy on executors) (default: auto)",
    )
    p.add_argument(
        "--error-on-vanished",
        action="store_true",
        help="Fail if source files disappear during copy (default: silently skip)",
    )
    p.add_argument(
        "--delete",
        action="store_true",
        help="Remove files in dst that are not in src (respects --exclude)",
    )
    p.add_argument(
        "--ignore-existing",
        action="store_true",
        help="Skip files already present in dst regardless of size/mtime",
    )

    # ── rm ────────────────────────────────────────────────────────────────
    p = sub.add_parser(
        "rm",
        help="Parallel recursive file delete",
        description=(
            f"Parallel recursive delete.  {_spark_args_help}\n\n"
            "Lists files via binaryFile, applies optional filters,\n"
            "then deletes matching files in parallel across Spark executors."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("path", help="Directory to delete (Volumes or DBFS path)")
    _add_fileops_args(p)

    args = parser.parse_args()
    handler = {
        "promote": cmd_promote,
        "wait": cmd_wait,
        "cleanup": cmd_cleanup,
        "diagnose": cmd_diagnose,
        "check-migration": cmd_check_migration,
        "cp": cmd_cp,
        "sync": cmd_sync,
        "rm": cmd_rm,
    }[args.command]
    sys.exit(handler(args))
