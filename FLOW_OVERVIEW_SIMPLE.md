# Bluegreen Flow Overview (Simple)

This is a plain-language guide for how our Databricks streaming cutover works.

Audience: people who know Databricks + streaming, but do not want to read all workflow internals.

## 1) What problem this solves

We need to roll out new streaming code without losing continuity.

We run two logical instances:
- **BLUE** = current active production run
- **GREEN** = new run we are introducing

The framework coordinates how GREEN takes over from BLUE safely.

## 2) Two deployment modes

## Blue-Green mode (safer, with manual promote)

- GREEN starts and writes to isolated `__green` outputs/checkpoints.
- You validate GREEN.
- You run promote.
- GREEN signals BLUE to stop.
- BLUE shuts down and writes an ack.
- GREEN switches to BLUE sinks and becomes production.

Use this when you want an explicit validation gate before cutover.

## Hot-Restart mode (faster, no promote step)

- GREEN starts.
- GREEN immediately signals BLUE to stop.
- GREEN waits for BLUE to stop/ack.
- GREEN starts writing on production path/checkpoint.

Use this when you want faster handoff and accept no manual promote gate.

## 3) Signal files (shared storage)

Signal directory example:
- `/Volumes/.../signals/rtm`

Important files:
- `blue_<blue_run_id>`: GREEN tells BLUE to stop
- `green_<blue_run_id>`: BLUE ack after stop
- `promote_<green_run_id>`: operator triggers blue-green promote
- `promote_ack_<green_run_id>`: GREEN confirms promote path completed

## 4) End-to-end flow in GitHub Actions

Main workflows:
- `Green Rollout` (`.github/workflows/green-rollout.yml`)
- `Promote` (`.github/workflows/promote.yml`)

Typical sequence:

### Blue-Green

1. Trigger **Green Rollout** with `deploy_mode=blue-green`
2. GREEN starts and overlaps with BLUE
3. Validate GREEN
4. Trigger **Promote**
5. Promote waits for cutover completion and cleans signals

### Hot-Restart

1. Trigger **Green Rollout** with `deploy_mode=hot-restart`
2. GREEN signals BLUE stop
3. Workflow waits until BLUE is no longer active
4. GREEN remains as active writer
5. No promote step required

## 5) Current guardrails (important)

In `Green Rollout` precheck:

- If **0 active runs** exist:
  - Workflow auto-bootstraps a baseline BLUE using `jobs.run_now`.
  - It waits until that bootstrap run is the **only** active run.

- If **more than 1 active run** exists before rollout:
  - Workflow fails fast and tells you to cancel stale runs first.
  - This prevents ambiguous handoff behavior.

- If **exactly 1 active run** exists:
  - That run is treated as BLUE baseline.

This behavior is what avoids the common “handoff timed out because wrong BLUE run was tracked” problem.

## 6) What can still fail (and what it usually means)

- **No BLUE / precheck failure**
  - Usually job not running at all.
  - Now mitigated by auto-bootstrap in rollout precheck.

- **Too many active runs**
  - Usually stale previous runs.
  - Cancel extras and rerun rollout.

- **Hot-restart handoff timeout**
  - BLUE did not stop in time or wrong run baseline existed.
  - Check active run IDs and GREEN/BLUE run logs.

- **Promote wait timeout (blue-green)**
  - GREEN did not detect promote signal, or BLUE ack not visible yet.
  - Check signal files + Databricks run states.

## 7) Operational checklist

Before rollout:
- Confirm intended `deploy_mode` is actually deployed.
- Confirm signal directory is correct and writable.

During rollout:
- Watch active run IDs in Databricks job runs.
- For blue-green, make sure GREEN health is verified before promote.

After cutover:
- Confirm exactly one active production writer remains.
- Cleanup signals (promote workflow does this on success).

## 8) Quick command examples

Manual rollout:

```bash
gh workflow run "Green Rollout" \
  -f job_id=<job_id> \
  -f signal_dir=/Volumes/.../signals/rtm \
  -f deploy_mode=blue-green
```

Manual promote (blue-green only):

```bash
gh workflow run "Promote" \
  -f job_id=<job_id> \
  -f signal_dir=/Volumes/.../signals/rtm \
  -f timeout=600
```

Hot-restart rollout:

```bash
gh workflow run "Green Rollout" \
  -f job_id=<job_id> \
  -f signal_dir=/Volumes/.../signals/rtm \
  -f deploy_mode=hot-restart
```

---

If you remember only one thing: **Blue-green = validate then promote; hot-restart = immediate handoff, no promote.**
