# Bluegreen Talk Track (3-5 Minutes)

Use this as a simple script when presenting to semi-technical folks.

## 1) Opening (30 seconds)

“We run streaming jobs in Databricks, and we need safe cutovers when deploying new code.
Our pattern uses two logical runs:
- BLUE: current production writer
- GREEN: new candidate run

The system coordinates how GREEN takes over from BLUE without data loss or random downtime.”

## 2) Two Modes (60-90 seconds)

“We support two deployment modes:

### Blue-Green
- GREEN starts in isolation (`__green` sinks/checkpoints).
- We validate GREEN output.
- We run `Promote`.
- GREEN signals BLUE to stop, BLUE acks, then GREEN becomes production.

This is safer and gives us a manual validation gate.

### Hot-Restart
- GREEN starts and immediately asks BLUE to stop.
- GREEN waits for BLUE shutdown/ack.
- GREEN takes over production path directly.

This is faster and skips the manual promote step.”

## 3) How Coordination Works (45-60 seconds)

“Coordination is done with signal files in shared storage:
- `blue_<blue_run_id>` means GREEN requested BLUE stop
- `green_<blue_run_id>` means BLUE acknowledged shutdown
- `promote_<green_run_id>` and `promote_ack_<green_run_id>` are blue-green promote signals

GitHub workflows orchestrate this:
- `Green Rollout` starts GREEN and observes handoff/overlap
- `Promote` is only for blue-green cutover”

## 4) Practical Guardrails (45-60 seconds)

“We added explicit guardrails in precheck:
- If there are **0 active runs**, rollout auto-bootstraps a baseline BLUE.
- If there are **more than 1 active runs**, rollout fails fast and tells us to clean stale runs.
- If there is **exactly 1 active run**, that is treated as BLUE.

This prevents ambiguous handoffs and reduces timeout noise.”

## 5) What We Just Validated (30-45 seconds)

“We tested end-to-end workflow paths:
- Blue-green rollout: success
- Blue-green promote: success
- Hot-restart rollout: success

So both operational paths are currently working with the updated guardrails.”

## 6) Close (15-20 seconds)

“In short:
- Blue-green is safer and operator-driven.
- Hot-restart is faster and automated.
- Our workflows now handle no-BLUE startup and block stale-run ambiguity early.”

---

## Backup Q&A (if asked)

### Q: What does ‘stale active run’ mean?
A: Older leftover Databricks runs still marked active for the same job, which can confuse handoff logic.

### Q: What if no BLUE run exists?
A: Rollout now auto-starts a baseline BLUE before continuing.

### Q: Why still fail on >1 active run?
A: Because choosing one automatically can pick the wrong run and hide risk. Failing fast is safer and clearer.

### Q: When should we choose hot-restart?
A: When speed matters and you don’t need a manual validation gate.

### Q: When should we choose blue-green?
A: When you want explicit verification before promoting to production sinks.
