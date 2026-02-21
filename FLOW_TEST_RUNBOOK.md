# Flow Test Runbook (Blue-Green and Hot-Restart)

This runbook validates mode-aware behavior in:
- `.github/workflows/deploy.yml`
- `.github/workflows/auto-rollout-after-deploy.yml`
- `.github/workflows/pr-rollout-command.yml`
- `.github/workflows/pr-promote-command.yml`
- `.github/workflows/green-rollout.yml`
- `.github/workflows/promote.yml`
- `.github/workflows/mode-smoke-test.yml`

## Fast path (manual smoke workflow)

Use **Actions -> Mode Smoke Test -> Run workflow**.

Recommended inputs:
- `target=dev`
- `bundle=.`
- `resource=rtm_streaming`
- `test_blue_green=true`
- `test_hot_restart=true`
- `deploy_before_each_mode=true`

What it does:
- Blue-green segment: deploys with `deploy_mode=blue-green`, runs GREEN rollout, then runs promote.
- Hot-restart segment: deploys with `deploy_mode=hot-restart`, runs rollout only (no promote step).

## Preconditions
- Self-hosted runner is online.
- `DATABRICKS_HOST` and `DATABRICKS_TOKEN` secrets are set.
- Tests are run on merged PRs into `main` for `/rollout` and `/promote`.
- Because this bundle has multiple jobs, pass `resource=<job_resource>` explicitly in commands.

## Test Matrix

| ID | Scenario | Command(s) | Expected Result |
|---|---|---|---|
| BG-1 | Blue-green rollout | `/rollout target=dev resource=rtm_streaming observe=120` | GREEN starts, comment includes GREEN link and `/promote` command |
| BG-2 | Blue-green promote | `/promote target=dev resource=rtm_streaming timeout=600` | Promote succeeds, comment shows BLUE stop verification confirmed |
| HR-1 | Hot-restart rollout | `/rollout target=dev resource=rtm_streaming observe=120` | Rollout completes handoff, comment says no `/promote` required |
| HR-2 | Hot-restart promote guard | `/promote target=dev resource=rtm_streaming timeout=600` | Promote is ignored with hot-restart explanation |
| AMB-1 | Ambiguous resource fallback | (automatic post-deploy path) | PR comment asks user to pick resource and run `/rollout` manually |

## Blue-Green E2E (BG-1, BG-2)

```mermaid
sequenceDiagram
  participant U as User
  participant PR as Pull Request
  participant D as Deploy workflow
  participant A as Auto Green workflow
  participant R as /rollout workflow
  participant P as /promote workflow
  participant DB as Databricks job

  U->>PR: Merge PR to main
  PR->>D: push main
  D->>A: workflow_run after deploy success
  A-->>PR: Comment with rollout guidance (auto or manual)
  U->>PR: /rollout target=dev resource=rtm_streaming
  PR->>R: issue_comment
  R->>DB: run_now GREEN + overlap check
  R-->>PR: GREEN run link + /promote command
  U->>PR: /promote target=dev resource=rtm_streaming
  PR->>P: issue_comment
  P->>DB: promote signal + poll BLUE stop
  P-->>PR: Closed comment with BLUE stop verification
```

Pass criteria:
- `/rollout` comment includes `Deploy Mode: blue-green`.
- `/rollout` comment includes GREEN run URL and a `/promote ...` command.
- `/promote` comment includes:
  - `Promote completed successfully`
  - `BLUE stop verification: confirmed`

## Hot-Restart E2E (HR-1, HR-2)

To force hot-restart behavior for test, temporarily set `targets.dev.variables.deploy_mode: hot-restart` in `databricks.yml`, merge, and let deploy run.

```mermaid
sequenceDiagram
  participant U as User
  participant PR as Pull Request
  participant R as /rollout workflow
  participant P as /promote workflow
  participant DB as Databricks job

  U->>PR: Merge PR with deploy_mode=hot-restart
  U->>PR: /rollout target=dev resource=rtm_streaming
  PR->>R: issue_comment
  R->>DB: run_now GREEN + wait for BLUE inactive
  R-->>PR: Success comment, no /promote required
  U->>PR: /promote target=dev resource=rtm_streaming
  PR->>P: issue_comment
  P-->>PR: Ignored (/promote disabled in hot-restart mode)
```

Pass criteria:
- `/rollout` comment includes `Deploy Mode: hot-restart`.
- `/rollout` comment says: `No manual /promote step is required`.
- `/rollout` comment does not suggest a promote command.
- `/promote` comment says it was ignored for hot-restart mode.

## Ambiguous Inference Check (AMB-1)

This repo currently has multiple job resources in `resources/streaming_job.yml`, so automatic post-deploy resolution may return `ambiguous_resource`.

Pass criteria:
- Auto comment states automatic GREEN was skipped due to multiple resources.
- Comment includes explicit `/rollout` commands per resource.
- In hot-restart mode, comment does not include `/promote` commands.

## Cleanup

After hot-restart testing, restore `targets.dev.variables.deploy_mode: blue-green` in `databricks.yml` and merge.
