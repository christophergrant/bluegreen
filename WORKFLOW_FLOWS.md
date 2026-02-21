# GitHub Workflow Flows (Swimlane)

This diagram captures all current workflow paths and branch outcomes in `.github/workflows`.

```mermaid
flowchart LR
  %% Lane: GitHub
  subgraph GH[GitHub Triggers and Workflows]
    PR_EVT[pull_request event]
    MAIN_EVT[push main event]
    REL_EVT[release published event]
    ROLLCMD_EVT[issue_comment /rollout]
    PROMCMD_EVT[issue_comment /promote]
    DISPATCH_GREEN[workflow_dispatch green-rollout]
    DISPATCH_PROMOTE[workflow_dispatch promote]
    DISPATCH_CHECK[workflow_dispatch check-active-runs]
    DISPATCH_SMOKE[workflow_dispatch mode-smoke-test]

    CI_WF[ci.yml]
    DEPLOY_WF_PR[deploy.yml pull_request mode]
    DEPLOY_WF_MAIN[deploy.yml push main mode]
    DEPLOY_WF_REL[deploy.yml release mode]
    AUTO_GREEN_WF[auto-rollout-after-deploy.yml]
    PR_ROLL_WF[pr-rollout-command.yml]
    PR_PROM_WF[pr-promote-command.yml]
    GREEN_WF_AUTO[green-rollout.yml via auto path]
    GREEN_WF_ROLL[green-rollout.yml via /rollout]
    GREEN_WF_MAN[green-rollout.yml via manual dispatch]
    PROMOTE_WF_CMD[promote.yml via /promote]
    PROMOTE_WF_MAN[promote.yml via manual dispatch]
    CHECK_WF[check-active-runs.yml]
    MODE_SMOKE_WF[mode-smoke-test.yml]
  end

  %% Lane: Resolver
  subgraph RES[Context Resolution Scripts]
    SUGGEST_CMDS[suggest_pr_commands.py]
    RESOLVE_BUNDLES[resolve_touched_bundles.py]
    RESOLVE_AUTO[resolve_bundle_context.py auto path]
    RESOLVE_ROLL[resolve_bundle_context.py rollout path]
    RESOLVE_PROM[resolve_bundle_context.py promote path]
  end

  %% Lane: Databricks
  subgraph DBX[Databricks Actions]
    DEPLOY_DEV[Deploy touched bundle(s) to dev]
    DEPLOY_PROD[Deploy bundle to prod]
    START_GREEN_AUTO[Start GREEN and observe auto]
    START_GREEN_ROLL[Start GREEN and observe from /rollout]
    START_GREEN_MAN[Start GREEN and observe manual]
    START_GREEN_SMOKE_BG[Start GREEN and observe smoke blue-green]
    START_GREEN_SMOKE_HR[Start GREEN and observe smoke hot-restart]
    PROMOTE_SIGNAL_CMD[Write promote signal from /promote]
    WAIT_CUTOVER_CMD[Wait promote_ack and blue_ack and poll BLUE inactive]
    CLEAN_SIGNALS_CMD[Cleanup signal files from /promote]
    PROMOTE_SIGNAL_MAN[Write promote signal manual]
    WAIT_CUTOVER_MAN[Wait cutover manual]
    CLEAN_SIGNALS_MAN[Cleanup signals manual]
    PROMOTE_SMOKE_BG[Promote and poll BLUE stop smoke]
    CHECK_ACTIVE[Read active runs]
  end

  %% Lane: PR Comments
  subgraph PRC[PR Comment Outcomes]
    CMT_HINTS[PR comment with inferred /rollout and /promote options]
    CMT_AUTO_GREEN[PR comment with GREEN link and mode-aware next step]
    CMT_AUTO_FALLBACK[PR comment with manual /rollout fallback commands]
    CMT_ROLL_RESULT[PR comment with GREEN link and mode-aware next step]
    CMT_PROM_DONE[PR comment marked closed with cutover details]
    CMT_PROM_STATUS[PR comment with promote status and diagnostics]
    CMT_IGNORED[PR comment command ignored with reason]
    NO_PR_COMMENT[No PR comment manual dispatch path]
    NO_PR_COMMENT_SMOKE[No PR comment smoke path]
  end

  %% Trigger map
  PR_EVT --> CI_WF
  MAIN_EVT --> CI_WF
  PR_EVT --> DEPLOY_WF_PR
  MAIN_EVT --> DEPLOY_WF_MAIN
  REL_EVT --> DEPLOY_WF_REL
  ROLLCMD_EVT --> PR_ROLL_WF
  PROMCMD_EVT --> PR_PROM_WF
  DISPATCH_GREEN --> GREEN_WF_MAN
  DISPATCH_PROMOTE --> PROMOTE_WF_MAN
  DISPATCH_CHECK --> CHECK_WF
  DISPATCH_SMOKE --> MODE_SMOKE_WF

  %% PR flow
  DEPLOY_WF_PR --> SUGGEST_CMDS --> CMT_HINTS

  %% main deploy flow
  DEPLOY_WF_MAIN --> RESOLVE_BUNDLES
  RESOLVE_BUNDLES -->|resolved| DEPLOY_DEV
  RESOLVE_BUNDLES -->|no_touched_bundle| AUTO_GREEN_WF
  DEPLOY_DEV --> AUTO_GREEN_WF
  AUTO_GREEN_WF --> RESOLVE_AUTO
  RESOLVE_AUTO -->|resolved| GREEN_WF_AUTO
  RESOLVE_AUTO -->|ambiguous_resource or failed| CMT_AUTO_FALLBACK
  GREEN_WF_AUTO -->|success| START_GREEN_AUTO --> CMT_AUTO_GREEN
  GREEN_WF_AUTO -->|failed or skipped| CMT_AUTO_FALLBACK

  %% release flow
  DEPLOY_WF_REL --> DEPLOY_PROD

  %% /rollout flow
  PR_ROLL_WF -->|auth or merged-main checks fail| CMT_IGNORED
  PR_ROLL_WF -->|checks pass| RESOLVE_ROLL
  RESOLVE_ROLL -->|resolved| GREEN_WF_ROLL
  RESOLVE_ROLL -->|failed| CMT_ROLL_RESULT
  GREEN_WF_ROLL -->|success| START_GREEN_ROLL --> CMT_ROLL_RESULT
  GREEN_WF_ROLL -->|failed or skipped| CMT_ROLL_RESULT

  %% /promote flow
  PR_PROM_WF -->|auth or merged-main checks fail| CMT_IGNORED
  PR_PROM_WF -->|checks pass| RESOLVE_PROM
  RESOLVE_PROM -->|resolved| PROMOTE_WF_CMD
  RESOLVE_PROM -->|failed| CMT_PROM_STATUS
  PROMOTE_WF_CMD --> PROMOTE_SIGNAL_CMD --> WAIT_CUTOVER_CMD --> CLEAN_SIGNALS_CMD --> CMT_PROM_DONE
  PROMOTE_WF_CMD -->|failed| CMT_PROM_STATUS

  %% manual dispatch flows
  GREEN_WF_MAN --> START_GREEN_MAN --> NO_PR_COMMENT
  PROMOTE_WF_MAN --> PROMOTE_SIGNAL_MAN --> WAIT_CUTOVER_MAN --> CLEAN_SIGNALS_MAN --> NO_PR_COMMENT

  %% mode-smoke manual test flow
  MODE_SMOKE_WF --> START_GREEN_SMOKE_BG --> PROMOTE_SMOKE_BG --> START_GREEN_SMOKE_HR --> NO_PR_COMMENT_SMOKE

  %% check-active-runs
  CHECK_WF --> CHECK_ACTIVE --> NO_PR_COMMENT
```

Notes:
- `/rollout` and `/promote` command workflows currently require merged PRs targeting `main`.
- Automatic GREEN start happens after successful `deploy.yml` on `push main`, and does not auto-promote.
- In `hot-restart` mode, `/rollout` performs the handoff and no `/promote` command is required.
- Promotion closure comments apply to `blue-green` mode via `/promote`.
