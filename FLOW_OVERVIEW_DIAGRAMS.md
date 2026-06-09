# Flow Overview Diagrams

These are simplified, presentation-friendly diagrams for BLUE/GREEN streaming cutover.

## 1) System Context

```mermaid
flowchart LR
  subgraph GH[GitHub Actions]
    DEPLOY[Deploy]
    ROLLOUT[Green Rollout]
    PROMOTE[Promote]
  end

  subgraph DBX[Databricks Job]
    BLUE[BLUE Run]
    GREEN[GREEN Run]
  end

  subgraph VOL[Shared Volume]
    SIG[(Signal Files)]
  end

  subgraph SINKS[Data Sinks]
    PROD[(Production Tables/Checkpoint)]
    GREENISO[(Green-Isolated Tables/Checkpoint)]
  end

  DEPLOY --> DBX
  ROLLOUT --> GREEN
  PROMOTE --> SIG

  GREEN --> SIG
  BLUE --> SIG

  BLUE --> PROD
  GREEN -->|hot-restart| PROD
  GREEN -->|blue-green pre-promote| GREENISO
```

## 2) Blue-Green Sequence (Validate Then Promote)

```mermaid
sequenceDiagram
  participant GH as Green Rollout
  participant G as GREEN
  participant B as BLUE
  participant S as Signal Dir
  participant P as Promote Workflow

  GH->>G: Start GREEN (isolated outputs/checkpoints)
  G-->>GH: GREEN running (overlap with BLUE)
  Note over G: Operator validates GREEN output

  P->>S: Write promote_<green_run_id>
  G->>S: Read promote signal
  G->>S: Write blue_<blue_run_id> (stop request)
  B->>S: Read stop request
  B->>S: Write green_<blue_run_id> (ack)
  G->>G: Switch to production sinks
  P->>S: Wait for cutover completion
```

## 3) Hot-Restart Sequence (Immediate Handoff)

```mermaid
sequenceDiagram
  participant GH as Green Rollout
  participant G as GREEN
  participant B as BLUE
  participant S as Signal Dir

  GH->>G: Start GREEN
  G->>S: Write blue_<blue_run_id> (stop request)
  B->>S: Read stop request
  B->>S: Write green_<blue_run_id> (ack)
  G->>G: Start on production checkpoint/sink
  GH->>GH: Wait until BLUE no longer active
```

## 4) Rollout Precheck Guardrails

```mermaid
flowchart TD
  START[Start Green Rollout] --> RUNS{How many active runs?}

  RUNS -->|0| BOOT[Auto-bootstrap BLUE via run_now]
  RUNS -->|1| BASELINE[Use as BLUE baseline]
  RUNS -->|>1| FAIL[Fail fast: cancel stale runs]

  BOOT --> BASELINE
  BASELINE --> MODE{deploy_mode}

  MODE -->|blue-green| BG[Start GREEN in isolated path]
  MODE -->|hot-restart| HR[Start GREEN and wait BLUE inactive]
```

## 5) Signal File Handshakes

### Blue-Green Signal Path

```mermaid
flowchart LR
  A[promote_<green_id>] --> B[GREEN reads promote]
  B --> C[GREEN writes blue_<blue_id>]
  C --> D[BLUE stops]
  D --> E[BLUE writes green_<blue_id>]
  E --> F[GREEN switches to prod sinks]
  F --> G[GREEN writes promote_ack_<green_id>]
```

### Hot-Restart Signal Path

```mermaid
flowchart LR
  A[GREEN starts] --> B[GREEN writes blue_<blue_id>]
  B --> C[BLUE stops]
  C --> D[BLUE writes green_<blue_id>]
  D --> E[GREEN proceeds as sole writer]
```
