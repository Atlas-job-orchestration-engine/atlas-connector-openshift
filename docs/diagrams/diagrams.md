# OpenShift agent diagrams

Hand-drawn PNGs (best for slides): `agent-architecture.png`, `attempt-lifecycle.png`, `module-boundaries.png`.
Editable: open the `.excalidraw` files on https://excalidraw.com (menu → Open). Change a spec `*.json`
and re-render with `sketch.py (the sketch-diagrams renderer) <spec>.json .`.
The Mermaid below lays itself out, so it is messier than the PNGs; it renders on GitHub/GitLab.

## Architecture

```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
flowchart LR
    atlas["Atlas coordinator<br/>(Mock Atlas today)"]
    kafka["Kafka<br/>lane topics"]
    subgraph ns["kind cluster · namespace atlas-agents"]
        catalog["Job catalog<br/>(ConfigMap)"]
        agent["Agent pod<br/>worker-runtime + adapter"]
        ledger[("Ledger PostgreSQL<br/>inbox · intent · outbox")]
        k8s["Kubernetes API<br/>(namespaced Role)"]
        pods["Job pods<br/>hello · exit-code · apps"]
    end
    atlas -- "1 EXECUTION_REQUESTED / CANCEL" --> kafka
    kafka -- "2 own commands" --> agent
    agent -- "3 create / get / delete Job" --> k8s
    k8s -- "4 Job + Pod status" --> agent
    agent -- "5 outbox relay" --> kafka
    kafka -- "6 EXECUTION_OBSERVED + HEARTBEAT" --> atlas
    catalog -. "registered definitions" .-> agent
    agent <-- "durable before ack" --> ledger
    k8s -- "Job → Pod" --> pods
    classDef caller fill:#d0bfff,stroke:#1e1e1e
    classDef core fill:#a5d8ff,stroke:#1e1e1e
    classDef store fill:#ffec99,stroke:#1e1e1e
    classDef pod fill:#b2f2bb,stroke:#1e1e1e
    class atlas caller
    class agent core
    class ledger store
    class pods pod
    linkStyle 0,1,2,8 stroke:#1971c2
    linkStyle 3,4,5 stroke:#2f9e44
```

## One attempt

```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
sequenceDiagram
    participant A as Atlas (Mock)
    participant K as Kafka
    participant L as CommandListener
    participant D as Ledger DB
    participant W as WorkerTasks + adapter
    participant API as Kubernetes API
    A->>K: 1 EXECUTION_REQUESTED (key tenant:jobRun)
    K->>L: deliver
    L->>D: 2 inbox + intent PENDING (dedupe)
    L-->>K: 3 ack offset after commit
    W->>D: 4 claim PENDING (lease, fence)
    W->>API: 5-6 create Job atlas-<hash> (409 → adopt own)
    W->>D: 7 SUBMITTED + nativeId → outbox
    loop every 2 s until terminal
        W->>API: 8 get Job + Pods
        W->>D: 9 RUNNING / terminal → outbox (NO_CHANGE: nothing)
    end
    D->>K: 10-11 relay EXECUTION_OBSERVED in sequence order
    K->>A: observations + CONNECTOR_HEARTBEAT
```

## Module boundaries

```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
flowchart TB
    coord["atlas-execution-coordinator"]
    subgraph platform["connector-platform"]
        contracts["contracts"]
        runtime["worker-runtime"]
        testkit["testkit"]
    end
    subgraph aws["connectors/aws"]
        awsw["6 workers + common"]
    end
    subgraph os["connectors/openshift"]
        adapter["adapter"]
        agent["agent"]
    end
    coord -- "contracts only" --> contracts
    runtime --> contracts
    testkit --> contracts
    awsw -- "embeds" --> runtime
    agent -- "embeds" --> runtime
    agent --> adapter
    adapter -- "implements ports" --> contracts
    awsw -. "✕ never" .-x adapter
```
