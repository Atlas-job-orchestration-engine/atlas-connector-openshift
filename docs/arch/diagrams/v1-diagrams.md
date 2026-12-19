# v1 guide diagrams (Mermaid)

The hand-drawn PNG/PDF files are the reference; Mermaid lays itself out and is messier. Sources: `../json/v1-0N-*.spec.json`.

## 1. System context
```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
flowchart LR
    atlas["Atlas coordinator<br/>(no cluster creds)"]
    cmd["command topic<br/>…command.openshift.&lt;lane&gt;.v1"]
    obs["observed topic<br/>…observed.openshift.&lt;lane&gt;.v1"]
    subgraph ns["namespace = lane"]
        agent["Agent<br/>listener · loops · adapter · heartbeat"]
        ledger[("Ledger PostgreSQL<br/>inbox · intent · outbox")]
        k8s["Kubernetes API"]
        pods["Job pods atlas-&lt;hash&gt;<br/>hardened · no network"]
    end
    atlas -- "RUN / CANCEL" --> cmd
    cmd -- "this lane only" --> agent
    agent <-- "stage · claim · record" --> ledger
    agent -- "create / get / delete Job" --> k8s
    k8s -- "starts pod" --> pods
    pods -- "Job + Pod status (2 s)" --> agent
    agent -- "facts + heartbeat" --> obs
    obs -- "SUBMITTED … SUCCEEDED" --> atlas
```

## 2. Life of one job
```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
sequenceDiagram
    participant A as Atlas
    participant K as Kafka
    participant L as Listener
    participant D as Ledger
    participant W as advance / observe
    participant API as Kubernetes API
    participant R as relay
    A->>K: 1 RUN codebase-health MAX_TODOS=25
    K->>L: 2 consume
    L->>D: 3 inbox + intent PENDING + fact #1 (COMMIT, then ack)
    W->>D: 4 claim (lease 30 s, fence+1)
    W->>API: 5 create Job atlas-afda1a03…
    API-->>W: 201 Created (uid)
    W->>D: 6 SUBMITTED + fact #2
    W->>API: 7 every 2 s: get Job + pods
    W->>D: 8 RUNNING #3, SUCCEEDED #4
    R->>D: 9 oldest unsent, in sequence
    R->>K: 10 publish (acks=all)
    K->>A: 11 SUCCEEDED exit=0
```

## 3. Attempt state machine
```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
stateDiagram-v2
    [*] --> PENDING: staged
    PENDING --> DISPATCHING: claim (fence+1)
    PENDING --> CANCELLED: cancel before submit
    PENDING --> FAILED: deadline passed
    DISPATCHING --> SUBMITTED: 201 / 409 adopted
    DISPATCHING --> FAILED: 400/403/404/422
    DISPATCHING --> UNKNOWN: lease expired / ambiguous
    SUBMITTED --> RUNNING: pod running
    SUBMITTED --> FAILED: image error / pod refused
    SUBMITTED --> UNKNOWN: Job missing or replaced
    RUNNING --> SUCCEEDED: Complete
    RUNNING --> FAILED: exit != 0
    RUNNING --> TIMED_OUT: DeadlineExceeded
    RUNNING --> CANCELLED: cancel, Job deleted
    SUCCEEDED --> [*]
    FAILED --> [*]
    TIMED_OUT --> [*]
    CANCELLED --> [*]
    UNKNOWN --> [*]
```

## 4. Defence in depth
```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
flowchart LR
    msg["Kafka message"] --> g1["1 per-lane topics<br/>SASL_SSL"] --> g2["2 contract + route"] --> g3["3 admission"] --> g4["4 catalog<br/>digest-pinned"] --> g5["5 pod hardening"] --> g6["6 NetworkPolicy"] --> pod["Job pod runs"]
    g2 -. "quarantine" .-> q["bad JSON / wrong route"]
    g3 -. "FAILED once" .-> r["UNKNOWN_DEFINITION<br/>ENV_NOT_ALLOWED"]
    g4 -. "won't start" .-> s["unpinned image<br/>banned env"]
```
