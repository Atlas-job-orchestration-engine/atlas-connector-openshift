# Audit diagrams (Mermaid)

Mermaid lays boxes out itself, so these pictures are messier than the hand-drawn PNG/PDF versions; use those for slides.
Editable sources: `../json/*.excalidraw` (excalidraw.com → Open) and `../json/*.spec.json`.

## 1. Scope and trust boundaries

```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
flowchart LR
    atlas["Atlas coordinator<br/>(out of scope)"]
    kafka["Kafka<br/>command · observation topics"]
    subgraph ns["OpenShift namespace = lane"]
      agent["Agent (1 replica)<br/>listener · advance · relay"]
      ledger[("Ledger PostgreSQL<br/>inbox · intent · outbox")]
      kube["Kubernetes API"]
      jobs["Job pods<br/>no network · no SA token"]
      egress["network: true jobs<br/>outbound only"]
    end
    atlas -- "commands" --> kafka
    kafka -- "command topic" --> agent
    agent -- "facts + heartbeat" --> kafka
    kafka -- "facts" --> atlas
    agent <-- "tx: stage · claim · outbox" --> ledger
    agent -- "create / get / delete Job" --> kube
    kube -- "schedules" --> jobs
    egress -. "blocked by NetworkPolicy" .-> ledger
    classDef caller fill:#d0bfff,stroke:#1e1e1e,stroke-dasharray:6 4
    classDef core fill:#a5d8ff,stroke:#1e1e1e
    classDef store fill:#ffec99,stroke:#1e1e1e
    classDef k8s fill:#b2f2bb,stroke:#1e1e1e
    class atlas caller
    class agent core
    class ledger store
    class kube,jobs k8s
```

## 2. F-01 submit crash window

```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
flowchart LR
    a1["Agent before crash"]
    led[("Ledger<br/>DISPATCHING, lease 30 s")]
    kube["Kubernetes API"]
    jobA["Job A runs"]
    a2["Agent after restart"]
    atlas["Atlas"]
    jobB["Job B runs AGAIN"]
    a1 -- "1 claim → DISPATCHING" --> led
    a1 -- "2 POST Job" --> kube
    kube -- "3 created" --> jobA
    a1 -. "4 killed before record" .-> a1
    a2 -- "5 sees DISPATCHING" --> led
    a2 -- "6 UNKNOWN (no lookup)" --> atlas
    atlas -- "7 retry = new attempt" --> jobB
    a2 -. "missing: lookup by name" .-> kube
    classDef bad fill:#ffc9c9,stroke:#1e1e1e
    class jobB bad
```

## 3. F-03 throughput ceiling

```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
flowchart LR
    cmd["Command topic"] -- "commands" --> lst["Listener<br/>≈200–500 msg/s"]
    lst -- "stage" --> led[("Ledger")]
    led -- "claim LIMIT 1" --> adv["advance loop<br/>1 row / 200 ms"]
    adv -- "2–3 sync calls" --> kube["Kubernetes API"]
    led -- "oldest unpublished" --> rel["relay loop<br/>1 row / 200 ms"]
    rel -- "send().get(5 s)" --> obs["Observation topic"]
    classDef bad fill:#ffc9c9,stroke:#1e1e1e
    class adv,rel bad
```

## 4. Target architecture

```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
flowchart LR
    atlas["Atlas (signed commands)"] -- "commands" --> kafka["Kafka (ACLs as code)"]
    subgraph A["agent namespace"]
      intake["Intake: validate · stage · answer rejects"]
      engine["Engine pools: submit · reconcile · observe"]
      relay["Batch relay"]
      informer["Informer cache"]
      ledger[("HA PostgreSQL · PITR · retention")]
    end
    subgraph B["jobs namespace (admission policy)"]
      jobs["Job pods"]
    end
    kafka -- "commands" --> intake
    engine <-- "fenced batch claims" --> ledger
    ledger -- "publishable rows" --> relay
    relay -- "facts (batched)" --> kafka
    kube["Kubernetes API"] -- "watch" --> informer
    informer -- "events wake rows" --> engine
    engine -- "create / delete Job" --> kube
    kube -- "pods" --> jobs
```
