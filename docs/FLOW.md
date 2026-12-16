# How the OpenShift connector works, end to end

The diagram pictures are hand-drawn PNGs. The `.excalidraw` files next to them open on https://excalidraw.com (menu → Open).
Each picture is made from a `*.json` spec. To change one, edit the spec and re-render it with
`sketch.py (the sketch-diagrams renderer) <spec>.json docs/diagrams`.
The Mermaid blocks below render on GitHub. They lay themselves out, so they are messier than the PNGs.

## 1. The big picture: trigger → connector → observation

![connector flow](diagrams/connector-flow.png)

| Step | What happens | Code |
| --- | --- | --- |
| Command | Atlas (or the Mock Atlas in tests) publishes `RUN` or `CANCEL` to `atlas.execution.command.openshift.<lane>.v1`, key `tenant:jobRunId`. Schema: `execution-requested.v1`, `execution-control-requested.v1` | [`platform/contracts`](../platform/contracts/src/main/resources/schemas) |
| **1 Trigger** | `CommandListener` consumes only its own lane. It checks the route, then **admission**: the definition must be in the catalog and its env keys must be allowed. Accepted commands go into the ledger (`command_inbox` + `attempt_intent` PENDING) in one transaction, **then** the Kafka offset is committed. A duplicate finds its row and is ignored | `platform/worker-runtime`, `platform/container-jobs` (`CatalogAdmission`) |
| Refusal | An unknown definition or a disallowed env gets one `FAILED` fact with reason `SUBMISSION_REJECTED <reason>` and evidence `WORKER_ADMISSION`. Nothing runs | same |
| **2 Connector** | `WorkerTasks.advance` (every 200 ms) claims a PENDING intent with a 30 s lease and a fence, then calls `OpenShiftJobAdapter.submit`. It creates a Kubernetes Job `atlas-<sha256(tenant:jobRun:attempt)[0:24]>`: non-root, read-only root filesystem, no capabilities, CPU/memory limits, deadline, image from the catalog only. On a 409 conflict the agent adopts its own Job | `adapter` |
| **3 Observation** | Every 2 s, `observe` reads Job + Pod, and `JobStatusMapper` turns them into `SUBMITTED / RUNNING / SUCCEEDED / FAILED / TIMED_OUT / CANCELLED / UNKNOWN`, with evidence such as `job/<ns>/<name> exit=7`. Each new fact gets the next sequence number and goes into `observation_outbox` | `adapter`, `platform/worker-runtime` |
| Relay | `relay` (every 200 ms) publishes outbox rows to `atlas.execution.observed.openshift.<lane>.v1` (schema `execution-observed.v1`) and marks them sent. If Kafka is down, facts wait in the outbox | `platform/worker-runtime` |
| Heartbeat | Every 15 s on the same topic: health (can it read Jobs in its namespace?) plus attempts by state | `WorkerHeartbeat` |
| Cancel | A `CANCEL` before submit gives `CANCELLED_BEFORE_SUBMIT`. After submit, the Job is deleted and the next observation reports `CANCELLED` | adapter `cancel` |

**Crash safety.** The ledger is the agent's own small PostgreSQL. It has `command_inbox`, `control_inbox`, `attempt_intent`,
`observation_outbox` and `command_quarantine`.
- A command is stored before Kafka is acknowledged, so a crash never loses one.
- A lease that runs out while a submit is in flight becomes `UNKNOWN (SUBMISSION_LEASE_EXPIRED)`. It never becomes a second Job.
- An intent still PENDING after its deadline becomes `FAILED (DEADLINE_EXPIRED)`.

```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
flowchart LR
    atlas["Atlas coordinator<br/>(Mock Atlas in tests)"]
    cmd["command topic<br/>…command.openshift.&lt;lane&gt;.v1"]
    obs["observed topic<br/>…observed.openshift.&lt;lane&gt;.v1"]
    subgraph agent["Agent (one per namespace)"]
        trig["1 Trigger<br/>CommandListener + admission"]
        ledger[("Ledger PostgreSQL<br/>inbox · intent · outbox")]
        conn["2 Connector<br/>OpenShiftJobAdapter"]
        observe["3 Observation<br/>observe 2 s · relay · heartbeat"]
    end
    k8s["Kubernetes API"]
    pods["Job pods"]

    atlas -- "RUN / CANCEL" --> cmd
    cmd -- "this lane" --> trig
    trig -- "save command + intent" --> ledger
    ledger -- "claim (lease)" --> conn
    conn -- "create Job atlas-&lt;hash&gt;" --> k8s
    k8s -- "starts" --> pods
    pods -- "Job + Pod status" --> observe
    observe -- "fact → outbox" --> ledger
    observe -- "facts + heartbeat" --> obs
    obs -- "SUBMITTED … SUCCEEDED" --> atlas

    classDef caller fill:#d0bfff,stroke:#1e1e1e
    classDef topic fill:#ffd8a8,stroke:#1e1e1e
    classDef core fill:#a5d8ff,stroke:#1e1e1e
    classDef back fill:#b2f2bb,stroke:#1e1e1e
    classDef store fill:#ffec99,stroke:#1e1e1e
    class atlas caller
    class cmd,obs topic
    class trig,conn core
    class observe back
    class ledger store
    linkStyle 0,1,4 stroke:#1971c2
    linkStyle 6,8,9 stroke:#2f9e44
```

## 2. One attempt, step by step

![attempt lifecycle](diagrams/attempt-lifecycle.png)

What the observed topic shows for one attempt (from the cluster run in
[evidence](evidence/local-kafka-2026-12-15.md)):

| Job | Facts in order |
| --- | --- |
| hello | SUBMITTING → SUBMITTED → RUNNING → SUCCEEDED |
| exit-code 7 | SUBMITTING → SUBMITTED → RUNNING → FAILED (`exit=7`) |
| deadline 8 s | SUBMITTING → SUBMITTED → RUNNING → TIMED_OUT |
| missing image | SUBMITTING → SUBMITTED → FAILED |
| long sleep, then cancel | SUBMITTING → SUBMITTED → RUNNING → CANCELLED |
| unknown definition | FAILED (`WORKER_ADMISSION UNKNOWN_DEFINITION`) |

A fast job can skip RUNNING, because observation polls every 2 s and the job may finish between two polls.
Atlas keeps the fact with the highest sequence number.

## 3. Testing it locally (no Atlas)

![local test](diagrams/local-test.png)

```bash
scripts/local.sh up                                   # Kafka + topics (lanes local-sim, local-cluster) + ledger
scripts/local.sh agent sim && scripts/local.sh test sim
scripts/local.sh agent cluster <kube-context> <ns> && scripts/local.sh test cluster
scripts/local.sh watch                                # follow the observed topic
scripts/local.sh down
```

```mermaid
---
config:
  look: handDrawn
  theme: neutral
---
flowchart LR
    test["local.sh test / send<br/>(Mock Atlas)"]
    watch["local.sh watch<br/>+ test assertions"]
    subgraph kafka["local Kafka (docker, :39192)"]
        cmd["command topic"]
        obs["observed topic"]
    end
    agent["Agent jar on host<br/>:18091"]
    ledger[("Ledger PostgreSQL<br/>docker :55440")]
    sim["A. simulated platform"]
    k8s["B. Kubernetes API<br/>(kind / OpenShift)"]

    test -- "RUN / CANCEL" --> cmd
    cmd -- "consume" --> agent
    agent <-- "inbox · intent · outbox" --> ledger
    agent -- "A: fake outcomes" --> sim
    agent -- "B: create / watch Job" --> k8s
    agent -- "facts + heartbeat" --> obs
    obs -- "read" --> watch

    classDef caller fill:#d0bfff,stroke:#1e1e1e
    classDef topic fill:#ffd8a8,stroke:#1e1e1e
    classDef core fill:#a5d8ff,stroke:#1e1e1e
    classDef store fill:#ffec99,stroke:#1e1e1e
    class test caller
    class watch,cmd,obs topic
    class agent core
    class ledger store
    linkStyle 0,1,3,4 stroke:#1971c2
    linkStyle 5,6 stroke:#2f9e44
```

## 4. On a real OpenShift namespace (verified)

`scripts/openshift.sh deploy <ns>` puts **Kafka, the ledger and the agent inside the namespace**. All images are built
or imported into the namespace's internal registry. `scripts/openshift.sh test <ns>` plays Atlas from your machine
through `oc port-forward` to Kafka. The flow is the same as in section 1, with the agent pod in the cluster.

The run on 16 Dec 2026 used `doomdr-dev` (cluster rm3) and `doomeddr-dev` (cluster rm2):
- 7 of 7 jobs per namespace gave the expected outcome;
- OpenShift admitted the job pods and the agent pod under `restricted-v2`, with a UID from the namespace range.

See the [evidence](evidence/openshift-sandbox-2026-12-16.md).

## 5. In production

The same agent jar runs as a Deployment inside the namespace it serves (`deploy/`).
- It uses a namespaced Role and a ledger Secret.
- It reaches Kafka over SASL_SSL.
- Job images are pinned by digest from ghcr.io.
- Atlas only needs the two topics for that lane; it holds no cluster credentials.

More diagrams: [agent architecture](diagrams/agent-architecture.png) and [module boundaries](diagrams/module-boundaries.png).
They were drawn in the earlier `new_atlas` layout, so their paths differ; see [CHANGES.md](../CHANGES.md).
