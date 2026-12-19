# Atlas OpenShift connector: the complete guide

This is everything in one place:
- what the connector is and the terms it uses;
- how a job flows through Atlas, Kafka, the agent and OpenShift;
- how Kafka is consumed and published;
- what the ledger and the heartbeat are;
- every folder and file;
- what has been built and verified so far, and what is still open.

Status as of 16 Dec 2026.

**Contents**
1. [What it is, in one paragraph](#1-what-it-is-in-one-paragraph)
2. [Terms](#2-terms)
3. [The whole picture: Atlas + OpenShift](#3-the-whole-picture-atlas--openshift)
4. [Kafka: what is consumed and published](#4-kafka-what-is-consumed-and-published)
5. [Inside the agent, end to end](#5-inside-the-agent-end-to-end)
6. [The ledger](#6-the-ledger)
7. [The heartbeat](#7-the-heartbeat)
8. [When things go wrong](#8-when-things-go-wrong)
9. [Folder and file structure](#9-folder-and-file-structure)
10. [Core components and how they connect](#10-core-components-and-how-they-connect)
11. [Configuration](#11-configuration)
12. [How to run it](#12-how-to-run-it)
13. [What has been done so far](#13-what-has-been-done-so-far)
14. [What is still open](#14-what-is-still-open)

---

## 1. What it is, in one paragraph

Atlas is the orchestrator. It decides **what** runs and **when**. The OpenShift connector decides **how** a job
runs on OpenShift.

The connector is a small Java service called the **agent**. One agent runs **inside each OpenShift namespace** it
serves. Its work loop:
1. It reads its commands from a Kafka topic.
2. It starts each job as a Kubernetes **Job**.
3. It watches the Job.
4. It publishes every status change (a **fact**) to a second Kafka topic.
5. Every 15 s it also publishes a **heartbeat**.

Atlas never gets cluster credentials and never needs a network path into the cluster. The agent only connects
outward: to Kafka, to its own small database (the **ledger**), and to the Kubernetes API of its own namespace.

## 2. Terms

| Term | Meaning here |
| --- | --- |
| **Agent** | The deployable service (`agent/`). One per namespace. It is the "worker" for one lane |
| **Connector** | The whole thing: agent + adapter + runtime. "OpenShift connector" = this repository |
| **Lane** | The name of one agent's route, e.g. `doomdr-dev`. Each lane has its own command topic and observed topic. Here, lane = namespace |
| **Route** (`WorkerRoute`) | Who a worker is: connector type `OPENSHIFT`, worker name (= lane), job type `CONTAINER_JOB`. A command whose route does not match is not for this agent |
| **Target** (`targetRef`) | Where to run. For this agent it is its namespace. A command for another target is refused |
| **Tenant** | The customer or team that owns a run (e.g. `atlas`, `local`). The agent only accepts its configured tenants |
| **Job run** (`jobRunId`) | One execution of a job requested by Atlas. It can have several attempts (retries) |
| **Attempt** (`attemptId`, `attemptNumber`) | One try of a job run. Each attempt becomes exactly one Kubernetes Job |
| **Command** | A Kafka message from Atlas to the agent: `EXECUTION_REQUESTED` (run) or `EXECUTION_CONTROL_REQUESTED` (cancel) |
| **Fact / observation** | A Kafka message from the agent to Atlas: `EXECUTION_OBSERVED`, "attempt X is now RUNNING", with evidence |
| **Sequence** (`observationSequence`) | 1, 2, 3 … per attempt. Atlas keeps the fact with the highest number, so out-of-order delivery is harmless |
| **Evidence** | Where a fact came from and the proof: `KUBERNETES_API job/doomdr-dev/atlas-… exit=7`, `WORKER_ADMISSION UNKNOWN_DEFINITION` |
| **Heartbeat** | A message every 15 s: "I am alive, can I reach my cluster, how many attempts in each state" |
| **Catalog** | The list of jobs the agent is allowed to run (`catalog/*.yaml`): image, command, allowed env, CPU/memory, deadline, network yes/no |
| **Admission** | The check before anything runs: is the job in the catalog, and are its env names allowed? If not, the command is **refused** |
| **Ledger** | The agent's own PostgreSQL database. It holds every command and every fact until they are safely handled (section 6) |
| **Inbox** | Ledger table of commands received (`command_inbox`, `control_inbox`). Makes duplicates harmless |
| **Intent** | Ledger row (`attempt_intent`) that says "this attempt should run", plus its current state |
| **Outbox** | Ledger table of facts waiting to be published (`observation_outbox`). Kafka being down delays facts; it never loses them |
| **Quarantine** | Ledger table for messages that cannot be trusted (e.g. same event id with different content). Kept for a human to inspect |
| **Lease** | A 30 s claim on a ledger row, so only one loop works on an attempt at a time |
| **Fence** | A counter bumped on every claim. A worker holding an old claim cannot overwrite newer work |
| **Idempotency key** | `tenant:jobRun:attempt`. The same attempt always maps to the same Job name, so it is never started twice |
| **Adapter** | The code that knows the platform (`adapter/`, Kubernetes via fabric8). The runtime calls it only through interfaces |
| **Worker runtime** | The platform-neutral engine (`platform/worker-runtime`): Kafka listener, ledger, loops, heartbeat |
| **Native id** | The platform's id for the attempt: `namespace/jobName/uid` |
| **Consumer group** | Kafka's way of sharing a topic among readers. The agent's group is `atlas-worker-openshift-<lane>-v1` |
| **Offset** | Kafka's position in a topic partition. The agent commits it only **after** saving the command |
| **Partition key** | `tenant:jobRunId`. All messages of one job run land in the same partition, so they stay in order |
| **SCC** | OpenShift Security Context Constraint. Our pods run under the default `restricted-v2`: non-root, a UID assigned by OpenShift |
| **Mock Atlas** | Test code (`platform/testkit`) that plays Atlas: sends commands, reads facts. Used where the real coordinator is not connected yet |

## 3. The whole picture: Atlas + OpenShift

![Atlas + OpenShift](diagrams/atlas-openshift-overall.png)

| Step | What happens | Where |
| --- | --- | --- |
| 1 | A user (UI or API) submits a job | Atlas (atlas-backend) |
| 2 | Atlas saves the run as QUEUED in its PostgreSQL | `JobExecutionService` |
| 3 | Every 2 s the scheduler picks due runs. For an `OPENSHIFT_AGENT` target, the agent connector writes a RUN row to Atlas's agent outbox, in the same transaction | `ExecutionScheduler` → `AgentJobConnector` |
| 4–5 | Every 500 ms the outbox relay publishes unsent rows to the lane's command topic | `AgentOutboxRelay` |
| 6 | The agent of that lane consumes the command | `CommandListener` |
| 7 | The agent creates the Kubernetes Job; OpenShift starts the pod | `OpenShiftJobAdapter` |
| 8 | The agent publishes facts and heartbeats to the observed topic | outbox relay + `WorkerHeartbeat` |
| 9–10 | Atlas consumes the facts, stores them (newest sequence wins), moves the run state, and schedules a retry if needed (backoff 10 s × 2^(n−1)) | `AgentObservationIntake`, `ExecutionObservationService` |

A **cancel** is the same path with `EXECUTION_CONTROL_REQUESTED`. Atlas marks the run CANCELLED and writes the CANCEL
row in one transaction. The agent deletes the Job and reports `CANCELLED`.

**Verified so far:**
- Steps 6–8 were run on real OpenShift in two namespaces, with Mock Atlas in place of Atlas.
- Steps 1–5 and 9–10 were run against the Docker agent, in the atlas-backend local stack.
- Atlas and the OpenShift agent together, end to end, have **not** been run yet.

## 4. Kafka: what is consumed and published

### Topics (two per lane)

| Topic | Direction | Written by | Read by |
| --- | --- | --- | --- |
| `atlas.execution.command.openshift.<lane>.v1` | Atlas → agent | Atlas (`AgentOutboxRelay`), or Mock Atlas / `send-command.sh` | the agent's `CommandListener` |
| `atlas.execution.observed.openshift.<lane>.v1` | agent → Atlas | the agent (`WorkerTasks.relay`, `WorkerHeartbeat`) | Atlas (`AgentObservationListener`), or Mock Atlas / `watch-observations.sh` |

- Local and sandbox topics have 3 partitions and replication 1. Production would use the company Kafka's settings.
- **Key:** `tenant:jobRunId` on both topics, which keeps one run's messages in order.

### How the agent consumes

- **Consumer group:** `atlas-worker-openshift-<lane>-v1`. With `auto-offset-reset: earliest`, a new agent starts from
  the oldest unread command.
- **Auto-commit is off.** The listener acknowledges a record only after the command (or its refusal) is written to the
  ledger in a database transaction. A crash before that means Kafka delivers the record again, and the inbox recognises
  it as a duplicate.
- **Each record is checked in order:**
  1. it parses as JSON;
  2. its schema version is known;
  3. its route matches this agent (connector `OPENSHIFT`, this lane, `CONTAINER_JOB`);
  4. its target and tenant are allowed;
  5. it passes **admission** (catalog and env check).

  A failure at 1–4 is quarantined or refused. A failure at 5 becomes one `FAILED / SUBMISSION_REJECTED` fact.

### How the agent publishes

- **Producer:** `acks=all`, String key and value (JSON).
- **Facts come only from the outbox.** A fact is first written to `observation_outbox` in the same transaction as the
  state change. `WorkerTasks.relay` (every 200 ms) sends unsent rows and marks them `published_at`. If Kafka is down,
  rows wait.
- **Heartbeats** are published directly, since a lost heartbeat is replaced 15 s later.

### The messages

**Command: run.** Shape from `platform/contracts/.../execution-requested.v1.schema.json`. This one is what
`send-command.sh hello WHO=me` sends:
```json
{ "schemaVersion": 1, "eventId": "…uuid…", "eventType": "EXECUTION_REQUESTED", "occurredAt": "2026-12-16T04:15:25Z",
  "tenantId": "local", "applicationId": "manual", "workflowRunId": "manual", "nodeId": "manual",
  "jobRunId": "…", "attemptId": "…", "attemptNumber": 1,
  "connectorType": "OPENSHIFT", "jobType": "CONTAINER_JOB", "targetRef": "doomeddr-dev", "targetVersion": 1,
  "jobDefinitionVersion": 1, "idempotencyKey": "local:<jobRunId>:1", "correlationId": "…",
  "effectivePriority": "STANDARD", "submissionDeadlineAt": "2026-12-16T04:20:25Z",
  "parameters": { "definition": "hello", "env": { "WHO": "me" } },
  "route": { "workerId": "openshift-doomeddr-dev", "routeVersion": 1 } }
```
**Command: cancel.** Same identity fields, plus `"eventType": "EXECUTION_CONTROL_REQUESTED"`,
`"controlAction": "CANCEL"`, `"controlRequestId": "…"`.

**Fact.** `execution-observed.v1`, abbreviated:
```json
{ "eventType": "EXECUTION_OBSERVED", "tenantId": "local", "jobRunId": "…", "attemptId": "…",
  "connectorType": "OPENSHIFT", "workerId": "openshift-doomeddr-dev",
  "executionStatus": "SUCCEEDED", "observationSequence": 4,
  "nativeExecutionId": "doomeddr-dev/atlas-f31b4ea788fe8c47e6363738/237fdc2a-…",
  "evidence": { "source": "KUBERNETES_API", "reference": "job/doomeddr-dev/atlas-f31b… exit=0 durationMs=9000" } }
```
Statuses: `SUBMITTING`, `SUBMITTED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `TIMED_OUT`, `CANCELLED`, `UNKNOWN`.

**What one job looks like on the observed topic.** This is real output of `scripts/openshift.sh watch doomeddr-dev`:
```
04:15:25  attempt 25d7e432  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
04:15:25  attempt 25d7e432  #2  SUBMITTED  KUBERNETES_API  job/doomeddr-dev/atlas-f31b4ea788fe8c47e6363738 uid=237fdc2a-… created
04:15:28  attempt 25d7e432  #3  RUNNING    KUBERNETES_API  job/doomeddr-dev/atlas-f31b4ea788fe8c47e6363738 pod=atlas-f31b…-nkj86
04:15:35  attempt 25d7e432  #4  SUCCEEDED  KUBERNETES_API  job/doomeddr-dev/atlas-f31b4ea788fe8c47e6363738 exit=0 durationMs=9000
```

## 5. Inside the agent, end to end

![Agent end to end](diagrams/agent-end-to-end.png)

| # | Step | Class |
| --- | --- | --- |
| 1 | A command arrives on the command topic | `CommandListener.receive` (`@KafkaListener`) |
| 2 | Parse, check the route, ask admission: is the job in the catalog, is the env allowed? | `ExecutionCommand.validate`, `CatalogAdmission.admit` |
| 3 | In one transaction: `command_inbox` row + `attempt_intent` row in state **PENDING**. For a refusal, one FAILED row in `observation_outbox` instead. A first fact, `SUBMITTING / COMMAND_PERSISTED`, goes to the outbox | `WorkerLedger.stage` |
| 4 | Every 200 ms, claim a due intent with a 30 s **lease** and a new **fence** value. State → **DISPATCHING** | `WorkerTasks.advance` → `WorkerLedger` |
| 5 | Commit the Kafka offset (after 3; shown 5th in the picture) | `Acknowledgment.acknowledge` |
| 6 | Call the adapter: `submit` for a new attempt, `observe` (every ~2 s) for a running one | `NativeExecutionAdapter` / `NativeObservationAdapter` |
| 7 | Create the Job `atlas-<sha256(tenant:jobRun:attempt)[0:24]>`, or read Job + Pod, or delete it on cancel | `OpenShiftJobAdapter`, `JobSpecFactory`, `JobStatusMapper` |
| 8 | If the status changed: update the intent (SUBMITTED / RUNNING / terminal), sequence + 1, outbox row, all in one transaction | `WorkerLedger` |
| 9–10 | Every 200 ms, publish unsent outbox rows to the observed topic, then mark them sent | `WorkerTasks.relay` |
| 11 | Every 15 s, publish a heartbeat | `WorkerHeartbeat.beat` |

**Attempt states in the ledger:**
```
PENDING ──claim──► DISPATCHING ──Job created──► SUBMITTED ──pod running──► RUNNING ──► SUCCEEDED | FAILED | TIMED_OUT | CANCELLED
   │                    │
   │                    └─ lease ran out mid-submit ─► UNKNOWN (SUBMISSION_LEASE_EXPIRED; never a second Job)
   ├─ submission deadline passed ─► FAILED (DEADLINE_EXPIRED)
   └─ cancel before submit ──────► CANCELLED (CANCELLED_BEFORE_SUBMIT)
```

**How Job status becomes a fact** (`JobStatusMapper`):

| Kubernetes says | Fact |
| --- | --- |
| Job created | SUBMITTED (`… created`) |
| Pod running / container started | RUNNING (`pod=…`) |
| Job complete, exit 0 | SUCCEEDED (`exit=0 durationMs=…`) |
| Container exit ≠ 0, backoff limit reached | FAILED (`exit=7 reason=BackoffLimit`) |
| `activeDeadlineSeconds` exceeded | TIMED_OUT (`deadline exceeded`) |
| `ErrImageNeverPull`, `InvalidImageName` … | FAILED right away (permanent) |
| `ErrImagePull` / `ImagePullBackOff` for longer than the pull grace (default 120 s) | FAILED |
| Pod refused by the API server: SCC, PodSecurity, LimitRange, admission webhook (`FailedCreate` event) | FAILED right away (`Failed/PodForbidden`, the API server's reason in the evidence) |
| Pod waiting for namespace quota (`exceeded quota`) | still pending (evidence says so); TIMED_OUT at the deadline, with the reason |
| Pod evicted (e.g. ephemeral storage over its limit) or OOM-killed | FAILED, evidence names it (`pod-reason=Evicted`, `terminated=OOMKilled`) |
| Job deleted after a cancel | CANCELLED (`deleted on cancel`) |

**What every Job looks like** (`JobSpecFactory`):
- name from the idempotency key;
- non-root, read-only root filesystem, all capabilities dropped, no privilege escalation;
- CPU, memory and ephemeral storage (256Mi: `/tmp` is a 64Mi emptyDir, plus logs) requests equal to limits;
- `activeDeadlineSeconds` from the catalog, and no service-account token;
- labels: `app.kubernetes.io/managed-by=atlas-openshift-agent`, plus `atlas.io/network=egress` only when the catalog
  allows network;
- `ttlSecondsAfterFinished` (default 24 h, `ATLAS_JOB_TTL_SECONDS`), so finished Jobs are cleaned up. It is also
  the longest agent outage after which a finished attempt still reports its real outcome (later: UNKNOWN).

## 6. The ledger

The ledger is the agent's **own** small PostgreSQL database, not Atlas's. Flyway creates it from
`platform/worker-runtime/src/main/resources/db/migration/V1__worker_ledger.sql`.
It exists so that the agent can promise three things:
1. **Never lose a command.** It is saved before Kafka is told "got it".
2. **Never start an attempt twice.** The inbox de-duplicates; the Job name is deterministic; leases and fences stop
   two loops working on one attempt.
3. **Never lose a fact.** Facts are written next to the state change and published later from the outbox.

| Table | One row per | Key columns |
| --- | --- | --- |
| `command_inbox` | command event received | `tenant_id`, `event_id`, `fingerprint` (hash of the content, to spot "same id, different content") |
| `control_inbox` | cancel request | `tenant_id`, `control_request_id`, `control_action` |
| `attempt_intent` | attempt | `job_run_id`, `attempt_id`, `idempotency_key`, `command_json`, `state`, `native_id`, `sequence`, `fence`, `lease_until`, `available_at` |
| `observation_outbox` | fact to publish | `attempt_id`, `sequence`, `event_id` (unique), `partition_key`, `topic`, `payload`, `published_at` |
| `command_quarantine` | untrusted Kafka record | `topic`, `partition_id`, `record_offset`, `fingerprint`, `reason` |

The ledger lives in different places in each setup:
- **Local:** a Docker container, `127.0.0.1:55440`, with one database per lane.
- **Sandbox:** a pod in the namespace with temporary storage.
- **Production:** it should be a managed PostgreSQL. The agent reads its URL, user and password from the Secret
  `atlas-agent-ledger`.

## 7. The heartbeat

Every 15 s (`ATLAS_HEARTBEAT_MS`; 5 s in the tests) the agent publishes a `CONNECTOR_HEARTBEAT` to the observed topic.
Fields (`ConnectorHeartbeat`):

| Field | Meaning |
| --- | --- |
| `connectorType`, `workerId`, `jobType`, `routeVersion`, `targetRef` | which agent this is |
| `workerVersion`, `instanceId`, `startedAt` | which build, which running instance, since when. A new `instanceId` means the agent restarted |
| `beat` | counter 1, 2, 3 … since start. A gap means missed beats |
| `health`, `healthDetail` | result of `NativeHealthProbe.check()`. For OpenShift: can it list Jobs in its namespace (`OK`, "jobs in doomdr-dev readable") |
| `attemptsByState` | e.g. `{"SUCCEEDED":3,"FAILED":5,"CANCELLED":1,"TIMED_OUT":1}` |
| `outboxBacklog` | facts not yet published. Growing = Kafka trouble |
| `quarantined` | untrusted records waiting for a human |

Real line from the sandbox (`watch`): `HEARTBEAT #18 OK jobs in doomdr-dev readable instance=4466b384 states={} backlog=0`.
The final beat of the smoke test: `health=OK (jobs in doomdr-dev readable), beat #28, attemptsByState={"CANCELLED":1,"FAILED":5,"SUCCEEDED":3,"TIMED_OUT":1}`.

What Atlas does with heartbeats: in atlas-backend, `GET /api/agents` lists every agent that has sent one. For each
it shows `ONLINE` or `OFFLINE` (OFFLINE when the last beat is older than the stale limit), plus `health`,
`healthDetail` and `lastHeartbeatSecondsAgo`.

## 8. When things go wrong

| Situation | What happens |
| --- | --- |
| Same command delivered twice | The inbox has the event id → ignored. Same attempt with a new event id → same intent, same Job name |
| Same event id, different content | Quarantined (`CONFLICTING_EVENT_ID`); nothing runs |
| Unknown job / env not allowed / wrong target | One `FAILED SUBMISSION_REJECTED` fact (`UNKNOWN_DEFINITION`, `ENV_NOT_ALLOWED`, …); nothing runs |
| Agent crashes after saving, before acking Kafka | Redelivered on restart, recognised as a duplicate; the saved intent continues |
| Agent crashes during a submit | The lease runs out → `UNKNOWN (SUBMISSION_LEASE_EXPIRED)`. Atlas must reconcile before retrying; a second Job is never created blindly |
| Job create returns 409 (already exists) | It is our own Job (deterministic name) → adopted |
| Kafka down | Commands wait in Kafka; facts wait in the outbox (`outboxBacklog` grows); both flow when Kafka returns |
| Command older than its submission deadline | `FAILED (DEADLINE_EXPIRED)` |
| Cancel before the Job exists | `CANCELLED (CANCELLED_BEFORE_SUBMIT)` |
| Cancel while running | Job deleted → `CANCELLED (deleted on cancel)` |
| Image missing | `ErrImageNeverPull` → FAILED immediately; `ErrImagePull` → FAILED after the pull grace |

## 9. Folder and file structure

```
atlas-connector-openshift/
├── pom.xml                      Maven reactor: lists the 8 modules, so `mvn verify` builds them all
├── build-parent/pom.xml         shared Maven settings (Java 21, Spring Boot, plugin and library versions)
├── README.md                    entry page: the three parts, how to run, status
├── CHANGES.md                   what changed from the previous (new_atlas) layout
├── .github/workflows/ci.yml     CI: mvn verify, simulator smoke over local Kafka, agent image build
├── .gitignore / .dockerignore   what git / docker builds leave out (target/, local/.run/, IDE files)
│
├── platform/                    connector-neutral runtime (would come from atlas-platform once it supports OPENSHIFT)
│   ├── contracts/               the shared language: messages + interfaces, no I/O
│   ├── worker-runtime/          the engine: Kafka listener, ledger, loops, heartbeat
│   ├── container-jobs/          the catalog and admission
│   └── testkit/                 Mock Atlas + simulated platform for tests
├── adapter/                     the only code that knows Kubernetes (fabric8)
├── agent/                       the runnable Spring Boot service + Dockerfile
├── integration-tests/           end-to-end tests driven by Mock Atlas
├── catalog/                     container-jobs.yaml (real jobs), smoke-tests.yaml (test-only jobs)
├── apps/                        source of the example job images
├── deploy/                      Kubernetes / OpenShift manifests (Kustomize)
├── local/                       Docker Compose: local Kafka, topics, ledger
├── scripts/                     local.sh, openshift.sh, send / watch, publish-images
└── docs/                        this guide, FLOW, VERIFY, diagrams, evidence, ADR, runbook
```

### `platform/contracts`: the shared language

| File | What it does |
| --- | --- |
| `ExecutionCommand.java` | A command from Atlas (run or cancel) as a Java record. `validate(route, key)` checks the required fields, the route and the Kafka key |
| `ExecutionObservation.java` | A fact back to Atlas. `from(command, now, sequence, …)` builds one |
| `ConnectorHeartbeat.java` | The heartbeat record (fields in section 7) |
| `WorkerRoute.java` | Identity of a worker: connector type, worker name, job type, and the topic names derived from them |
| `NativeExecutionAdapter.java` | Interface: `submit(command)` → native id. Every connector implements it |
| `NativeObservationAdapter.java` | Interface: `observe(command, nativeId, lastStatus, cancelRequested)` → new status or no change |
| `NativeHealthProbe.java` | Interface: `check()` → can I reach my platform? |
| `CommandAdmission.java` | Interface: `admit(command)`, which throws to refuse |
| `CommandRejectedException.java` | The refusal, carrying a reason code |
| `ContractJson.java` | Shared JSON mapper, fingerprints (content hashes), digests |
| `resources/schemas/*.schema.json` | Official JSON Schemas of each message (requested, control, observed, capability descriptor, target snapshot) |
| `resources/fixtures/*.json` | One valid example per message, used by the tests |
| `README.md`, `docs/Atlas_Universal_Connector_Development_Standard.md` | The rules every connector follows |

### `platform/worker-runtime`: the engine

| File | What it does |
| --- | --- |
| `WorkerRuntime.java` | Spring configuration: turns on Kafka and scheduling, builds the listener container (manual ack), the heartbeat, and imports the classes below |
| `CommandListener.java` | `@KafkaListener` on the command topic: parse → validate → admission → `WorkerLedger.stage` → ack |
| `WorkerLedger.java` | Every SQL statement: stage commands, claim with lease + fence, record status + outbox row, expire leases and deadlines, quarantine |
| `WorkerTasks.java` | Two `@Scheduled` loops, every 200 ms: `advance()` (claim → submit/observe → record) and `relay()` (outbox → Kafka) |
| `WorkerHeartbeat.java` | `@Scheduled` every 15 s: health probe + counts → heartbeat message |
| `db/migration/V1__worker_ledger.sql` | Creates the 5 ledger tables |
| `test/WorkerLedgerTest.java` | Ledger behaviour against a real PostgreSQL (Testcontainers) |

### `platform/container-jobs`: what may run

| File | What it does |
| --- | --- |
| `ContainerJobDefinition.java` | One catalog entry: image, command, allowed env, CPU/memory, deadline, pull policy, network |
| `ContainerJobCatalog.java` | Loads the catalog YAML files, fills in `{registry}`, can require digest-pinned images |
| `CatalogAdmission.java` | The real `CommandAdmission`: refuses unknown definitions and env names that are not allowed |
| `AgentScope.java` | Which target, tenants and applications this agent accepts |
| `AttemptNaming.java` | Stable hash per attempt (the basis of the Job name) |

### `platform/testkit`: test helpers

| File | What it does |
| --- | --- |
| `MockAtlas.java` | Plays Atlas over real Kafka: builds and sends commands and cancels, polls facts and heartbeats |
| `SimulatedProvider.java` | A fake platform (submit, observe, admission) with scripted outcomes. `agent sim` runs on it |

### `adapter`: Kubernetes

| File | What it does |
| --- | --- |
| `OpenShiftJobAdapter.java` | Implements submit / observe / health for one namespace. Never blindly re-creates: on an unclear error it looks the Job up by name |
| `JobSpecFactory.java` | Builds the hardened Job spec (section 5) |
| `JobStatusMapper.java` | Job + Pods → status + evidence (table in section 5) |
| `OpenShiftNaming.java` | Job name `atlas-<hash>`, native id `ns/name/uid` and its parsing |
| `OpenShiftTarget.java` | The namespace, tenants and job UID this agent serves |
| `test/OpenShiftJobAdapterTest.java` | 9 tests against the fabric8 mock Kubernetes API |

### `agent`: the service you run

| File | What it does |
| --- | --- |
| `OpenShiftAgent.java` | `main()` + wiring: Kubernetes client, catalog, admission, adapter, `@Import(WorkerRuntime)`. Profile `local-simulator` wires `SimulatedProvider` instead |
| `resources/application.yaml` | Every setting with its `ATLAS_*` environment override (section 11) |
| `capabilities/descriptor.json` | What this connector declares it can do |
| `Dockerfile` | Multi-stage image build (Maven build, then JRE runtime, catalog included, group-0 permissions for OpenShift) |
| `test/AgentCatalogTest.java` | The shipped catalog loads and is valid |

### `integration-tests`

| File | What it does |
| --- | --- |
| `OpenShiftAgentSimulatorSmokeTest.java` | No cluster: Mock Atlas → Kafka → agent on the simulator. Succeed, fail, reject, uncertain, cancel, duplicate |
| `OpenShiftAgentSmokeTest.java` | Real cluster: 7 container jobs + duplicate deliveries + 3 refusals + cancel + heartbeat; checks the order, sequence, evidence and topic of every fact |

### `catalog`, `apps`

| File | What it does |
| --- | --- |
| `catalog/container-jobs.yaml` | Real jobs: `hello`, `exit-code`, `deadline`, `long-sleep` (busybox), `codebase-health`, `host-benchmark`, `run-history-report` (network) |
| `catalog/smoke-tests.yaml` | Test-only jobs, including `missing-image` |
| `apps/codebase-health/` | Python job that scans the bundled source for TODOs |
| `apps/host-benchmark/` | Python benchmark of what a job on the target actually gets; can fail when the target is too slow |
| `apps/run-history-report/` | Python report over Atlas run history (`GET /api/jobs`; needs network) |
| `apps/build.sh` | Builds the three images locally |

### `deploy`

| File | What it does |
| --- | --- |
| `base/agent.yaml` | The agent Deployment: no pinned UID, read-only filesystem, probes, settings from ConfigMap `atlas-agent-config`, Secrets `atlas-agent-ledger` / `atlas-agent-kafka` |
| `base/rbac.yaml` | ServiceAccount + Role (Jobs, Pods, pod logs, this namespace only) + RoleBinding |
| `base/network-policy.yaml` | Job pods get no network unless labelled `atlas.io/network=egress`; never inbound. An in-namespace ledger or Kafka accepts connections only from the agent (every overlay) |
| `overlays/production/` | Real deployment: namespace, agent image digest, Kafka bootstrap, image pull secret |
| `overlays/local-kind/` | kind cluster: namespace, throwaway ledger, local images |
| `overlays/openshift-sandbox/` | A self-contained real OpenShift namespace: `kafka.yaml` (KRaft broker under any UID), `ledger.yaml` (sclorg PostgreSQL), `agent.Dockerfile` (runtime image for in-cluster binary builds), `kustomization.yaml` |

### `local`, `scripts`

| File | What it does |
| --- | --- |
| `local/compose.yaml` | Local Kafka (`127.0.0.1:39192`), topic creation for lanes `local-sim` and `local-cluster`, ledger (`127.0.0.1:55440`) |
| `local/compose.kind.yaml` | Adds Kafka to kind's Docker network |
| `scripts/local.sh` | Local flow: `up`, `agent sim`, `agent cluster CTX NS`, `test sim`, `test cluster`, `send`, `watch`, `stop`, `down` |
| `scripts/openshift.sh` | Real OpenShift namespace: `deploy`, `test`, `send`, `watch`, `status`, `down` |
| `scripts/send-command.sh` | Publishes one run or cancel command (inside the Kafka container or pod) |
| `scripts/watch-observations.sh` + `format-observations.py` | Follows the observed topic and prints one line per fact or heartbeat |
| `scripts/publish-images.sh` | Builds and pushes the agent and app images to ghcr.io and pins the catalog by digest |

### `docs`

| File | What it does |
| --- | --- |
| `HANDBOOK.md` | This guide |
| `FLOW.md` | Shorter flow explanation with Mermaid diagrams |
| `VERIFY.md` | Step-by-step verification levels |
| `diagrams/` | PNG + editable `.excalidraw` + spec `.json` for each diagram |
| `evidence/` | Recorded test runs (local Kafka 15 Dec, OpenShift sandbox 16 Dec) |
| `adr/0001-agent-per-namespace.md` | Why one agent per namespace |
| `route-inventory.md` | Topic, key and identity rules |
| `runbooks/README.md` | Operating notes |

## 10. Core components and how they connect

```
                    platform/contracts  (records + interfaces)
                   ↗          ↑            ↖
   worker-runtime        container-jobs        testkit
   (Kafka, ledger,       (catalog,             (MockAtlas,
    loops, heartbeat)     admission)            SimulatedProvider)
                   ↖          ↑            ↗
                 adapter  (implements the contracts' interfaces for Kubernetes)
                              ↑
                 agent  (wires runtime + adapter + admission; the one process you run)
```
The runtime calls only interfaces (`NativeExecutionAdapter`, `NativeObservationAdapter`, `NativeHealthProbe`,
`CommandAdmission`). The agent supplies the Kubernetes implementations, or the simulator ones in `local-simulator`.
That is why the engine has no Kubernetes code and the adapter has no Kafka code.

Imports such as `io.atlas.platform.runtime.WorkerRuntime` are Java package names. `io.atlas` is just this project's
prefix (a reversed-domain naming convention). `io.fabric8` is the Kubernetes client library. All of it runs in one
process; the only network calls are to Kafka, PostgreSQL and the Kubernetes API.

## 11. Configuration

All settings are in `agent/src/main/resources/application.yaml`, set by environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `ATLAS_LANE` | (required) | lane name; also the default namespace and target |
| `ATLAS_NAMESPACE` | lane | namespace the Jobs are created in (in-cluster: from the pod's own namespace) |
| `ATLAS_TARGET_REF`, `ATLAS_TARGET_VERSION` | lane, 1 | which `targetRef` commands must carry |
| `ATLAS_TENANTS`, `ATLAS_APPLICATIONS` | `atlas`, any | who may submit |
| `ATLAS_KAFKA_BOOTSTRAP_SERVERS` | (required) | Kafka address |
| `ATLAS_KAFKA_GROUP_ID` | `atlas-worker-openshift-<lane>-v1` | consumer group |
| `ATLAS_COMMAND_TOPIC`, `ATLAS_OBSERVATION_TOPIC` | from the lane | topic names |
| `ATLAS_DEFINITIONS_FILE` | `/app/catalog/container-jobs.yaml` | catalog files (comma-separated) |
| `ATLAS_IMAGE_REGISTRY` | catalog's `registry:` | replaces `{registry}` in images |
| `ATLAS_REQUIRE_DIGEST` | false | refuse images not pinned by `@sha256:` |
| `ATLAS_JOB_RUN_AS_USER` | empty | job UID. Empty on OpenShift (SCC assigns one), 65534 on plain Kubernetes |
| `ATLAS_IMAGE_PULL_GRACE_SECONDS` | 120 | how long a pull error may last before FAILED |
| `ATLAS_JOB_TTL_SECONDS` | 86400 | how long a finished Job stays readable (600..604800); keep it above your worst agent outage |
| `ATLAS_HEARTBEAT_MS` | 15000 | heartbeat interval |
| `ATLAS_KUBE_CONTEXT` | empty | kubeconfig context (agent outside the cluster only) |
| `ATLAS_SIMULATOR_ENABLED` + profile `local-simulator` | false | run on the simulator, no cluster |
| `SPRING_DATASOURCE_URL / _USERNAME / _PASSWORD` | (required) | ledger database (Secret `atlas-agent-ledger` in a cluster) |
| `SPRING_KAFKA_PROPERTIES_SASL_JAAS_CONFIG` | none | secured Kafka credentials (Secret `atlas-agent-kafka`) |

## 12. How to run it

```bash
mvn -B -ntp verify                                    # 23 tests

# local Kafka, no Atlas
scripts/local.sh up
scripts/local.sh agent sim && scripts/local.sh test sim                            # no cluster
scripts/local.sh agent cluster <kube-context> <namespace> && scripts/local.sh test cluster   # agent on your machine

# real OpenShift namespace: everything inside the namespace
scripts/openshift.sh deploy doomdr-dev 39492          # images built in-cluster; Kafka + ledger + agent + topics
scripts/openshift.sh test doomdr-dev                  # Mock Atlas on your machine through oc port-forward
scripts/openshift.sh watch doomdr-dev                 # live facts + heartbeats
scripts/openshift.sh send doomdr-dev hello WHO=me     # one command by hand
scripts/openshift.sh status doomdr-dev
scripts/openshift.sh down doomdr-dev
```
Notes:
- `oc login` must be done first. The script finds the context by namespace and never changes your current context.
- The sandbox idles workloads overnight, which loses the in-namespace Kafka's topics. Re-run
  `SKIP_BUILD=1 scripts/openshift.sh deploy <ns>` to recreate them.

## 13. What has been done so far

| When | What | Result |
| --- | --- | --- |
| Earlier sessions | Kafka agent transport built inside **atlas-backend**: `OPENSHIFT_AGENT` / `DOCKER_AGENT` targets, transactional outbox, observation intake, `GET /api/agents`, Flyway V6 | atlas-backend suite green; E2E with the Docker agent, 6/7 jobs (one blocked by firewall) |
| Earlier sessions | OpenShift agent built in the **new_atlas** workspace, verified on kind; shared container-job catalog (7 jobs); Docker agent for EC2; atlas-local stack | local-stack demo: all 7 jobs as expected, retry, refusal, cancel |
| 15 Dec | **This repository** created as a standalone connector (self-contained `platform/`, own Maven group, org registry), README, CHANGES, FLOW, CI; pushed to the org | `mvn verify`: 23 tests pass; simulator 5/5; kind: 7/7 jobs + refusals + cancel + heartbeat |
| 16 Dec | **Real OpenShift**: `scripts/openshift.sh` and the `openshift-sandbox` overlay; deployed to `doomdr-dev` (cluster rm3) and `doomeddr-dev` (cluster rm2) | both namespaces: 7/7 jobs with the expected outcome, 3 refusals answered once, cancel deleted the Job, heartbeat OK, pods under `restricted-v2` with OpenShift-assigned UIDs. See [evidence](evidence/openshift-sandbox-2026-12-16.md) |

Problems found and fixed on the way:
- job UID needed on plain Kubernetes;
- `openssl` missing, which left an empty ledger password;
- a port clash with another local Kafka;
- intermittent `Unauthorized` errors from expiring sandbox tokens (cluster calls now retry);
- topics lost when the sandbox idled overnight.

## 14. What is still open

| Priority | Item |
| --- | --- |
| Must | The real Atlas coordinator in place of Mock Atlas (org `atlas-platform` still only accepts AWS; new_atlas coordinator M2–M5 paused) |
| Must | One shared Atlas Kafka with SASL_SSL, reached by agents in several clusters (today: one broker per sandbox namespace) |
| Must | Images published to ghcr.io and pinned by digest (`ATLAS_REQUIRE_DIGEST=true`); pull secret |
| Must | Durable ledger (managed PostgreSQL or a persistent volume; the sandbox uses temporary storage) |
| Must | Apply the `production` overlay (placeholders still in it) |
| Verify | NetworkPolicy really blocks job pods without `network: true` |
| Verify | `run-history-report` (network job) on OpenShift |
| Verify | Agent-restart and Kafka-down drills on OpenShift (done only with the Docker agent) |
| Verify | CI result on GitHub |
| Feature | Collect job logs; Prometheus metrics; several agent replicas per namespace |
| Housekeeping | Replace `platform/` with published `atlas-platform` artifacts; refresh the old PDF and diagrams; planning docs (ADR-037) still describe new_atlas as the single product repo |
