# Driving the OpenShift agent through the Atlas Kafka (for UI and Atlas developers)

The agent is a Kafka worker: it has no HTTP API for jobs. To run a job, publish one JSON command; then read the
facts it publishes back. Everything below was exercised on 2026-12-18 with `tools/atlas_kafka_client.py`, which you
can use as a working reference implementation (Python, about 200 lines).

## Where

| | |
|---|---|
| Bootstrap | `172.31.65.223:9098` (VPC / WireGuard only), `SASL_SSL`, `SCRAM-SHA-512`, CA `atlas-kafka-ca.pem` |
| Commands (you write) | `atlas.execution.command.openshift.team.v1` |
| Facts + heartbeats (you read) | `atlas.execution.observed.openshift.team.v1` |
| Record key (both topics) | `"<tenantId>:<jobRunId>"`, for example `atlas:ui-1a7f277ff1c3` (keeps one run's messages in order) |
| Consumer group for a UI | its own, starting `atlas-team-openshift-`, for example `atlas-team-openshift-ui`; never the agent's `…-worker` |

## 1. Run a job

```json
{
  "schemaVersion": 1,
  "eventId": "8b0e7c55-3f6b-4b8e-9a51-2a0c6f7d9e10",
  "eventType": "EXECUTION_REQUESTED",
  "occurredAt": "2026-12-18T16:29:52Z",
  "tenantId": "atlas",
  "applicationId": "atlas-ui",
  "workflowRunId": "ui-1a7f277ff1c3",
  "nodeId": "ui",
  "jobRunId": "ui-1a7f277ff1c3",
  "attemptId": "ui-1a7f277ff1c3-a1",
  "attemptNumber": 1,
  "connectorType": "OPENSHIFT",
  "jobType": "CONTAINER_JOB",
  "targetRef": "team",
  "targetVersion": 1,
  "jobDefinitionVersion": 1,
  "idempotencyKey": "atlas:ui-1a7f277ff1c3:1",
  "correlationId": "5d1f2c3a-7e4b-4c1d-8f9a-0b1c2d3e4f50",
  "effectivePriority": "STANDARD",
  "submissionDeadlineAt": "2026-12-18T16:34:52Z",
  "parameters": { "definition": "hello", "env": { "WHO": "demo" } },
  "route": { "workerId": "openshift-team", "routeVersion": 1 }
}
```

Rules (the agent enforces all of them):

- **Ids:**
  - `tenantId`, `jobRunId` and `attemptId` match `[a-zA-Z0-9_.-]{1,128}`;
  - the key is exactly `tenantId:jobRunId`;
  - `eventId` is a new UUID per message.
- **Retries and duplicates:**
  - a **retry is a new attempt**: same `jobRunId`, new `attemptId` and `attemptNumber`, new `idempotencyKey`;
  - resending the same attempt (even with a new `eventId`) does nothing: it is the same Job.
- **Timestamps** are ISO-8601 UTC strings. `submissionDeadlineAt` is when to give up if the job hasn't started (5
  minutes is a good default). After it, the answer is `FAILED DEADLINE_EXPIRED`.
- **Fixed values:** `targetRef` = `team`, `targetVersion` = 1, `route.workerId` = `openshift-team`, `routeVersion`
  = 1, `connectorType` = `OPENSHIFT`, `jobType` = `CONTAINER_JOB`. `tenantId` must be allowed by the agent
  (`ATLAS_TENANTS`, default `atlas`).
- **`parameters`** holds only `definition` (a catalog name) and optionally `env` (string values ≤ 256 characters,
  and only names the definition allows). Images and commands never travel in messages.

**The catalog (what a UI can offer):**

| definition | env you may set | what it does |
|---|---|---|
| `simple-success` | — | prints, sleeps 10 s, succeeds |
| `delayed-success` | — | 45 s, succeeds |
| `simulated-failure` | — | fails with exit 1 after 5 s |
| `parallel-batch` | — | three items in parallel, succeeds |
| `codebase-health` | `MAX_TODOS` | Python app, fails if too many TODOs |
| `host-benchmark` | `SECONDS_PER_TEST`, `MIN_SHA256_MBPS`, `MIN_DISK_MBPS` | CPU/disk benchmark |
| `run-history-report` | `HISTORY_API_URL`, `MIN_SUCCESS_RATE`, `LIMIT` | calls an HTTP API (the one job with network) |
| test lanes only: `hello` (`WHO`), `exit-code` (`CODE`), `long-sleep` (`SECONDS_TO_SLEEP`), `deadline`, `missing-image` | | failure paths |

## 2. Read what happened

Each attempt produces facts with `observationSequence` 1, 2, 3…, published in order. These are the real ones from
the rehearsal:

```
#1 SUBMITTING WORKER_LEDGER : COMMAND_PERSISTED
#2 SUBMITTED  KUBERNETES_API: job/doomeddr-dev/atlas-1fd68d5fe805514f3b53cd13 uid=e852449c-… created
#3 RUNNING    KUBERNETES_API: job/doomeddr-dev/atlas-1fd68d5fe805514f3b53cd13 pod=atlas-1fd68d5fe805514f3b53cd13-gw8wv
#4 SUCCEEDED  KUBERNETES_API: job/doomeddr-dev/atlas-1fd68d5fe805514f3b53cd13 exit=0 durationMs=9000
```

A fact (abbreviated): `{"eventType":"EXECUTION_OBSERVED","tenantId":"atlas","jobRunId":"…","attemptId":"…",
"observationSequence":4,"executionStatus":"SUCCEEDED","observationKind":"NATIVE_TERMINAL",
"nativeExecutionId":"<ns>/<job>/<uid>","evidence":{"source":"KUBERNETES_API","reference":"… exit=0 …"},
"causationId":"<your command eventId>","correlationId":"<yours>"}`

**How a UI should consume:**

1. Match facts to your attempt by `tenantId` + `jobRunId` + `attemptId`. `causationId` is your command's `eventId`.
2. Deduplicate by `eventId`. Delivery is at-least-once, so the same fact can arrive twice.
3. Keep the fact with the highest `observationSequence` per attempt as its current status. Never let a lower one
   overwrite a higher one.
4. Final statuses: `SUCCEEDED`, `FAILED`, `TIMED_OUT`, `CANCELLED`, `UNKNOWN`. Show `evidence.reference`: it is the
   reason (`exit=7 reason=BackoffLimitExceeded`, `deadline exceeded`, `UNKNOWN_DEFINITION`, …).
5. Ignore messages with `"eventType":"CONNECTOR_HEARTBEAT"` for job status. Use them for an "agent online" badge:
   every 15 s, `health` `OK`/`DEGRADED`, `attemptsByState`, `outboxBacklog`. Two replicas send separate beats
   (different `instanceId`). Treat the agent as offline if no beat arrives for 60 s.

**What each failure looks like:**

| You sent | First and last fact |
|---|---|
| unknown definition | `#1 FAILED WORKER_ADMISSION: UNKNOWN_DEFINITION` |
| env name not allowed / bad value | `#1 FAILED WORKER_ADMISSION: ENV_NOT_ALLOWED` / `INVALID_ENV_VALUE` |
| wrong workerId / version / missing field (but valid ids and key) | `#1 FAILED WORKER_CONTRACT: UNSUPPORTED_CONTRACT_OR_ROUTE` (or `INVALID_REQUIRED_FIELD`, …) |
| tenant not allowed | `#1 FAILED WORKER_ADMISSION: TENANT_OR_APPLICATION_NOT_ALLOWED` |
| job exits non-zero | `#4 FAILED KUBERNETES_API: … exit=7 reason=BackoffLimitExceeded` |
| job runs past its deadline | `#4 TIMED_OUT … deadline exceeded` |
| image missing | `#3 FAILED … ErrImageNeverPull` (or pull error after a grace period) |
| not started before `submissionDeadlineAt` | `#2 FAILED WORKER_LEDGER: DEADLINE_EXPIRED` |
| unparseable JSON, wrong key, unsigned (when signing is on) | **no fact** (recorded in the agent's quarantine; it can't safely answer) |

## 3. Cancel and reconcile

Same identity fields as the run (`tenantId`, `applicationId`, `workflowRunId`, `nodeId`, `jobRunId`, `attemptId`,
`connectorType`, `jobType`, `targetRef`, `targetVersion`, `route`) **exactly as in the run command**, plus:

```json
{ "eventType": "EXECUTION_CONTROL_REQUESTED", "controlAction": "CANCEL",
  "controlRequestId": "<new uuid>", "eventId": "<new uuid>", "occurredAt": "…", "correlationId": "…", "schemaVersion": 1 }
```

- `CANCEL`:
  - while running: the Job is deleted, then `CANCELLED (deleted on cancel)` (rehearsal: 18 s after RUNNING);
  - before it started: `CANCELLED_BEFORE_SUBMIT`;
  - after it finished: nothing changes (the success stays the truth).
- `RECONCILE`: "what is this attempt really?"
  - UNKNOWN: the agent looks the Job up and answers with its real state;
  - already final: the final status is repeated with the next sequence number (rehearsal:
    `#5 SUCCEEDED RECONCILED already final`);
  - in flight: it is observed at once.
- **Never** auto-retry an `UNKNOWN` attempt as a new attempt: send `RECONCILE` first. The job may have run.

## 4. Who may post jobs (authentication)

Posting a job means writing to the command topic, so access is decided at several layers:

1. **Kafka (who can write at all):**
   - SASL/SCRAM login plus topic ACLs, owned by the Atlas Kafka administrator;
   - give the UI **its own Kafka user** (for example `atlas-ui`) with WRITE on the command topic and READ on the
     observed topic, rather than sharing the team's login;
   - the agent's user only needs READ on commands and WRITE on observations.
2. **The UI (who the person is):**
   - the UI authenticates its users (SSO/OIDC or at least a login);
   - it decides who may run which catalog job, and sets `tenantId`/`applicationId` itself; never take them from the
     browser.
3. **The agent (what can run at all):**
   - only allowed tenants and applications (`ATLAS_TENANTS`, `ATLAS_APPLICATIONS`);
   - only catalog definitions, only allowed env names;
   - Jobs are non-root, have no API token and no network, and can't escape the namespace. Even a valid command
     can't run arbitrary code.
4. **Optional message signatures:** use these if the Kafka login can't be exclusive to the UI. The agent is started
   with `ATLAS_COMMAND_SIGNING_KEYS=ui-1:<base64 of 32 random bytes>`. The UI adds a header to every command:

   ```
   atlas-signature: v1=ui-1:<base64( HMAC-SHA256(secret, recordKey + "\n" + recordValue) )>
   ```

   ```js
   // Node.js (kafkajs): sign the exact bytes you send
   const value = JSON.stringify(command); const key = `${command.tenantId}:${command.jobRunId}`;
   const sig = crypto.createHmac('sha256', Buffer.from(secretB64, 'base64')).update(`${key}\n${value}`).digest('base64');
   await producer.send({ topic, messages: [{ key, value, headers: { 'atlas-signature': `v1=ui-1:${sig}` } }] });
   ```

   Unsigned or tampered commands are quarantined and never run. Two keys can be configured at once for rotation.
   Make a key with `head -c 32 /dev/urandom | base64`.

Today's scripts (`scripts/send-command.sh`, `tools/atlas_kafka_client.py`) post jobs exactly the way a UI will:
they hold a Kafka login and publish this JSON. A UI replaces the script and puts user login and per-user
permissions in front of it.
