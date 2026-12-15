# Atlas Universal Connector Development Standard

**Version:** proposed contract v1.0 • **Status:** engineering specification, not implemented or certified\
**Audience:** Atlas core team, two-person connector teams, reviewers and application owners\
**Scope:** independently develop a technology connector that can later be integrated with Atlas through stable contracts. No dependency on the DAG implementation or Atlas UI.

## 1. Objective and non-negotiable boundaries

A connector accepts an authorized execution command, submits the registered native workload, durably captures its native identity, observes its progress, collects supported metrics and publishes trustworthy observations. Atlas owns admission, logical job identity, attempt creation, retry policy, exit-criteria evaluation and final logical outcome. The DAG receives only verified final outcomes from the central coordinator, never raw connector events. The connector may retry safe reads or transport deliveries; it must not autonomously create a new business execution attempt. A submission acknowledgment is not proof of start or success. No generic exactly-once remote side effect guarantee exists.

Prefer native APIs and native notifications without application changes; use existing interfaces or delegate an existing native workflow when justified. An agent is optional and requires approved necessity, installation, security and operational ownership. Record exclusions and their reasons. Do not assume each of the 48 discovered job types needs a distinct service; one technology service can expose multiple explicitly declared job-type adapters. The actual workbook and POCs have not been independently reviewed for this standard.

````
```mermaid
flowchart LR
    CORE[Atlas execution coordinator] --> CMD[Execution command topic]
    CMD --> C[Independent connector]
    C --> N[Approved native workload]
    N --> O[Native event or status observation]
    O --> C
    C --> OBS[Observation topic]
    OBS --> CORE
    CORE --> DAG[Verified logical outcome to DAG]
```
````

## 2. Team organization and common foundation

| Responsibility | Developer A: native execution                                                                                             | Developer B: observation                                                            |
| -------------- | ------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| Discovery      | Trigger, prerequisites, native identity, IAM, idempotency                                                                 | Status API, events, output/metrics, correlation, cancellation observations          |
| Implementation | Target validator, credentials, submit adapter, cancel and uncertain-submission lookup                                     | Watcher, event handler, status mapper, evidence/metrics, stale observation recovery |
| Shared         | Agree durable state model and interfaces together; cross-review each other's changes; joint integration and failure tests | Same                                                                                |
| Deliverables   | Runnable setup/trigger/cancel/reconcile samples, code, tested submission receipts                                         | Runnable watch/poll/event/metric samples, code, tested running/terminal receipts    |

One pair delivers one independently deployable Spring Boot connector; the two roles are modules, not two separate microservices. Assign pairs to ECS, Glue, Lambda, Batch/EC2, Snowflake, OpenShift and Mainframe; add HTTP or other services when scope is approved. Batch on EC2 and EC2 SSM scripts are different job types and must not share an assumed execution interface. No specific second developer assignments are assumed.

**Core team must deliver before parallel development:** versioned contract schemas and fixtures; common Java DTOs/ports; reference connector runtime template; Kafka and PostgreSQL local Compose environment; mock Atlas producer/observation collector; conformance test suite; capability and registration schema; standard CI build; documented versioning and review owner. These are required deliverables, not existing assets assumed available. Start one reference connector with a simulator, then let all teams integrate against the same harness.

````
```mermaid
flowchart TD
    L[Core contract owner] --> S[Versioned contracts and SDK]
    L --> H[Mock Atlas and conformance suite]
    S --> A[ECS pair]
    S --> B[Glue pair]
    S --> C[Other connector pairs]
    A --> H
    B --> H
    C --> H
    H --> G[Integration quality gate]
    G --> P[Real Atlas deployment]
```
````

## 3. Input package provided to every pair

| Input                  | Required contents                                                                                    | Owner                        |
| ---------------------- | ---------------------------------------------------------------------------------------------------- | ---------------------------- |
| Assigned workbook rows | Integration ID, platform, precise job type, scope decision, owner, proposed mechanism                | Lead and application SME     |
| Row-level MD           | Exact native APIs, credentials, prerequisites, response/status mapping, limitations, tested commands | Pair and SME                 |
| Common contracts v1    | Message envelopes, schemas, key semantics, event examples, capability taxonomy                       | Core team                    |
| Connector starter      | Shared runtime, inbox/outbox, lifecycle store interfaces, config, metrics and ports                  | Core team                    |
| Test fixtures          | Sample valid/invalid execution commands and expected observations                                    | Core team                    |
| Sandbox                | Kafka, PostgreSQL, mock Atlas, approved native test target or emulator                               | Platform and application SME |
| Access                 | Scoped test credentials, network and approvals; never raw credentials in repo                        | Security/application owner   |

If access is absent, implement against mocks and clearly mark real native validation blocked. Do not assume personal cloud or enterprise access authorizes production testing. Separate development readiness, native POC validation, full integration readiness and production readiness.

## 4. Common architecture and persistence

````
```mermaid
flowchart TD
    K[Kafka command consumer] --> I[Inbox and durable submission intent]
    I --> V[Resolve immutable target configuration and validate]
    V --> W[Bounded native submission worker]
    W --> N[Native execution API]
    N --> R[Capture and persist native identity]
    R --> D[(Connector database)]
    N --> P[Native events or status API]
    P --> O[Observation worker]
    D --> O
    O --> M[Normalize evidence and status]
    M --> T[Commit observation and outbox]
    T --> D
    D --> X[Outbox relay]
    X --> KO[Kafka execution observations]
    D --> REC[Recovery and reconciliation]
    REC --> W
    REC --> O
```
````

Use Java 21, Spring Boot, Spring Kafka, JDBC/PostgreSQL, Flyway, JUnit 5, Testcontainers, Micrometer/OpenTelemetry. Pin compatible versions centrally. Connector instances are stateless aside from bounded caches and durable state. No listener waits for a remote job to finish. The listener acknowledges only after committing durable responsibility; bounded workers perform remote calls outside DB transactions. Store native submission intent before calling the remote API. No cross-database transaction with Atlas. Each service owns its own schema/database and exposes events instead of direct writes to Atlas tables.

Minimum tables (names illustrative): `command_inbox` (tenant/event ID, payload fingerprint); `submission_intent` (unique tenant/jobRunId/attemptId, submission key, config version, native identifiers, lease/fence, state); `observation_cursor` (native event identity, source version/time, last evidence); `connector_outbox` (stable event ID, topic/key, payload, lease, retry state); `control_inbox` (dedupe cancellation/reconcile commands). Enforce tenant-scoped uniqueness, indexed pending work, retention longer than permitted replay window, and access restrictions. A worker must not assume an expired lease means native submission never occurred. Guard stale writers with fencing; reconcile before resubmission.

## 5. Shared integration contracts — proposed v1

Freeze these names and semantics centrally before coding. These extend earlier proposed Atlas envelopes; they are not an assertion that an existing API accepts them. Publish JSON Schema files and Java records in a common Maven artifact. Validate required fields and types; support additive compatible fields; reject unsupported required semantics; contract changes require central review and fixture updates.

### 5.1 Execution request — input

Topic: `atlas.execution.requested.<connector>.v1`, e.g. `atlas.execution.requested.glue.v1`. Key: `tenantId:jobRunId` (jobRunId unique within tenant). Consumer group: `atlas-connector-glue-v1` for all replicas of that connector/lane. Topic and group configurable; no per-job topics. If lanes are enabled, route once per attempt and persist destination; separate groups/capacity per lane. Do not rely on order across topics.

```
{
  "schemaVersion": 1,
  "eventId": "11111111-1111-4111-8111-111111111111",
  "eventType": "EXECUTION_REQUESTED",
  "occurredAt": "2026-12-12T03:30:00Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "22222222-2222-4222-8222-222222222222",
  "nodeId": "transform",
  "jobRunId": "33333333-3333-4333-8333-333333333333",
  "attemptId": "44444444-4444-4444-8444-444444444444",
  "attemptNumber": 1,
  "connectorType": "AWS_GLUE",
  "jobType": "GLUE_ETL_JOB",
  "targetRef": "finance-glue-test",
  "targetVersion": 3,
  "jobDefinitionVersion": 1,
  "idempotencyKey": "finance:33333333-3333-4333-8333-333333333333:1",
  "correlationId": "finance-2026-12-12",
  "causationId": "55555555-5555-4555-8555-555555555555",
  "effectivePriority": "STANDARD",
  "parameters": {"businessDate": "2026-12-12"},
  "submissionDeadlineAt": "2026-12-12T03:35:00Z"
}
```

All fields shown required except `causationId` (optional if no predecessor), and parameters may be empty. `submissionDeadlineAt` bounds permission to initiate a new native submission; it does not prove a previously submitted job stopped. Timestamps UTC ISO 8601. IDs opaque strings; UUIDs recommended for generated run/event IDs. `attemptNumber` positive integer; `targetVersion` and `jobDefinitionVersion` positive immutable versions. Parameters must satisfy registered schema and size limits. `eventId` identifies a transport event; duplicates preserve it. `idempotencyKey` identifies intended native submission and stays unchanged on redelivery/reconciliation of the same attempt. New authorized attempt receives new attempt ID and submission key. Stable logical job ID survives attempts. A target reference resolves scoped configuration and credentials; never accept arbitrary caller-supplied endpoints, scripts, IAM roles or secrets. Authenticate producer/service identity and tenant/target authorization. Reject incompatible connector/job type before native invocation.

### 5.2 Execution observation — output

Topic `atlas.execution.observed.v1`; same key as command. Connector publishes evidence, never `JOB_TERMINAL`. Below is a complete illustrative successful observation, not actual test evidence.

```
{
  "schemaVersion": 1,
  "eventId": "66666666-6666-4666-8666-666666666666",
  "eventType": "EXECUTION_OBSERVED",
  "occurredAt": "2026-12-12T03:31:00Z",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "workflowRunId": "22222222-2222-4222-8222-222222222222",
  "nodeId": "transform",
  "jobRunId": "33333333-3333-4333-8333-333333333333",
  "attemptId": "44444444-4444-4444-8444-444444444444",
  "connectorType": "AWS_GLUE",
  "targetRef": "finance-glue-test",
  "targetVersion": 3,
  "correlationId": "finance-2026-12-12",
  "causationId": "11111111-1111-4111-8111-111111111111",
  "observationKind": "NATIVE_TERMINAL",
  "executionStatus": "SUCCEEDED",
  "nativeExecutionId": "jr-example-123",
  "nativeStatus": "SUCCEEDED",
  "observedAt": "2026-12-12T03:31:00Z",
  "observationSequence": 4,
  "evidence": {"source": "NATIVE_STATUS_API", "reference": "jr-example-123", "nativeEventId": null},
  "timing": {"startedAt": "2026-12-12T03:30:10Z", "endedAt": "2026-12-12T03:31:00Z", "executionDurationMs": 50000},
  "businessOutcome": {"code": "UNDETERMINED"},
  "metrics": [],
  "error": null
}
```

Required envelope/identity fields and `observationKind`, `executionStatus`, `observedAt`, `observationSequence`, `evidence` always present. `nativeExecutionId` and `nativeStatus` may be null when not yet known; `timing`, `businessOutcome`, `metrics`, `error`, `causationId` optional or null. Terminal native observation normally needs native identity and authenticated evidence; a definite pre-submission rejection is a different observation kind. Native identities must include enough scope to distinguish account/region/namespace/resource where relevant, through target binding or evidence. Sequence is a monotonically increasing connector-assigned per-attempt publication sequence allocated durably; it is not native causal order. Preserve native event version/time where supplied and guard stale updates. Observation source can be native response, status API, native event, approved callback or agent. Do not expose secrets, full sensitive output or raw logs; use bounded redacted evidence and authorized references.

| observationKind         | executionStatus                                 | Meaning                                                         |
| ----------------------- | ----------------------------------------------- | --------------------------------------------------------------- |
| COMMAND_ACCEPTED        | SUBMITTING                                      | Connector durably accepted responsibility, not native execution |
| SUBMISSION_ACKNOWLEDGED | SUBMITTED                                       | Native receipt and identity captured                            |
| NATIVE_PROGRESS         | QUEUED or RUNNING                               | Native evidence of current state                                |
| NATIVE_TERMINAL         | SUCCEEDED, FAILED, CANCELLED or TIMED_OUT       | Native terminal evidence, not yet logical outcome               |
| SUBMISSION_REJECTED     | FAILED                                          | Definitive rejection before side effect; include reason         |
| UNCERTAIN               | UNKNOWN                                         | Submission or outcome cannot be established                     |
| RECONCILIATION          | SUBMITTED, QUEUED, RUNNING, terminal or UNKNOWN | Recovered native evidence; may remain uncertain                 |
| CONTROL_OBSERVATION     | supported status or UNKNOWN                     | Result/evidence of cancellation or other authorized control     |

Do not use `FAILED` merely because status retrieval times out. Do not invent native IDs or map HTTP 202/async Invoke acceptance to success. Native technical success and business outcome are independent. The central coordinator checks current attempt, identity, exit criteria, evidence and recovery policy before emitting final logical `JOB_TERMINAL`.

### 5.3 Control command

Topic `atlas.execution.control.<connector>.v1`; key unchanged. Same tenant, application, workflow, node, logical job, attempt, connector, target and target version identity as execution request. Required `schemaVersion`, `eventId`, `eventType=EXECUTION_CONTROL_REQUESTED`, `occurredAt`, `correlationId`, `controlAction` (`CANCEL` or `RECONCILE`), `controlRequestId`; optional native ID and reason. Example payload extension: `{"controlAction":"CANCEL","controlRequestId":"cancel-101","reason":"AUTHORIZED_OPERATOR_REQUEST"}`. Merge with the full identity envelope, not a standalone command. Dedupe control request identity. Cancellation acknowledgment is not terminal cancellation; observe actual outcome. Reject unsupported controls explicitly. Reconcile does not authorize a new submission unless explicitly safe under the original attempt/key and central policy.

### 5.4 Target configuration and capabilities

Core provides immutable target snapshot over authenticated registry API or published configuration event. Example:

```
{
  "schemaVersion": 1,
  "tenantId": "finance",
  "targetRef": "finance-glue-test",
  "targetVersion": 3,
  "connectorType": "AWS_GLUE",
  "jobType": "GLUE_ETL_JOB",
  "integrationStrategy": "NATIVE_API",
  "credentialRef": "approved-finance-test-role",
  "nativeConfig": {"region": "ap-south-1", "jobName": "finance-transform-test"},
  "parameterSchemaRef": "glue-etl-params-v1",
  "observationPolicyRef": "glue-monitor-v1",
  "exitCriteriaRef": "finance-exit-v1"
}
```

Every pair supplies a machine-readable capability descriptor by connector version and job type: supported trigger operations, identity model, event/poll options, cancellation support, idempotency support (native token / lookup / unsupported), reconciliation strategy, agent requirement, available metrics, input parameter schema, target config schema, required evidence, approved limits and known gaps. A capability is supported, conditional, unsupported or unverified. Core registration validates against descriptors. Credentials resolved via approved provider, scoped to tenant/target; no plaintext secret in messages or config snapshots.

## 6. Shared Java interfaces and repository

Proposed public ports (DTOs in shared contracts artifact; implementations in technology service). The actual shared repository must include compilable types and examples before publishing to teams.

```
public interface NativeExecutionAdapter {
    CapabilityDescriptor capabilities();
    ValidationResult validate(TargetSnapshot target);
    SubmissionReceipt submit(ExecutionRequest request, TargetSnapshot target);
    ReconciliationResult reconcile(SubmissionIntent intent, TargetSnapshot target);
    ControlResult cancel(ControlRequest request, TargetSnapshot target);
}
public interface NativeObservationAdapter {
    ObservationResult observe(NativeExecutionRef execution, TargetSnapshot target);
    ObservationResult normalize(NativeEvent event, TargetSnapshot target);
}
```

Results distinguish acknowledged, definitive rejection and uncertain submission; observation results distinguish no change, evidence, unavailable and invalid. Unsupported operations return typed unsupported results, not fake success. Adapter must not publish Kafka directly; shared runtime persists output first. Native event subscription may be a separate adapter and need not implement event handling if unsupported. Native calls use bounded timeouts and connection pools; avoid unbounded thread creation. No hidden retry of unsafe submit in SDK/client configuration.

```
atlas-connector-contracts/      # shared JSON schemas, DTOs, ports, fixtures
atlas-connector-runtime/        # shared inbox/outbox, worker, observation storage, security hooks
atlas-connector-testkit/        # mock Atlas, conformance tests, local Compose
atlas-connector-glue/           # one independently deployable project (repeat per team)
  pom.xml
  src/main/java/.../nativeexecution/
  src/main/java/.../observation/
  src/main/java/.../configuration/
  src/main/resources/application.yml
  src/main/resources/db/migration/
  src/test/java/.../unit/
  src/test/java/.../integration/
  scripts/
  examples/
  docs/
  Dockerfile
  README.md
```

Publish contracts/runtime/testkit with pinned Maven versions. Each pair imports the same versions and avoids copying common DTOs into its own repo. No direct dependency between connectors. Shared SDK is a library, not a single shared runtime bottleneck. Use PRs for shared library changes; central owner approves and coordinates migrations. Separate services and consumer groups; one deployable service per connector family initially, independently scalable.

## 7. Native submission and observation implementation

````
```mermaid
sequenceDiagram
    participant A as Mock or real Atlas
    participant K as Kafka
    participant C as Connector
    participant DB as Connector DB
    participant N as Native platform
    A->>K: EXECUTION_REQUESTED
    K->>C: Deliver command
    C->>DB: Inbox and durable submission intent
    DB-->>C: Commit
    C->>K: Acknowledge offset
    C->>N: Authorized native submission
    N-->>C: Native identity or uncertain result
    C->>DB: Persist receipt and observation outbox
    C->>K: EXECUTION_OBSERVED
    N-->>C: Native event or status response
    C->>DB: Persist observed evidence and outbox
    C->>K: EXECUTION_OBSERVED
    K->>A: Verified consumption and attempt evaluation
```
````

Developer A persists intent before native call, maps native acknowledgment and rejection, records native identity atomically with publication intent. Developer B observes via reliable native events where possible, adaptive bounded polling/reconciliation where necessary. Handle early event before identity persistence using a durable bounded unmatched-event buffer or native status reconciliation. Authenticate callback/event origin. Never associate by job name alone if concurrent runs possible. Do not hold a DB lock while waiting for a native response. On crash between call and receipt, state is uncertain: recover via native token or safe lookup; if not provably safe, publish UNKNOWN and escalate. Native API idempotency differs by platform; investigate per job type.

## 8. Monitoring, metrics and business results

| Category            | Common output                                                                      | Handling                                           |
| ------------------- | ---------------------------------------------------------------------------------- | -------------------------------------------------- |
| Connector health    | Ready/live, connectivity, authentication error, queue age, last success, event lag | Metrics/health endpoint; no job terminal inference |
| Execution lifecycle | Native identity, submission/start/end timestamps, observed status, reason          | Durable observations                               |
| Native metrics      | Available CPU, duration, resource use, row counts where exposed                    | Optional typed metrics, bounded collection         |
| Business evidence   | Registered output result/code, authorized output reference                         | Validate exit criteria centrally                   |

Each metrics element: `{ "name": "execution.duration", "value": 50000, "unit": "ms", "observedAt": "2026-12-12T03:31:00Z", "source": "NATIVE_STATUS_API" }`. A missing metric is unavailable, not zero. Units and meaning must be documented. Use telemetry pipeline for high-frequency operational metrics; do not send every sample to the DAG. Avoid jobRunId as Prometheus label; use structured logs/traces for individual IDs. Health failures do not prove job failures. Distinguish connector availability from target connectivity and actual running evidence. Do not require app instrumentation unless agreed; business data and output metrics are optional based on registered evidence contract.

## 9. Technology mapping — candidate, verify per workbook row

| Connector    | Candidate native operation               | Identity                                           | Observe                             | Key concern                                                                                               |
| ------------ | ---------------------------------------- | -------------------------------------------------- | ----------------------------------- | --------------------------------------------------------------------------------------------------------- |
| ECS          | RunTask                                  | Task ARN and cluster/account scope                 | Task events and DescribeTasks       | task stopped is not automatically success; required container exit codes; native client token constraints |
| Glue         | StartJobRun                              | Job name + JobRunId + target scope                 | Job state events and GetJobRun      | uncertain submission; no assumed generic token                                                            |
| Lambda sync  | Invoke                                   | correlated request and app result                  | response and function error/result  | HTTP success not business success                                                                         |
| Lambda async | Invoke asynchronous                      | correlation, configured destinations/evidence      | destination or app completion       | accepted request not completion; correlation must be proved                                               |
| Batch on EC2 | SubmitJob                                | job ID and scope                                   | job state events/DescribeJobs       | native retry attempts versus Atlas logical attempts                                                       |
| EC2 scripts  | SSM SendCommand                          | command ID + managed instance invocation           | invocation status                   | per-target outcome; authorized document only                                                              |
| Snowflake    | SQL API/JDBC or task interface           | query ID or correlated task graph run              | query status/result/task history    | distinguish statement success and business result; native delegation                                      |
| OpenShift    | Kubernetes Job create                    | namespace + UID                                    | Job/Pod watch and relist            | watch reconnect, stable name/UID, completion conditions                                                   |
| Mainframe    | approved JES/zOSMF or existing scheduler | system + JES ID and correlation                    | status/return code, approved events | site-specific security, RC policy and job identity                                                        |
| HTTP         | registered endpoint                      | request/business correlation or async operation ID | response, callback or status URI    | idempotency, SSRF prevention, 202 not terminal                                                            |

These are engineering candidates, not live-verified service capabilities or a substitute for official documentation and SME validation. Native limits, exact permissions, event configuration and environment requirements must be confirmed by each pair. Avoid assuming AWS SDK, native events or an agent are universal answers.

## 10. Worked example — Glue pair

Developer A: confirm registered Glue test job and IAM scope; configure AWS SDK v2 Glue client and credential provider; submit `StartJobRun`; persist returned JobRunId; verify error classification and safe reconciliation limitations. Developer B: implement GetJobRun and approved event subscription where available; normalize states, record timestamps and error evidence; use adaptive polling fallback; verify actual completion; report available metrics separately. Both implement contract tests, duplicate command tests, restart tests and documentation. Do not invent records processed unless the job exposes that evidence.

Illustrative native smoke script for approved sandbox with AWS CLI configured. It can trigger real cloud resources and incur cost. Review target and permission before executing; never run against production. Not executed for this specification.

```
#!/usr/bin/env bash
set -euo pipefail
: "${AWS_REGION:?Set approved sandbox region}"
: "${GLUE_JOB_NAME:?Set approved test job name}"
: "${ALLOW_NATIVE_SUBMIT:?Set to YES only after authorization}"
[[ "$ALLOW_NATIVE_SUBMIT" == YES ]] || exit 2
aws sts get-caller-identity
aws glue get-job --job-name "$GLUE_JOB_NAME" --region "$AWS_REGION" >/dev/null
run_id=$(aws glue start-job-run --job-name "$GLUE_JOB_NAME" --region "$AWS_REGION" --query JobRunId --output text)
printf 'Native JobRunId: %s\n' "$run_id"
aws glue get-job-run --job-name "$GLUE_JOB_NAME" --run-id "$run_id" --region "$AWS_REGION" --query 'JobRun.{Id:Id,State:JobRunState,Started:StartedOn,Ended:CompletedOn,Error:ErrorMessage}'
```

The first status response may be nonterminal; observe until terminal with bounded deadlines and backoff in the real watcher. A failed CLI response does not establish whether submission occurred. Do not rerun the smoke script blindly. Each pair supplies actual scripts for setup, trigger, monitoring/event config, cancellation if supported, permission validation, cleanup and reproducible test evidence.

## 11. Local development without Atlas

Core team supplies mock Atlas command publisher and observation assertion runner, local Kafka/Postgres and reference simulator. The native simulator offers deterministic behaviors: accepted, running, success, definite failure, delayed event, lost response, duplicate/out-of-order event, cancel race and inaccessible target. Only the native adapter is replaced by the simulator; the same real Kafka, persistence and runtime path is exercised. Local dev target credentials are placeholders. Development-only injection endpoints disabled in production.

````
```mermaid
flowchart LR
    M[Mock Atlas test driver] --> K[Local Kafka command topics]
    K --> C[Actual connector service]
    C --> S[Native simulator or approved test platform]
    S --> C
    C --> O[Local Kafka observation topic]
    O --> A[Conformance assertions]
    C --> P[(Local PostgreSQL)]
```
````

Suggested command convention after core testkit is implemented (not commands verified in a supplied repo):

```
# In testkit repo, using its documented Compose service names
 docker compose up -d
# In connector repo
 ./mvnw clean verify
 ./mvnw spring-boot:run -Dspring-boot.run.profiles=local-simulator
# In testkit repo, a separately implemented driver
 ./scripts/run-conformance.sh AWS_GLUE GLUE_ETL_JOB
```

The core testkit must ship these scripts or document exact replacements. Expected successful assertions: one durable logical submission intent per attempt; one native execution when simulator supports idempotency; matching native ID in subsequent observations; no premature terminal evidence; duplicate delivery safely handled. Switch to approved real test environment only with credentials/access and documented cleanup. Store sanitized command payload, native receipt, native status and observations as evidence.

## 12. Reliability and failure handling

| Case                                          | Required connector behavior                                                          |
| --------------------------------------------- | ------------------------------------------------------------------------------------ |
| Duplicate event ID                            | Deduplicate and verify payload fingerprint; conflicting payload quarantine           |
| Different event ID for same attempt           | Unique intent/submission key prevents redundant unsafe call                          |
| Crash before inbox commit                     | Redeliver command                                                                    |
| Crash after commit before Kafka ack           | Recover intent; dedupe redelivery                                                    |
| Crash before/after native call before receipt | Treat as uncertain unless safe proof; reconcile, do not blindly submit               |
| Native API rejection                          | Report definite rejection only with evidence                                         |
| Native API timeout                            | UNKNOWN if side effect uncertain                                                     |
| Native running event late                     | Do not regress known terminal fact; retain audit evidence                            |
| Native completion notification missing        | Adaptive reconciliation against authorized status API                                |
| Kafka unavailable                             | Observation outbox durable; retry with jitter, bounded batching and leases           |
| Outbox broker ack lost                        | Replay same event identity; central consumer dedupes                                 |
| Native observation unavailable                | Report staleness/UNKNOWN according to policy, not invented failure                   |
| Credentials revoked                           | Report access problem, stop unsafe requests, reconcile authorized existing execution |
| Cancellation races with success               | Report authoritative native evidence, do not fabricate cancellation                  |
| Lease expires                                 | Fence stale worker; do not infer no remote side effect                               |
| Invalid message                               | Durable quarantine with redacted context and authorized replay                       |

Use approved transport read retries with capped exponential backoff/jitter. Central Atlas alone decides new logical execution attempts and business retries. Native submission attempt can be retried only with proved idempotency or definitively absent side effects under authorized policy. Native platform retry settings must be documented and reconciled with Atlas attempt semantics. Protect queues, worker budgets, target quotas and circuit breakers. Avoid synchronous native calls in Kafka listeners. Persist destination and event identity; acknowledge offsets only after durable commit, with contiguous partition offsets if concurrent handling. At-least-once observation transport; no remote exactly-once claims.

## 13. Security, deployment and operations

Mandatory: authenticated Kafka service identities and ACLs; tenant/target access check; scoped credentials; TLS; secret references; endpoint allowlist and SSRF protections; approved native resources/command templates; no arbitrary shell or SQL supplied by untrusted command; validation of parameters; logs redacted; encrypted persistence according to policy; bounded payloads, resource pools and quotas. Native credentials never in execution messages. Agent installations require explicit approval; no generic remote shell. Document IAM trust, policy, role and network for each technology. Provide readiness/liveness, structured logs, trace correlation, metrics and alert runbook. Container runs non-root where feasible; external config, rolling upgrades, drain and graceful shutdown; schema migrations backward compatible. Shared DB deployment optional, but each service owns state. No connector direct access to another connector or Atlas DAG tables.

## 14. Delivery checklist — each pair

| Artifact                   | Minimum content                                                                                                                                |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| README                     | Build/run/test, config and limitations                                                                                                         |
| Per-row MD                 | Scope, native prerequisites, exact API/SDK, credentials, identity, monitoring, events, metrics, state map, errors, recovery, scripts, evidence |
| Source                     | Native execution + observation adapters using shared contracts and runtime                                                                     |
| Capability descriptor      | Supported/conditional/unverified features, target and parameter schema                                                                         |
| Scripts                    | Approved setup, connectivity/IAM validation, trigger, observe, event config, cancel, cleanup                                                   |
| Config examples            | Redacted target registration and input/output fixtures                                                                                         |
| Deployment                 | Dockerfile, local config, deployment resource/health settings                                                                                  |
| Unit and integration tests | Native mapping, validation, submit and observe paths, Kafka/PostgreSQL integration                                                             |
| Failure tests              | Duplicate/concurrent command, uncertain submit, restart, event loss/order, cancellation, Kafka outage                                          |
| Evidence                   | Actual sanitized commands/results, native ID, lifecycle events, logs, metrics, timing and failures                                             |
| Runbook                    | How to diagnose target auth, stalled observation, UNKNOWN, outbox backlog and safe escalation                                                  |

Tests required for each supported job type, not only one representative row. Distinguish unsupported/not applicable with justification. No fake evidence. Use official API/SDK references and application-owner confirmation; live verification not performed in this standard.

## 15. Shared acceptance suite

| Test                          | Pass condition                                                                                     |
| ----------------------------- | -------------------------------------------------------------------------------------------------- |
| Contract schema               | Valid message accepted; unsupported version, malformed fields, unauthorized tenant/target rejected |
| Happy path                    | Native receipt -> running when observable -> native terminal observation with matching identity    |
| Duplicate command             | No extra logical intent or unsafe duplicate native submission                                      |
| Same attempt/new event        | No second unsafe submission                                                                        |
| Distinct attempts             | Distinct identities only when authorized by core                                                   |
| Delayed/out-of-order evidence | Terminal state not regressed; stale/conflicting evidence audited                                   |
| Uncertain submit              | UNKNOWN or proven safe reconciliation; no blind retry                                              |
| Process crash                 | Durable responsibility survives and recovers                                                       |
| Broker failure                | Outbox survives; stable event ID on replay                                                         |
| Concurrent jobs               | Correct native correlation and no cross-tenant mixing                                              |
| Lost native event             | Recover through supported reconciliation or documented UNKNOWN escalation                          |
| Cancellation                  | Confirm actual terminal outcome, unsupported handled explicitly                                    |
| Metrics                       | Only available values; units/source documented; no fake business success                           |
| Security                      | No cross-tenant target access, no secret logging or arbitrary commands                             |
| Load                          | Bounded memory/worker/connection usage, measured throughput and latency                            |

Core runs the same suite for all teams. Real native POC adds authorized actual job execution, observed native identity, start/terminal evidence and metrics. Mark tests passed, failed, blocked or not applicable; evidence tier separate from implementation readiness. Do not certify production throughput without tests.

## 16. Coordination and integration process

1. Core freezes contract v1 with examples, schema and conformance fixtures. Set up shared Maven artifacts and testkit; publish an owner and version.
2. Each pair selects exact workbook rows, scope, integration strategy, job types, prerequisites and supported capabilities; review with SME.
3. Developer A and B agree the native identity and durable state model before parallel coding. A returns persisted native ref; B consumes that ref. Core owns canonical states.
4. Both integrate early against mock Atlas, not only at final delivery. Cross-review PRs. No unapproved contract changes.
5. At checkpoints: (a) validated input -> simulated submission; (b) running/terminal observation -> common output; (c) real authorized native POC; (d) crash/reconciliation and conformance; (e) integration readiness sign-off.
6. Core integrates all connector services with actual Atlas by replacing mock producer/collector with execution coordinator; use same topic, message/key/schema semantics, target registry, approved credentials. Test each connector end to end then a mixed-technology chain. DAG sees only verified coordinator output.

Weekly or checkpoint dashboard (one row per integration ID): owner pair, supported job type, trigger code, native ID evidence, observation code, common contract tests, real native POC, reconciliation, security approval, status, blocker and next action. No invented deadlines; access and validation may be blockers.

````
```mermaid
flowchart TD
    M[Mock Atlas and fixtures] --> C[Connector conformance]
    C --> N[Approved real native POC]
    N --> F[Failure and security validation]
    F --> R[Release versioned connector image]
    R --> A[Actual Atlas execution coordinator]
    A --> D[Cross platform workflow test]
```
````

## 17. Final definition of done

A connector is integration-ready only when it accepts the agreed command, validates target and permissions, durably handles native submission and identity, emits standardized observations, supports applicable cancellation and reconciliation, passes shared conformance tests, has a reproducible approved native POC or clearly records that validation blocker, and documents exact supported scope. Distinguish simulator-only implementation from validated native integration. Production requires additional security, workload, recovery and operational acceptance. Do not equate research completion or a successful API call with integration readiness.

**Core engineering invariant:** Atlas issues one logical authorized attempt; the connector preserves durable submission responsibility and truthfully reports observed native facts; the central coordinator determines final logical outcome. A connector must never invent success, blindly repeat an uncertain side effect, or independently advance the DAG.