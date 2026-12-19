---
title: "Atlas OpenShift Connector — Adversarial Architecture & Production-Readiness Audit"
date: 2026-12-18
scope: "atlas-connector-openshift @ main 0c5c920 + uncommitted working tree of 2026-12-18"
---

# Atlas OpenShift Connector — Adversarial Architecture & Production-Readiness Audit

| | |
|---|---|
| **Component** | `atlas-connector-openshift`: per-namespace OpenShift agent + bundled worker runtime (`platform/`) + deploy manifests |
| **Revision reviewed** | `main` @ `0c5c920`, plus the uncommitted working tree of 2026-12-18 (Spotless, refused-pod detection, Job TTL, ephemeral storage, env deny-list, NetworkPolicies in base) |
| **Date** | 2026-12-18 |
| **Method** | Static review of all source, schema, configuration, manifests, tests and docs; `mvn verify` (28 tests pass, 2 smoke tests skipped); `oc kustomize` render of all overlays. **No load, chaos, or live-cluster tests were run for this audit.** |
| **Overall score** | **60 / 100** — significant architectural and operational risks |
| **Verdict** | **NO-GO** for mission-critical financial production at the stated scale. **CONDITIONAL GO** possible for a bounded pilot after Phase 0 (see §24). |
| **Companion files** | `diagrams/*.pdf` (one PDF per diagram, plus PNG), `json/` (findings register, scorecard, diagram sources) |

---

## 1. Executive summary

The connector is a **well-engineered single-lane worker** with several mechanisms that many production systems lack:
- a durable inbox with content fingerprints;
- deterministic Job names with 409 adoption, keyed on the idempotency key;
- a transactional outbox with per-attempt ordering;
- fenced, leased claims (`FOR UPDATE SKIP LOCKED`);
- no hidden client retries of unsafe calls;
- strict JSON parsing;
- catalog-only execution and a hardened pod spec.

The component is honest about uncertainty: it reports `UNKNOWN` instead of guessing.

Three classes of problems nevertheless block approval for a mission-critical financial deployment:

1. **There is no recovery path for uncertainty (correctness, P0).** A submission whose lease expires is closed as `UNKNOWN` without the native lookup the adapter already implements (**F-01**). `UNKNOWN` is a final ledger state, and the `RECONCILE` control action is accepted but never executed (**F-02**). An attempt whose Job *was* created therefore runs **unobserved**. If Atlas retries `UNKNOWN` attempts, the same business job **executes twice**. The trigger is ordinary: any agent restart or deployment during a submit, and the Deployment uses the `Recreate` strategy.
2. **The throughput ceiling is two to three orders of magnitude below the stated workload (scalability, P1).** Dispatch/observation and outbox relay are two single-threaded loops. Each processes **one row per 200 ms tick** (**F-03**), and status comes from per-job polling (**F-04**).
   - The hard ceiling is about **1–1.5 attempts/s (≈ 90–130 k/day) per lane**, with observation latency growing linearly with active jobs.
   - A burst of 100 k commands would take **≈ 7 h** to dispatch and expire after its 5-minute submission deadline.
   - "Millions/day, hundreds of thousands concurrent" is only reachable by sharding over many lanes and clusters, plus a redesign of the loops (**F-22**).
3. **Operational durability is unproven.**
   - The ledger has no retention policy (**F-06**) and no defined RPO/RTO. Non-production overlays run it on `emptyDir` (**F-17**).
   - There is one replica with `Recreate` and no PDB (**F-07**), no statement timeouts (**F-08**), and no metrics (**F-09**).
   - Invalid commands are quarantined silently (**F-05**).
   - Restart, Kafka-outage, multi-instance and load drills have not been performed on OpenShift (**F-18**).

Nothing found indicates **silent data corruption** of acknowledged commands, or **blind duplicate Job creation** for the same attempt. Those guarantees hold. The risks are lost *outcomes*, unbounded *latency*, and duplicate *business* execution triggered from outside the connector by its `UNKNOWN` answers.

**Top five actions:**
1. Reconcile `DISPATCHING` by native lookup (F-01).
2. Implement `RECONCILE` and a non-terminal `UNCERTAIN` state (F-02).
3. Run concurrent workers with batch claims and batch relay, and use watch-based observation (F-03, F-04).
4. Set a retention policy and a durable, backed-up ledger with stated RPO/RTO (F-06, F-17).
5. Add metrics and alerting, then run the restart, Kafka-down and load drills (F-09, F-18).

---

## 2. Overall architecture score

| Assessment | Score / status | Confidence |
|---|---|---|
| **Weighted overall** | **60 / 100** | Moderate (static review, no load data) |
| Architecture design quality | 70 | High |
| Implementation quality | 74 | High |
| Operational readiness | 42 | High |
| Production readiness (stated scale) | 30 | High |
| Evidence coverage | 45 — functional and sandbox evidence exist; no load, chaos, DR or multi-instance evidence | High |

The numeric score does **not** override blockers: F-01, F-02 and F-17 are each sufficient for NO-GO on their own.

---

## 3. Production readiness verdict

**NO-GO** for mission-critical financial production at the stated workload.

A **CONDITIONAL GO** for a bounded pilot (≤ 0.3 attempts/s sustained per lane, ≤ 50 concurrently active Jobs per lane, idempotent jobs only, Atlas does **not** auto-retry `UNKNOWN`) is defensible once Phase 0 is complete and the gates in §24 are evidenced.

---

## 4. Review scope and responsibility boundaries

**In scope (component under review)**
- `agent/`: Spring Boot assembly, configuration and the catalog bundled in the image.
- `adapter/`: Kubernetes Job submission, observation, cancellation and health.
- `platform/worker-runtime`: Kafka listener, ledger (inbox, intent, outbox, quarantine), task loops, heartbeat, Flyway schema.
- `platform/contracts`, `platform/container-jobs`: command/observation contracts, catalog admission, job definitions.
- `deploy/`: RBAC, Deployment, NetworkPolicies, overlays. CI workflow; Dockerfile.

**Owned elsewhere (not penalised, but integration risks recorded)**
- **Atlas coordinator:** scheduling, dependency resolution, retries, workflow state, the system-wide UNKNOWN policy, routing and sharding across lanes. It is unverified here, and HANDBOOK §14 says the real coordinator is not yet integrated.
- **Kafka cluster:** availability, ACLs, retention, replication factor.
- **PostgreSQL for the production ledger:** HA, backups, PITR.
- **OpenShift cluster:** etcd, API server capacity, SCC, OVN NetworkPolicy enforcement.
- **Container images run by jobs:** their idempotency and side effects.

**Intended guarantees, as documented in the HANDBOOK and code comments**
1. Never lose a command once Kafka is acked.
2. Never start an attempt twice.
3. Never lose a fact.
4. Run only registered catalog jobs.
5. Report uncertainty instead of guessing.

---

## 5. Architecture understanding and assumptions

```
Atlas ──(command topic, key tenant:jobRunId)──▶ CommandListener ──tx──▶ ledger: command_inbox + attempt_intent + outbox(COMMAND_ACCEPTED)
                                                                  └─▶ command_quarantine (invalid; no answer)
WorkerTasks.advance  (every 200 ms, 1 row): claim (lease 30 s, fence+1) ─▶ PENDING: submit Job ─▶ SUBMITTED | FAILED | UNKNOWN
                                                                       ─▶ SUBMITTED/RUNNING: GET job + LIST pods (+events) ─▶ state + outbox
WorkerTasks.relay    (every 200 ms, 1 row): oldest unpublished outbox row (per-attempt order) ─▶ Kafka send().get(5 s) ─▶ published_at
WorkerHeartbeat      (every 15 s): counts by state, outbox backlog, quarantine count ─▶ observation topic (best effort)
```

State machine (ledger `attempt_intent.state`):
`PENDING → DISPATCHING → SUBMITTED → RUNNING → {SUCCEEDED | FAILED | TIMED_OUT | CANCELLED | UNKNOWN}`.
There are also short-circuits: `PENDING → FAILED` (refused or deadline expired), `PENDING → CANCELLED`, and `DISPATCHING → UNKNOWN` (lease expired).
Only `PENDING, DISPATCHING, SUBMITTED, RUNNING` can be claimed. Every other state is final.

Assumptions used in this audit:
- **A1.** One agent per namespace (ADR-0001). Each lane has its own command and observation topics and its own ledger database.
- **A2.** Atlas consumes observations idempotently by `eventId` and orders them by `observationSequence`. This is unverified.
- **A3.** Jobs run by the catalog may have external side effects, such as payments, file drops or reports, and are **not** guaranteed idempotent.
- **A4.** Typical command size is about 1.5 KB and typical observation size about 1.2 KB, estimated from the fixtures.

---

## 6. Review methodology

1. I read every main and test source file, the Flyway schema, `application.yaml`, the manifests in all overlays, the CI workflow, the Dockerfile, the HANDBOOK, the ADR and the evidence index.
2. I traced each documented guarantee to the mechanism that implements it, then searched for an interleaving that breaks it: crash points, lease expiry, races, replays, clock skew and outages.
3. I derived capacity bounds from the loop structure. These are formulas with stated assumptions, **not measurements**.
4. I executed `mvn verify` (green) and `oc kustomize` (all overlays render). No cluster, load, chaos or DR tests were run.
5. Every conclusion carries a classification: Confirmed defect, Probable defect, Conditional risk, Trade-off, Improvement, Unverified, Missing evidence or N/A.

---

## 7. Section-wise scorecard

The weights are adjusted for a worker connector: messaging +1, scalability +0, DR −0, and the baseline is otherwise kept. DR is scored provisionally because the ledger DR design is unspecified.

| Dimension | Weight | Score | Weighted | Key evidence | Blocking findings | Confidence / verification |
|---|---:|---:|---:|---|---|---|
| Architectural foundations | 8% | 78 | 6.24 | Clean adapter/runtime split, catalog-only, deterministic naming | — | High / verified (code) |
| Functional correctness & integrity | 14% | 62 | 8.68 | Inbox/fingerprints, 409 adoption are strong; terminal UNKNOWN, no reconcile, cancel races | F-01, F-02, F-11 | High / verified (code) |
| Scalability & capacity | 8% | 40 | 3.20 | 1 row/200 ms loops; polling; single replica | F-03, F-04, F-22 | High (structure) / unmeasured |
| Performance & timing | 7% | 55 | 3.85 | ≥2 s observation latency, linear degradation; mixed clocks | F-03, F-12 | Moderate / unmeasured |
| Concurrency & distributed correctness | 12% | 68 | 8.16 | Fence + lease on writes, SKIP LOCKED, ordered outbox; DISPATCHING expiry unsafe | F-01, F-11, F-12 | High / multi-instance untested |
| Resilience & fault tolerance | 12% | 58 | 6.96 | Kafka/DB outages tolerated; single replica, no timeouts, poison-pill halt | F-07, F-08, F-20 | High / drills not run |
| Data integrity & durability | 9% | 55 | 4.95 | Transactional outbox; no retention; ephemeral ledgers outside prod | F-06, F-17 | High / prod DB unverified |
| Messaging & integrations | 6% | 72 | 4.32 | Correct keys/order, at-least-once; silent quarantine; strict version | F-05, F-13, F-19 | High |
| Security & compliance | 8% | 70 | 5.60 | Hardened pods, RBAC, NetPol; trust = Kafka ACL; namespace co-tenancy | F-14, F-15, F-16 | Moderate / ACLs unverified |
| Observability & operations | 4% | 40 | 1.60 | Health + heartbeat counts only; no metrics/tracing/alerts | F-09 | High |
| Infrastructure & deployment | 3% | 60 | 1.80 | Kustomize overlays, digest pinning in prod; Recreate, no PDB | F-07, F-16 | High |
| Disaster recovery | 4% | 35 (range 25–50) | 1.40 | No RPO/RTO, no backup/restore evidence | F-17 | Low / unverified |
| Testing & QA | 3% | 50 | 1.50 | Good unit + Testcontainers + sandbox E2E; no concurrency/load/chaos | F-18 | High |
| Maintainability & cost | 2% | 78 | 1.56 | Small, readable, documented; formatter now enforced | — | High |
| **Total** | **100%** | | **59.8 ≈ 60** | | | |

---

## 8. Architectural strengths and well-designed mechanisms

These were verified in code. They are the foundation the remediation should keep.

- **S1 Durable inbox before ack:** `CommandListener.receive` acks only after `WorkerLedger.stage` commits (`AckMode.MANUAL_IMMEDIATE`). Redelivery is deduplicated by `(tenant_id, event_id)`, with content fingerprints that detect conflicting reuse.
- **S2 Attempt identity:** `attempt_intent` is unique on `(tenant, jobRun, attempt)` and `(tenant, idempotency_key)`. The fingerprint excludes volatile fields (eventId, occurredAt, correlation and causation).
- **S3 Deterministic native names, plus adoption only on the matching idempotency key:** `AttemptNaming.name`, `OpenShiftJobAdapter.adopt` (`:84`). A second create collides (409) and is adopted only if the annotation matches; otherwise `NAME_COLLISION`.
- **S4 No hidden retries of unsafe calls:** `setRequestRetryBackoffLimit(0)` (`OpenShiftAgent.java:94`). Ambiguous errors trigger a lookup, not a blind retry.
- **S5 Fenced, leased claims:** `claim()` increments `fence`. Every write requires `fence = ? AND lease_until > now()`, so a stale worker's writes are rejected. `SKIP LOCKED` avoids lock convoys.
- **S6 Transactional outbox with per-attempt ordering:** a fact is written in the same transaction as the state change. The relay never sends sequence *n+1* before *n* (`NOT EXISTS earlier unpublished`). The Kafka key `tenant:jobRunId` keeps one run on one partition.
- **S7 Strict parsing:** duplicate keys rejected, scalar coercion off, trailing tokens rejected, 32 KB size cap, timestamps must be text.
- **S8 Catalog-only execution:** commands select a registered definition and may set only allow-listed env names. Values are text, at most 256 characters, with no control characters. Since 2026-12-18 there is also a deny-list of code-loading and proxy variables.
- **S9 Hardened workload:**
  - non-root;
  - no privilege escalation, all capabilities dropped, read-only root filesystem, seccomp RuntimeDefault;
  - no service-account token, no service links;
  - requests equal to limits, including ephemeral storage;
  - `backoffLimit 0`, `activeDeadlineSeconds` and a TTL;
  - a default-deny NetworkPolicy, with the ledger and Kafka reachable only from the agent (now in base).
- **S10 Honest uncertainty:** the adapter returns `UNCERTAIN` or `UNKNOWN` rather than guessing. The weakness is what happens *after* that (F-01, F-02).
- **S11 Refusals are answered:** commands with a valid identity but rejected by admission produce exactly one `SUBMISSION_REJECTED` fact.
- **S12 Least-privilege RBAC** in the namespace only. Production requires digest-pinned images (`ATLAS_REQUIRE_DIGEST=true`).

---

## 9. Summary of findings

| ID | Problem | Severity | Likelihood | Confidence | Priority | Classification |
|---|---|---|---|---|---|---|
| F-01 | Lease-expired submission closed as UNKNOWN without native lookup; created Job runs unobserved | **Critical** | Medium | Confirmed | **P0** | Confirmed defect |
| F-02 | `RECONCILE` accepted but never executed; UNKNOWN is terminal; documented recovery path does not exist | **High** | High | Confirmed | **P0** | Confirmed defect |
| F-03 | Serial 1-row/200 ms dispatch and relay loops cap a lane at ≈1–1.5 attempts/s | **High** | High (at stated scale) | Confirmed (structure) | P1 | Architectural limitation |
| F-04 | Polling-based observation: latency and API calls scale with active Jobs | Medium | High | Confirmed | P1 | Architectural trade-off |
| F-05 | Invalid/conflicting commands quarantined silently; Atlas gets no answer | High | Medium | Confirmed | P1 | Confirmed defect (integration) |
| F-06 | No retention for inbox/intent/outbox/quarantine; heartbeat full scans | Medium → High over time | Very High | Confirmed | P1 | Confirmed defect |
| F-07 | Single replica, `Recreate`, no PDB: each deploy halts the lane and feeds F-01 | Medium | Very High | Confirmed | P1 | Confirmed defect (config) |
| F-08 | No JDBC statement/lock timeouts; a hung query stalls a loop while heartbeat stays OK | Medium | Low | High | P2 | Probable defect |
| F-09 | No metrics, loop-lag signals, tracing or alerts | Medium | — | Confirmed | P2 | Missing capability |
| F-10 | Infrastructure disruptions (drain, preemption, eviction) reported as job FAILED | Medium | Medium | Confirmed | P2 | Conditional risk |
| F-11 | Cancel/complete race and cancel-after-TTL report CANCELLED for executed jobs | Medium | Low | Confirmed | P2 | Confirmed defect |
| F-12 | Mixed clock domains: deadline on JVM clock vs Atlas timestamps; leases on DB clock | Low | Low | Confirmed | P3 | Conditional risk |
| F-13 | `send().get(5 s)` < `delivery.timeout.ms` 15 s → duplicate observation publishes | Low | Medium | Confirmed | P3 | Trade-off (at-least-once) |
| F-14 | Command authenticity and tenant identity rest solely on Kafka ACLs | Medium | Unknown | Moderate | P2 | Conditional risk |
| F-15 | Agent compromise = namespace compromise (Job create ⇒ Secret mount); jobs co-located with ledger Secret | Medium | Low | Confirmed | P2 | Architectural trade-off |
| F-16 | Supply chain: digest pinning optional by flag, sandbox `:latest`, no signature verification, unpinned build images | Medium | Medium | Confirmed | P2 | Improvement / conditional |
| F-17 | Ledger durability and DR undefined; non-prod ledgers on `emptyDir`; no RPO/RTO, backup or restore evidence | **High** | Unknown | Confirmed (gap) | **P0 gate** | Missing evidence |
| F-18 | No concurrency, crash-injection, load, soak, chaos or DR tests; OpenShift drills outstanding | Medium | — | Confirmed | P1 | Missing evidence |
| F-19 | Strict `schemaVersion == 1` → lock-step upgrades; mismatches quarantined silently | Low | Medium | Confirmed | P3 | Trade-off |
| F-20 | Non-`IllegalArgumentException` failures in `stage` retried forever → partition halts | Medium | Low | Confirmed | P2 | Confirmed defect (edge) |
| F-21 | Unschedulable pods give no reason until deadline (TIMED_OUT without cause) | Low | Medium | Confirmed | P3 | Improvement |
| F-22 | Stated platform scale exceeds what one namespace/cluster of Jobs can hold; no sharding in this layer | Informational (High impact) | — | High | P1 (design input) | Unverified assumption |
| R-1…R-5 | Remediated on 2026-12-18 (uncommitted): refused-pod fast-fail, TTL 24 h, ephemeral storage limit, env deny-list, ledger/Kafka NetworkPolicies in base | — | — | Verified by tests/render | — | Remediated (pending commit + cluster test) |

---

## 10. Detailed findings

### Finding F-01 — Lease-expired submission is closed as UNKNOWN without native lookup

- **Category:** Distributed-systems correctness / implementation
- **Affected component:** `platform/worker-runtime` `WorkerLedger.claim`
- **Location:** `WorkerLedger.java:165–173` (DISPATCHING branch); `OpenShiftJobAdapter.adopt` (`:84`), which exists but is not used on this path
- **Severity:** Critical · **Likelihood:** Medium · **Confidence:** Confirmed · **Priority:** P0
- **Risk classification:** Duplicate business execution; lost outcome
- **Evidence:** `claim()` moves `PENDING → DISPATCHING` with a 30 s lease. If a later claim finds `DISPATCHING`, it calls `finish(..., "UNCERTAIN", "UNKNOWN", nativeId = null, ...)` immediately. `UNKNOWN` is not in the claimable state set, so the attempt is never looked at again.

**Problem description.** The submit (Kubernetes `POST`) happens outside any transaction, between `claim()` and `recordSubmission()`. If the process dies, pauses or loses the DB in that window, the Job may already exist. The next claimant does not ask Kubernetes. It declares the attempt `UNKNOWN` with no native ID and abandons it.

**Why this is a problem.** The Job runs to completion with real side effects, while the system of record says `UNKNOWN`, has no `nativeId`, and never reports the result. The HANDBOOK (§8) tells Atlas to "reconcile before retrying", but neither Atlas (unverified) nor this connector (F-02) can reconcile. Any automatic or operator retry creates a **new attempt**, with a new name, which runs the business job **a second time**.

**Root cause.**
- *Symptom:* UNKNOWN outcomes after restarts.
- *Immediate cause:* the DISPATCHING branch finishes without a lookup.
- *Contributing factors:* the `Recreate` strategy (F-07), a fixed 30 s lease, and adapter request timeouts of up to 15 s per call (two calls on the adopt path).
- *Fundamental cause:* the ledger has no **reconciling** state; uncertainty is modelled as final.
- *Responsible decision:* "report uncertainty, never guess" was implemented as "stop".

**Triggering conditions.** An agent restart, OOM kill, node loss, DB failover or long GC pause between the start of `submit()` and the commit of `recordSubmission()`. On every deployment the old pod is killed (`Recreate`), so any submit in flight at that moment hits this path.

**Failure mechanism.** claim (DISPATCHING, lease 30 s) → `POST Job` succeeds → crash before `recordSubmission` → restart → after 30 s, claim sees DISPATCHING → `UNKNOWN (SUBMISSION_LEASE_EXPIRED)` → Job runs and finishes → TTL deletes it after 24 h → outcome lost for good.

**Potential impact.** A financial job executed twice (for example a settlement file or payment batch). Reconciliation breaks between Atlas and the real world, and audit evidence is incomplete. Exposure per incident equals the business value of the job.

**Blast radius.** The attempts in flight at crash time: usually 1 per lane, because the loop is serial. Correlated across lanes when many agents are rolled together.

**Existing mitigation.**
- The deterministic name means a retry of the *same attempt* would adopt the Job instead of duplicating it.
- `adopt()` already does exactly the needed lookup.
- Neither is used on this path. A new attempt from Atlas has a new name, so the name gives no protection.

**Detection and recoverability.** `SUBMISSION_LEASE_EXPIRED` is visible in the evidence; there is no metric or alert. Recovery is manual: find the Job by the `atlas.io/attempt-id` annotation within 24 h. A blind retry introduces duplicates.

**Recommended solution.**
1. In `claim()`, treat `DISPATCHING` as **reconcile-submission**: return the attempt with a `reconcile` flag instead of finishing it.
2. In `WorkerTasks.advance`, call a new `NativeExecutionAdapter.lookup(command)` (the existing `adopt` logic). Map the result:
   - Job found with a matching idempotency key → `SUBMITTED`, with its `nativeId`.
   - Not found, and still before `submissionDeadlineAt` → resubmit. This is safe because the name is deterministic.
   - Not found, and after the deadline → `FAILED (NOT_SUBMITTED)`. This is safe because the Job provably does not exist under its deterministic name. If an admission webhook could rename or delete Jobs, use `UNKNOWN` instead.
   - Lookup error → keep the attempt `DISPATCHING`, retry with backoff, and alert after N tries.
3. Make the lease longer than the worst-case submit path (2 × (connect + request) + DB time). Renew the lease before the native call.

**Alternatives and trade-offs.**
- (a) Write the native name before submitting, then reconcile by name. This is equivalent here, because names are deterministic.
- (b) A two-phase intent with a `SUBMIT_STARTED` marker committed first. Marginal benefit, given deterministic names.
- (c) Leave as is and have Atlas reconcile through the Kubernetes API. This is wrong: it couples Atlas to the cluster and breaks the "Atlas has no cluster credentials" principle.

**Verification plan.**
- Fault-injection test: kill the agent between `create()` and `recordSubmission()` using a Testcontainers Postgres and the fabric8 mock. Assert that the final state is `SUBMITTED`, then the real terminal state, with zero `UNKNOWN`.
- Repeat with a DB outage and with a 40 s pause.
- **Acceptance:** 1,000 randomized crash points produce 0 duplicate Jobs and 0 abandoned Jobs.

**Residual risk.** The API server can be unreachable for longer than the submission deadline, and only `UNKNOWN` is truthful then. That case must be rare, alerted on, and re-reconcilable (F-02).

**Remediation effort:** Small–Medium (≈ 1–2 days plus tests). **Dependencies:** F-02 (non-terminal uncertainty), F-07, F-18.

---

### Finding F-02 — `RECONCILE` accepted but never executed; UNKNOWN is terminal

- **Category:** Functional correctness / integration contract
- **Affected component:** contracts, ledger
- **Location:** `ExecutionCommand.java:42` (accepts `RECONCILE`); `WorkerLedger.stageControl` stores it; `claim()` (`:144–160`) only queries `CANCEL` and only claims active states
- **Severity:** High · **Likelihood:** High (every UNKNOWN) · **Confidence:** Confirmed · **Priority:** P0
- **Risk classification:** Contract violation; unrecoverable uncertainty
- **Evidence:** `grep RECONCILE` finds only the validation line. `control_inbox` rows with `RECONCILE` are never read. States `UNKNOWN` and `FAILED` are never re-claimed.

**Problem description.** The contract advertises a reconcile control and the HANDBOOK relies on reconciliation. The connector stores the request and ignores it. An `UNKNOWN` attempt, whether from F-01 or from a Job missing after its TTL, can never be re-observed, even when the Job still exists.

**Why this is a problem.** Atlas has no supported way to turn `UNKNOWN` into a fact. It must either guess (retry, which risks duplicates, or abandon, which risks a missed execution) or escalate every case to humans. In financial operations, unresolved `UNKNOWN`s become manual breaks.

**Root cause.** The state model lacks a re-entrant uncertainty state, and the control handling was implemented only for `CANCEL`.

**Triggering conditions.** Any `UNKNOWN`: lease expiry (F-01), an ambiguous create error with a failed lookup, a Job replaced or missing (including after the TTL), or an API outage at lookup time.

**Failure mechanism.** UNKNOWN is published → Atlas sends RECONCILE → it is stored → nothing happens → Atlas waits forever or applies its own policy.

**Potential impact.** Missed or duplicate executions, depending on Atlas policy; operational toil; audit gaps.

**Blast radius.** Every attempt that becomes UNKNOWN, across all tenants on the lane.

**Existing mitigation.** None in this component. Evidence strings tell operators what happened.

**Detection and recoverability.** Detectable (UNKNOWN facts). Recovery is manual today.

**Recommended solution.**
- Introduce `UNCERTAIN` as a **claimable** ledger state, with `available_at` backoff of 5 s × 2ⁿ capped at 5 min, and a `reconcile_until` horizon of at least the Job TTL.
- Reconcile by the deterministic name using the idempotency-key annotation. Publish the real state when found. Publish a final `UNKNOWN` only after the horizon expires.
- Implement `RECONCILE` as "make this attempt claimable now and re-observe": allowed from `UNKNOWN`, and also from a terminal state, re-emitting the last fact.
- Document a terminal-UNKNOWN policy jointly with Atlas: do not auto-retry non-idempotent jobs; require human confirmation.

**Alternatives.** Atlas could implement reconciliation by querying the agent through a request/response topic. That is equivalent in effect but more moving parts; prefer the ledger-driven approach.

**Verification plan.**
- Property test over the state machine: no path from `UNKNOWN` loses a Job that exists.
- E2E: delete the agent's ledger row state to UNKNOWN while the Job exists, send RECONCILE, and assert the real terminal fact arrives with the next sequence number.

**Residual risk.** After the TTL, a Job's outcome is gone (24 h default). Persist the outcome evidence in the ledger before the TTL to close this.

**Remediation effort:** Medium (state + migration + tests, ≈ 3–5 days). **Dependencies:** F-01; Atlas contract owners.

---

### Finding F-03 — Serial single-row loops cap throughput at ≈ 1–1.5 attempts/s per lane

- **Category:** Scalability / performance (architectural)
- **Affected component:** `WorkerTasks.advance`, `WorkerTasks.relay`, `WorkerLedger.claim` / `claimOutbound`
- **Location:** `WorkerTasks.java` (`@Scheduled(fixedDelay = 200)`, one `claim()` per tick, `LIMIT 1`); `application.yaml:7` (`task.scheduling.pool.size: 3`)
- **Severity:** High (relative to the stated workload) · **Likelihood:** High at scale · **Confidence:** Confirmed structure; numbers derived, not measured · **Priority:** P1
- **Risk classification:** Capacity collapse; deadline expiry; observation latency
- **Evidence:** each tick claims at most one attempt and makes its native call synchronously. `fixedDelay` adds 200 ms *after* each run. The relay sends one outbox row per tick and waits on `get(5 s)`.

**Problem description and quantification** (assumptions are stated; see §14 for formulas).
- Dispatch/observe loop period ≈ 200 ms + claim tx (2–5 ms) + native call (submit 20–100 ms; observe 2–3 calls, 30–150 ms) + record tx (2–5 ms). That is **≈ 230–360 ms, so ≈ 2.8–4.3 operations/s**.
- Each attempt needs ≥ 1 submit + ≥ 2 observations (RUNNING, terminal), and in practice ⌈duration / poll⌉ observations.
- Relay ≈ 200 ms + send (5–20 ms) ⇒ **≈ 4.5 messages/s**. Each attempt emits 3–4 facts (ACCEPTED, SUBMITTED, [RUNNING], terminal) ⇒ **≈ 1.1–1.5 attempts/s ≈ 95–130 k attempts/day**, a hard ceiling. Beyond it the outbox backlog grows without bound.

**Why this is a problem.** It is about 100× below "millions/day" (≈ 11.6/s on average, with much higher peaks). It also matters long before that: a burst of N commands needs N/4 s just to submit. With the fixture's 5-minute `submissionDeadlineAt`, any burst above ≈ 1,000 commands per lane expires as `FAILED (DEADLINE_EXPIRED)`.

**Root cause.** The loops were designed for correctness first (single claimant, simple fencing), with no concurrency, batching or back-pressure model. The scheduler's `fixedDelay` turns a polling cadence into a throughput limit.

**Triggering conditions.** Sustained load above ≈ 1 attempt/s per lane, bursts above ≈ 1,000 per lane, or long-running jobs inflating the active set (see F-04).

**Failure mechanism.** Arrival > service → intent queue grows → submit latency grows → deadline expiry → mass `FAILED` facts → Atlas retries → more load. This retry amplification is outside the component.

**Potential impact.** Missed SLAs, mass deadline failures, stale status.

**Blast radius.** The whole lane: all tenants on that namespace.

**Existing mitigation.** Commands are durable (no loss). `SKIP LOCKED` and fencing would let multiple workers run safely, but there is only one thread and one replica.

**Detection and recoverability.** Heartbeat counts show growing `PENDING` and outbox backlog; there is no alert. The backlog self-drains at the fixed rate.

**Recommended solution.**
1. **Concurrent workers:** N virtual-thread or bounded-pool workers, each running `claim → act → record`. Claims are already safe for concurrency (fence + `SKIP LOCKED`).
2. **Batch claims:** `LIMIT k`, with one lease per row, k ≈ 50.
3. **Remove `fixedDelay` idling when work exists:** loop while claims return rows, back off only when empty.
4. **Batch relay:** fetch up to k publishable rows (still per-attempt ordered), `send` them all asynchronously, await all, then mark published in one statement. The Kafka producer pipelines them.
5. **Bulkheads:** separate pools for submit, observe and relay, so one slow dependency cannot starve the others.
6. **Back-pressure:** stop consuming commands (`pause()` the listener) when PENDING exceeds a threshold, instead of accepting work that will expire.

Target: ≥ 50 attempts/s per lane on modest hardware (measure; see §23).

**Alternatives.**
- Several replicas per lane: needs F-07 and multi-instance tests. Simple, but coarse.
- Event-driven (LISTEN/NOTIFY) wake-ups: lower latency, more complexity.

**Verification plan.** A load test with the Kubernetes mock API plus real Postgres and Kafka. Measure attempts/s, p50/p99 submit latency and outbox lag at 1×, 5× and 20× target, and a 100 k-command burst. **Acceptance:** sustained target rate with p99 submit latency < 2 s, and zero deadline expiries below capacity.

**Residual risk.** The Kubernetes API server and Job controller then become the bottleneck (F-04, F-22).

**Remediation effort:** Medium (≈ 1–2 weeks including tests). **Dependencies:** F-04, F-08, F-09, F-18.

---

### Finding F-04 — Polling-based observation scales with the active set

- **Category:** Scalability / performance
- **Location:** `OpenShiftJobAdapter.observe` (GET Job + LIST Pods, plus Events when there is no pod); `WorkerLedger.recordObservation` (re-poll every `poll-interval-seconds: 2`)
- **Severity:** Medium · **Likelihood:** High · **Confidence:** Confirmed · **Priority:** P1
- **Risk classification:** Latency; API server load after F-03 is fixed

**Problem.** Every active attempt is re-claimed every ≥ 2 s and costs 2–3 API calls. Today F-03 hides the cost: the serial loop caps API load at ≈ 8–12 req/s. The price is latency: with A active Jobs, each is observed every ≈ max(2 s, A / 4 s). At A = 400 that is about 100 s per observation, so terminal states and timeouts are reported minutes late. Cancellation also waits for the next observation before the Job is deleted.

Once F-03 is parallelized, the load becomes A / 2 × 2.5 ≈ 1.25·A req/s; at A = 5,000 that is ≈ 6,000 req/s from one agent. The API server's priority-and-fairness throttling would then reject calls, which the adapter maps to `NO_CHANGE` ("API unavailable").

**Root cause.** Request/response polling was chosen instead of the Kubernetes watch/informer model.

**Recommended solution.**
- A shared informer (fabric8 `inform()`) on Jobs and Pods, label-selected by `app.kubernetes.io/managed-by=atlas-openshift-agent`, maintaining a local cache.
- Observation reads the cache. Informer events mark the ledger row `available_at = now()` to wake it.
- A slow periodic resync (5 min) stays as a safety net.
- This cuts API calls to O(changes) and latency to under 1 s.

**Alternatives.** Keep polling but use `resourceVersion=0` cached LISTs per namespace (one LIST for all Jobs per tick). Simpler, and O(1) calls per tick.

**Verification.** At 5,000 active mocked Jobs, API calls/s stay below 50 and p99 state-to-fact latency stays below 2 s.

**Residual risk.** Informer memory grows with object count (≈ 5–10 KB per Job + Pod), about 100 MB at 10 k. Size the heap accordingly.

**Effort:** Medium. **Dependencies:** F-03.

---

### Finding F-05 — Invalid or conflicting commands are quarantined silently

- **Category:** Messaging / integration correctness
- **Location:** `CommandListener.java:57–60`; `WorkerLedger.stage` (`CONFLICTING_EVENT_ID`), `stageAttempt` (`CONFLICTING_ATTEMPT_OR_IDEMPOTENCY_KEY`), `stageControl` (`CONTROL_ROUTE_MISMATCH`, `CONFLICTING_CONTROL_ID`), `ExecutionCommand.validate` (contract, route, partition key)
- **Severity:** High · **Likelihood:** Medium · **Confidence:** Confirmed · **Priority:** P1
- **Risk classification:** Missed execution with no signal

**Problem.** Quarantined records are acked, stored with only a digest, and produce **no observation**. The only signal is the `quarantined` counter in the heartbeat. Several quarantine reasons concern commands whose identity *is* valid (tenant, jobRunId, attemptId parse fine), for example `CONFLICTING_ATTEMPT_OR_IDEMPOTENCY_KEY`, wrong route version or wrong `schemaVersion`. Atlas will wait until its own timeout. If Atlas lacks one, the workflow hangs and the job is **never run**.

**Root cause.** "Never answer unauthenticated garbage" was applied to everything, including commands with a parseable identity.

**Recommended solution.**
- Split quarantine into **unanswerable** (identity missing or malformed: keep silent, alert) and **answerable** (identity valid: publish one `SUBMISSION_REJECTED` with the reason).
- Store the full payload (encrypted at rest) with an operator replay tool.
- Alert on quarantine growth greater than 0 within 5 minutes.

**Verification.** For each quarantine reason with a valid identity, exactly one rejection fact. Alert-rule test.

**Residual risk.** Truly malformed records stay unanswerable; Atlas needs a submission timeout regardless (integration requirement).

**Effort:** Small–Medium. **Dependencies:** F-09, F-19.

---

### Finding F-06 — No data retention; heartbeat scans grow without bound

- **Category:** Data architecture / capacity
- **Location:** `V1__worker_ledger.sql` (no purge, no partitioning); `WorkerHeartbeat.beat` (`SELECT state, count(*) FROM attempt_intent GROUP BY state`, `count(*) FROM command_quarantine` every 15 s)
- **Severity:** Medium, becoming High after months · **Likelihood:** Very High · **Confidence:** Confirmed · **Priority:** P1

**Problem and quantification.** Per attempt, using A4: an inbox row (~0.2 KB), an intent row with `command_json` (~1.8 KB), and 3–4 outbox rows with payloads (~1.3 KB each), plus indexes ⇒ **≈ 7–9 KB per attempt**.
- At 0.5 attempts/s (43 k/day) that is ≈ 0.35 GB/day ≈ **130 GB/year**.
- At the F-03 ceiling it is ≈ 1 GB/day.
- The heartbeat's `GROUP BY` is a full scan: after 10 M rows it costs seconds of I/O every 15 s, competing with claims.
- Vacuum and backup windows grow, and so does restore time (RTO, F-17).

**Root cause.** Retention was not designed. The dedup window and the audit retention were never separated.

**Recommended solution.**
- **Dedup window:** keep `command_inbox` and `control_inbox` for at least Kafka retention plus a safety margin (for example 14 days), then purge in batches.
- **Terminal attempts and published outbox:** move to an `attempt_archive` (or export to the audit store) after N days, then delete.
- Partition `observation_outbox` by time.
- Replace heartbeat counts with **maintained counters** or `WHERE state IN (active)` using the partial index.
- Add an index on `state` for the active subset.

**Verification.** A soak test with 50 M synthetic rows: heartbeat query under 50 ms, claim p99 under 10 ms, purge without lock storms.

**Residual risk.** Regulatory retention may require keeping evidence for years. Move it to an audit store, not the hot ledger.

**Effort:** Medium. **Dependencies:** F-17, compliance requirements (missing).

---

### Finding F-07 — Single replica, `Recreate` strategy, no PodDisruptionBudget

- **Category:** Resilience / deployment
- **Location:** `deploy/base/agent.yaml:10–11`
- **Severity:** Medium · **Likelihood:** Very High (every deploy or node drain) · **Confidence:** Confirmed · **Priority:** P1

**Problem.** Every rollout, eviction or node failure stops command intake, dispatch, observation and relay for the lane. In-flight submits hit F-01. With no PDB, voluntary disruptions are unbounded. Running jobs continue, but their facts are delayed, and cancels are not executed during the outage.

**Root cause.** Single-instance operation was assumed (ADR-0001). The ledger's multi-instance safety (fencing) is designed but has not been validated.

**Recommended solution.**
- After F-01 and F-18: 2 replicas with the `RollingUpdate` strategy (maxUnavailable 0, maxSurge 1), a PDB with `minAvailable: 1`, topology spread across zones, and a graceful shutdown that stops claiming, finishes in-flight work and releases leases.
- Validate concurrent claimers with a multi-instance test.
- Kafka partitions are shared through the consumer group, so the topic needs ≥ 2 partitions.

**Verification.** A chaos test that deletes the agent pod every 30 s under load: zero UNKNOWN and zero duplicates, with bounded fact latency.

**Effort:** Small (manifests) plus Medium (tests). **Dependencies:** F-01, F-18.

---

### Finding F-08 — No database statement or lock timeouts; stalls are invisible

- **Location:** `application.yaml` (no `spring.datasource.hikari.*`, no `statement_timeout`, no `lock_timeout`); `stageControl` uses `SELECT … FOR UPDATE` (blocking)
- **Severity:** Medium · **Likelihood:** Low · **Confidence:** High · **Priority:** P2 · **Classification:** Probable defect

**Problem.** A hung query (network black-hole to the DB, lock wait, failover stall) blocks the single `advance` or `relay` thread with no upper bound; TCP keepalive defaults can take hours. The heartbeat runs on another thread and keeps reporting `OK`, while the liveness probe checks only the JVM. The lane silently stops making progress.

**Recommended solution.**
- Set `statement_timeout` (5 s), `lock_timeout` (2 s) and `idle_in_transaction_session_timeout` (30 s) on the role or the JDBC URL. Set Hikari `connectionTimeout` 5 s and `socketTimeout` on the PG driver.
- Add a **progress watchdog**: each loop records its last successful iteration. Liveness/readiness, or a heartbeat `DEGRADED` status, trips when the loop is stale for more than 60 s.

**Verification.** A toxiproxy black-hole on the DB connection: the loop recovers within 10 s and the heartbeat shows DEGRADED.

**Effort:** Small.

---

### Finding F-09 — No metrics, loop-lag signals, tracing or alerts

- **Location:** `application.yaml:51` (`exposure.include: health` only); no Micrometer meters in the runtime; logs are minimal
- **Severity:** Medium · **Confidence:** Confirmed · **Priority:** P2 · **Classification:** Missing capability

**Problem.** Operators cannot see:
- claim rate, submit/observe latency, error rates by code, or API throttling;
- outbox lag (age of the oldest unpublished row) or the oldest PENDING age;
- quarantine rate, lease expiries, `UNKNOWN` rate, or consumer lag.

None of the documented SLOs exist, so incidents are found by Atlas users.

**Recommended solution.**
- Expose `/actuator/prometheus` with meters for the items above.
- Propagate `correlationId` and `traceparent` into MDC and, as an annotation, into the Job.
- Define SLOs: submit p99 < 5 s, fact lag p99 < 10 s, UNKNOWN rate < 0.01 %.
- Write alerts and a runbook per alert (`docs/runbooks/` is currently a stub).

**Effort:** Small–Medium.

---

### Finding F-10 — Infrastructure disruption reported as job failure

- **Location:** `JobSpecFactory` (`backoffLimit 0`, no `podFailurePolicy`); `JobStatusMapper` (FAILED on `BackoffLimitExceeded`)
- **Severity:** Medium · **Likelihood:** Medium (node drains, preemption) · **Confidence:** Confirmed · **Priority:** P2 · **Classification:** Conditional risk

**Problem.** A pod killed by node drain, preemption or eviction fails the Job, and the status reads `FAILED reason=BackoffLimitExceeded`. Since 2026-12-18 the evidence names `pod-reason=Evicted`, but the *status* is still FAILED. A cluster upgrade can fail every running Job at once. If Atlas retries FAILED jobs, a non-idempotent job that had partially run executes again.

**Recommended solution.**
- Add a `podFailurePolicy` rule: `DisruptionTarget` → `FailJob`, with a distinct reason.
- Map it to `FAILED` with evidence `INFRASTRUCTURE_DISRUPTION`, or to a distinct status if the contract allows, so Atlas can apply a different retry policy.
- Do **not** use `Ignore` (pod re-run) unless the job is declared idempotent in the catalog. Add a catalog field `idempotent: true|false`.

**Effort:** Small (+ contract discussion).

---

### Finding F-11 — Cancel races report CANCELLED for jobs that executed

- **Location:** `OpenShiftJobAdapter.observe` (`:134–136` job missing + cancel ⇒ CANCELLED; `:148` delete when not terminal)
- **Severity:** Medium · **Likelihood:** Low · **Confidence:** Confirmed · **Priority:** P2

**Problem.**
1. **TOCTOU:** the Job completes between `GET` and `DELETE`. The result reported is `CANCELLED`, although all side effects happened.
2. **Missing after TTL:** if the agent was down for longer than the TTL and a cancel arrives, `job == null && cancelRequested` ⇒ `CANCELLED`, although the job may have succeeded.
3. **Partial cancellation:** deleting a running pod does not undo side effects already performed. "CANCELLED" here means "stopped", not "did not run".

**Recommended solution.**
- Delete with a precondition (`resourceVersion` from the GET), so a 409 means the Job changed: re-observe.
- After deletion, report `CANCELLED` only if the pod never ran. Otherwise report `CANCELLED` with evidence `stopped after start`, so Atlas can tell the cases apart.
- When the Job is missing and was never observed terminal, report `UNKNOWN (missing; cancel requested)`, not `CANCELLED`.

**Effort:** Small.

---

### Finding F-12 — Mixed clock domains

- **Location:** `WorkerLedger.claim` (`Instant.now()` vs `submissionDeadlineAt`); leases and `available_at` use DB `now()`; facts use JVM time
- **Severity:** Low · **Confidence:** Confirmed · **Priority:** P3 · **Classification:** Conditional risk

**Problem.** The deadline is issued by the Atlas clock and checked against the agent JVM clock. A skew of Δ shifts expiry by Δ. Facts are timestamped on the JVM clock while leases use the DB clock. Nanosecond `Instant` resolution says nothing about accuracy, which is bounded by NTP/chrony (typically ±1–10 ms on a healthy cluster, unbounded on a broken one).

**Recommended solution.**
- Check deadlines against DB `now()`, the same domain as the leases.
- Export clock-offset metrics and alert on |offset| > 500 ms.
- Document that deadlines are second-granular.

**Effort:** Small.

---

### Finding F-13 — Relay timeout shorter than producer delivery timeout

- **Location:** `WorkerTasks.relay` (`get(5, SECONDS)`); `application.yaml:22–23` (`request.timeout.ms 10000`, `delivery.timeout.ms 15000`)
- **Severity:** Low · **Confidence:** Confirmed · **Priority:** P3 · **Classification:** Trade-off

**Problem.** A send that times out at 5 s may still be delivered later. The lease expires after 30 s, the row is re-sent, and the same `eventId` is published twice. This is correct under at-least-once only if Atlas deduplicates by `eventId` (A2, unverified). Ordering is preserved, because the next sequence is blocked until the earlier row is marked published.

**Recommended solution.**
- Wait at least `delivery.timeout.ms` (15 s plus margin).
- Document and contract-test Atlas's dedup by `eventId`.
- Consider Kafka transactions only if the consumer cannot deduplicate.

**Effort:** Small.

---

### Finding F-14 — Command authenticity rests solely on Kafka ACLs

- **Location:** `CatalogAdmission.admit` (tenant self-asserted in the payload); production overlay SASL/SCRAM; sandbox and local PLAINTEXT
- **Severity:** Medium · **Likelihood:** Unknown · **Confidence:** Moderate · **Priority:** P2 · **Classification:** Conditional risk

**Problem.** Any principal with write access to a lane's command topic can run any catalog job, as any allowed tenant, with any allow-listed env values. Nothing binds the producer identity to `tenantId`, and there is no message signature. In a shared Atlas Kafka cluster, an ACL mistake, a leaked credential or an insider equals unauthorized execution.

**Recommended solution.**
- **Minimum:** per-lane topic ACLs that grant write only to the Atlas principal (an IaC check). Use mTLS or SCRAM with rotation.
- **Stronger:** Atlas signs the command (Ed25519 or HMAC over the canonical fingerprint the ledger already computes). The agent verifies it against a key bound to the tenant.
- Log the producer principal into the evidence.

**Verification.** A negative test: a command produced by a non-Atlas principal is rejected.

**Effort:** Small (ACL/IaC) to Medium (signatures).

---

### Finding F-15 — Agent compromise equals namespace compromise

- **Location:** `deploy/base/rbac.yaml` (create Jobs); jobs run in the agent's namespace next to Secret `atlas-agent-ledger`
- **Severity:** Medium · **Likelihood:** Low · **Confidence:** Confirmed (Kubernetes semantics) · **Priority:** P2 · **Classification:** Architectural trade-off

**Problem.** The power to create a Job is the power to create a pod that mounts **any Secret in the namespace**, including the ledger credentials, without `get secrets` RBAC. A compromised agent, or a bug in pod-spec construction, can exfiltrate them. Workloads also share the namespace quota with the agent and ledger.

**Recommended solution.**
- Run jobs in a **separate namespace** from the agent and ledger: the agent gets a Role there; Secrets live in the agent namespace.
- Add an admission policy (ValidatingAdmissionPolicy, OPA Gatekeeper or Kyverno) that allows only pods matching the hardened template: no volumes except the `tmp` emptyDir, no `envFrom`, the approved registry and digest, `automountServiceAccountToken=false`.

**Effort:** Medium.

---

### Finding F-16 — Supply-chain controls are optional or incomplete

- **Location:** `ContainerJobCatalog.load(requireDigest)` (a flag); sandbox overlay `newTag: latest` with `imagePullPolicy: Always`; `agent/Dockerfile` (unpinned `maven:` and `temurin:` tags; `COPY . .`)
- **Severity:** Medium · **Likelihood:** Medium · **Confidence:** Confirmed · **Priority:** P2

**Problem.** Digest pinning is enforced only when `ATLAS_REQUIRE_DIGEST=true`. A misconfigured production overlay silently runs mutable tags. There is no signature or provenance verification (cosign/Sigstore policy), no SBOM, and no dependency vulnerability scan in CI. Base images are mutable tags.

**Recommended solution.**
- Make digest pinning default-on and require an explicit opt-out for local and dev.
- Pin base images by digest; generate an SBOM (CycloneDX) and run a dependency scan (OWASP / Trivy) in CI.
- Enforce signatures with an admission policy (OpenShift `ClusterImagePolicy` or a sigstore policy-controller).

**Effort:** Small–Medium.

---

### Finding F-17 — Ledger durability and DR are undefined

- **Location:** `deploy/overlays/local-kind/ledger-postgres.yaml`, `openshift-sandbox/ledger.yaml` (`emptyDir`); production expects an external DB (HANDBOOK §14 "Must: durable ledger")
- **Severity:** High · **Likelihood:** Unknown · **Confidence:** Confirmed gap · **Priority:** P0 gate · **Classification:** Missing evidence

**Problem.** The ledger *is* the connector's durability: inbox (dedup), intent (state), outbox (unpublished facts). Losing it:
- **loses unpublished facts** (RPO);
- loses dedup memory: a Kafka replay or offset reset re-stages commands. The same attempt is protected by the 409 adoption only while its Job still exists, up to 24 h;
- loses `nativeId` links.

No RPO/RTO, HA topology, backup, PITR or restore drill is specified or evidenced.

**Recommended solution.**
- Managed PostgreSQL with synchronous replication (RPO 0 within a region), PITR, and a quarterly restore drill.
- Document the order of recovery after a restore:
  1. restore the DB to time T;
  2. reset the consumer group to the offsets of T minus margin;
  3. let the inbox dedupe;
  4. run reconcile-all (requires F-02) to re-adopt Jobs.

**Verification.** A DR drill: destroy the ledger under load, restore, and prove no lost facts after reconciliation and no duplicate Jobs.

**Effort:** Medium (mostly operational). **Dependencies:** F-02, F-06.

---

### Finding F-18 — Critical behaviours are untested

- **Evidence:** `WorkerLedgerTest` has 3 tests (single instance). No crash-point, concurrency, load, soak or chaos tests exist. HANDBOOK §14 lists restart and Kafka-down drills on OpenShift and NetworkPolicy enforcement as "Verify" (not done).
- **Severity:** Medium · **Confidence:** Confirmed · **Priority:** P1 · **Classification:** Missing evidence

**Recommended solution.** The test matrix in §23. The minimum gate is crash-point injection, multi-instance claim, Kafka-down, DB failover, a 100 k burst, a 24 h soak, and a NetworkPolicy negative test on OpenShift.

**Effort:** Medium–Large.

---

### Finding F-19 — Strict schema version forces lock-step upgrades

- **Location:** `ExecutionCommand.validate` (`schemaVersion != 1` ⇒ quarantine)
- **Severity:** Low · **Priority:** P3 · **Classification:** Trade-off

**Problem.** A v2 command is quarantined silently (F-05), so Atlas and every agent must upgrade together. Unknown fields are already ignored, which is good for additive change.

**Fix.** Accept a version range `[min, max]`, reject higher versions with an *answered* `UNSUPPORTED_CONTRACT`, and add schema-registry or contract tests across versions.

**Effort:** Small.

---

### Finding F-20 — Poison records can halt a partition indefinitely

- **Location:** `WorkerRuntime.kafkaListenerContainerFactory` (`FixedBackOff(1 s, UNLIMITED)`); `CommandListener` catches only `JsonProcessingException` and `IllegalArgumentException`
- **Severity:** Medium · **Likelihood:** Low · **Confidence:** Confirmed · **Priority:** P2

**Problem.** Unlimited retry is right for transient DB outages. But any deterministic non-IAE failure on a specific record retries forever and blocks every later command on that partition. Examples: `IllegalStateException` from serialization, a `DataIntegrityViolation`, or a Jackson edge case thrown as `IllegalStateException`. The heartbeat has no consumer-lag field, so this is silent.

**Fix.**
- Classify exceptions: transient (SQL transient, connection errors) gets unlimited backoff with jitter.
- Deterministic errors, or anything after N attempts, go to quarantine, with an alert.
- Export consumer lag.

**Effort:** Small.

---

### Finding F-21 — Unschedulable pods report no cause until the deadline

- **Location:** `JobStatusMapper` (no pod-condition `PodScheduled=False` handling)
- **Severity:** Low · **Priority:** P3 · **Classification:** Improvement

**Problem.** Insufficient CPU or memory, or taints, leave the pod `Pending`. The result is `NO_CHANGE` until `activeDeadlineSeconds`, then `TIMED_OUT` without a reason.

**Fix.** Surface `PodScheduled=False` reason and message in the `NO_CHANGE` evidence and in the TIMED_OUT evidence. Optionally fail early after a "schedule grace" period.

**Effort:** Small.

---

### Finding F-22 — Stated platform scale exceeds one namespace of Jobs; sharding lives elsewhere

- **Severity:** Informational (High impact) · **Confidence:** High · **Priority:** P1 design input · **Classification:** Unverified assumption

**Problem.** "Hundreds of thousands concurrently active jobs" as Kubernetes Jobs means hundreds of thousands of pods.
- Upstream scalability thresholds are ≈ 150 k pods per cluster, ≈ 110 pods per node by default, 5 k nodes.
- The Job controller and etcd write rates bound creation to roughly hundreds of Jobs per second per cluster (to be measured).
- A Job per attempt in one namespace also hits ResourceQuota object counts.

This connector serves **one namespace**, so the platform must shard across many lanes and clusters. Lane assignment, balancing and failover between lanes are Atlas's responsibility and are unverified.

**Recommendation.**
- Capacity-plan per lane (target ≤ 50 attempts/s and ≤ 2 k active after F-03/F-04), and per cluster (measure Job create/s and pod churn).
- Define Atlas-side sharding and lane health routing.
- For very short jobs, consider batching several logical jobs per pod (an Indexed Job) or a long-running worker pool. Pod start latency (1–5 s) dominates sub-second jobs.

---

### Remediated on 2026-12-18 (uncommitted; verify on a cluster)

| ID | Item | Evidence |
|---|---|---|
| R-1 | Refused pods (SCC, PodSecurity, LimitRange, webhook) fail at once; quota waits with reason | `JobStatusMapper`, `OpenShiftJobAdapter.events`; 4 new tests |
| R-2 | Job TTL 1 h → 24 h, configurable `ATLAS_JOB_TTL_SECONDS` (600–604800) | `OpenShiftTarget`; test |
| R-3 | Ephemeral-storage request = limit 256 Mi; eviction and OOM named in evidence | `JobSpecFactory`, `JobStatusMapper`; tests |
| R-4 | Callers can never be allowed code-loading, PATH or proxy env names; zero cpu/memory rejected | `ContainerJobDefinition`; tests |
| R-5 | Ledger and Kafka NetworkPolicies moved to base (local-kind ledger now protected) | `deploy/base/network-policy.yaml`; `oc kustomize` |

---

## 11. Root cause analysis

| Fundamental root cause | Related findings | Affected components | Consequences | Recommended foundational fix |
|---|---|---|---|---|
| **RC-1 Uncertainty modelled as terminal**; no reconciliation state machine | F-01, F-02, F-11, F-17 (recovery) | ledger, adapter, contract | Lost outcomes, duplicate business execution, manual breaks | Claimable `UNCERTAIN` state + lookup-based reconciliation + RECONCILE |
| **RC-2 Single-threaded, single-row, poll-driven processing model** | F-03, F-04, F-07, F-21 (latency) | WorkerTasks, adapter, deployment | Hard throughput ceiling, latency growth, deadline expiry, deploy outages | Concurrent bounded workers, batch claim/relay, informer-driven observation, multi-replica |
| **RC-3 Operability not designed in** (no timeouts, metrics, retention, alerts) | F-06, F-08, F-09, F-20, F-05 (signal) | runtime, config, DB | Silent stalls, unbounded growth, late detection | Operability baseline: timeouts, watchdog, metrics/SLOs, retention jobs, error classification |
| **RC-4 Trust delegated to infrastructure without enforcement** | F-14, F-15, F-16 | Kafka ACLs, RBAC, images | Unauthorized execution, secret exposure, supply-chain risk | Signed commands or enforced ACLs, a separate jobs namespace + admission policy, mandatory signed digests |
| **RC-5 Production durability and DR deferred** | F-17, F-06, F-18 | ledger, ops | Unbounded RPO/RTO, unproven recovery | Managed HA Postgres + PITR + drills + documented recovery order |
| **RC-6 Contract leaves Atlas without answers** | F-05, F-19, F-10 | contracts, listener | Hangs, lock-step upgrades, wrong retry decisions | Answer every identifiable command; version ranges; richer failure taxonomy |

**Most dangerous chains.**
- **Chain A (duplicate execution).** Deploy with `Recreate` (F-07), then an in-flight submit is killed, then `UNKNOWN` (F-01), then no reconcile (F-02), then Atlas retries, then a second execution of a non-idempotent job. Every link is individually "reasonable".
- **Chain B (silent lane death).** A DB stall with no timeout (F-08) stops the advance thread, while the heartbeat stays `OK` (F-08, F-09), commands keep being acked into PENDING, and deadlines expire en masse (F-03). Atlas sees an online, healthy agent that fails everything.
- **Chain C (burst collapse).** A 100 k burst: intake at ≈ 200–500 msg/s, dispatch at ≈ 4/s (F-03), 5-minute deadlines expire, mass `FAILED`, an Atlas retry storm, and the outbox backlog (4.5 msg/s) delays even the failures by hours.

---

## 12. Systemic and cross-component risks

- **Atlas ↔ connector:** UNKNOWN policy, dedup by `eventId`, a submission timeout for quarantined commands, retry semantics for FAILED caused by infrastructure. **All unverified on the Atlas side.**
- **Connector ↔ Kafka:** ACLs (F-14); partition count ≥ replicas (F-07); retention ≥ inbox dedup window (F-06); replication factor and `min.insync.replicas` for `acks=all` to mean durable. Unverified.
- **Connector ↔ OpenShift:** the API server's priority and fairness (F-04); Job controller throughput (F-22); OVN NetworkPolicy enforcement (HANDBOOK "Verify"); SCC (R-1).
- **Connector ↔ PostgreSQL:** failover behaviour with no client timeouts (F-08), and DR (F-17).

---

## 13. Concurrency and distributed-systems failure analysis

| Interleaving | Protection | Holds? |
|---|---|---|
| Duplicate command delivery | inbox PK + fingerprint | **Yes** |
| Same attempt, new eventId | intent uniques + equivalent fingerprint | **Yes** |
| Two claimers, same row | `FOR UPDATE SKIP LOCKED` + fence | **Yes** (design; multi-instance untested) |
| Stale worker writes after lease expiry | `fence = ? AND lease_until > now()` | **Yes** for ledger writes; **no** for native side effects (create/delete are not fenced; create is idempotent by name, delete on cancel is benign) |
| Crash between create and record | — | **No** → F-01 |
| Cancel concurrent with completion | — | **No** → F-11 |
| Late cancel vs dispatch | `stageControl` row lock + claim check | **Yes** |
| Outbox ordering per attempt | `NOT EXISTS earlier unpublished` + key | **Yes** |
| Publish then crash before mark | — | Duplicate (at-least-once) → F-13 |
| Clock skew on deadlines | — | Partial → F-12 |
| Kafka rebalance during stage | ack after commit; inbox dedupe | **Yes** |
| Split brain (two agents, one lane) | fencing on ledger | Ledger safe; doubles API load; untested |

Exactly-once boundary: the system is **effectively-once for Job creation per attempt**, via the deterministic name plus idempotency-key adoption, and **at-least-once for facts**. It is **not** exactly-once for business execution across attempts. That depends on F-01/F-02 and on Atlas policy.

---

## 14. Scalability and capacity assessment (derived, not measured)

**Symbols:**
- *t_tick* = 200 ms;
- *t_claim*, *t_rec* ≈ 2–5 ms each;
- *t_sub* ≈ 20–100 ms, *t_obs* ≈ 30–150 ms;
- *P* = 2 s poll interval;
- *λ* = arrival rate, *D* = mean job duration, *A* = λ·D active Jobs (Little's law).

**Dispatch/observe capacity:** *μ_ops* = 1 / (t_tick + t_claim + t_call + t_rec) ≈ **2.8–4.3 ops/s**.

**Required ops:** λ · (1 + D / P_eff), where P_eff = max(P, A / (μ_ops − λ)), the effective observation interval.

**Relay capacity:** *μ_rel* = 1 / (t_tick + t_send) ≈ **4.5 msgs/s**. Requirement 3.5·λ ⇒ **λ_max ≈ 1.3/s ≈ 110 k/day** (hard ceiling).

| Scenario | λ | D | A | Effective observation interval | Outcome |
|---|---|---|---|---|---|
| Light | 0.1/s (8.6 k/day) | 60 s | 6 | 2 s | Healthy |
| Moderate | 0.5/s (43 k/day) | 60 s | 30 | ≈ 9 s | OK, status lag ≈ 9 s |
| Heavy | 1.0/s (86 k/day) | 300 s | 300 | ≈ 100 s | Degraded; relay at 78 % |
| Over | 1.5/s | any | — | ∞ | Relay saturated: facts backlog grows ≈ 0.75 msg/s forever |
| Burst | 100 k at once | — | — | — | Intake ≈ 3–8 min; dispatch ≈ 7 h; ACCEPTED facts ≈ 6 h; 5-minute deadlines ⇒ ≈ 99 % `DEADLINE_EXPIRED` |

**Storage:** ≈ 7–9 KB per attempt ⇒ 0.35 GB/day at 43 k/day (F-06).
**Memory:** the agent limit is 512 Mi with `MaxRAMPercentage=75` (≈ 384 Mi heap), adequate today; F-04 informers need ≈ 100 MB per 10 k objects.
**Kubernetes API (today):** ≤ ≈ 12 req/s per agent (bounded by F-03). After parallelization it becomes 1.25·A req/s without informers.
**Inputs needed for real numbers:** measured p50/p99 of each call on the target cluster; the Kafka cluster config; the Postgres instance class; the real job duration distribution; burst profile; deadline policy.

---

## 15. Performance and timing-precision assessment

- **Command → Job created:** consumer poll (≤ ~100 ms) + stage (ms) + wait for the next tick (0–200 ms) + queue wait (grows with load, F-03) + submit (20–100 ms). Best case ≈ 150–400 ms; unbounded under load.
- **Native change → fact on Kafka:** ≥ P (2 s) + tick + relay (≥ 200 ms). Best ≈ 2.4 s, p99 under moderate load ≈ 10 s+. Not suitable for sub-second status.
- **Deadlines:** `activeDeadlineSeconds` is second-granular, counted from the Job's start (it includes image pull). `submissionDeadlineAt` is checked only when the row is claimed, so actual expiry is late by the queue wait.
- **Resolution vs accuracy:** `Instant` has ns resolution, the JVM clock µs, and `timestamptz` µs. Accuracy is bounded by NTP (ms). Scheduling precision is 200 ms ticks plus queueing. Dispatch latency is tens of ms. Execution start adds pod scheduling and image pull (1–60 s). **No claim of sub-second execution timing is supportable.** Treat timestamps as ordering hints within one source only, and use `observationSequence` for order.
- **GC:** default G1 with ≈ 384 Mi heap; pauses are typically < 50 ms and unlikely to matter at these rates.

---

## 16. Resilience and cascading-failure analysis

| Dependency failure | Behaviour | Assessment |
|---|---|---|
| Kafka down | Commands wait in Kafka; facts queue in outbox; heartbeats lost (agent appears OFFLINE) | Good; relay retries one row every ≈ 5.2 s; no backoff jitter |
| PostgreSQL down | Listener retries forever (partition blocked, no loss); loops throw and retry; heartbeat fails | Good fail-safe; **hangs** if the DB black-holes (F-08) |
| Kubernetes API down/throttled | Submit: ambiguous → lookup → UNCERTAIN (F-01/F-02 risk); observe: NO_CHANGE | Safe for state; feeds UNKNOWN |
| Agent pod killed | Lane halts; in-flight submit → UNKNOWN | F-01, F-07 |
| Recovery storm (long outage ends) | Serial loops naturally rate-limit (≈ 4/s); deadlines expire during the outage → FAILED en masse | No thundering herd, but mass expiry |
| Node drain | Running pods fail → FAILED | F-10 |

No circuit breakers or bulkheads exist. With one thread there is nothing to bulkhead today, but F-03 will need them.

---

## 17. Security and compliance assessment

Strengths are S7–S9 and S12: strict parsing, catalog-only execution, hardened pods, default-deny network, least-privilege RBAC, and production digest pinning. Gaps are F-14, F-15 and F-16. Further gaps:
- **Encryption:** in transit, the production Kafka uses SASL_SSL. The ledger JDBC URL has no `sslmode=verify-full` mandated (unverified). Encryption at rest depends on the managed DB.
- **Secrets:** Kubernetes Secrets have no rotation procedure. The sandbox generates a random password; local-kind uses fixtures (dev only).
- **Audit trail:** observations plus the ledger provide a per-attempt evidence chain, but it is mutable (no WORM or hash chain) and has no retention policy (F-06).
- **Env values** are visible in the Job spec to anyone with Job read access in the namespace. Document "no secrets in env parameters".
- **Compliance:** no specific regulatory requirements were supplied (for example SOX ITGC, DORA, PCI). **No compliance claim is made.** Evidence retention and segregation-of-duties controls (who may change the catalog, which is baked into a digest-pinned image, a good control) need mapping once requirements are known.

---

## 18. Adversarial failure-scenario matrix

| # | Scenario | Protections | Work? | Impact | Detection | Residual |
|---|---|---|---|---|---|---|
| 1 | 100 k jobs eligible at once | durable intake | Intake yes; dispatch no | Mass deadline expiry | Heartbeat counts only | F-03 |
| 2 | Two agents on one lane | fence + SKIP LOCKED | Ledger yes | 2× API load | none | F-07/F-18 |
| 3 | Crash right before/after DB commit in stage | ack-after-commit + inbox | **Yes** | none | — | — |
| 4 | Job create succeeds, response lost | adopt by name + key | **Yes** (in-process); **no** after crash (F-01) | Duplicate risk | Evidence | F-01 |
| 5 | Consumer crash after stage, before ack | inbox dedupe | **Yes** | none | — | — |
| 6 | DB commit ok, Kafka publish fails | outbox | **Yes** | delay | backlog | — |
| 7 | Network partition agent↔DB during lease | fence | Ledger yes; side effects continue | UNKNOWN later | none | F-01/F-08 |
| 8 | Stale worker after lease expiry | fence on writes | **Yes** (writes rejected) | — | — | — |
| 9 | Restart with many in flight | leases expire | Observes resume; submits → UNKNOWN | F-01 | Evidence | F-01 |
| 10 | Dependency recovers after long outage | serial pacing | No herd | Deadline expiries | — | F-03 |
| 11 | Replay of millions of command events | inbox dedupe | Yes, if inbox retained ≥ replay window | Duplicates if purged too early | quarantine? no | F-06 |
| 12 | DB failover at peak | Hikari reconnect | Probably; may hang without timeouts | Stall | none | F-08 |
| 13 | Kube credentials expire | API 401 → UNCERTAIN/NO_CHANGE | Partially | UNKNOWN | health DEGRADED | F-02 |
| 14 | Deploy at max workload | — | No (Recreate) | Halt + UNKNOWN | — | F-07/F-01 |
| 15 | Rebalance during processing | ack after commit | Yes | — | — | — |
| 16 | Clock drift | leases on DB clock | Mostly | Early/late deadline | none | F-12 |
| 17 | Retry storm + DB degradation | none | No | Lane collapse | late | F-03/F-08 |
| 18 | Bad config to all lanes (e.g. catalog) | agent refuses to start on invalid catalog | **Yes** for invalid; **no** for valid-but-wrong | Fleet-wide | — | staged rollout |
| 19 | Healthy-looking but stuck loop | none | **No** | Silent failure | none | F-08/F-09 |
| 20 | Ledger lost | none | **No** | Lost facts, lost dedup | — | F-17 |
| 21 | Node drain during batch window | none | No | Mass FAILED | Evidence | F-10 |

---

## 19. Risk prioritization matrix

| | Low likelihood | Medium | High / Very High |
|---|---|---|---|
| **Critical** | | F-01 | |
| **High** | | F-05 | F-02, F-03, F-17 (unknown) |
| **Medium** | F-08, F-11, F-15, F-20 | F-10, F-16 | F-04, F-06, F-07, F-09, F-18, F-14 (unknown) |
| **Low** | F-12 | F-13, F-19, F-21 | |

---

## 20. Architecture improvement recommendations

1. **Reconciliation-first state machine (RC-1).** `PENDING → DISPATCHING → SUBMITTED → RUNNING → terminal`, with `UNCERTAIN` (claimable, reconciled by lookup, backoff, horizon) and `RECONCILE` re-entry. Persist the terminal evidence before the TTL.
2. **Concurrent, batched, event-driven engine (RC-2).** Bounded worker pools per activity, batch claim/relay, an informer cache for observation, back-pressure on intake.
3. **Operability baseline (RC-3).** Timeouts, watchdog, Prometheus metrics, SLOs, alerts, runbooks, retention jobs, error classification on intake.
4. **Enforced trust (RC-4).** Signed commands or verified ACLs, a separate jobs namespace + admission policy, mandatory signed digests.
5. **Durability and DR (RC-5).** Managed HA Postgres, PITR, a documented recovery order, quarterly drills.
6. **Contract hygiene (RC-6).** Answer every identifiable command, version ranges, a failure taxonomy (application vs infrastructure vs refused).

Diagrams: `diagrams/audit-01-scope-and-trust.pdf`, `diagrams/audit-02-submit-crash-window.pdf`, `diagrams/audit-03-throughput-ceiling.pdf`, `diagrams/audit-04-target-architecture.pdf`.

---

## 21. Recommended architectural changes (target state)

- **Intake:** listener → validate → (answerable rejection | stage) → ack. Pause the listener when PENDING exceeds the high-water mark.
- **Engine:**
  - a submit pool (k workers) claims PENDING in batches;
  - a reconcile pool claims DISPATCHING/UNCERTAIN;
  - observation is driven by informer events that set `available_at = now()`, plus a periodic resync.
- **Relay:** batch fetch of publishable rows → async sends → batch mark.
- **Ops:** watchdog per pool, metrics, retention/archival job, 2 replicas with PDB and RollingUpdate.
- **Isolation:** agent and ledger in namespace *A*; jobs in namespace *B* under an admission policy.

See `diagrams/audit-04-target-architecture.pdf`.

---

## 22. Prioritized remediation roadmap

### Phase 0 — Production blockers

| Item | Findings | Changes | Effort | Acceptance |
|---|---|---|---|---|
| P0-1 Reconcile DISPATCHING by lookup | F-01 | `claim()` + `lookup()` + lease sizing | S–M | 1,000 crash points ⇒ 0 abandoned, 0 duplicates |
| P0-2 UNCERTAIN state + RECONCILE | F-02 | migration V2, claim set, control handling | M | UNKNOWN → real fact after RECONCILE; property tests |
| P0-3 Durable ledger + DR plan | F-17 | managed HA PG, PITR, recovery runbook | M (ops) | Restore drill under load passes |
| P0-4 Atlas policy for UNKNOWN / FAILED-infra | F-01, F-02, F-10 | joint contract doc | S | Signed-off contract |

### Phase 1 — Foundational corrections

| Item | Findings | Effort | Acceptance |
|---|---|---|---|
| P1-1 Concurrent batched engine + back-pressure | F-03 | M | Sustains target rate; p99 submit < 2 s |
| P1-2 Informer-based observation | F-04 | M | ≤ 50 API req/s at 5 k active; p99 fact lag < 2 s |
| P1-3 Answer identifiable quarantines; alert | F-05 | S–M | One rejection fact per case |
| P1-4 Retention/archival + cheap heartbeat | F-06 | M | Soak at 50 M rows within budgets |
| P1-5 Two replicas, RollingUpdate, PDB, graceful shutdown | F-07 | S + tests | Chaos: pod kills ⇒ 0 UNKNOWN |
| P1-6 Test matrix gate | F-18 | M–L | §23 suite green in CI / nightly |

### Phase 2 — Reliability and scalability

P2-1 timeouts + watchdog (F-08); P2-2 intake error classification (F-20); P2-3 podFailurePolicy + taxonomy (F-10); P2-4 cancel preconditions (F-11); P2-5 lane and cluster capacity model, Atlas sharding (F-22).

### Phase 3 — Operational hardening

P3-1 metrics, SLOs, alerts, runbooks, tracing (F-09); P3-2 ACL-as-code / signed commands (F-14); P3-3 separate jobs namespace + admission policy (F-15); P3-4 supply chain: default digest, signatures, SBOM, scans (F-16).

### Phase 4 — Optimization and long-term

P4-1 DB clock for deadlines (F-12); P4-2 relay timeout alignment (F-13); P4-3 version ranges (F-19); P4-4 unschedulable reasons (F-21); P4-5 replace bundled `platform/` with published artifacts (HANDBOOK housekeeping).

---

## 23. Testing and verification strategy

| Level | Test | Proves | Findings |
|---|---|---|---|
| Unit / property | State-machine property tests (jqwik): every path ends in a fact consistent with native state | No lost or illegal transitions | F-01, F-02, F-11 |
| Integration | Crash-point injection (kill at each statement boundary) with Testcontainers PG + fabric8 mock | No abandoned/duplicate Jobs | F-01 |
| Integration | Two runtime instances, one DB, randomized delays | Fencing under concurrency | F-07 |
| Integration | Toxiproxy: DB black-hole, latency, failover; Kafka outage | Timeouts, recovery, no loss | F-08, F-13, F-20 |
| Contract | Atlas consumer dedups by eventId and orders by sequence; rejection facts for each quarantine class | Integration guarantees | F-05, F-13, F-19 |
| Load | Sustained 1×/5×/20× target; 100 k burst | Capacity, latency SLOs | F-03, F-04 |
| Soak | 24–72 h at target with 50 M-row ledger | Storage, vacuum, heartbeat cost | F-06 |
| Chaos (OpenShift) | Pod kill every 30 s, node drain, API throttling | Resilience, F-10 mapping | F-07, F-10 |
| Security | Unauthorized producer; job pod spec escape attempts vs admission policy; NetworkPolicy negative test (egress & ledger) | Isolation | F-14, F-15, R-5 |
| DR | Ledger destroy + PITR restore + consumer reset + reconcile-all | RPO/RTO, recovery order | F-17 |

---

## 24. Production readiness gates

**Mandatory gates (all must be evidenced):**
1. P0-1 … P0-4 complete, with tests in CI.
2. Load test meets the declared per-lane operating limits: p99 submit < 2 s, fact lag p99 < 10 s, zero deadline expiries below the limit.
3. Chaos: agent pod kills and a node drain under load ⇒ 0 abandoned attempts, 0 duplicate Jobs.
4. DR drill passed with the measured RPO/RTO documented.
5. Metrics and alerts live for loop staleness, PENDING age, outbox lag, UNKNOWN rate and quarantine.
6. Kafka ACLs verified (only Atlas writes command topics); NetworkPolicy enforcement verified on OpenShift.
7. The Atlas contract for UNKNOWN, FAILED-infra, eventId dedup and the submission timeout is signed off.

**Unacceptable risks (block any GO):** F-01 open; F-02 open with Atlas auto-retrying UNKNOWN; an ephemeral or unbacked ledger.

**Known operating boundaries (today, derived):** ≤ 1 attempt/s per lane sustained (prefer ≤ 0.3), ≤ 100 active Jobs per lane for status lag under 30 s, bursts ≤ 500 per lane per submission-deadline window.

---

## 25. Missing information and unverified assumptions

- The Atlas coordinator's behaviour: UNKNOWN and FAILED retry policy, dedup, timeouts, lane sharding.
- Production Kafka: ACLs, partitions, replication factor, `min.insync.replicas`, retention.
- The production PostgreSQL design: HA, PITR, TLS, sizing.
- Workload profile: arrival distribution, burst shape, job durations, idempotency of each catalog job.
- Regulatory regime and evidence-retention requirements.
- Target cluster limits: API priority-and-fairness config, Job controller throughput, quotas.
- Measured latencies of Kubernetes API calls on the target clusters.

---

## 26. Residual risks (after full remediation)

- Prolonged API-server unavailability beyond the reconcile horizon still yields a truthful but final `UNKNOWN`. It needs human handling.
- Cancelling a running job cannot undo side effects already performed. "Cancelled" must be read as "stopped".
- Pod start latency (seconds) bounds execution-start precision. A Job per attempt is unsuitable for sub-second or very high-rate micro-jobs.
- Correctness across attempts ultimately depends on Atlas's policy and on job idempotency, which are outside this component.

---

## 27. Final technical assessment

Within its scope, this is a careful, correctness-minded connector:
- the inbox, deterministic naming, the outbox and fencing are sound;
- the code is small and readable;
- the hardening work is above average.

It is **not yet** a component that can be approved for a mission-critical financial platform. The reasons are not sloppiness; it was built and validated as a single-lane, single-thread, functional proof:
1. Its one unsafe window (F-01) and its missing recovery path (F-02) convert routine restarts into lost outcomes, and into duplicate business execution once Atlas retries.
2. Its processing model has a hard ceiling around 10⁵ attempts per day per lane, with latency that degrades linearly.
3. Its durability, observability and recovery are undocumented and unexercised.

All three are fixable without replacing technologies. Kafka, PostgreSQL and Kubernetes Jobs are appropriate. The reconciliation work is small. The engine rework is a few weeks. The operational baseline is standard practice.

**Verdict: NO-GO today; CONDITIONAL GO for a bounded pilot after Phase 0 and gates 1–7.**

---

## Appendix A — Consolidated findings register

| ID | Problem | Component | Severity | Likelihood | Confidence | Priority | Root cause | Impact | Recommended fix | Status |
|---|---|---|---|---|---|---|---|---|---|---|
| F-01 | Lease-expired submit → UNKNOWN without lookup | WorkerLedger | Critical | Medium | Confirmed | P0 | RC-1 | Duplicate execution, lost outcome | Lookup-based reconcile of DISPATCHING | Open |
| F-02 | RECONCILE ignored; UNKNOWN terminal | Ledger/contract | High | High | Confirmed | P0 | RC-1 | Unrecoverable uncertainty | Claimable UNCERTAIN + RECONCILE | Open |
| F-03 | Serial 1-row/200 ms loops | WorkerTasks | High | High | Confirmed | P1 | RC-2 | ≈1.3 attempts/s ceiling; deadline expiry | Concurrent batched engine | Open |
| F-04 | Polling observation | Adapter | Medium | High | Confirmed | P1 | RC-2 | Status lag; API load | Informers / cached LIST | Open |
| F-05 | Silent quarantine | Listener/ledger | High | Medium | Confirmed | P1 | RC-6 | Missed execution | Answer identifiable; alert | Open |
| F-06 | No retention; heartbeat scans | Ledger schema | Medium→High | Very High | Confirmed | P1 | RC-3 | Storage, latency, RTO | Retention, archive, counters | Open |
| F-07 | 1 replica, Recreate, no PDB | Deployment | Medium | Very High | Confirmed | P1 | RC-2 | Lane halts; feeds F-01 | 2 replicas, RollingUpdate, PDB | Open |
| F-08 | No DB timeouts; invisible stall | Config/runtime | Medium | Low | High | P2 | RC-3 | Silent lane death | Timeouts + watchdog | Open |
| F-09 | No metrics/alerts | Runtime | Medium | — | Confirmed | P2 | RC-3 | Late detection | Prometheus, SLOs, alerts | Open |
| F-10 | Infra disruption = FAILED | JobSpec/mapper | Medium | Medium | Confirmed | P2 | RC-6 | Wrong retries | podFailurePolicy + taxonomy | Partly (evidence) |
| F-11 | Cancel races | Adapter | Medium | Low | Confirmed | P2 | RC-1 | Misreported outcome | Preconditions; UNKNOWN when missing | Open |
| F-12 | Mixed clocks | Ledger | Low | Low | Confirmed | P3 | — | Early/late expiry | DB clock | Open |
| F-13 | Relay timeout < delivery timeout | Relay | Low | Medium | Confirmed | P3 | — | Duplicate facts | Align timeouts; contract dedup | Open |
| F-14 | Trust = Kafka ACLs | Admission | Medium | Unknown | Moderate | P2 | RC-4 | Unauthorized execution | ACL-as-code / signatures | Open |
| F-15 | Job create ⇒ secret access | RBAC/namespace | Medium | Low | Confirmed | P2 | RC-4 | Credential exposure | Separate namespace + admission policy | Open |
| F-16 | Supply chain optional | Catalog/CI | Medium | Medium | Confirmed | P2 | RC-4 | Malicious image | Default digest, signatures, SBOM | Open |
| F-17 | Ledger DR undefined | Ops | High | Unknown | Confirmed gap | P0 gate | RC-5 | Lost facts/dedup | HA PG, PITR, drills | Open |
| F-18 | Critical paths untested | Tests | Medium | — | Confirmed | P1 | RC-5 | Unknown behaviour | §23 matrix | Open |
| F-19 | Strict schemaVersion | Contract | Low | Medium | Confirmed | P3 | RC-6 | Lock-step upgrades | Version range, answered | Open |
| F-20 | Poison record halts partition | Listener config | Medium | Low | Confirmed | P2 | RC-3 | Silent lane stall | Exception classification | Open |
| F-21 | Unschedulable without reason | Mapper | Low | Medium | Confirmed | P3 | RC-3 | Opaque timeouts | Surface PodScheduled reason | Open |
| F-22 | Platform scale vs namespace | Platform | Info | — | High | P1 | — | Capacity mismatch | Sharding + capacity model | Open (Atlas) |
| R-1 | Refused pods hang to deadline | Mapper/adapter | — | — | Verified (mock) | — | — | — | Fail fast via events | Remediated (uncommitted) |
| R-2 | 1 h TTL loses outcomes | JobSpec | — | — | Verified | — | — | — | 24 h configurable TTL | Remediated (uncommitted) |
| R-3 | Unbounded ephemeral storage | JobSpec | — | — | Verified | — | — | — | 256 Mi limit + evidence | Remediated (uncommitted) |
| R-4 | Dangerous allowedEnv names | Definition | — | — | Verified | — | — | — | Deny-list | Remediated (uncommitted) |
| R-5 | Ledger open to egress jobs | Deploy | — | — | Verified (render) | — | — | — | Policies in base | Remediated (uncommitted) |

---

## Appendix B — Files in this folder

| Path | What |
|---|---|
| `architecture-audit-2026-12-18.md` / `.pdf` | This report |
| `diagrams/audit-0N-*.pdf` | One PDF per diagram (also `.png`) |
| `diagrams/diagrams.md` | Mermaid versions (render in GitHub / mermaid.live) |
| `json/findings-register.json` | Machine-readable findings register (Appendix A) |
| `json/scorecard.json` | Machine-readable scorecard (§7) |
| `json/audit-0N-*.spec.json` | Diagram specs (re-render with the sketch tool) |
| `json/audit-0N-*.excalidraw` | Editable diagrams (excalidraw.com → Open) |
