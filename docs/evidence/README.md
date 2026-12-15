# OpenShift agent evidence (sanitised)

## 14 Dec 2026 — local kind cluster (Kubernetes v1.35.0, containerd 2.2), Kafka 3.9.2, PostgreSQL 16

Environment: agent image `atlas-openshift-agent:local` deployed with `deploy/` into namespace `atlas-agents`
(Pod Security `restricted`); Kafka in Docker on the `kind` network; Mock Atlas (testkit) on the host.
OpenShift itself (rm2/rm3) not available: logins expired.

| Check | Result |
| --- | --- |
| `scripts/check-boundaries.py` | 16 modules, 2 families: ok; a planted `import io.atlas.aws…` in the OpenShift adapter was detected (exit 1) |
| `mvn -B -ntp clean verify` | BUILD SUCCESS: adapter 9, ledger 2 (Testcontainers PostgreSQL), catalog 2, route 2, pinned attempt 1, simulator 2; 3 smoke tests skipped by default |
| AWS regression after the shared changes | `connectors/aws` Compose stack rebuilt (Glue + Batch images) and `run-smoke.sh`: BUILD SUCCESS |
| Simulator profile over Kafka | succeed / fail / reject / uncertain / cancel-before-request as expected, duplicate harmless |
| In-cluster smoke (`OpenShiftAgentSmokeTest`) | BUILD SUCCESS in 45 s, table below |
| Agent crash while RUNNING | new instance resumed from the ledger; Job untouched; cancel after restart → CANCELLED (#4); no second Job |
| Kafka stopped 30 s while RUNNING | SUCCEEDED held in the outbox (`published=f`), delivered as #4 after restart |
| Agent RBAC (`auth can-i --as=…:atlas-openshift-agent`) | `atlas-agents`: create/delete jobs **yes**, get secrets **no**, create pods **no**; `default`, `kube-system`: everything **no** |
| NetworkPolicy `atlas-jobs-no-network` | **not enforced on this kind cluster** (a pod with the job label reached Kafka). Re-check on OpenShift (OVN-Kubernetes enforces NetworkPolicy) |

| Job (definition) | Observations | Evidence (last) |
| --- | --- | --- |
| hello (busybox, env WHO) | SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED | `exit=0 durationMs=7000` |
| exit-code CODE=7 | SUBMITTING, SUBMITTED, FAILED | `exit=7 reason=BackoffLimitExceeded` |
| deadline (8 s) | SUBMITTING, SUBMITTED, RUNNING, TIMED_OUT | `deadline exceeded` |
| missing-image | SUBMITTING, SUBMITTED, FAILED | `ErrImageNeverPull` (stuck Job deleted) |
| codebase-health (Python app) | SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED | `exit=0 durationMs=3000` |
| host-benchmark (Python app) | SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED | `exit=0 durationMs=7000` |
| long-sleep, cancelled when RUNNING | SUBMITTING, SUBMITTED, RUNNING, CANCELLED | `deleted on cancel` |
| hello sent twice + new eventId | one Job, one sequence | — |
| unknown definition / foreign target / env not allowed | none (quarantined) | — |

Heartbeat: `health=OK (jobs in atlas-agents readable)`, attempts by state, outbox backlog 0.

Bug found and fixed during the run: the first catalog loader went through Spring configuration, which resolved
the shell text `${CODE:-3}` as a property placeholder (`exit -3` → exit 2). The catalog is now read as plain
YAML; `AgentCatalogTest` pins it.
