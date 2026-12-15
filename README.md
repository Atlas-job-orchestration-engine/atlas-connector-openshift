# Atlas OpenShift connector

Runs Atlas jobs on OpenShift / Kubernetes. One **agent per namespace** runs *inside* the cluster. It reads
its Kafka command topic, starts the job as a Kubernetes **Job**, watches it, and reports every fact back
on its observation topic. Atlas never holds cluster credentials or needs a network path into the
cluster: the agent only connects out (Kafka, its ledger database, the Kubernetes API).

```
 Atlas ──► atlas.execution.command.openshift.<lane>.v1 ──► AGENT ──► Kubernetes Job ──► pod
   ▲                                                         │  watches Job + Pod
   └──── atlas.execution.observed.openshift.<lane>.v1 ◄──────┘  facts (SUBMITTING … SUCCEEDED) + heartbeats
```

## The three parts

| Part | Where | What it does |
| --- | --- | --- |
| **1. Trigger: from Kafka** | [`platform/worker-runtime`](platform/worker-runtime) (`CommandListener`, `WorkerLedger`) + [`agent`](agent) | Consumes the lane's command topic. Each command is stored in the agent's ledger (`command_inbox`, `attempt_intent`) **before** anything runs, so a duplicate is ignored and a crash loses nothing. Admission ([`CatalogAdmission`](platform/container-jobs)) accepts only registered definitions from [`catalog/`](catalog) with allowed env; a refused command is answered once with `FAILED SUBMISSION_REJECTED <reason>` |
| **2. Connector: the platform call** | [`adapter`](adapter) (`OpenShiftJobAdapter`, `JobSpecFactory`) | Creates a hardened Kubernetes Job named `atlas-<sha256(tenant:jobRun:attempt)[0:24]>`. A redelivered command gets 409 and the agent adopts its own Job. Non-root, read-only root filesystem, all capabilities dropped, requests = limits, no service-account token, deadline, image from the catalog only |
| **3. Observation: facts back** | [`adapter`](adapter) (`JobStatusMapper`, `observe`) + worker-runtime outbox + `WorkerHeartbeat` | Every ~2 s the agent reads Job + Pod status and maps it to `SUBMITTED → RUNNING → SUCCEEDED / FAILED / TIMED_OUT / CANCELLED` (or `UNKNOWN`). Each fact carries a sequence number and `KUBERNETES_API` evidence (`job/<ns>/<name> exit=7`). Facts go through the agent's outbox to the observed topic, so a Kafka outage delays them but loses none. A heartbeat every 15 s reports health and attempts by state |

**How it works, with diagrams:** [docs/FLOW.md](docs/FLOW.md) · **What changed from the previous layout:** [CHANGES.md](CHANGES.md)

Contract: [`platform/contracts`](platform/contracts) (`execution-requested`, `execution-control-requested`,
`execution-observed` v1 JSON Schemas). Topic and identity rules: [docs/route-inventory.md](docs/route-inventory.md).

## Run it locally (local Kafka, no Atlas needed)

Java 21, Maven 3.9+, Docker. `scripts/local.sh` does everything:

```bash
mvn -B -ntp verify                             # 23 unit/component tests (the 2 smokes are opt-in)
scripts/local.sh up                            # Kafka 127.0.0.1:39192 + both topics per lane + ledger PostgreSQL

# A. without a cluster (simulated platform)
scripts/local.sh agent sim
scripts/local.sh test sim                      # Mock Atlas: succeed, fail, reject, uncertain, cancel, duplicate

# B. against a real cluster (any kubeconfig context: kind, OpenShift sandbox, ...)
scripts/local.sh agent cluster <kube-context> <namespace>     # OpenShift: add ATLAS_JOB_RUN_AS_USER= (empty)
scripts/local.sh test cluster                  # 7 container jobs on pods, 3 refusals, cancel, heartbeat
scripts/local.sh watch                         # terminal 2: every fact + heartbeat on the observed topic
scripts/local.sh send hello WHO=me             # one command by hand

scripts/local.sh down
```
With B, the job images must be pullable by the cluster. On kind, load them into the node
(`apps/build.sh`, then `docker save … | docker exec -i <node> ctr -n k8s.io images import -`; see
[docs/VERIFY.md](docs/VERIFY.md)). On OpenShift, publish them (below).

## Deploy to OpenShift

```bash
REGISTRY=ghcr.io/atlas-job-orchestration-engine scripts/publish-images.sh   # agent + job images, pinned by digest
# edit deploy/overlays/production/kustomization.yaml: namespace, agent image digest, Kafka bootstrap
oc -n <ns> create secret generic atlas-agent-ledger --from-literal=url=jdbc:postgresql://… --from-literal=username=… --from-literal=password=…
oc -n <ns> create secret generic atlas-agent-kafka  --from-literal=sasl-jaas-config='org.apache.kafka.common.security.scram.ScramLoginModule required username="…" password="…";'
oc -n <ns> create secret docker-registry atlas-registry-pull --docker-server=ghcr.io --docker-username=… --docker-password=<read:packages token>
oc --context <ctx> apply -k deploy/overlays/production
```
`deploy/base`: ServiceAccount + Role (Jobs, Pods, logs, in this namespace only), the agent Deployment
(no pinned UID, so `restricted-v2` admits it), and NetworkPolicies (job pods get no network unless their
definition says `network: true`). `deploy/overlays/local-kind`: the same, in a kind cluster.

## Repository

| Path | What |
| --- | --- |
| `adapter/` | The OpenShift/Kubernetes calls (fabric8). 9 tests against the fabric8 mock API server |
| `agent/` | The deployable Spring Boot service: worker runtime + adapter + catalog admission. Dockerfile |
| `platform/` | The connector-neutral Kafka worker runtime this connector runs on: `contracts`, `worker-runtime`, `container-jobs`, `testkit` (Mock Atlas). Carried here so this repo builds alone; to be replaced by published `atlas-platform` artifacts once that runtime accepts connectors other than AWS |
| `catalog/` | Registered container jobs (`container-jobs.yaml`: 4 templates + 3 apps; `smoke-tests.yaml`) |
| `apps/` | Source of the 3 example app images |
| `integration-tests/` | `OpenShiftAgentSimulatorSmokeTest` (no cluster), `OpenShiftAgentSmokeTest` (real cluster) |
| `local/` | Local Kafka + topics + ledger (`compose.yaml`; `compose.kind.yaml` joins kind's network) |
| `deploy/` | Kustomize base + overlays `production`, `local-kind` |
| `scripts/` | `local.sh`, `send-command.sh`, `watch-observations.sh`, `publish-images.sh` |
| `docs/` | [VERIFY](docs/VERIFY.md), [ADR 0001](docs/adr/0001-agent-per-namespace.md), [route inventory](docs/route-inventory.md), [runbook](docs/runbooks/README.md), [evidence](docs/evidence/README.md) ([latest local run](docs/evidence/local-kafka-2026-12-15.md)), diagrams, [explainer PDF](docs/atlas-openshift-agent.pdf) |

## Status

- **Verified locally (15 Dec 2026):**
  - `mvn verify`: 23 tests pass.
  - Simulator scenarios over local Kafka: 5 of 5.
  - Agent on this machine against a kind cluster (Kubernetes 1.35) through local Kafka: all 7 container
    jobs with the expected outcomes, 3 refusals each answered once, cancel, heartbeat OK.
- **Not yet:**
  - A real OpenShift cluster (the `restricted-v2` SCC and NetworkPolicy enforcement must be checked there;
    kind does not enforce NetworkPolicy).
  - Images published to ghcr.io.
  - Kafka SASL_SSL against a company cluster.
- The PDF and diagrams were drawn when this connector lived in the `new_atlas` workspace; their file paths
  refer to that layout.
