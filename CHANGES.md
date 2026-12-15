# What changed: previous layout → this repository

## Previous
The OpenShift connector lived inside the `new_atlas` workspace, one big Maven reactor. Inside it, the connector code
was at `connectors/openshift/{adapter,agent,integration-tests,deploy,scripts,docs}`, and the shared runtime was at
`connector-platform/{contracts,worker-runtime,container-jobs,testkit}`. Next to them sat `build-parent/`, `catalog/`,
the AWS and Docker connectors, and the coordinator. The example app images were in another repo
(`atlas-backend/examples/atlas-apps`).

## Current
This repository holds only the OpenShift connector plus the runtime pieces it needs, so it builds,
tests and ships on its own (`mvn verify` with nothing else checked out).

## 1. Layout

| Previous (`new_atlas/…`) | Current | Changed? |
| --- | --- | --- |
| `connectors/openshift/adapter` | `adapter/` | only the pom (parent path, groupId) |
| `connectors/openshift/agent` | `agent/` | pom; Dockerfile paths; `AgentCatalogTest` reads `../catalog` |
| `connectors/openshift/integration-tests` | `integration-tests/` | only the pom |
| `connectors/openshift/deploy` | `deploy/` | production kustomization: comment + registry |
| `connectors/openshift/scripts` | `scripts/` | default lane `local-cluster`; **new** `local.sh`, `publish-images.sh` |
| `connectors/openshift/docs` | `docs/` | VERIFY paths; **new** `FLOW.md`, 2 new diagrams, new evidence |
| `connector-platform/contracts` | `platform/contracts` | only the pom |
| `connector-platform/worker-runtime` | `platform/worker-runtime` | only the pom |
| `connector-platform/container-jobs` | `platform/container-jobs` | pom; registry in one doc comment |
| `connector-platform/testkit` | `platform/testkit` | only the pom |
| `build-parent/` | `build-parent/` | groupId / artifactId |
| `catalog/*.yaml` | `catalog/*.yaml` | `registry:` value |
| `atlas-backend/examples/atlas-apps` | `apps/` | `build.sh` paths; `codebase-health/Dockerfile` copy paths; README |
| AWS + Docker connectors, coordinator, `scripts/check-boundaries.py` | not here | stay in their own repos |
| `connectors/openshift/compose` (Kafka for kind) | `local/compose.yaml` (+ `compose.kind.yaml`) | rewritten: Kafka, topics per lane, ledger |

**No Java logic changed.** Every `.java` file is identical to the previous one, apart from one doc comment and the
catalog path in a test. The Java packages are the same (`io.atlas.platform.*`, `io.atlas.openshift.*`).

## 2. Build coordinates

| | Previous | Current | Why |
| --- | --- | --- | --- |
| Maven groupId | `io.atlas.platform` | `io.atlas.connector.openshift` | stops a local `atlas-platform` build from overwriting the same artifacts in `~/.m2` |
| Parent artifact | `atlas-platform-parent` | `atlas-openshift-parent` | same reason |
| Reactor | `new_atlas` root pom (21 modules) | `atlas-connector-openshift-reactor` (8 modules) | stands alone |

## 3. Images and registry

| | Previous | Current |
| --- | --- | --- |
| Catalog / publish registry | `ghcr.io/kaarthik-07` | `ghcr.io/atlas-job-orchestration-engine` (ghcr.io names must be lowercase) |
| Agent image label `org.opencontainers.image.source` | `github.com/Kaarthik-07/atlas` | `github.com/Atlas-job-orchestration-engine/atlas-connector-openshift` |
| Docker build | `docker build -f connectors/openshift/agent/Dockerfile .` | `docker build -f agent/Dockerfile .` |
| `publish-images.sh` | all connectors | OpenShift agent + 3 app images only |

## 4. Local testing (new)

| | Previous | Current |
| --- | --- | --- |
| How to try it | kind cluster + agent deployed in it + Kafka compose + manual `send-command.sh` | `scripts/local.sh up / agent sim / agent cluster CTX NS / test sim / test cluster / watch / send / down` |
| Without a cluster | only the JUnit simulator test | `agent sim` + `test sim` over real local Kafka |
| Where the agent runs | a pod in kind | a jar on your machine (port 18091) against any kube context. In-cluster deploy is unchanged |
| Topics | created by hand | created by the `topics` service for lanes `local-sim local-cluster` |
| Ledger | Postgres pod in kind | Postgres container `127.0.0.1:55440`, one database per lane |
| Job UID | taken from the deploy overlay | `local.sh agent cluster` sets 65534 (plain Kubernetes requires a non-root UID). Pass `ATLAS_JOB_RUN_AS_USER=` on OpenShift so the SCC picks one |
| CI | the `new_atlas` workflow | `.github/workflows/ci.yml`: `mvn verify`, simulator smoke over local Kafka, agent image build |

## 5. Compared with the org's `atlas-platform` repository

`atlas-platform` shares an older starting point with `new_atlas`. Its runtime cannot run this connector yet:
- `ExecutionCommand.validate` accepts only connector type `AWS`.
- It has no catalog admission (`CommandAdmission`), heartbeat, health probe or `container-jobs`.

That is why `platform/` is carried here. Once `atlas-platform` publishes a runtime with these features, `platform/` can be
deleted and replaced by those artifacts. The connector code (`adapter`, `agent`) does not need to change.

## 6. Verified after the move (15 Dec 2026)

- `mvn -B verify`: 23 tests pass, 2 opt-in smokes skipped.
- `local.sh test sim`: 5 of 5 scenarios pass.
- `local.sh test cluster` on kind (Kubernetes 1.35):
  - all 7 container jobs give the expected outcome;
  - 3 refusals, each answered once;
  - cancel works and the heartbeat is OK.

See [docs/evidence/local-kafka-2026-12-15.md](docs/evidence/local-kafka-2026-12-15.md).

**Not yet verified:** a real OpenShift cluster, ghcr.io pushes, SASL_SSL Kafka.

How it all works, with diagrams: [docs/FLOW.md](docs/FLOW.md).
