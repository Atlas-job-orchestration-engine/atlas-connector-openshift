# OpenShift route inventory

All routes use `connectorType=OPENSHIFT`, job type `CONTAINER_JOB` (shared with the Docker agent), `routeVersion=1`, partition key `tenantId:jobRunId`.

| Lane (= target) | Namespace | Worker | Command topic | Observation topic | Consumer group | Status |
| --- | --- | --- | --- | --- | --- | --- |
| `kind-atlas-agents` | `atlas-agents` (local kind) | `openshift-kind-atlas-agents` | `atlas.execution.command.openshift.kind-atlas-agents.v1` | `atlas.execution.observed.openshift.kind-atlas-agents.v1` | `atlas-worker-openshift-kind-atlas-agents-v1` | local verification |

Add a lane: create its topic pair (`ATLAS_LANES="a b" docker compose … up topics` locally), deploy the
manifests into that namespace with `ATLAS_LANE` set, review its catalog ConfigMap. No code change.
