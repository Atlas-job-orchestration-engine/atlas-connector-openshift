# Local Kafka runs, 15 Dec 2026 (this repository, standalone)

`scripts/local.sh up`, then:

## A. Simulator (no cluster): `agent sim` + `test sim`
```
30a665a1 [SUBMITTING, UNKNOWN]
4f7b6580 [SUBMITTING, SUBMITTED, RUNNING, FAILED]
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 7.524 s -- in io.atlas.openshift.integration.OpenShiftAgentSimulatorSmokeTest
```

## B. Agent on this machine against kind (Kubernetes 1.35), namespace atlas-agents: `agent cluster kind-cm-kuber atlas-agents` + `test cluster`
```
=== OpenShift agent smoke: lane local-cluster ===
hello (busybox, allowed env)   [SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED]             atlas-agents/atlas-5016a10666a9d4205ae70999/6ab799c8-752f-4e62-8371-59911b1f3740 | job/atlas-agents/atlas-5016a10
exit-code 7                    [SUBMITTING, SUBMITTED, RUNNING, FAILED]                atlas-agents/atlas-652e268c5178f6a94fa577eb/242340c9-c697-48ca-b6e6-5184bd77bbcd | job/atlas-agents/atlas-652e268
deadline 8 s                   [SUBMITTING, SUBMITTED, RUNNING, TIMED_OUT]             atlas-agents/atlas-ab965193ebd4b5ffcbbf455c/ebceb955-dbe4-45ba-b5a1-ce5a2f36b52c | job/atlas-agents/atlas-ab96519
missing image                  [SUBMITTING, SUBMITTED, FAILED]                         atlas-agents/atlas-a218e48bac1b0d0ae83fa890/d684b20f-7828-4e59-bed9-cbe4bf544b6c | job/atlas-agents/atlas-a218e48
codebase-health app            [SUBMITTING, SUBMITTED, SUCCEEDED]                      atlas-agents/atlas-08c0eec964658357a7d11763/4c2c5ff9-4d7c-422e-8aa9-0bd39d95d0d7 | job/atlas-agents/atlas-08c0eec
host-benchmark app             [SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED]             atlas-agents/atlas-06f8e44ea5c2862a9a8f5309/113e0291-ca50-4cea-8254-4d69b66cf553 | job/atlas-agents/atlas-06f8e44
long-sleep then cancel         [SUBMITTING, SUBMITTED, RUNNING, CANCELLED]             atlas-agents/atlas-45a6005483024401e9b7426a/1ac01f66-c885-4ffb-8b08-e5922a840c9b | job/atlas-agents/atlas-45a6005
last heartbeat: health=OK (jobs in atlas-agents readable), beat #10, attemptsByState={"CANCELLED":1,"FAILED":13,"SUCCEEDED":5,"TIMED_OUT":1}
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 45.28 s -- in io.atlas.openshift.integration.OpenShiftAgentSmokeTest
```

Observed topic during B (`scripts/local.sh watch`, first lines; refusals are answered once by the agent):
```
07:22:11  attempt 5dc1f280  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
07:22:11  attempt 8f55c215  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
07:22:11  attempt 55561e65  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
07:22:11  attempt 81fd0fd5  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
07:22:11  attempt bbcac877  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
07:22:11  attempt e8e2309b  #1  FAILED     WORKER_ADMISSION UNKNOWN_DEFINITION
07:22:11  attempt fd29daf2  #1  FAILED     WORKER_ADMISSION ENV_NOT_ALLOWED
07:22:11  attempt 6dc4eff0  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
07:22:11  attempt eaec86a0  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
07:22:11  attempt 5b0f3d29  #1  FAILED     WORKER_ADMISSION UNKNOWN_TARGET_OR_VERSION
07:22:12  attempt 5dc1f280  #2  SUBMITTED  KUBERNETES_API  job/atlas-agents/atlas-5016a10666a9d4205ae70999 uid=6ab799c8-752f-4e62-8371-59911b1f3740 created
07:22:12  attempt 8f55c215  #2  SUBMITTED  KUBERNETES_API  job/atlas-agents/atlas-652e268c5178f6a94fa577eb uid=242340c9-c697-48ca-b6e6-5184bd77bbcd created
```

First attempt of B failed the busybox jobs with `CreateContainerConfigError` ("runAsNonRoot and image will run as root"): plain Kubernetes needs a job UID. `agent cluster` now defaults to 65534; on OpenShift pass `ATLAS_JOB_RUN_AS_USER=` so the SCC assigns one.
