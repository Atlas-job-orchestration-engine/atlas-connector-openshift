# Real OpenShift, agent inside the namespace: 16 Dec 2026

Red Hat Developer Sandbox: two namespaces on two different clusters, `doomdr-dev` (rm3) and `doomeddr-dev` (rm2).
Kafka, the ledger PostgreSQL and the agent run inside each namespace. Images are built or imported into the internal registry.
Atlas is played by the Mock Atlas smoke test on the laptop, through `oc port-forward` to Kafka. Commands:

```
scripts/openshift.sh deploy doomdr-dev 39492     # and: deploy doomeddr-dev 39592
scripts/openshift.sh test doomdr-dev              # and: test doomeddr-dev
```

## doomdr-dev
```
=== OpenShift agent smoke: lane doomdr-dev ===
hello (busybox, allowed env)   [SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED]             doomdr-dev/atlas-c0c615e57a6b58c9611e1d8c/7945ada8-80b4-4289-a565-753d99c44a24 | job/doomdr-dev/atlas-c0c615e57a6
exit-code 7                    [SUBMITTING, SUBMITTED, RUNNING, FAILED]                doomdr-dev/atlas-f016dd54b6dfe6f11426f9f1/d70e59aa-a90d-4844-a54b-7d59043c6c1e | job/doomdr-dev/atlas-f016dd54b6d
deadline 8 s                   [SUBMITTING, SUBMITTED, RUNNING, TIMED_OUT]             doomdr-dev/atlas-e7b194d01bbbab7d42e2601b/31ee96ed-20d4-49f1-96c0-c0f71047ccf1 | job/doomdr-dev/atlas-e7b194d01bb
missing image                  [SUBMITTING, SUBMITTED, FAILED]                         doomdr-dev/atlas-41c09b9757eb12aba509280b/01f5c238-1c10-4959-bf53-4c6588d09b8d | job/doomdr-dev/atlas-41c09b9757e
codebase-health app            [SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED]             doomdr-dev/atlas-8e9123e8957442cdeb821a77/04c2e054-dea9-4493-a71f-8034e9be2df6 | job/doomdr-dev/atlas-8e9123e8957
host-benchmark app             [SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED]             doomdr-dev/atlas-8aadbd6970bcd90d24117319/222f730a-1684-49e7-ac04-5211c0854ed1 | job/doomdr-dev/atlas-8aadbd6970b
long-sleep then cancel         [SUBMITTING, SUBMITTED, RUNNING, CANCELLED]             doomdr-dev/atlas-6567e88becd1d95f35fffbe9/09b5d5dd-b88a-4cc1-b074-7d4f7dfb645d | job/doomdr-dev/atlas-6567e88becd
last heartbeat: health=OK (jobs in doomdr-dev readable), beat #28, attemptsByState={"CANCELLED":1,"FAILED":5,"SUCCEEDED":3,"TIMED_OUT":1}
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 47.99 s -- in io.atlas.openshift.integration.OpenShiftAgentSmokeTest
```

## doomeddr-dev
```
=== OpenShift agent smoke: lane doomeddr-dev ===
hello (busybox, allowed env)   [SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED]             doomeddr-dev/atlas-d074ff2cd17353c1d6237263/b630d7d4-b11c-41a7-8886-8fbe92fd1cb7 | job/doomeddr-dev/atlas-d074ff2
exit-code 7                    [SUBMITTING, SUBMITTED, RUNNING, FAILED]                doomeddr-dev/atlas-1527c3235ca3e11ebc27e07a/50b34488-a7cb-4b3f-bfc9-c03b78d07136 | job/doomeddr-dev/atlas-1527c32
deadline 8 s                   [SUBMITTING, SUBMITTED, RUNNING, TIMED_OUT]             doomeddr-dev/atlas-a473d95071dead363b3a8568/4d0971dd-4886-4e63-a5a3-0da4ff70e044 | job/doomeddr-dev/atlas-a473d95
missing image                  [SUBMITTING, SUBMITTED, FAILED]                         doomeddr-dev/atlas-492de100b9fd18c5cdfc6d15/18b96511-1d13-4acb-a18d-bdc3653b90b0 | job/doomeddr-dev/atlas-492de10
codebase-health app            [SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED]             doomeddr-dev/atlas-846fbd036a9fd0bc8765f291/c1e0bd7d-6d75-4571-ba91-743f243409eb | job/doomeddr-dev/atlas-846fbd0
host-benchmark app             [SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED]             doomeddr-dev/atlas-25b9002249724573169bb393/a6b85bd6-556d-4b44-b73c-ca976e694e25 | job/doomeddr-dev/atlas-25b9002
long-sleep then cancel         [SUBMITTING, SUBMITTED, RUNNING, CANCELLED]             doomeddr-dev/atlas-85a2b1ff590c1dae7729c91e/a976f148-23bb-4488-affe-b0f2f92bd508 | job/doomeddr-dev/atlas-85a2b1f
last heartbeat: health=OK (jobs in doomeddr-dev readable), beat #24, attemptsByState={"CANCELLED":1,"FAILED":5,"SUCCEEDED":3,"TIMED_OUT":1}
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 46.64 s -- in io.atlas.openshift.integration.OpenShiftAgentSmokeTest
```

## What OpenShift applied

| | doomdr-dev | doomeddr-dev |
| --- | --- | --- |
| SCC on job pods and agent pod | `restricted-v2` | `restricted-v2` |
| UID (assigned from the namespace range; the agent pins none) | 1013540000 | 1003680000 |

## Observed topic, doomdr-dev (first lines of `scripts/openshift.sh watch doomdr-dev`)
```
04:13:09  attempt c076a7ee  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
04:13:09  attempt de0a4681  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
04:13:09  attempt c076a7ee  #2  SUBMITTED  KUBERNETES_API  job/doomdr-dev/atlas-c0c615e57a6b58c9611e1d8c uid=7945ada8-80b4-4289-a565-753d99c44a24 created
04:13:09  attempt c1b72254  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
04:13:09  attempt de0a4681  #2  SUBMITTED  KUBERNETES_API  job/doomdr-dev/atlas-f016dd54b6dfe6f11426f9f1 uid=d70e59aa-a90d-4844-a54b-7d59043c6c1e created
04:13:09  attempt 6cd95689  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
04:13:09  attempt c1b72254  #2  SUBMITTED  KUBERNETES_API  job/doomdr-dev/atlas-e7b194d01bbbab7d42e2601b uid=31ee96ed-20d4-49f1-96c0-c0f71047ccf1 created
04:13:10  attempt 8ebd168a  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
04:13:10  attempt 6cd95689  #2  SUBMITTED  KUBERNETES_API  job/doomdr-dev/atlas-41c09b9757eb12aba509280b uid=01f5c238-1c10-4959-bf53-4c6588d09b8d created
04:13:10  attempt 78edc838  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
04:13:10  attempt 8ebd168a  #2  SUBMITTED  KUBERNETES_API  job/doomdr-dev/atlas-8e9123e8957442cdeb821a77 uid=04c2e054-dea9-4493-a71f-8034e9be2df6 created
04:13:10  attempt 36bbd101  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
```

## One command by hand: `scripts/openshift.sh send doomeddr-dev hello WHO=kaarthik`
```
04:15:25  attempt 25d7e432  #1  SUBMITTING WORKER_LEDGER   COMMAND_PERSISTED
04:15:25  attempt 25d7e432  #2  SUBMITTED  KUBERNETES_API  job/doomeddr-dev/atlas-f31b4ea788fe8c47e6363738 uid=237fdc2a-40ee-4ac7-ab2a-97495884f781 created
04:15:28  attempt 25d7e432  #3  RUNNING    KUBERNETES_API  job/doomeddr-dev/atlas-f31b4ea788fe8c47e6363738 pod=atlas-f31b4ea788fe8c47e6363738-nkj86
04:15:35  attempt 25d7e432  #4  SUCCEEDED  KUBERNETES_API  job/doomeddr-dev/atlas-f31b4ea788fe8c47e6363738 exit=0 durationMs=9000
```

## Problems found on the way

- `openssl` is missing on the laptop, so the first run created the ledger secret with an empty password. The password now comes from `/dev/urandom`.
- Port 39292 was already used by another local Kafka, and the test reached that broker instead ("topic not present"). The default port is now 39492.
- The sandbox API answered `Unauthorized` intermittently as the login tokens expired. After a fresh `oc login` everything passed. Cluster calls in the script now retry.
- The sandbox idles deployments overnight, which loses the Kafka emptyDir. Re-running `deploy` (with `SKIP_BUILD=1`) recreates the topics.

**Not covered here:**
- NetworkPolicy enforcement on job pods (no catalog job tries a forbidden connection).
- One shared Atlas Kafka for both clusters (each namespace has its own broker here).
- SASL_SSL.
