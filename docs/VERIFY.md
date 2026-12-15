# How to verify the OpenShift agent, step by step

Shortcut for levels 3 and 5 without deploying: `scripts/local.sh` (see the README) runs the agent on
this machine against local Kafka, with the simulator or with any kubeconfig context.

Each level proves something the previous one cannot. Levels 1–3 need only Java 21, Maven and Docker;
4–7 need a Kubernetes cluster (a local kind cluster is enough; `oc` and `kubectl` are interchangeable here).
Always pass `--context` so your current context is never changed. Commands run from the repository root.

| Level | Proves | Command | Expect |
| --- | --- | --- | --- |
| 1 Build | the repository builds alone (platform/ + connector) | `mvn -B -ntp -q validate` | no output, exit 0 |
| 2 Unit + component | admission, hardened Job spec, idempotent submit, every status, cancel race, image errors, ledger rules on real PostgreSQL, catalog loading | `mvn -B -ntp verify` | `BUILD SUCCESS`; adapter 9, ledger 2, catalog 2, route 2 tests |
| 3 Agent on the runtime, no cluster | the deployable reacts correctly over Kafka with the UCS simulator | §3 below | 5 scenarios pass |
| 4 Deploy as an agent | the pod runs in the namespace, with only its Role | §4 | pods `Running`, heartbeat `OK` |
| 5 Container jobs on pods | real Jobs: success, exit code, deadline, missing image, apps, cancel, duplicate, rejected commands | §5 | smoke `BUILD SUCCESS` |
| 6 By hand | you send a command and watch the facts and the pod | §6 | lines `SUBMITTING → … → SUCCEEDED` |
| 7 Failure drills | crash of the agent, Kafka outage | §7 | no lost or duplicated evidence, no second Job |

## 3. Agent on the runtime without a cluster

```bash
docker compose -f local/compose.yaml up -d          # Kafka at 127.0.0.1:39192
ATLAS_LANES=local-sim docker compose -f local/compose.yaml run --rm topics
# a PostgreSQL for the ledger, e.g.: docker run -d --name sim-ledger -e POSTGRES_PASSWORD=sim -p 55440:5432 postgres:16-alpine
mvn -B -ntp -q -pl :atlas-openshift-agent -am package -DskipTests
SPRING_PROFILES_ACTIVE=local-simulator ATLAS_SIMULATOR_ENABLED=true ATLAS_LANE=local-sim \
ATLAS_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:39192 ATLAS_DEFINITIONS_FILE=/dev/null \
SPRING_DATASOURCE_URL=jdbc:postgresql://127.0.0.1:55440/postgres SPRING_DATASOURCE_USERNAME=postgres SPRING_DATASOURCE_PASSWORD=sim \
java -jar agent/target/atlas-openshift-agent-0.1.0-SNAPSHOT.jar --server.port=18091 &
mvn -B -ntp -pl :atlas-openshift-integration-tests -am -Datlas.openshift.simulator-smoke=true \
    -Dtest=OpenShiftAgentSimulatorSmokeTest -Dsurefire.failIfNoSpecifiedTests=false test
```
Expect `succeed [SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED]`, `fail […, FAILED]`, `reject [SUBMITTING, FAILED]`,
`uncertain [SUBMITTING, UNKNOWN]`, cancel-before-request `[SUBMITTING, CANCELLED]`, and a duplicate that changes nothing.

## 4. Deploy the agent into a namespace

```bash
CTX=kind-cm-kuber; NODE=cm-kuber-control-plane            # your kind context and node container
docker build -f agent/Dockerfile -t atlas-openshift-agent:local .
apps/build.sh                                              # the 3 example app images
for img in atlas-openshift-agent:local busybox:1.36 postgres:16-alpine \
           localhost/atlas-apps/codebase-health:1 localhost/atlas-apps/host-benchmark:1; do
  docker save "$img" | docker exec -i $NODE ctr -n k8s.io images import -
done
oc --context $CTX apply -k deploy/overlays/local-kind
oc --context $CTX -n atlas-agents rollout status deploy/atlas-openshift-agent
oc --context $CTX -n atlas-agents auth can-i create jobs --as=system:serviceaccount:atlas-agents:atlas-openshift-agent   # yes
oc --context $CTX -n default      auth can-i create jobs --as=system:serviceaccount:atlas-agents:atlas-openshift-agent   # no
```
On OpenShift use `overlays/production` instead: images come from the registry pinned by digest
(`scripts/publish-images.sh`), Kafka is the company cluster over SASL_SSL, the ledger is an existing
PostgreSQL (Secret `atlas-agent-ledger`), and no UID is pinned (the `restricted-v2` SCC assigns one).
See the [README](../README.md#deploy-to-openshift).

## 5. Different container jobs on pods (automated)

```bash
mvn -B -ntp -pl :atlas-openshift-integration-tests -am -Datlas.openshift.smoke=true \
    -Dtest=OpenShiftAgentSmokeTest -Dsurefire.failIfNoSpecifiedTests=false test
oc --context $CTX -n atlas-agents get jobs -L atlas.io/definition
```
The test plays Atlas: 7 registered definitions (busybox success, exit code 7, 8-s deadline, a missing image,
two Python apps, a long sleep it cancels once RUNNING), the same command twice plus a new event for the same
attempt, and 3 commands that must be refused (unknown definition, foreign target, env not allowed). It asserts
the status order, contiguous sequence numbers, one stable Job per attempt, `KUBERNETES_API` evidence, exactly
one `FAILED`/`SUBMISSION_REJECTED` answer per refused command (no Job), and a heartbeat with health `OK`.
(Last green run: before the move to `CONTAINER_JOB`; re-run it after redeploying the agent.)

## 6. By hand

```bash
scripts/watch-observations.sh &                        # facts + heartbeats, live
scripts/send-command.sh hello WHO=me
scripts/send-command.sh exit-code CODE=4
scripts/send-command.sh codebase-health
scripts/send-command.sh rm-rf                          # refused: one FAILED UNKNOWN_DEFINITION fact, no Job
oc --context $CTX -n atlas-agents get jobs,pods -L atlas.io/definition
oc --context $CTX -n atlas-agents logs job/<atlas-…>                         # the app's own output
oc --context $CTX -n atlas-agents get job <atlas-…> -o yaml | grep -A6 annotations   # tenant, jobRun, attempt, key
oc --context $CTX -n atlas-agents exec deploy/atlas-agent-ledger -- \
   psql -U atlas_agent atlas_agent -c "select reason, count(*) from command_quarantine group by 1"
```

## 7. Failure drills

| Drill | Do | Expect |
| --- | --- | --- |
| Agent crash mid-job | `send-command.sh long-sleep SECONDS_TO_SLEEP=120`; when RUNNING: `oc -n atlas-agents delete pod -l app=atlas-openshift-agent`; then `send-command.sh --cancel <jobRunId> <attemptId>` | new heartbeat `instance` and `#1`; the Job keeps running; after the cancel: `#4 CANCELLED`; no second Job |
| Kafka outage | start `long-sleep SECONDS_TO_SLEEP=15`, `docker stop atlas-kafka` while RUNNING, wait 30 s, look at `observation_outbox` (SUCCEEDED `published=f`), `docker start atlas-kafka` | SUCCEEDED delivered after the restart with its original sequence number |
| Redelivery | `send-command.sh` the same JSON twice (or let the smoke do it) | one Job (`409 → adopted` or inbox duplicate), no extra observations |

## Clean up

```bash
oc --context $CTX delete namespace atlas-agents
docker compose -f local/compose.yaml down
```
