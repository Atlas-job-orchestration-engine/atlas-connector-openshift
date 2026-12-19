#!/usr/bin/env bash
# Throughput of the agent's runtime (ledger + loops + relay), with the simulator instead of a cluster,
# so the number measures the connector itself, not Kubernetes.
#
#   scripts/local.sh up                   once: local Kafka + ledger PostgreSQL
#   scripts/load-test.sh 500              500 commands on a fresh lane and a fresh ledger database
#   JAR=/path/agent.jar scripts/load-test.sh 500     measure another build
#   AGENT_ENV="ATLAS_WORKER_CONCURRENCY=16" scripts/load-test.sh 2000
#   INSTANCES=2 scripts/load-test.sh 5000     two agents on one ledger and one consumer group (replicas)
#   KILL_AFTER=2 scripts/load-test.sh 5000   crash drill: kill -9 the agent 2 s after producing, restart it on
#                                            the same ledger, and require every attempt to finish (none UNKNOWN)
#
# Reports: time until every attempt is final (SUCCEEDED) and every fact is published to Kafka,
# attempts/s, and facts/s. Each attempt makes 4 facts: SUBMITTING, SUBMITTED, RUNNING, SUCCEEDED.
set -euo pipefail
N=${1:-200}
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
JAR=${JAR:-$ROOT/agent/target/atlas-openshift-agent-0.1.0-SNAPSHOT.jar}
LANE="load-$(date +%s)"
DB="ledger_${LANE//-/_}"
TMP=$(mktemp -d)
PORT=${PORT:-18093}
trap 'kill $(cat "$TMP"/pid* 2>/dev/null) 2>/dev/null || true; rm -rf "$TMP"' EXIT
[[ -f $JAR ]] || { echo "no agent jar at $JAR (mvn -pl :atlas-openshift-agent -am package -DskipTests)" >&2; exit 1; }

for direction in command observed; do
  docker exec atlas-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create \
    --topic "atlas.execution.$direction.openshift.$LANE.v1" --partitions 3 --replication-factor 1 >/dev/null
done
docker exec atlas-openshift-ledger psql -U atlas_agent -d atlas_agent -qc "create database $DB" >/dev/null
psql_q() { docker exec atlas-openshift-ledger psql -U atlas_agent -d "$DB" -tAc "$1"; }

start_agent() {
  # shellcheck disable=SC2086
  env ATLAS_LANE="$LANE" ATLAS_TARGET_REF=simulator ATLAS_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:39192 \
      SPRING_PROFILES_ACTIVE=local-simulator ATLAS_SIMULATOR_ENABLED=true ATLAS_DEFINITIONS_FILE=/dev/null \
      ATLAS_TENANTS=local SPRING_DATASOURCE_URL="jdbc:postgresql://127.0.0.1:55440/$DB" \
      SPRING_DATASOURCE_USERNAME=atlas_agent SPRING_DATASOURCE_PASSWORD=local-dev-only ${AGENT_ENV:-} \
      java -jar "$JAR" --server.port="$PORT" >> "$TMP/agent.log" 2>&1 &
  echo $! > "$TMP/pid"
  local started; started=$(grep -c 'Started OpenShiftAgent' "$TMP/agent.log" || true)
  for _ in $(seq 90); do
    (( $(grep -c 'Started OpenShiftAgent' "$TMP/agent.log" || true) > started )) && return; sleep 1
  done
  tail -30 "$TMP/agent.log"; exit 1
}
start_agent
for i in $(seq 2 "${INSTANCES:-1}"); do
  cp "$TMP/pid" "$TMP/pid.$((i - 1))"; PORT=$((PORT + 1)); start_agent
done

python3 - "$N" "$LANE" > "$TMP/commands.txt" <<'EOF'
import json, sys, uuid, datetime
n, lane = int(sys.argv[1]), sys.argv[2]
now = datetime.datetime.now(datetime.timezone.utc)
iso = lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ")
for i in range(n):
    run = f"load-{i}"
    cmd = {"schemaVersion": 1, "eventId": str(uuid.uuid4()), "eventType": "EXECUTION_REQUESTED",
           "occurredAt": iso(now), "tenantId": "local", "applicationId": "mock-atlas",
           "workflowRunId": "load", "nodeId": "load", "jobRunId": run, "attemptId": run + "-a1",
           "attemptNumber": 1, "connectorType": "OPENSHIFT", "jobType": "CONTAINER_JOB",
           "targetRef": "simulator", "targetVersion": 1, "jobDefinitionVersion": 1,
           "idempotencyKey": f"local:{run}:1", "correlationId": "load", "effectivePriority": "STANDARD",
           "submissionDeadlineAt": iso(now + datetime.timedelta(hours=1)),
           "parameters": {"scenario": "succeed"},
           "route": {"workerId": "openshift-" + lane, "routeVersion": 1}}
    print(f"local:{run}|" + json.dumps(cmd, separators=(",", ":")))
EOF

ms() { echo $(( $(date +%s%N) / 1000000 )); }
START=$(ms)
docker exec -i atlas-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic "atlas.execution.command.openshift.$LANE.v1" --property parse.key=true --property 'key.separator=|' \
  < "$TMP/commands.txt"
SENT=$(ms)
if [[ -n ${KILL_AFTER:-} ]]; then
  sleep "$KILL_AFTER"
  echo "crash drill: kill -9 agent at $(psql_q "select count(*) from attempt_intent where state='SUCCEEDED'")/$N final, \
$(psql_q "select count(*) from attempt_intent where state='DISPATCHING'") mid-submit"
  kill -9 "$(cat "$TMP/pid")"; sleep 1
  start_agent
  echo "crash drill: agent restarted on the same ledger"
fi

LIMIT=${LIMIT:-1800}
while :; do
  read -r final published <<< "$(psql_q "select (select count(*) from attempt_intent where state='SUCCEEDED'),
      (select count(*) from observation_outbox where published_at is not null)" | tr '|' ' ')"
  [[ ${final:-0} -ge $N && ${published:-0} -ge $((N * 4)) ]] && break
  if (( ($(ms) - START) / 1000 > LIMIT )); then
    echo "gave up after ${LIMIT}s: $final/$N final, $published/$((N * 4)) facts published" >&2; exit 1
  fi
  sleep 0.5
done
END=$(ms)
python3 -c "
n, sent, total = $N, ($SENT - $START) / 1000, ($END - $START) / 1000
print(f'commands {n}  produced in {sent:.1f}s  all final + published in {total:.1f}s  =>  {n/total:.1f} attempts/s, {4*n/total:.1f} facts/s')"
psql_q "select state, count(*) from attempt_intent group by state" | sed 's/^/  ledger: /'
UNKNOWN=$(psql_q "select count(*) from attempt_intent where state='UNKNOWN'")
echo "  unknown: $UNKNOWN  recovered by lookup: $(psql_q "select count(*) from observation_outbox where payload like '%found by lookup%'")"
echo "  quarantined: $(psql_q 'select count(*) from command_quarantine')  lane: $LANE  db: $DB"
