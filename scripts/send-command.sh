#!/usr/bin/env bash
# Publish one EXECUTION_REQUESTED (or CANCEL) to an agent's command topic, exactly as Atlas would.
#   scripts/send-command.sh hello WHO=me          -> prints the attemptId and jobRunId
#   scripts/send-command.sh --cancel <jobRunId> <attemptId>
# Env: LANE (default local-cluster), KAFKA_CONTAINER (default atlas-kafka), TENANT (default local).
set -euo pipefail
LANE=${LANE:-local-cluster}; KAFKA=${KAFKA_CONTAINER:-atlas-kafka}; TENANT=${TENANT:-local}
TOPIC="atlas.execution.command.openshift.${LANE}.v1"
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
uuid() { cat /proc/sys/kernel/random/uuid; }
common() {  # $1 jobRunId $2 attemptId
  printf '"schemaVersion":1,"occurredAt":"%s","tenantId":"%s","applicationId":"manual","workflowRunId":"manual","nodeId":"manual","jobRunId":"%s","attemptId":"%s","connectorType":"OPENSHIFT","jobType":"CONTAINER_JOB","targetRef":"%s","targetVersion":1,"correlationId":"%s","route":{"workerId":"openshift-%s","routeVersion":1}' \
    "$(now)" "$TENANT" "$1" "$2" "$LANE" "$1" "$LANE"
}
if [[ "${1:-}" == "--cancel" ]]; then
  run=$2; attempt=$3
  body="{$(common "$run" "$attempt"),\"eventId\":\"$(uuid)\",\"eventType\":\"EXECUTION_CONTROL_REQUESTED\",\"controlAction\":\"CANCEL\",\"controlRequestId\":\"$(uuid)\"}"
else
  definition=${1:?usage: send-command.sh <definition> [NAME=value ...]}; shift
  env=""; for kv in "$@"; do env+="${env:+,}\"${kv%%=*}\":\"${kv#*=}\""; done
  params="{\"definition\":\"$definition\"${env:+,\"env\":{$env}}}"
  run=$(uuid); attempt=$(uuid)
  deadline=$(date -u -d '+5 minutes' +%Y-%m-%dT%H:%M:%SZ)
  body="{$(common "$run" "$attempt"),\"eventId\":\"$(uuid)\",\"eventType\":\"EXECUTION_REQUESTED\",\"attemptNumber\":1,\"jobDefinitionVersion\":1,\"idempotencyKey\":\"$TENANT:$run:1\",\"effectivePriority\":\"STANDARD\",\"submissionDeadlineAt\":\"$deadline\",\"parameters\":$params}"
fi
printf '%s:%s|%s\n' "$TENANT" "$run" "$body" | ${KAFKA_EXEC:-docker exec -i "$KAFKA"} /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC" --property parse.key=true --property 'key.separator=|' 2>/dev/null
echo "sent to $TOPIC  jobRunId=$run  attemptId=$attempt"
