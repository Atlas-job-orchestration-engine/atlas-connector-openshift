#!/usr/bin/env bash
# Follow everything an agent reports: EXECUTION_OBSERVED (one line per fact) and CONNECTOR_HEARTBEAT.
#   scripts/watch-observations.sh            (Ctrl-C to stop; FROM_BEGINNING=1 to replay the topic)
set -euo pipefail
LANE=${LANE:-local-cluster}; KAFKA=${KAFKA_CONTAINER:-atlas-kafka}
${KAFKA_EXEC:-docker exec "$KAFKA"} /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic "atlas.execution.observed.openshift.${LANE}.v1" ${FROM_BEGINNING:+--from-beginning} 2>/dev/null |
python3 -u "$(dirname "$0")/format-observations.py"
