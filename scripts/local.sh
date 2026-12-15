#!/usr/bin/env bash
# The OpenShift connector end to end on this machine, driven through local Kafka exactly as Atlas drives it:
#
#   command topic  atlas.execution.command.openshift.<lane>.v1   (Atlas -> connector)
#   observed topic atlas.execution.observed.openshift.<lane>.v1  (connector -> Atlas: facts + heartbeats)
#
#   scripts/local.sh up                         Kafka + both topics per lane + the agent's ledger PostgreSQL
#   scripts/local.sh agent sim                  run the agent with the built-in simulator (no cluster), lane local-sim
#   scripts/local.sh agent cluster CTX NS       run the agent on this machine against a real cluster
#                                               (kubeconfig context CTX, namespace NS), lane local-cluster.
#                                               Job pods run as UID 65534 (plain Kubernetes); on OpenShift pass
#                                               ATLAS_JOB_RUN_AS_USER= (empty) so the SCC assigns one.
#   scripts/local.sh test sim                   Mock Atlas over Kafka: succeed, fail, reject, uncertain, cancel, duplicate
#   scripts/local.sh test cluster               7 container jobs on pods + 3 refusals + cancel (needs `agent cluster`)
#   scripts/local.sh send DEFINITION [K=V ...]  publish one command by hand (lane local-cluster; LANE=local-sim to change)
#   scripts/local.sh watch                      every fact and heartbeat on the observed topic, live
#   scripts/local.sh stop | down                stop the agent | stop the agent, Kafka and the ledger
#
# The agent jar is built on first use (mvn package). Logs: local/.run/agent.log.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RUN="$ROOT/local/.run"; mkdir -p "$RUN"
JAR="$ROOT/agent/target/atlas-openshift-agent-0.1.0-SNAPSHOT.jar"
KAFKA=127.0.0.1:39192
compose() { docker compose -f "$ROOT/local/compose.yaml" ${KIND:+-f "$ROOT/local/compose.kind.yaml"} "$@"; }
say() { printf '\033[1m== %s\033[0m\n' "$*"; }

ledger_db() {  # one database per lane in the local ledger container
  local db="ledger_${1//-/_}"
  docker exec atlas-openshift-ledger psql -U atlas_agent -d atlas_agent -tAc "select 1 from pg_database where datname='$db'" |
    grep -q 1 || docker exec atlas-openshift-ledger psql -U atlas_agent -d atlas_agent -qc "create database $db" >/dev/null
  echo "$db"
}

stop_agent() {
  if [[ -f "$RUN/agent.pid" ]] && kill -0 "$(cat "$RUN/agent.pid")" 2>/dev/null; then
    kill "$(cat "$RUN/agent.pid")"; while kill -0 "$(cat "$RUN/agent.pid")" 2>/dev/null; do sleep 1; done
    echo "agent stopped"
  fi
  rm -f "$RUN/agent.pid"
}

start_agent() {  # $1 lane, then extra env assignments
  local lane=$1; shift
  [[ -f $JAR ]] || { say "building the agent"; (cd "$ROOT" && mvn -q -B -ntp -pl :atlas-openshift-agent -am package -DskipTests); }
  stop_agent
  local db; db=$(ledger_db "$lane")
  say "starting agent: lane $lane"
  env ATLAS_LANE="$lane" ATLAS_KAFKA_BOOTSTRAP_SERVERS=$KAFKA ATLAS_HEARTBEAT_MS=5000 \
      SPRING_DATASOURCE_URL="jdbc:postgresql://127.0.0.1:55440/$db" SPRING_DATASOURCE_USERNAME=atlas_agent \
      SPRING_DATASOURCE_PASSWORD=local-dev-only "$@" \
      nohup java -jar "$JAR" --server.port=18091 > "$RUN/agent.log" 2>&1 &
  echo $! > "$RUN/agent.pid"
  for _ in $(seq 60); do
    grep -q 'Started OpenShiftAgent' "$RUN/agent.log" && { echo "agent running (pid $(cat "$RUN/agent.pid"), log local/.run/agent.log)"; return; }
    kill -0 "$(cat "$RUN/agent.pid")" 2>/dev/null || { tail -20 "$RUN/agent.log"; exit 1; }
    sleep 1
  done
  echo "agent did not start in 60 s; see local/.run/agent.log" >&2; exit 1
}

case ${1:-} in
  up)
    say "local Kafka (127.0.0.1:39192), topics, ledger (127.0.0.1:55440)"
    compose up -d --wait kafka ledger
    compose run --rm topics ;;
  agent)
    case ${2:-} in
      sim) start_agent local-sim SPRING_PROFILES_ACTIVE=local-simulator ATLAS_SIMULATOR_ENABLED=true \
             ATLAS_DEFINITIONS_FILE=/dev/null ATLAS_TENANTS=local,atlas ;;
      cluster)
        CTX=${3:?usage: agent cluster <kube-context> <namespace>}; NS=${4:?usage: agent cluster <kube-context> <namespace>}
        start_agent local-cluster ATLAS_KUBE_CONTEXT="$CTX" ATLAS_NAMESPACE="$NS" ATLAS_TENANTS=local,atlas \
          ATLAS_DEFINITIONS_FILE="$ROOT/catalog/container-jobs.yaml,$ROOT/catalog/smoke-tests.yaml" \
          ATLAS_IMAGE_REGISTRY="${ATLAS_IMAGE_REGISTRY:-localhost}" ATLAS_JOB_RUN_AS_USER="${ATLAS_JOB_RUN_AS_USER-65534}" ;;
      *) echo "usage: agent sim | agent cluster <kube-context> <namespace>" >&2; exit 1 ;;
    esac ;;
  test)
    case ${2:-} in
      sim) (cd "$ROOT" && mvn -B -ntp -pl :atlas-openshift-integration-tests -am -Datlas.openshift.simulator-smoke=true \
              -Datlas.openshift.lane=local-sim -Dtest=OpenShiftAgentSimulatorSmokeTest -Dsurefire.failIfNoSpecifiedTests=false test) ;;
      cluster) (cd "$ROOT" && mvn -B -ntp -pl :atlas-openshift-integration-tests -am -Datlas.openshift.smoke=true \
              -Datlas.openshift.lane=local-cluster -Dtest=OpenShiftAgentSmokeTest -Dsurefire.failIfNoSpecifiedTests=false test) ;;
      *) echo "usage: test sim | test cluster" >&2; exit 1 ;;
    esac ;;
  send) shift; LANE=${LANE:-local-cluster} "$ROOT/scripts/send-command.sh" "$@" ;;
  watch) LANE=${LANE:-local-cluster} "$ROOT/scripts/watch-observations.sh" ;;
  stop) stop_agent ;;
  down) stop_agent; compose down ;;
  *) sed -n '2,19p' "$0"; exit 1 ;;
esac
