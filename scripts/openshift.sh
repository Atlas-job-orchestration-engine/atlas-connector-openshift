#!/usr/bin/env bash
# The connector inside a real OpenShift namespace, end to end (verified on Red Hat Developer Sandbox):
# Kafka + ledger + agent all run in the namespace; Atlas (here: the Mock Atlas smoke test) runs on this
# machine and reaches Kafka through `oc port-forward`. The namespace name is the lane.
#
#   scripts/openshift.sh deploy NS [PORT]   build/import every image in-cluster, deploy Kafka, ledger, agent, topics
#                                           (SKIP_BUILD=1 reuses the images already built; REBUILD=1 rebuilds the jar)
#   scripts/openshift.sh test NS            7 container jobs + 3 refusals + cancel + heartbeat (Mock Atlas over Kafka)
#   scripts/openshift.sh send NS DEF [K=V]  publish one command (runs the producer inside the Kafka pod)
#   scripts/openshift.sh watch NS           every fact and heartbeat on the observed topic, live
#   scripts/openshift.sh status NS          pods, jobs, last agent log lines
#   scripts/openshift.sh down NS            delete everything this script created in the namespace
#
# NS must be the namespace of a kubeconfig context (`oc login` first); the context is found by its namespace
# and passed explicitly to every oc call (the current context is never changed). PORT (default 39492) is the
# local port for the Kafka port-forward; give each namespace its own when using several at once.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RUN="$ROOT/local/.run"; mkdir -p "$RUN"
OVERLAY="$ROOT/deploy/overlays/openshift-sandbox"
JAR="$ROOT/agent/target/atlas-openshift-agent-0.1.0-SNAPSHOT.jar"
say() { printf '\033[1m== %s\033[0m\n' "$*"; }

CMD=${1:-}; NS=${2:-}
[[ -n $CMD && -n $NS ]] || { sed -n "2,16p" "$0"; exit 1; }
CTX=$(oc config view -o jsonpath='{range .contexts[*]}{.name}{"\t"}{.context.namespace}{"\n"}{end}' |
      awk -F'\t' -v ns="$NS" '$2==ns {print $1; exit}')
[[ -n $CTX ]] || { echo "no kubeconfig context with namespace $NS (oc login first)" >&2; exit 1; }
OC=(oc --context "$CTX" -n "$NS")
PORT_FILE="$RUN/openshift-$NS.port"
port() { cat "$PORT_FILE" 2>/dev/null || echo 39492; }
REG="image-registry.openshift-image-registry.svc:5000/$NS"
KEXEC="oc --context $CTX -n $NS exec -i deploy/atlas-kafka --"

binary_build() {  # $1 name:tag  $2 dir with a Dockerfile
  local name=${1%%:*}
  "${OC[@]}" get bc "$name" >/dev/null 2>&1 ||
    "${OC[@]}" new-build --binary --strategy=docker --name="$name" --to="$1" >/dev/null
  "${OC[@]}" start-build "$name" --from-dir="$2" --wait >/dev/null
  echo "built $REG/$1"
}

retry() { for i in 1 2 3; do "$@" && return; echo "retrying ($i)..." >&2; sleep 3; done; return 1; }

port_forward() {  # starts a port-forward to Kafka, sets PF_PID
  "${OC[@]}" port-forward deploy/atlas-kafka "$(port):$(port)" > "$RUN/openshift-$NS.pf.log" 2>&1 &
  PF_PID=$!
  for _ in $(seq 30); do (exec 3<>"/dev/tcp/127.0.0.1/$(port)") 2>/dev/null && return; sleep 1; done
  cat "$RUN/openshift-$NS.pf.log" >&2; exit 1
}

case $CMD in
  deploy)
    echo "${3:-$(port)}" > "$PORT_FILE"
    say "$NS via context $CTX (Kafka port-forward port $(port))"

    say "ledger secret (random password, stored only in the cluster)"
    if [[ -z $(retry "${OC[@]}" get secret atlas-agent-ledger --ignore-not-found -o name) ]]; then
      ( umask 077; f=$(mktemp); trap 'rm -f "$f"' EXIT
        printf 'url=jdbc:postgresql://atlas-agent-ledger:5432/atlas_agent\nusername=atlas_agent\npassword=%s\n' \
          "$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')" > "$f"
        retry "${OC[@]}" create secret generic atlas-agent-ledger --from-env-file="$f" >/dev/null )
      NEW_SECRET=1
    fi

    say "job catalog ConfigMap (images from this namespace's internal registry)"
    cat_dir="$RUN/openshift-$NS-catalog"; rm -rf "$cat_dir"; mkdir -p "$cat_dir"
    for f in container-jobs.yaml smoke-tests.yaml; do
      sed -e "s|{registry}/base/|$REG/|; s|{registry}/atlas-apps/|$REG/|" "$ROOT/catalog/$f" > "$cat_dir/$f"
    done
    "${OC[@]}" create configmap atlas-job-catalog --from-file="$cat_dir" --dry-run=client -o yaml | "${OC[@]}" apply -f - >/dev/null

    if [[ -z ${SKIP_BUILD:-} ]]; then
    say "images: busybox imported, apps + agent built in-cluster (binary builds)"
    "${OC[@]}" import-image busybox:1.36 --from=docker.io/library/busybox:1.36 --confirm >/dev/null
    echo "imported $REG/busybox:1.36"
    binary_build host-benchmark:1 "$ROOT/apps/host-benchmark"
    binary_build run-history-report:1 "$ROOT/apps/run-history-report"
    ctx_dir="$RUN/openshift-build-codebase-health"; rm -rf "$ctx_dir"; mkdir -p "$ctx_dir/apps/codebase-health"
    cp "$ROOT/apps/codebase-health/main.py" "$ctx_dir/apps/codebase-health/"
    cp "$ROOT/apps/codebase-health/Dockerfile" "$ctx_dir/Dockerfile"
    (cd "$ROOT" && tar --exclude=target -cf - adapter/src agent/src platform) | tar -xf - -C "$ctx_dir"
    binary_build codebase-health:1 "$ctx_dir"
    [[ -f $JAR && -z ${REBUILD:-} ]] || (cd "$ROOT" && mvn -q -B -ntp -pl :atlas-openshift-agent -am package -DskipTests)
    agent_dir="$RUN/openshift-build-agent"; rm -rf "$agent_dir"; mkdir -p "$agent_dir"
    cp "$JAR" "$agent_dir/agent.jar"; cp -r "$ROOT/catalog" "$agent_dir/"; cp "$OVERLAY/agent.Dockerfile" "$agent_dir/Dockerfile"
    binary_build atlas-openshift-agent:latest "$agent_dir"
    fi

    say "Kafka, ledger, agent, RBAC, NetworkPolicies"
    oc kustomize "$OVERLAY" | sed -e "s/__NS__/$NS/g; s/__PORT__/$(port)/g" | "${OC[@]}" apply -f - | sed 's/^/  /'
    [[ -z ${NEW_SECRET:-} ]] || retry "${OC[@]}" rollout restart deploy/atlas-agent-ledger >/dev/null  # new password, fresh emptyDir
    retry "${OC[@]}" rollout status deploy/atlas-kafka --timeout=300s
    retry "${OC[@]}" rollout status deploy/atlas-agent-ledger --timeout=300s

    say "topics for lane $NS"
    for d in command observed; do
      retry $KEXEC /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
        --topic "atlas.execution.$d.openshift.$NS.v1" --partitions 3 --replication-factor 1
    done

    retry "${OC[@]}" rollout restart deploy/atlas-openshift-agent >/dev/null   # new image / catalog / topics
    retry "${OC[@]}" rollout status deploy/atlas-openshift-agent --timeout=300s
    retry "${OC[@]}" get pods | cut -c1-120 ;;
  test)
    port_forward; trap 'kill $PF_PID 2>/dev/null' EXIT
    (cd "$ROOT" && mvn -B -ntp -pl :atlas-openshift-integration-tests -am -Datlas.openshift.smoke=true \
       -Datlas.openshift.lane="$NS" -Datlas.kafka="127.0.0.1:$(port)" \
       -Dtest=OpenShiftAgentSmokeTest -Dsurefire.failIfNoSpecifiedTests=false test) ;;
  send) shift 2; LANE=$NS KAFKA_EXEC="$KEXEC" "$ROOT/scripts/send-command.sh" "$@" ;;
  watch) LANE=$NS KAFKA_EXEC="$KEXEC" "$ROOT/scripts/watch-observations.sh" ;;
  status)
    "${OC[@]}" get deploy,pods,jobs 2>&1 | cut -c1-130
    echo; "${OC[@]}" logs deploy/atlas-openshift-agent --tail=15 2>&1 | cut -c1-200 ;;
  down)
    "${OC[@]}" delete jobs -l app.kubernetes.io/managed-by=atlas-openshift-agent --ignore-not-found
    oc kustomize "$OVERLAY" | sed -e "s/__NS__/$NS/g; s/__PORT__/$(port)/g" | "${OC[@]}" delete --ignore-not-found -f -
    for n in atlas-openshift-agent host-benchmark run-history-report codebase-health busybox; do
      "${OC[@]}" delete bc/$n is/$n --ignore-not-found >/dev/null 2>&1 || true
    done
    "${OC[@]}" delete configmap atlas-job-catalog secret atlas-agent-ledger --ignore-not-found ;;
  *) sed -n "2,16p" "$0"; exit 1 ;;
esac
