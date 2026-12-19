#!/usr/bin/env bash
# Run the agent OUTSIDE OpenShift (for example on EC2 in the same VPC as the Atlas Kafka), while its Jobs
# still run in an OpenShift namespace. Produces everything deploy/ec2/compose.yaml needs in deploy/ec2/secrets/.
#
#   scripts/remote-agent.sh prepare NAMESPACE
#       (after `oc login`) applies deploy/overlays/remote-agent to NAMESPACE (ServiceAccount + namespace-only
#       Role, job NetworkPolicies, long-lived ServiceAccount token), imports/builds the job images into the
#       namespace's internal registry, and writes secrets/kubeconfig (that token, this namespace only) and
#       secrets/catalog/*.yaml (the reviewed catalog pointing at those images).
#   scripts/remote-agent.sh kafka-env USERNAME
#       asks for the Kafka password (not echoed) and writes secrets/kafka.env (SASL/SCRAM, mode 600).
#   scripts/remote-agent.sh check
#       shows what is in secrets/ and whether the token can read Jobs in the namespace.
#
# Options (environment): OUT=dir (default deploy/ec2/secrets), CTX=kube-context (default: the context whose
# namespace is NAMESPACE), SKIP_IMAGES=1 (images already there), INCLUDE_SMOKE=1 (also the smoke-test jobs),
# REGISTRY=... (job image registry; default the namespace's internal registry), SERVER=https://... (API URL as
# seen from where the agent runs; default the current one).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT=${OUT:-$ROOT/deploy/ec2/secrets}
CMD=${1:-}
say() { printf '\033[1m== %s\033[0m\n' "$*"; }
umask 077
mkdir -p "$OUT"

case $CMD in
  prepare)
    NS=${2:?usage: prepare NAMESPACE}
    CTX=${CTX:-$(oc config view -o jsonpath='{range .contexts[*]}{.name}{"\t"}{.context.namespace}{"\n"}{end}' |
          awk -F'\t' -v ns="$NS" '$2==ns {print $1; exit}')}
    [[ -n $CTX ]] || { echo "no kube context with namespace $NS: oc login, then oc project $NS (or set CTX)" >&2; exit 1; }
    OC=(oc --context "$CTX" -n "$NS")
    REG=${REGISTRY:-image-registry.openshift-image-registry.svc:5000/$NS}

    say "RBAC, NetworkPolicies, ServiceAccount token in $NS (context $CTX)"
    oc kustomize "$ROOT/deploy/overlays/remote-agent" | "${OC[@]}" apply -f - | sed 's/^/  /'

    if [[ -z ${SKIP_IMAGES:-} ]]; then
      say "job images into $REG (busybox imported; apps built in the cluster)"
      "${OC[@]}" import-image busybox:1.36 --from=docker.io/library/busybox:1.36 --confirm >/dev/null
      for app in host-benchmark run-history-report; do
        "${OC[@]}" get bc "$app" >/dev/null 2>&1 || "${OC[@]}" new-build --binary --strategy=docker --name="$app" --to="$app:1" >/dev/null
        "${OC[@]}" start-build "$app" --from-dir="$ROOT/apps/$app" --wait >/dev/null; echo "  built $REG/$app:1"
      done
      ctx_dir=$(mktemp -d); trap 'rm -rf "$ctx_dir"' EXIT
      mkdir -p "$ctx_dir/apps/codebase-health"
      cp "$ROOT/apps/codebase-health/main.py" "$ctx_dir/apps/codebase-health/"
      cp "$ROOT/apps/codebase-health/Dockerfile" "$ctx_dir/Dockerfile"
      (cd "$ROOT" && tar --exclude=target -cf - adapter/src agent/src platform) | tar -xf - -C "$ctx_dir"
      "${OC[@]}" get bc codebase-health >/dev/null 2>&1 ||
        "${OC[@]}" new-build --binary --strategy=docker --name=codebase-health --to=codebase-health:1 >/dev/null
      "${OC[@]}" start-build codebase-health --from-dir="$ctx_dir" --wait >/dev/null; echo "  built $REG/codebase-health:1"
    fi

    if [[ ! -s $OUT/ledger.env ]]; then
      say "ledger password (random, only in $OUT/ledger.env)"
      pw=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
      printf 'POSTGRES_PASSWORD=%s\nSPRING_DATASOURCE_PASSWORD=%s\n' "$pw" "$pw" > "$OUT/ledger.env"
      chmod 600 "$OUT/ledger.env"
    fi

    say "catalog for $REG"
    rm -rf "$OUT/catalog"; mkdir -p "$OUT/catalog"
    files=(container-jobs.yaml); [[ -z ${INCLUDE_SMOKE:-} ]] || files+=(smoke-tests.yaml)
    for f in "${files[@]}"; do
      sed -e "s|{registry}/base/|$REG/|; s|{registry}/atlas-apps/|$REG/|" "$ROOT/catalog/$f" > "$OUT/catalog/$f"
    done
    ls "$OUT/catalog" | sed 's/^/  /'

    say "kubeconfig (ServiceAccount token, namespace $NS only)"
    for _ in $(seq 30); do
      TOKEN=$("${OC[@]}" get secret atlas-openshift-agent-token -o jsonpath='{.data.token}' 2>/dev/null | base64 -d || true)
      [[ -n $TOKEN ]] && break; sleep 1
    done
    [[ -n ${TOKEN:-} ]] || { echo "the token Secret was not filled in; this cluster may not allow it" >&2; exit 1; }
    CA=$("${OC[@]}" get secret atlas-openshift-agent-token -o jsonpath='{.data.ca\.crt}')
    API=${SERVER:-$(oc --context "$CTX" whoami --show-server)}
    # A public OpenShift API presents a publicly trusted certificate: then the cluster CA is not needed.
    cat > "$OUT/kubeconfig" <<KUBE
apiVersion: v1
kind: Config
clusters:
  - name: openshift
    cluster:
      server: $API
$( [[ -n ${PUBLIC_CA:-} ]] || echo "      certificate-authority-data: $CA" )
users:
  - name: atlas-openshift-agent
    user:
      token: $TOKEN
contexts:
  - name: atlas-openshift-agent
    context: {cluster: openshift, user: atlas-openshift-agent, namespace: $NS}
current-context: atlas-openshift-agent
KUBE
    chmod 600 "$OUT/kubeconfig"
    echo "  $OUT/kubeconfig -> $API (namespace $NS)"
    if KUBECONFIG="$OUT/kubeconfig" oc get jobs -n "$NS" --request-timeout=10s >/dev/null 2>&1; then
      echo "  token works: Jobs in $NS are readable"
    else
      echo "  could not verify the token from here (fine if the API is only reachable from the agent host)"
    fi
    echo
    echo "Next: scripts/remote-agent.sh kafka-env atlas-team-openshift ; copy the Kafka CA to $OUT/kafka-ca.pem ;"
    echo "      set ATLAS_NAMESPACE=$NS in deploy/ec2/agent.env ; then see deploy/ec2/README.md" ;;

  kafka-env)
    USERNAME=${2:?usage: kafka-env USERNAME}
    read -rsp "Kafka password for $USERNAME: " PASSWORD; echo
    [[ -n $PASSWORD ]] || { echo "empty password" >&2; exit 1; }
    ESCAPED=${PASSWORD//\\/\\\\}; ESCAPED=${ESCAPED//\"/\\\"}; ESCAPED=${ESCAPED//\$/\$\$}  # JAAS quoting + compose '$'
    printf 'SPRING_KAFKA_PROPERTIES_SASL_JAAS_CONFIG=org.apache.kafka.common.security.scram.ScramLoginModule required username="%s" password="%s";\n' \
      "$USERNAME" "$ESCAPED" > "$OUT/kafka.env"
    chmod 600 "$OUT/kafka.env"
    echo "wrote $OUT/kafka.env (mode 600)" ;;

  check)
    for f in kubeconfig kafka.env ledger.env kafka-ca.pem catalog/container-jobs.yaml; do
      if [[ -s $OUT/$f ]]; then echo "ok       $f"; else echo "MISSING  $f"; fi
    done
    if [[ -s $OUT/kubeconfig ]]; then
      NS=$(sed -n 's/.*namespace: \([^}]*\)}.*/\1/p' "$OUT/kubeconfig" | tr -d ' ')
      KUBECONFIG="$OUT/kubeconfig" oc auth can-i create jobs -n "$NS" --request-timeout=10s 2>/dev/null |
        sed "s/^/can create Jobs in $NS: /" || echo "API not reachable from here"
    fi ;;

  *) sed -n '2,22p' "$0"; exit 1 ;;
esac
