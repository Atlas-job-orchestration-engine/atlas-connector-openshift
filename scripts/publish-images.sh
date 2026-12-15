#!/usr/bin/env bash
# Builds, pushes and pins every image the OpenShift agent needs, to ONE OCI registry:
#   <registry>/base/busybox:1.36                (mirror: built-in templates; no Docker Hub at run time)
#   <registry>/atlas-apps/<app>:1               (codebase-health, host-benchmark, run-history-report)
#   <registry>/atlas-openshift-agent:<tag>
# then writes a catalog with every job image pinned by digest (agents with ATLAS_REQUIRE_DIGEST=true
# refuse anything else) and prints the agent digests to put in the deploy files.
#
#   REGISTRY=ghcr.io/atlas-job-orchestration-engine scripts/publish-images.sh   # production (docker login ghcr.io first)
#   REGISTRY=localhost:5000      scripts/publish-images.sh          # local registry (docker run -p 5000:5000 registry:2)
#
# Env: APPS_DIR (default apps/; set to a missing path to skip the apps), TAG (default git short sha),
# PINNED_OUT (default target/container-jobs.pinned.yaml).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
REGISTRY=${REGISTRY:?set REGISTRY, e.g. ghcr.io/atlas-job-orchestration-engine}
REGISTRY=${REGISTRY%/}
APPS_DIR=${APPS_DIR:-$ROOT/apps}
TAG=${TAG:-$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo dev)}
PINNED_OUT=${PINNED_OUT:-$ROOT/target/container-jobs.pinned.yaml}
mkdir -p "$(dirname "$PINNED_OUT")"

digest() { docker inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$1" | grep -m1 "^${1%:*}@" ; }
push() { docker push -q "$1" >/dev/null; digest "$1"; }

echo "== job images -> $REGISTRY"
declare -A PINNED
docker pull -q busybox:1.36 >/dev/null
docker tag busybox:1.36 "$REGISTRY/base/busybox:1.36"
PINNED[base/busybox:1.36]=$(push "$REGISTRY/base/busybox:1.36")
if [[ -x "$APPS_DIR/build.sh" ]]; then
  "$APPS_DIR/build.sh" >/dev/null
  for app in codebase-health host-benchmark run-history-report; do
    docker tag "localhost/atlas-apps/$app:1" "$REGISTRY/atlas-apps/$app:1"
    PINNED[atlas-apps/$app:1]=$(push "$REGISTRY/atlas-apps/$app:1")
  done
else
  echo "   (no $APPS_DIR/build.sh: app images skipped)"
fi
for k in "${!PINNED[@]}"; do echo "   $k -> ${PINNED[$k]}"; done

echo "== pinned catalog -> $PINNED_OUT"
cp "$ROOT/catalog/container-jobs.yaml" "$PINNED_OUT"
for k in "${!PINNED[@]}"; do
  ref=${PINNED[$k]}                                   # <registry>/<name>@sha256:...
  sed -i "s#\"{registry}/$k\"#\"{registry}/${k%:*}@${ref#*@}\"#" "$PINNED_OUT"
done
grep -n 'image:' "$PINNED_OUT" | sed 's/^/   /'

echo "== agent images (catalog baked in: the pinned one)"
for agent in openshift; do
  img="$REGISTRY/atlas-$agent-agent:$TAG"
  docker build -q -f "$ROOT/agent/Dockerfile" -t "$img" "$ROOT" >/dev/null
  # bake the pinned catalog over the repository one
  printf 'FROM %s\nCOPY %s /app/catalog/container-jobs.yaml\n' "$img" "$(basename "$PINNED_OUT")" |
    docker build -q -t "$img" -f - "$(dirname "$PINNED_OUT")" >/dev/null
  echo "   atlas-$agent-agent -> $(push "$img")"
done
echo "Put the agent digest in deploy/overlays/production/kustomization.yaml."
