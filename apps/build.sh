#!/usr/bin/env bash
# Builds the three example jobs as local images (localhost/atlas-apps/<name>:1). Run from anywhere.
# scripts/publish-images.sh pushes them to the registry and pins them by digest.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
APPS="$ROOT/apps"
docker build -q -t localhost/atlas-apps/run-history-report:1 "$APPS/run-history-report"
docker build -q -t localhost/atlas-apps/host-benchmark:1 "$APPS/host-benchmark"
docker build -q -f "$APPS/codebase-health/Dockerfile" -t localhost/atlas-apps/codebase-health:1 "$ROOT"
docker images --format '{{.Repository}}:{{.Tag}}  {{.Size}}' | grep atlas-apps
