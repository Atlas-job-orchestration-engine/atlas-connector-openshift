# Example container jobs

Three small Python jobs the catalog registers (`catalog/container-jobs.yaml`). Each prints a readable
report and a last line `ATLAS_RESULT {json}`.

| App | What it does | Env it accepts |
| --- | --- | --- |
| `codebase-health` | scans a snapshot of this repository's sources (lines, TODOs, tests) | `MAX_TODOS` |
| `host-benchmark` | CPU (sha256) and disk throughput on the node it lands on | `SECONDS_PER_TEST`, `MIN_SHA256_MBPS`, `MIN_DISK_MBPS` |
| `run-history-report` | reads Atlas's job history over HTTP and summarises it (the only job with network egress) | `HISTORY_API_URL`, `MIN_SUCCESS_RATE`, `LIMIT` |

```bash
apps/build.sh                                         # localhost/atlas-apps/<name>:1
REGISTRY=ghcr.io/atlas-job-orchestration-engine scripts/publish-images.sh   # push + pin by digest
```
On a kind cluster, load them into the node instead (see docs/VERIFY.md §4).
