# OpenShift agent runbook

| Symptom | Check | Action |
| --- | --- | --- |
| No observations for a command | `kubectl -n <ns> logs deploy/atlas-openshift-agent`; ledger table `command_quarantine` (reason) | Fix the command (definition name, env allow-list, target/version) and send a new attempt |
| Heartbeat `DEGRADED` | `healthDetail` (e.g. `kubernetes api: code=403`) | Check the Role/RoleBinding and the API server; running Jobs are unaffected |
| No heartbeat | pod status, readiness probe, Kafka reachability (`atlas-kafka:9092`) | Restart is safe: intent and outbox are in the ledger |
| Attempt `UNKNOWN` | evidence `SUBMIT_OUTCOME_UNKNOWN` or `missing or replaced` | Look for Job `atlas-<hash>` with annotation `atlas.io/attempt-id`; never resubmit before Atlas reconciles |
| Job `FAILED` with `ErrImageNeverPull` / `ImagePullBackOff` | image present on the node / in the registry | Fix the catalog image; the agent deleted the stuck Job |
| Outbox backlog grows (`outboxBacklog`) | Kafka availability | Nothing is lost; it drains in order when Kafka is back |

Ledger SQL (inside the ledger pod): `psql -U atlas_agent atlas_agent -c "select state, count(*) from attempt_intent group by 1"`.
