# Worker runtime

The Spring Boot runtime is embedded in each worker. The local starter commits command intake and deduplication before acknowledging Kafka. It retains dispatch intent, uses expiring database leases and fences, and atomically records observations in a durable, sequenced outbox. Ambiguous submission is preserved as UNKNOWN. It is never automatically submitted again.

A worker provides a `WorkerRoute`, the two adapter ports, a `CommandAdmission` (tenant/target/parameter checks; the
simulator brings its own) and optionally a `NativeHealthProbe`. Adapters return `NO_CHANGE` when nothing new happened;
the runtime then publishes nothing and polls again after `atlas.worker.poll-interval-seconds`. Evidence is labelled with
the adapter's `evidenceSource()`. With `atlas.worker.heartbeat.enabled=true` the runtime publishes `CONNECTOR_HEARTBEAT`
(health, attempts by state, outbox backlog) on the observation topic. `WorkerLedgerTest` checks the ledger rules on real
PostgreSQL (Testcontainers).

For simulator workers, set the `local-simulator` Spring profile, `ATLAS_SIMULATOR_ENABLED=true`, the worker Kafka group and broker, and a worker-specific Spring datasource. New native adapters and authenticated registry resolution need production assembly work. See the [AWS operations guide](../../connectors/aws/docs/runbooks/README.md).
