# Connector contracts

[Development standard](docs/Atlas_Universal_Connector_Development_Standard.md) is the supplied engineering specification. The `src/main/resources/schemas` and `fixtures` directories carry proposed AWS v1 examples. Keep the source document for the universal baseline and see the [AWS topology decision](../../connectors/aws/docs/adr/0001-independent-aws-workers.md) for the routed AWS extension.

`connectorType` is any `[A-Z][A-Z0-9_]{1,31}` value; each worker accepts only its own route's type
(`WorkerRoute.of(connectorType, worker, jobType)`, AWS names unchanged). `ConnectorHeartbeat` is the agent-profile
liveness message. The worker verifies a v1 command, its partition key, exact local route and the configured simulator target. Production target registry authorization is an integration package. Add a new schema version when semantics change incompatibly.
