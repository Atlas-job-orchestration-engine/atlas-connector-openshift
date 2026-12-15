# Connector testkit

`SimulatedProvider` implements the execution and observation ports without a cloud account. It offers deterministic successful, failed, rejected and uncertain paths. The AWS worker apps select it only through the `local-simulator` profile with simulator mode enabled.

`MockAtlas` is a Kafka test driver. Run it through [AWS Compose smoke](../../connectors/aws/integration-tests) to publish routed commands, replay duplicates, and check isolated observation streams.
