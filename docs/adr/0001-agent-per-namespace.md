# ADR 0001 · One agent per namespace, registered job definitions only

**Status** Accepted for the local kind deployment; proposed for OpenShift (needs a Kafka reachable from the cluster).

**Context.** Atlas must run jobs in many application namespaces without holding cluster credentials or
opening network paths into them. The AWS connectors are central services; a central Kubernetes connector
would need a token per namespace in Atlas.

**Decision.** The OpenShift connector is deployed *as an agent*: one Deployment per namespace ("lane"),
inside it, with a ServiceAccount whose Role covers only Jobs, Pods and pod logs of that namespace. Each lane
owns a topic pair and consumer group (`atlas.execution.{command,observed}.openshift.<lane>.v1`), so Kafka
ACLs can bind an agent to exactly its own topics. The agent embeds the shared worker runtime (JDBC profile:
its own ledger database) and therefore inherits durable inbox, intent, fencing and outbox unchanged.
Commands select a **registered** job definition by name and may set only allow-listed env names; images and
commands never travel in Kafka. Job pods run under Pod Security `restricted`, read-only root, no token, no
network (NetworkPolicy), requests = limits, `backoffLimit: 0` (Atlas owns retries), a deadline, and a TTL.

**Consequences.** + No inbound access or credentials in Atlas; a lane's blast radius is one namespace;
agents scale and upgrade independently; Atlas outages do not lose results (outbox). − One install per
namespace (Deployment + ledger); fleet upgrades; Kafka must be reachable from the cluster; the catalog is
per-namespace configuration that must be reviewed like code.

**Alternatives.** Central Kubernetes worker with one token per target (simpler to run, but credentials and
network paths concentrate in Atlas). `NATIVE_STATE` persistence (no ledger database, Job annotations as the
intent) from the Atlas design — deferred: the shared runtime implements the JDBC profile only.
