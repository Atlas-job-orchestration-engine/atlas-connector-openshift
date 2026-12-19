# ADR 0002 · Run the agent next to the Kafka when the cluster can't reach it

**Status** Accepted for the global Atlas Kafka (lane `team`), 2026-12-18. ADR 0001 stays the default whenever
the cluster can reach the Kafka.

**Context.** The global Atlas Kafka (`172.31.65.223:9098`, SASL_SSL with SCRAM-SHA-512) has only a private VPC
address. You reach it from inside the VPC, or through WireGuard with one device per profile. The OpenShift
Developer Sandbox runs pods under `restricted-v2`, which has no NET_ADMIN and so can't run a WireGuard sidecar,
and the sandbox has no route into the VPC. ADR 0001 places the agent inside the namespace, so it can't consume
from this Kafka.

**Decision.**
- **Where it runs:** the agent runs on an EC2 instance inside the Atlas VPC (`deploy/ec2/compose.yaml`) and
  reaches the OpenShift API over HTTPS.
- **Credential:** a ServiceAccount token held in a Secret, used through a generated kubeconfig. It is bound to the
  same namespace-only Role as ADR 0001: Jobs, Pods, pod logs.
- **What stays in the namespace:** the RBAC and the NetworkPolicies (`deploy/overlays/remote-agent`, which deletes
  the Deployment and the PDB). Jobs still run there, with every isolation rule unchanged.
- **Unchanged:** contract, ledger, fencing, outbox, and the topic and group naming are the same as ADR 0001.
- **On the EC2 host:** two replicas share one PostgreSQL ledger, with a nightly logical backup.

**Consequences.**
- **Gains:**
  - works with today's Kafka and a namespace without network privileges;
  - Atlas and the UI still hold no cluster credential;
  - the agent's credential can do no more than in ADR 0001;
  - one EC2 host can run several lanes (one compose project per namespace).
- **Costs:**
  - the token is a long-lived bearer secret outside the cluster: keep it at mode 600, rotate it by deleting its
    Secret, and revoke it by deleting the RoleBinding;
  - the agent depends on the API endpoint being reachable from the VPC;
  - the ledger on a single EC2 volume is not disaster-proof (use RDS with point-in-time recovery for production,
    audit F-17);
  - no in-cluster probe or restart: Docker's restart policy and healthchecks replace them.
- **Revisit when** the cluster gains a route to the Kafka (VPC peering, PrivateLink, or a public SASL_SSL listener).
  Then switch back to the `openshift-sandbox` overlay without code changes.
