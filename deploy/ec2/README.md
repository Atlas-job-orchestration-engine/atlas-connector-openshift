# Run the OpenShift agent on EC2 next to the Atlas Kafka

```
 Web UI / Atlas ──► atlas.execution.command.openshift.team.v1 ──►┐
                                                                 │  Atlas Kafka 172.31.65.223:9098 (SASL_SSL, private)
 Web UI / Atlas ◄── atlas.execution.observed.openshift.team.v1 ◄─┤
                                                                 │
             EC2 in the same VPC ────────────────────────────────┘
             ├─ agent ×2  (this repository's image; fenced claims, one may die)
             ├─ ledger    (PostgreSQL, Docker volume) + nightly backup
             └─ HTTPS 6443 ──► OpenShift API ──► Jobs in YOUR namespace (ServiceAccount token, namespace-only Role)
```

**Why EC2 and not inside OpenShift?** The Atlas Kafka has only a private VPC address. You reach it either from
inside the VPC or through WireGuard, and an OpenShift pod can't run WireGuard under `restricted-v2`. So the agent
runs on EC2 inside the VPC. Its Jobs still run in OpenShift: the agent holds one credential, a token that can only
manage Jobs, Pods and logs in one namespace. Atlas and the UI hold no cluster credential at all. See
`docs/adr/0002-remote-agent.md`.

Rehearsed end to end on 2026-12-18. The agent ran from this compose file, connected over SASL_SSL with SCRAM-SHA-512
and a PEM CA, and drove real Jobs on OpenShift (`doomeddr-dev`). Everything gave the expected result:

- succeed, exit 7, deadline, refusal and disallowed env;
- the codebase-health app;
- cancel and RECONCILE;
- `kill -9` of one replica during 20 jobs: 20/20 succeeded, 0 UNKNOWN.

## 1. On a laptop with `oc` (once per namespace, about 2 minutes)

```bash
oc login --token=… --server=https://api.<cluster>:6443      # OpenShift console → Copy login command
oc project <your-namespace>
scripts/remote-agent.sh prepare <your-namespace>             # RBAC, NetworkPolicies, token, images, catalog
scripts/remote-agent.sh kafka-env atlas-team-openshift       # asks for the Kafka password (not echoed)
cp atlas-kafka-ca.pem deploy/ec2/secrets/kafka-ca.pem        # broker CA from the Atlas owner
cp deploy/ec2/agent.env.example deploy/ec2/agent.env         # then set ATLAS_NAMESPACE=<your-namespace>
scripts/remote-agent.sh check                                # all ok, "can create Jobs: yes"
```

`deploy/ec2/secrets/` and `agent.env` are git-ignored. `secrets/` holds the kubeconfig (token), `kafka.env`,
`ledger.env` (a random password) and the catalog.

## 2. On the EC2 instance

The instance needs:

- Docker with the compose plugin;
- outbound TCP 9098 to `172.31.65.223` (same VPC; allow it in the broker's security group);
- outbound HTTPS to the OpenShift API (port 6443) and to Docker Hub / Maven Central for the image build.

```bash
git clone <this repository> atlas-connector-openshift && cd atlas-connector-openshift
# copy deploy/ec2/secrets/ and deploy/ec2/agent.env from step 1 (scp -r), keep them mode 600
AGENT_UID=$(id -u) docker compose -f deploy/ec2/compose.yaml up -d --build
docker compose -f deploy/ec2/compose.yaml ps            # agent-1, agent-2 healthy; ledger healthy
docker compose -f deploy/ec2/compose.yaml logs -f agent # "partitions assigned", heartbeats
```

To skip the build on EC2, build the image elsewhere and load it:
`docker save atlas-openshift-agent:local | ssh ec2 docker load`, then `up -d --no-build`.

## 3. Prove it from any VPN-connected laptop (or from the EC2 host)

```bash
pip install kafka-python==2.0.2
export KAFKA_USERNAME=atlas-team-openshift KAFKA_PASSWORD_FILE=kafka-password.txt KAFKA_CA=atlas-kafka-ca.pem
python3 tools/atlas_kafka_client.py watch                      # heartbeats every 15 s: health=OK
python3 tools/atlas_kafka_client.py send simple-success --wait 120
python3 tools/atlas_kafka_client.py send simulated-failure --wait 120
```

Expected output (recorded in the rehearsal):

```
#1 SUBMITTING WORKER_LEDGER: COMMAND_PERSISTED
#2 SUBMITTED  KUBERNETES_API: job/<ns>/atlas-1fd68d5fe805514f3b53cd13 uid=… created
#3 RUNNING    KUBERNETES_API: job/<ns>/atlas-1fd68d5fe805514f3b53cd13 pod=…
#4 SUCCEEDED  KUBERNETES_API: job/<ns>/atlas-1fd68d5fe805514f3b53cd13 exit=0 durationMs=9000
```

Then tell the UI team: **lane `team`, workerId `openshift-team`, targetRef `team`, tenant `atlas`**. The message
contract is in `docs/INTEGRATION-GLOBAL-KAFKA.md`.

## Operate

| Task | Command |
|---|---|
| Status | `docker compose -f deploy/ec2/compose.yaml ps` |
| Logs | `docker compose -f deploy/ec2/compose.yaml logs --since 10m agent` |
| Metrics | `docker compose -f deploy/ec2/compose.yaml exec agent bash -c 'exec 3<>/dev/tcp/127.0.0.1/8080; printf "GET /actuator/prometheus HTTP/1.0\r\n\r\n" >&3; cat <&3' \| grep ^atlas_` |
| Upgrade (no lane stop) | `git pull && docker compose -f deploy/ec2/compose.yaml build agent && docker compose -f deploy/ec2/compose.yaml up -d --no-deps agent`. The ledger keeps its state, and an attempt in flight is re-claimed after its 30 s lease and recovered by lookup |
| Restart | `docker compose -f deploy/ec2/compose.yaml restart agent` |
| Rotate the OpenShift token | `oc -n <ns> delete secret atlas-openshift-agent-token && scripts/remote-agent.sh prepare <ns>` (SKIP_IMAGES=1), copy `secrets/kubeconfig`, restart agent |
| Rotate the Kafka password | `scripts/remote-agent.sh kafka-env atlas-team-openshift`, copy `secrets/kafka.env`, restart agent |
| Restore the ledger | `docker compose … exec -T ledger pg_restore -U atlas_agent -d atlas_agent --clean < backups/ledger-<time>.dump`, then RECONCILE attempts that were in flight |
| Stop everything | `docker compose -f deploy/ec2/compose.yaml down` (add `-v` only to delete the ledger) |

**Notes:**

- Docker restarts an agent that crashes (`restart: unless-stopped`), but not one you stopped or killed by hand.
- Backups are logical dumps on the same host. For production, use RDS PostgreSQL with point-in-time recovery: set
  `SPRING_DATASOURCE_URL` to it and drop the `ledger` and `backup` services.
- The OpenShift Developer Sandbox expires accounts. If the token stops working:
  - the heartbeat shows `health=DEGRADED` (`kubernetes api: code=401`);
  - a new submission is retried by lookup until its submission deadline plus 10 minutes, then reported UNKNOWN
    (RECONCILE it once the namespace is back);
  - running Jobs are reported again as soon as the API answers.
