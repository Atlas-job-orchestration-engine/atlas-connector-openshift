# Atlas Kafka | Openshift

**Contains your team's private WireGuard key and Kafka password. Share only with the intended teammate.**

## Connect and check

1. Extract this ZIP into a private folder. Keep all files together.
2. Install WireGuard from https://www.wireguard.com/install/.
3. Import `atlaswg.conf` as a tunnel and activate it. Each profile is for one active device.
4. Open a terminal in this extracted folder. Install Python 3.11 or later, then run:

```sh
python -m pip install -r requirements.txt
python kafka_client.py check
```

On macOS/Linux use `python3` instead of `python` if needed. The check verifies routing, TLS, authentication and assigned topic metadata. It does not submit a job.

## Application settings

| Setting | Value |
| --- | --- |
| WireGuard gateway | `52.66.237.85:51820/UDP` |
| Kafka | `172.31.65.223:9098` |
| TLS/SASL | `SASL_SSL`, `SCRAM-SHA-512` |
| Username | `atlas-team-openshift` |
| Password | Read from the included Kafka config |
| Consumer group | `atlas-team-openshift-worker` |
| Command topic | `atlas.execution.command.openshift.team.v1` |
| Observation topic | `atlas.execution.observed.openshift.team.v1` |

Java and Kafka CLI users can load `client.properties`. Set an absolute path to `atlas-kafka-ca.pem` in your application if it runs from a different directory. Python users can use `kafka-config.json` and the connection settings in `kafka_client.py`. Use the same bootstrap server and CA with other client libraries. Pass the included password through your application's secret store.

## Send and watch a test execution

Start your connector using the command and observation topics above. In one terminal, run:

```sh
python kafka_client.py consume observation
```

Wait for **Ready**, and from a second terminal publish a valid registered Atlas test command:

```sh
python kafka_client.py publish command command.json
```

Your connector consumes the command and publishes its observations. Match the run and attempt IDs in the first terminal. For an observation producer or command listener, use:

```sh
python kafka_client.py consume command
python kafka_client.py publish observation observation.json
```

Run those operations in separate terminals as needed. Use actual contract-compliant development job JSON. The tool derives the Kafka record key from tenantId and jobRunId, and test consumers use unique groups instead of changing the connector's offsets. Add `--from-beginning` to replay retained records within your team topic.

The gateway only permits Kafka traffic. If WireGuard cannot establish a handshake, confirm UDP 51820 is allowed by your current network. Contact the Atlas owner if the endpoint or credentials change, or if your team needs another device profile.
