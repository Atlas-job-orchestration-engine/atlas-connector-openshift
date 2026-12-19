#!/usr/bin/env python3
"""Reference client for the OpenShift agent over the Atlas Kafka: what a UI (or Atlas) sends and reads.

    pip install kafka-python==2.0.2
    export KAFKA_USERNAME=atlas-team-openshift KAFKA_PASSWORD_FILE=~/atlas/kafka-password.txt KAFKA_CA=atlas-kafka-ca.pem
    python3 tools/atlas_kafka_client.py send hello WHO=demo --wait 120     # run a catalog job, print its facts
    python3 tools/atlas_kafka_client.py send exit-code CODE=7 --wait 120   # a failing job
    python3 tools/atlas_kafka_client.py cancel <jobRunId> <attemptId>      # cancel a running attempt
    python3 tools/atlas_kafka_client.py reconcile <jobRunId> <attemptId>   # ask what an attempt really is
    python3 tools/atlas_kafka_client.py watch                              # every fact and heartbeat, live

Environment (defaults match team-kafka.md and the lane "team"):
    KAFKA_BOOTSTRAP=172.31.65.223:9098  KAFKA_SECURITY=SASL_SSL (or PLAINTEXT for local tests)
    KAFKA_USERNAME, KAFKA_PASSWORD or KAFKA_PASSWORD_FILE, KAFKA_CA (broker CA, PEM)
    LANE=team  TARGET_REF=<lane>  TENANT=atlas  APPLICATION=atlas-ui  GROUP_PREFIX=atlas-team-openshift-
    SIGNING_KEY=keyId:base64secret   only if the agent sets ATLAS_COMMAND_SIGNING_KEYS
"""
import argparse
import base64
import datetime as dt
import hashlib
import hmac
import json
import os
import ssl
import sys
import time
import uuid

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

LANE = os.environ.get("LANE", "team")
COMMAND_TOPIC = f"atlas.execution.command.openshift.{LANE}.v1"
OBSERVED_TOPIC = f"atlas.execution.observed.openshift.{LANE}.v1"
FINAL = {"SUCCEEDED", "FAILED", "TIMED_OUT", "CANCELLED", "UNKNOWN"}


def kafka_config():
    security = os.environ.get("KAFKA_SECURITY", "SASL_SSL")
    config = {"bootstrap_servers": os.environ.get("KAFKA_BOOTSTRAP", "172.31.65.223:9098").split(",")}
    if security == "SASL_SSL":
        password = os.environ.get("KAFKA_PASSWORD")
        if not password and os.environ.get("KAFKA_PASSWORD_FILE"):
            with open(os.path.expanduser(os.environ["KAFKA_PASSWORD_FILE"])) as handle:
                password = handle.read().strip()
        if not password or not os.environ.get("KAFKA_USERNAME"):
            sys.exit("set KAFKA_USERNAME and KAFKA_PASSWORD (or KAFKA_PASSWORD_FILE)")
        config.update(security_protocol="SASL_SSL", sasl_mechanism="SCRAM-SHA-512",
                      sasl_plain_username=os.environ["KAFKA_USERNAME"], sasl_plain_password=password,
                      ssl_context=ssl.create_default_context(cafile=os.environ.get("KAFKA_CA", "atlas-kafka-ca.pem")))
    return config


def iso(moment):
    return moment.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def identity(job_run_id, attempt_id):
    """The fields that bind every message of one attempt. A control must repeat them exactly."""
    tenant = os.environ.get("TENANT", "atlas")
    return {
        "tenantId": tenant, "applicationId": os.environ.get("APPLICATION", "atlas-ui"),
        "workflowRunId": job_run_id, "nodeId": "ui", "jobRunId": job_run_id, "attemptId": attempt_id,
        "connectorType": "OPENSHIFT", "jobType": "CONTAINER_JOB",
        "targetRef": os.environ.get("TARGET_REF", LANE), "targetVersion": 1,
        "route": {"workerId": f"openshift-{LANE}", "routeVersion": 1},
    }


def run_command(definition, env, attempt_number=1, deadline_minutes=5):
    job_run_id = f"ui-{uuid.uuid4().hex[:12]}"
    attempt_id = f"{job_run_id}-a{attempt_number}"
    now = dt.datetime.now(dt.timezone.utc)
    command = {"schemaVersion": 1, "eventId": str(uuid.uuid4()), "eventType": "EXECUTION_REQUESTED",
               "occurredAt": iso(now), **identity(job_run_id, attempt_id), "attemptNumber": attempt_number,
               "jobDefinitionVersion": 1,
               "idempotencyKey": f"{os.environ.get('TENANT', 'atlas')}:{job_run_id}:{attempt_number}",
               "correlationId": str(uuid.uuid4()), "effectivePriority": "STANDARD",
               "submissionDeadlineAt": iso(now + dt.timedelta(minutes=deadline_minutes)),
               "parameters": {"definition": definition, **({"env": env} if env else {})}}
    return command


def control_command(job_run_id, attempt_id, action):
    return {"schemaVersion": 1, "eventId": str(uuid.uuid4()), "eventType": "EXECUTION_CONTROL_REQUESTED",
            "occurredAt": iso(dt.datetime.now(dt.timezone.utc)), **identity(job_run_id, attempt_id),
            "correlationId": str(uuid.uuid4()), "controlAction": action, "controlRequestId": str(uuid.uuid4())}


def publish(command):
    key = f"{command['tenantId']}:{command['jobRunId']}"
    value = json.dumps(command, separators=(",", ":"))
    headers = []
    if os.environ.get("SIGNING_KEY"):
        key_id, secret = os.environ["SIGNING_KEY"].split(":", 1)
        digest = hmac.new(base64.b64decode(secret), f"{key}\n{value}".encode(), hashlib.sha256).digest()
        headers.append(("atlas-signature", f"v1={key_id}:{base64.b64encode(digest).decode()}".encode()))
    producer = KafkaProducer(**kafka_config(), acks="all", key_serializer=str.encode, value_serializer=str.encode)
    producer.send(COMMAND_TOPIC, key=key, value=value, headers=headers).get(timeout=30)
    producer.flush()
    producer.close()
    print(f"sent {command.get('controlAction', command['eventType'])} key={key} attempt={command['attemptId']}")


def tail_consumer():
    consumer = KafkaConsumer(**kafka_config(), group_id=None, enable_auto_commit=False,
                             value_deserializer=lambda raw: json.loads(raw.decode()))
    partitions = [TopicPartition(OBSERVED_TOPIC, p) for p in consumer.partitions_for_topic(OBSERVED_TOPIC) or []]
    if not partitions:
        sys.exit(f"topic {OBSERVED_TOPIC} not found or not readable")
    consumer.assign(partitions)
    consumer.seek_to_end(*partitions)
    for partition in partitions:
        consumer.position(partition)  # resolve the end offsets now, before anything is sent
    return consumer


def describe(message):
    if message.get("eventType") == "CONNECTOR_HEARTBEAT":
        return (f"heartbeat {message['workerId']} #{message['beat']} health={message['health']} "
                f"({message.get('healthDetail')}) states={message.get('attemptsByState')} "
                f"backlog={message.get('outboxBacklog')} instance={message.get('instanceId', '')[:8]}")
    evidence = message.get("evidence") or {}
    return (f"attempt {message['attemptId']} #{message['observationSequence']} {message['executionStatus']:<10} "
            f"{evidence.get('source')}: {evidence.get('reference')}")


def wait_for(consumer, attempt_id, seconds):
    until = time.time() + seconds
    while time.time() < until:
        for records in consumer.poll(timeout_ms=1000).values():
            for record in records:
                message = record.value
                if message.get("attemptId") == attempt_id:
                    print(f"{time.strftime('%H:%M:%S')}  {describe(message)}")
                    if message.get("executionStatus") in FINAL:
                        return message["executionStatus"]
    print(f"no final status within {seconds}s")
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    send = sub.add_parser("send")
    send.add_argument("definition")
    send.add_argument("env", nargs="*", help="NAME=value (only the definition's allowedEnv)")
    send.add_argument("--wait", type=int, default=0, help="seconds to wait for the final status")
    for name in ("cancel", "reconcile"):
        control = sub.add_parser(name)
        control.add_argument("job_run_id")
        control.add_argument("attempt_id")
        control.add_argument("--wait", type=int, default=60)
    sub.add_parser("watch")
    args = parser.parse_args()

    if args.cmd == "watch":
        consumer = tail_consumer()
        print(f"watching {OBSERVED_TOPIC} (Ctrl-C to stop)")
        for record in consumer:
            print(f"{time.strftime('%H:%M:%S')}  {describe(record.value)}")
    if args.cmd == "send":
        env = dict(item.split("=", 1) for item in args.env)
        command = run_command(args.definition, env)
        consumer = tail_consumer() if args.wait else None
        publish(command)
        if consumer:
            status = wait_for(consumer, command["attemptId"], args.wait)
            sys.exit(0 if status else 1)
        return
    command = control_command(args.job_run_id, args.attempt_id, args.cmd.upper())
    consumer = tail_consumer()
    publish(command)
    wait_for(consumer, args.attempt_id, args.wait)


if __name__ == "__main__":
    main()
