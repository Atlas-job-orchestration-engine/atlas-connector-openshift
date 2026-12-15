"""Formats agent messages (one JSON per line on stdin) for watch-observations.sh."""
import json
import sys

for line in sys.stdin:
    try:
        m = json.loads(line)
    except ValueError:
        continue
    t = m.get("occurredAt", "")[11:19]
    if m.get("eventType") == "CONNECTOR_HEARTBEAT":
        print(f"{t}  HEARTBEAT #{m['beat']:<4} {m['health']:<9} {m.get('healthDetail', '')}"
              f"  instance={m['instanceId'][:8]} states={m.get('attemptsByState')} backlog={m.get('outboxBacklog')}", flush=True)
    else:
        ev = m.get("evidence") or {}
        print(f"{t}  attempt {m['attemptId'][:8]}  #{m['observationSequence']}  {m['executionStatus']:<10}"
              f" {ev.get('source', ''):<15} {ev.get('reference', '')}", flush=True)
