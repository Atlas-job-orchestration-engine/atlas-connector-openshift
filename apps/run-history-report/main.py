"""Atlas run-history report: pulls every execution Atlas has recorded (GET /api/jobs) plus each
one's attempts, and reports reliability per template and per target, retries, durations and the
most common failure reasons. Ends with one machine-readable line: ATLAS_RESULT {json}."""
import json
import os
import statistics
import sys
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime

ATLAS = os.environ.get("HISTORY_API_URL", "http://host.docker.internal:8080").rstrip("/")
LIMIT = int(os.environ.get("LIMIT", "500"))
MIN_SUCCESS_RATE = float(os.environ.get("MIN_SUCCESS_RATE", "0"))  # fail the job below this (0-100)


def get(path):
    with urllib.request.urlopen(ATLAS + path, timeout=15) as r:
        return json.load(r)


def ts(v):
    return datetime.fromisoformat(v.replace("Z", "+00:00")) if v else None


def pct(a, b):
    return round(100.0 * a / b, 1) if b else 0.0


def main():
    print(f"[1/4] pulling executions from {ATLAS}/api/jobs?limit={LIMIT}", flush=True)
    try:
        runs = get(f"/api/jobs?limit={LIMIT}")
    except (urllib.error.URLError, OSError) as e:
        print(f"cannot reach Atlas: {e}", file=sys.stderr)
        return 2
    print(f"      {len(runs)} executions", flush=True)

    print("[2/4] pulling attempt history", flush=True)
    attempts = []
    for r in runs:
        try:
            h = get(f"/api/jobs/{r['executionId']}/attempts")
            attempts.extend(h.get("attempts", []))
        except urllib.error.HTTPError:
            pass
    print(f"      {len(attempts)} attempts", flush=True)

    print("[3/4] analysing", flush=True)
    finished = [r for r in runs if r["status"] in ("SUCCEEDED", "FAILED", "TIMED_OUT", "CANCELLED")]
    by_status = Counter(r["status"] for r in runs)
    per = {}
    for key in ("template", "targetId"):
        groups = defaultdict(list)
        for r in finished:
            groups[r.get(key) or "-"].append(r)
        per[key] = {k: {"runs": len(v), "succeeded": sum(1 for r in v if r["status"] == "SUCCEEDED"),
                        "successRate": pct(sum(1 for r in v if r["status"] == "SUCCEEDED"), len(v))}
                    for k, v in sorted(groups.items())}
    durations = []
    for r in finished:
        s, c = ts(r.get("startedAt") or r.get("submittedAt")), ts(r.get("completedAt"))
        if s and c:
            durations.append((c - s).total_seconds())
    retried = sum(1 for r in runs if r.get("attemptNumber", 1) > 1)
    reasons = Counter()
    for a in attempts:
        if a.get("failureReason"):
            reasons[a["failureReason"].split(":")[0][:70]] += 1
    ok = by_status.get("SUCCEEDED", 0)
    rate = pct(ok, len(finished))

    print("[4/4] report\n", flush=True)
    print("=" * 72)
    print(f" ATLAS RUN-HISTORY REPORT   {len(runs)} executions, {len(attempts)} attempts")
    print("=" * 72)
    print(" status       " + "  ".join(f"{k}={v}" for k, v in sorted(by_status.items())))
    print(f" success rate {rate}% of {len(finished)} finished   retried executions {retried}")
    if durations:
        q = sorted(durations)
        print(f" duration     median {statistics.median(q):.1f}s   p95 {q[int(0.95 * (len(q) - 1))]:.1f}s   max {q[-1]:.1f}s")
    for key, title in (("template", "by template"), ("targetId", "by target")):
        print(f"\n {title}")
        for k, v in per[key].items():
            bar = "#" * int(v["successRate"] / 5)
            print(f"   {k:<20} {v['succeeded']:>4}/{v['runs']:<4} {v['successRate']:>5}%  {bar}")
    if reasons:
        print("\n top failure reasons")
        for reason, n in reasons.most_common(5):
            print(f"   {n:>4}  {reason}")
    print("=" * 72)

    result = {"app": "run-history-report", "executions": len(runs), "attempts": len(attempts),
              "finished": len(finished), "successRate": rate, "retried": retried, "byStatus": dict(by_status),
              "byTemplate": per["template"], "byTarget": per["targetId"],
              "medianDurationSec": round(statistics.median(durations), 1) if durations else None,
              "topFailureReasons": dict(reasons.most_common(5))}
    print("ATLAS_RESULT " + json.dumps(result, separators=(",", ":")), flush=True)
    if finished and rate < MIN_SUCCESS_RATE:
        print(f"success rate {rate}% is below the required {MIN_SUCCESS_RATE}%", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
