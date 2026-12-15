"""Container performance benchmark: measures what a job on this Atlas target actually gets:
SHA-256 hashing throughput (CPU), memory copy bandwidth, /tmp write + read throughput, JSON
encode/decode rate and a multi-process scaling check. Optional thresholds (env MIN_*) turn it
into a gate: the job fails when the target is slower than required. Ends with ATLAS_RESULT {json}."""
import hashlib
import json
import multiprocessing
import os
import sys
import time

SECONDS = float(os.environ.get("SECONDS_PER_TEST", "2"))
MIN_SHA_MBPS = float(os.environ.get("MIN_SHA256_MBPS", "0"))
MIN_DISK_MBPS = float(os.environ.get("MIN_DISK_MBPS", "0"))


def timed(fn, unit_bytes):
    n, start = 0, time.perf_counter()
    while time.perf_counter() - start < SECONDS:
        fn()
        n += 1
    elapsed = time.perf_counter() - start
    return n * unit_bytes / elapsed / 1e6


def sha_worker(_):
    block = os.urandom(1 << 20)
    return timed(lambda: hashlib.sha256(block).digest(), len(block))


def main():
    results = {}
    print(f"[1/5] CPU: SHA-256 over 1 MiB blocks for {SECONDS}s", flush=True)
    results["sha256MBps"] = round(sha_worker(0), 1)
    print(f"      {results['sha256MBps']} MB/s", flush=True)

    print("[2/5] memory copy bandwidth (64 MiB buffer)", flush=True)
    buf = bytearray(64 << 20)
    results["memcpyMBps"] = round(timed(lambda: bytes(buf), len(buf)), 1)
    print(f"      {results['memcpyMBps']} MB/s", flush=True)

    print("[3/5] /tmp write + read (32 MiB, fsync)", flush=True)
    data = os.urandom(32 << 20)
    path = "/tmp/atlas-bench.bin"
    t = time.perf_counter()
    with open(path, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    results["diskWriteMBps"] = round(len(data) / (time.perf_counter() - t) / 1e6, 1)
    t = time.perf_counter()
    with open(path, "rb") as f:
        assert f.read() == data
    results["diskReadMBps"] = round(len(data) / (time.perf_counter() - t) / 1e6, 1)
    os.remove(path)
    print(f"      write {results['diskWriteMBps']} MB/s, read {results['diskReadMBps']} MB/s", flush=True)

    print("[4/5] JSON encode/decode of a 1,000-record document", flush=True)
    doc = [{"id": i, "name": f"job-{i}", "status": "SUCCEEDED", "tags": ["a", "b"], "value": i * 1.5} for i in range(1000)]
    encoded = json.dumps(doc)
    results["jsonDocsPerSec"] = round(timed(lambda: json.loads(json.dumps(doc)), 1) * 1e6, 1)
    print(f"      {results['jsonDocsPerSec']} round trips/s ({len(encoded)} bytes each)", flush=True)

    cpus = os.cpu_count() or 1
    workers = min(4, cpus)
    print(f"[5/5] scaling: {workers} processes hashing in parallel ({cpus} CPUs visible)", flush=True)
    with multiprocessing.Pool(workers) as pool:
        per = pool.map(sha_worker, range(workers))
    results["parallelSha256MBps"] = round(sum(per), 1)
    results["scaling"] = round(results["parallelSha256MBps"] / results["sha256MBps"], 2) if results["sha256MBps"] else 0
    print(f"      {results['parallelSha256MBps']} MB/s total, {results['scaling']}x one process", flush=True)

    print("\n" + "=" * 60)
    print(" CONTAINER BENCHMARK")
    print("=" * 60)
    for k, v in results.items():
        print(f"   {k:<22} {v:>12}")
    print("=" * 60)
    results["app"] = "host-benchmark"
    print("ATLAS_RESULT " + json.dumps(results, separators=(",", ":")), flush=True)

    failures = []
    if results["sha256MBps"] < MIN_SHA_MBPS:
        failures.append(f"SHA-256 {results['sha256MBps']} MB/s < required {MIN_SHA_MBPS}")
    if results["diskWriteMBps"] < MIN_DISK_MBPS:
        failures.append(f"disk write {results['diskWriteMBps']} MB/s < required {MIN_DISK_MBPS}")
    for f in failures:
        print("GATE FAILED: " + f, file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
