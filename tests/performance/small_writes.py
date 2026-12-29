"""Compare synchronous small writes, then verify every row after restart."""

import argparse
import concurrent.futures
import hashlib
import http.client
import json
import platform
import re
import signal
import tempfile
import time
from collections import Counter
from pathlib import Path

from portability import ROUTE, check, event, fingerprint
from run import TENANT, Node, percentile

# GOMAXPROCS, writers, rows per POST, explicit insert limit (0 = auto).
CASES = [(4, w, 1, 0) for w in (1, 4, 8, 16, 32, 64)] + [
    (1, 16, 1, 0),
    (4, 32, 4, 0),
    (4, 32, 32, 0),
    (4, 16, 1, 8),
]


def send(port, posts, batch):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    latencies = []
    try:
        for body in posts:
            start = time.perf_counter()
            conn.request(
                "POST", ROUTE, body, {**TENANT, "Content-Type": "application/x-ndjson"}
            )
            res = conn.getresponse()
            res.read()
            latencies.append((time.perf_counter() - start) * 1000)
            receipt = (
                res.status,
                res.getheader("X-Open-VLogs-Ingested"),
                res.getheader("X-Open-VLogs-Skipped"),
            )
            if receipt != (200, str(batch), "0"):
                raise ValueError(f"unexpected receipt {receipt}")
    finally:
        conn.close()
    return latencies


def measure(binary, cpus, writers, batch, limit, posts, expected, kill):
    flags = ["-retentionPeriod=20y", f"-maxConcurrentInserts={limit}"]
    with tempfile.TemporaryDirectory() as tmp:
        node = Node("virtue", binary, Path(tmp) / "node", flags, cpus)
        node.start()
        syncs = None
        try:
            with concurrent.futures.ThreadPoolExecutor(writers) as pool:
                start = time.perf_counter()
                jobs = [
                    pool.submit(send, node.port, posts[i::writers], batch)
                    for i in range(writers)
                ]
                latencies = [v for job in jobs for v in job.result()]
                elapsed = time.perf_counter() - start
                if kill:
                    node.proc.kill()
                    if node.proc.wait(timeout=15) != -signal.SIGKILL:
                        raise RuntimeError("unexpected server exit")
                    node.close_client()
                else:
                    stats = dict(
                        re.findall(
                            rb"^open_vlogs_wal_(syncs|transactions)_total (\d+)$",
                            node.call("/metrics"),
                            re.MULTILINE,
                        )
                    )
                    syncs = int(stats[b"syncs"])
                    if not 0 < syncs <= len(posts) or int(
                        stats[b"transactions"]
                    ) != len(posts):
                        raise ValueError("missing durable transactions")
        finally:
            if node.proc.poll() is None:
                node.stop()
        node.start()
        try:
            check(node, expected)
        finally:
            node.stop()
        return {
            "ack_requests_per_s": round(len(posts) / elapsed, 1),
            "p50_ms": round(percentile(latencies, 0.5), 3),
            "p95_ms": round(percentile(latencies, 0.95), 3),
            "syncs": syncs,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--runs", type=int, default=4)
    args = parser.parse_args()
    if args.runs < 2 or args.runs % 2:
        parser.error("use a positive even number of runs")
    targets = [
        ("base", args.base.resolve(strict=True)),
        ("candidate", args.candidate.resolve(strict=True)),
    ]
    hashes = {
        name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in targets
    }
    if hashes["base"] == hashes["candidate"]:
        parser.error("supply different builds")
    for cpus, writers, batch, limit in CASES:
        count = max(256, writers * 48)
        expected = Counter()
        lines = []
        for i in range(count * batch):
            line, row = event("objects", i, [])
            lines.append(line)
            expected[fingerprint(row)] += 1
        digest = hashlib.sha256(b"".join(lines)).hexdigest()
        posts = [b"".join(lines[i : i + batch]) for i in range(0, len(lines), batch)]
        for run in range(args.runs):
            kill = run % 4 in (1, 2)
            order = reversed(targets) if run % 2 else targets
            for name, binary in order:
                result = measure(
                    binary, cpus, writers, batch, limit, posts, expected, kill
                )
                result.update(
                    system=platform.system(),
                    machine=platform.machine(),
                    cpus=cpus,
                    writers=writers,
                    batch=batch,
                    limit=limit,
                    requests=count,
                    trial=run + 1,
                    build=name,
                    kill=kill,
                    input_sha256=digest,
                    binary_sha256=hashes[name],
                )
                print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
