"""Replay the public one-million-row Bluesky shard on isolated local servers."""
import argparse
import concurrent.futures
import gzip
import hashlib
import json
import platform
import sys
import tempfile
import time
from pathlib import Path

from benchmark import FLAGS, Node, canonical, identity, sha

INSERT = "/insert/jsonline?_time_field=time_us&_stream_fields=kind,commit.collection,commit.operation"
DATA_SHA = "2e781e750b8826041763e48e87dbf6497162ca51501e67a098f64e2e011f0aa2"
QUERY_SHA = "4c8eeef9fba460ded9274e41efc58c2ccebef24c7fe5173fa1f395a691faf7e0"
ROWS = 1_000_000
BATCH = 5000
WRITERS = 4
CPUS = 2


def load(path):
    with path.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != DATA_SHA:
            raise ValueError("expected the original file_0001.json.gz")
    with gzip.open(path, "rb") as f:
        batches = []
        for _ in range(ROWS // BATCH):
            body = b"".join(f.readline() for _ in range(BATCH))
            if body.count(b"\n") != BATCH:
                raise ValueError("incomplete shard")
            batches.append(body)
        if f.read(1):
            raise ValueError("unexpected trailing rows")
    return batches


def query(node, text):
    start = time.perf_counter()
    raw = node.call("/select/logsql/query", {"query": text, "allow_partial_response": "0"})
    ms = round(1000 * (time.perf_counter() - start), 3)
    return ms, [json.loads(line) for line in raw.splitlines()]


def measure(name, binary, batches, queries):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        report = {"engine": name, **identity(binary, root)}
        node = Node(name, binary, root / "server", FLAGS, CPUS)
        node.start()
        try:
            start = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(WRITERS) as pool:
                list(pool.map(lambda b: node.call(INSERT, b), batches))
            report["ack_s"] = round(time.perf_counter() - start, 6)
            node.call("/internal/force_flush", b"")
        finally:
            report["ingest"] = node.stop()
        report["shutdown_s"] = round(time.perf_counter() - start, 6)
        report["disk_bytes"] = sum(p.stat().st_size for p in node.db.rglob("*") if p.is_file())
        node.start()
        try:
            _, count = query(node, "* | stats count() as n")
            if count != [{"n": str(ROWS)}]:
                raise ValueError("incorrect count on restart")
            report["rows"] = ROWS
            report["queries"] = []
            for text in queries:
                _, warmup = query(node, text)
                digest = sha(canonical(warmup, False))
                timings = []
                for _ in range(5):
                    ms, rows = query(node, text)
                    if sha(canonical(rows, False)) != digest:
                        raise ValueError("unstable query result")
                    timings.append(ms)
                report["queries"].append({"rows": len(warmup), "sha256": digest, "ms": timings})
        finally:
            report["readback"] = node.stop()
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("data", "queries", "baseline", "candidate", "reference"):
        parser.add_argument("--" + key, type=Path, required=True)
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("use Linux with procfs")
    if hashlib.sha256(args.queries.read_bytes()).hexdigest() != QUERY_SHA:
        parser.error("unexpected query file")
    queries = args.queries.read_text().splitlines()
    batches = load(args.data)
    print(json.dumps(dict(platform=platform.platform(), data_sha256=DATA_SHA,
                          queries_sha256=QUERY_SHA, batch=BATCH, writers=WRITERS,
                          gomaxprocs=CPUS, input_bytes=sum(map(len, batches)))), flush=True)
    engines = ["baseline", "candidate", "reference"]
    expected = None
    valid = True
    for i in range(3):
        for name in engines[i:] + engines[:i]:
            result = measure(name, getattr(args, name).resolve(), batches, queries)
            print(json.dumps(result), flush=True)
            hashes = [q["sha256"] for q in result["queries"]]
            if expected is None:
                expected = hashes
            if hashes != expected:
                valid = False
    if not valid:
        raise ValueError("query mismatch across engines, do not compare unmatched timings")


if __name__ == "__main__":
    main()
