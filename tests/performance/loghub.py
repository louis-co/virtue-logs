"""Isolate batch size and writer count on fixed Loghub messages."""

import argparse
import concurrent.futures
import hashlib
import json
import tempfile
import time
from collections import Counter
from pathlib import Path

from portability import ROUTE, check, event, fingerprint, read_logs
from run import Node


def measure(binary, name, posts, writers, expected):
    with tempfile.TemporaryDirectory() as tmp:
        node = Node(name, binary, Path(tmp) / "node", ["-retentionPeriod=20y"], 2)
        node.start()
        try:
            start = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(writers) as pool:
                list(pool.map(lambda body: node.call(ROUTE, body), posts))
            ack = time.perf_counter() - start
            node.call("/internal/force_flush", b"")
        finally:
            usage = node.stop()
        shutdown = time.perf_counter() - start
        node.start()
        try:
            check(node, expected)
        finally:
            node.stop()
        return {
            "engine": name,
            "ack_s": ack,
            "through_shutdown_s": shutdown,
            "ingest": usage,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("loghub", "binary", "reference"):
        parser.add_argument("--" + key, type=Path, required=True)
    args = parser.parse_args()
    logs = read_logs(args.loghub)
    expected = Counter()
    lines = []
    for i in range(len(logs)):
        line, row = event("loghub", i, logs)
        lines.append(line)
        expected[fingerprint(row)] += 1
    digest = hashlib.sha256(b"".join(lines)).hexdigest()
    targets = {"virtue": args.binary.resolve(), "victoria": args.reference.resolve()}
    for order in (list(targets), list(reversed(targets))):
        for batch in (64, 512, 2048):
            posts = [
                b"".join(lines[i : i + batch]) for i in range(0, len(lines), batch)
            ]
            for writers in (1, 4):
                for name in order:
                    result = measure(targets[name], name, posts, writers, expected)
                    result.update(
                        batch=batch,
                        writers=writers,
                        rows=len(lines),
                        input_sha256=digest,
                    )
                    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
