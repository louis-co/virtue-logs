#!/usr/bin/env python3
"""Compare HTTP success and process-crash recovery on disposable local stores."""

import argparse
import hashlib
import json
import os
import signal
import tempfile
import time
from collections import Counter
from pathlib import Path

from run import Dataset, Node


def canonical(row):
    return tuple(sorted(row.items()))


def fixture():
    # Use exactly the same request bytes in every run. Check all fields and
    # multiplicity against a separately constructed expectation on restart.
    data = Dataset(8192, 1024, "service", 20261225)
    expected = Counter()
    for batch in data.batches:
        for line in batch.splitlines():
            row = json.loads(line)
            sec, sub = divmod(row["_time"], 1_000_000_000)
            stamp = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(sec))
            fraction = f".{sub:09d}".rstrip("0").rstrip(".")
            row["_time"] = stamp + fraction + "Z"
            row["_stream"] = '{region="%s",service="%s"}' % (
                row["region"], row["service"]
            )
            expected[canonical({k: str(v) for k, v in row.items()})] += 1
    return data, expected


def inventory(node):
    found = Counter()
    body = node.call("/select/logsql/query", {"query": "*"})
    for line in body.splitlines():
        row = json.loads(line)
        if not row.pop("_stream_id", None):
            raise ValueError("missing stream ID")
        found[canonical(row)] += 1
    return found


def recover(name, binary, root, mode, batches, expected):
    node = Node(name, binary, root, [], 4)
    node.start()
    try:
        for batch in batches:
            node.insert(batch)
        if mode == "visible":
            # The reference documents this as making pending rows searchable.
            # Confirm visibility before killing the process.
            node.call("/internal/force_flush", b"")
            if inventory(node) != expected:
                raise ValueError("not all submitted rows were searchable before crash")
        if mode == "delayed":
            time.sleep(12)  # More than two configured five-second intervals.
        if mode != "graceful":
            # No read, wait, flush or other RPC between final success and
            # SIGKILL in the immediate case. The host itself stays running.
            node.proc.kill()
            if node.proc.wait(timeout=10) != -signal.SIGKILL:
                raise RuntimeError("unexpected process exit")
            node.close_client()
    finally:
        if node.proc.poll() is None:
            node.stop()
    node.start()
    try:
        return inventory(node)
    finally:
        node.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("bin/open-vlogs"))
    parser.add_argument("--reference", type=Path,
                        default=os.environ.get("OPEN_VLOGS_TEST_REFERENCE_BINARY"))
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    if not args.reference or not 1 <= args.runs <= 100:
        parser.error("supply a reference binary and 1–100 runs")
    engines = [("open-vlogs", args.binary.resolve(strict=True)),
               ("victorialogs", args.reference.resolve(strict=True))]
    if engines[0][1].samefile(engines[1][1]):
        parser.error("supply distinct executables")
    data, expected = fixture()
    print("rows per run", data.n, "input sha256",
          hashlib.sha256(b"".join(data.batches)).hexdigest())
    for name, binary in engines:
        print(name, "sha256", hashlib.sha256(binary.read_bytes()).hexdigest())
    failed = False
    for run in range(1, args.runs + 1):
        for mode in ("graceful", "visible", "immediate", "delayed"):
            for name, binary in engines:
                with tempfile.TemporaryDirectory(prefix="ov-ack-") as root:
                    found = recover(name, binary, Path(root), mode, data.batches, expected)
                missing = sum((expected - found).values())
                extra = sum((found - expected).values())
                print(run, mode, name, "matched", data.n - missing,
                      "missing", missing, "extra", extra, flush=True)
                # Never require the comparison server to lose anything.
                require_all = name == "open-vlogs" or mode in ("graceful", "delayed")
                if extra or (missing and require_all):
                    failed = True
        engines.reverse()
    if failed:
        raise SystemExit("unexpected missing or changed records")


if __name__ == "__main__":
    main()
