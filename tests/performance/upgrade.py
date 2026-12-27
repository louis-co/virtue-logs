#!/usr/bin/env python3
"""Test an Open VLogs storage upgrade on a disposable store, without user data."""

import argparse
import json
import tempfile
import time
from collections import Counter
from pathlib import Path

from run import Dataset, Node


def events(node):
    rows = node.call("/select/logsql/query", {"query": "*"})
    return Counter(
        tuple(sorted(json.loads(row).items())) for row in rows.splitlines() if row
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-binary", required=True, type=Path)
    parser.add_argument("--binary", type=Path, default=Path("bin/open-vlogs"))
    opts = parser.parse_args()
    data = Dataset(8192, 1024, "sparse", 20261225)
    with tempfile.TemporaryDirectory(prefix="ov-upgrade-") as d:
        old = Node(
            "previous",
            opts.from_binary.resolve(),
            Path(d),
            ["-inmemoryDataFlushInterval=1h"],
            4,
        )
        new = Node(
            "current",
            opts.binary.resolve(),
            Path(d),
            ["-inmemoryDataFlushInterval=1h"],
            4,
        )
        old.start()
        try:
            for batch in data.batches[:4]:
                old.insert(batch)
            old.call("/internal/force_flush", b"")
            for batch in data.batches[4:]:
                old.insert(batch)
            expected = events(old)
            if sum(expected.values()) != data.n:
                raise ValueError("setup lost events")
        finally:
            old.proc.kill()
            old.proc.wait(timeout=10)
        print("Stopped previous process with sealed parts and an active write log.")
        new.start()
        try:
            if events(new) != expected:
                raise ValueError("upgrade changed events")
            for test in data.tests():
                new.query(test)
            new.call("/internal/force_flush", b"")
            for batch in data.batches:
                new.insert(batch)
            new.call("/internal/force_flush", b"")
            if events(new) != expected + expected:
                raise ValueError("mixed storage versions lost or changed events")
            new.call("/internal/force_merge", b"")
            deadline = time.monotonic() + 20
            while len(list(new.db.glob("partitions/*/part-*.ovl"))) != 1:
                if time.monotonic() > deadline:
                    raise TimeoutError("merge did not finish")
                time.sleep(0.02)
        finally:
            new.stop()
        new.start()
        try:
            if events(new) != expected + expected:
                raise ValueError("merged store changed across restart")
        finally:
            new.stop()
        print(
            "PASS 8,192 recovered events, all eight queries, 16,384 after merge and restart."
        )


if __name__ == "__main__":
    main()
