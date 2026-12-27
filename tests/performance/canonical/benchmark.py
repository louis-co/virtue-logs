#!/usr/bin/env python3
"""Compare two local binaries on small synthetic versions of published workloads.

Both servers must return the independently computed answers to every query.
Only disposable loopback databases are used. See docs/benchmark-workloads.md.
"""

import argparse
import concurrent.futures
import hashlib
import itertools
import json
import os
import platform
import random
import re
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from workloads import SOURCES, Fixture

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from run import TENANT, Node, emit, millis, percentile

REFERENCE = "victorialogs"
CANDIDATE = "open_vlogs"
FLAGS = ["-retentionPeriod=20y"]  # Override the short retention in run.Node.


def identity(binary, root):
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise ValueError(f"expected a trusted local executable: {binary}")
    version = subprocess.run(
        [str(binary), "-version"],
        env={
            "HOME": str(root),
            "PATH": os.environ["PATH"],
            "TZ": "UTC",
            "GOMAXPROCS": "1",
        },
        cwd=root,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=10,
        check=True,
    ).stdout.strip()
    digest = hashlib.sha256()
    with binary.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(block)
    return {"version": version, "sha256": digest.hexdigest()}


def canonical(rows, ordered):
    # Sorting the list for unordered queries retains duplicate multiplicity.
    items = [json.dumps(row, sort_keys=True, separators=(",", ":")) for row in rows]
    if not ordered:
        items.sort()
    return items


def sha(rows):
    return hashlib.sha256("\n".join(rows).encode()).hexdigest()


class Check:
    def __init__(self, case):
        self.case = case
        self.args = case.params
        self.expected = canonical(
            [{k: str(v) for k, v in row.items()} for row in case.expected], case.ordered
        )
        self.info = {
            "request": self.args,
            "rows": len(self.expected),
            "ordered": case.ordered,
            "ignore_stream_id_value": case.full_logs,
            "expected_sha256": sha(self.expected),
        }

    def validate(self, raw):
        rows = [json.loads(line) for line in raw.splitlines() if line]
        if self.case.full_logs:
            # IDs are local to each engine. Require one, verify _stream and
            # every other field including timestamp, message and trace ID.
            for row in rows:
                stream_id = row.pop("_stream_id", None)
                if not isinstance(stream_id, str) or not stream_id:
                    raise ValueError(f"{self.case.name}: missing _stream_id")
        actual = canonical(rows, self.case.ordered)
        if actual != self.expected:
            diff = next(
                i
                for i, pair in enumerate(itertools.zip_longest(actual, self.expected))
                if pair[0] != pair[1]
            )
            raise ValueError(
                f"{self.case.name}: expected {len(self.expected)} rows, got {len(actual)}, "
                f"first differing index {diff}, expected digest {self.info['expected_sha256']}, "
                f"got {sha(actual)}"
            )
        return sha(actual)

    def execute(self, node):
        start = time.perf_counter()
        raw = node.call("/select/logsql/query", self.args)
        elapsed = time.perf_counter() - start
        return elapsed, len(raw), self.validate(raw)


def distribution(durations):
    return {
        "p50_ms": millis(statistics.median(durations)),
        "p95_ms": millis(percentile(durations, 0.95)),
    }


def write_batches(node, fixture, writers):
    # Fixed worker count limits both the number of pending Python tasks and
    # resident payloads. pread avoids shared file-position state and re-encoding.
    def send(worker):
        times = []
        try:
            for i in range(worker, len(fixture.offsets) - 1, writers):
                off, end = fixture.offsets[i : i + 2]
                data = os.pread(fixture.file.fileno(), end - off, off)
                if len(data) != end - off:
                    raise OSError("short read of generated fixture")
                start = time.perf_counter()
                node.call(fixture.path, data)
                times.append(time.perf_counter() - start)
        finally:
            node.close_client()
        return times

    with concurrent.futures.ThreadPoolExecutor(max_workers=writers) as pool:
        return list(itertools.chain.from_iterable(pool.map(send, range(writers))))


def ingest(node, fixture, writers, verify):
    result = {"startup_ms": node.start()}
    try:
        start = time.perf_counter()
        batches = write_batches(node, fixture, writers)
        ack = time.perf_counter()
        node.call("/internal/force_flush", b"")
        flushed = time.perf_counter()
    finally:
        result["ingest_process"] = node.stop()
    stopped = time.perf_counter()
    result["readback_startup_ms"] = node.start()
    try:
        query_s, _, digest = verify.execute(node)
        verified = time.perf_counter()
    finally:
        result["readback_process"] = node.stop()
    result.update(
        batch_ack=distribution(batches),
        flush_ms=millis(flushed - ack),
        shutdown_ms=millis(stopped - flushed),
        readback_query_ms=millis(query_s),
        readback_sha256=digest,
    )
    for label, finish in (
        ("ack", ack),
        ("through_flush", flushed),
        ("through_shutdown", stopped),
        ("end_to_end", verified),
    ):
        result[label + "_ms"] = millis(finish - start)
        result[label + "_rows_per_s"] = round(fixture.n / (finish - start))
    return result


def storage(node, fixture):
    # Include metadata, indexes, WAL and data. Exclude process logs and input.
    size = blocks = count = 0
    for path in node.db.rglob("*"):
        if path.is_file():
            st = path.stat()
            size += st.st_size
            blocks += st.st_blocks
            count += 1
    if not size:
        raise ValueError(f"{node.name}: empty store after restart")
    return {
        "files": count,
        "data_bytes": size,
        "allocated_bytes": blocks * 512,
        "bytes_per_row": round(size / fixture.n, 3),
        "compression_ratio": round(fixture.bytes / size, 5),
    }


def queries(node, checks, runs, seed):
    results = {}
    for name, check in checks.items():
        result = {"process_cold_startup_ms": node.start()}
        try:
            elapsed, _, _ = check.execute(node)
            result["process_cold_ms"] = millis(elapsed)
        finally:
            result["process_cold_usage"] = node.stop()
        results[name] = result

    startup = node.start()
    try:
        for name, check in checks.items():
            elapsed, size, digest = check.execute(node)
            results[name].update(
                first_ms=millis(elapsed), first_body_bytes=size, observed_sha256=digest
            )
        samples = {name: [] for name in checks}
        order = list(checks)
        rng = random.Random(seed)
        for _ in range(runs):
            rng.shuffle(order)
            for name in order:
                samples[name].append(checks[name].execute(node)[0])
        for name, values in samples.items():
            results[name].update(
                distribution(values), samples_ms=list(map(millis, values))
            )
    finally:
        usage = node.stop()
    return {"queries": results, "query_startup_ms": startup, "query_process": usage}


def benchmark(node, fixture, checks, verify, opts):
    result = {"ingest": ingest(node, fixture, opts.writers, verify)}
    result["storage"] = storage(node, fixture)
    result.update(queries(node, checks, opts.runs, opts.seed))
    result["max_process_peak_rss"] = max(
        result["ingest"]["ingest_process"]["peak_rss"],
        result["ingest"]["readback_process"]["peak_rss"],
        result["query_process"]["peak_rss"],
        *(q["process_cold_usage"]["peak_rss"] for q in result["queries"].values()),
    )
    return result


def ratios(results):
    """All ratios are candidate divided by reference, never inverted."""
    a, b = results[CANDIDATE], results[REFERENCE]

    def divide(x, y):
        return round(x / y, 5) if y else None

    columns = ("process_cold_ms", "first_ms", "p50_ms", "p95_ms")
    return {
        "ack_rows_per_s": divide(
            a["ingest"]["ack_rows_per_s"], b["ingest"]["ack_rows_per_s"]
        ),
        "end_to_end_rows_per_s": divide(
            a["ingest"]["end_to_end_rows_per_s"], b["ingest"]["end_to_end_rows_per_s"]
        ),
        "data_bytes": divide(a["storage"]["data_bytes"], b["storage"]["data_bytes"]),
        "max_process_peak_rss": divide(
            a["max_process_peak_rss"], b["max_process_peak_rss"]
        ),
        "queries": {
            name: {key: divide(q[key], b["queries"][name][key]) for key in columns}
            for name, q in a["queries"].items()
        },
    }


def run(opts):
    binaries = {CANDIDATE: opts.binary.resolve(), REFERENCE: opts.reference.resolve()}
    order = list(binaries)
    if opts.reference_first:
        order.reverse()
    with tempfile.TemporaryDirectory(prefix="ov-canonical-") as tmp:
        info = {name: identity(path, Path(tmp)) for name, path in binaries.items()}
        if not re.search(
            r"victoria-logs-.*-tags-v1\.5[67]\.0-0-g[0-9a-f]+\b",
            info[REFERENCE]["version"],
        ):
            raise ValueError(
                "use the released VictoriaLogs v1.56.0 or v1.57.0 reference binary"
            )
        if not info[CANDIDATE]["version"].startswith("open-vlogs "):
            raise ValueError("candidate must be an Open VLogs binary")
        report = {
            "format": "open-vlogs-canonical-v1",
            "synthetic": True,
            "process_cold_only": True,
            "os_page_cache_cleared": False,
            "machine": platform.machine(),
            "system": platform.system(),
            "release": platform.release(),
            "python": platform.python_version(),
            "binaries": info,
            "order": order,
            "tenant": TENANT,
            "server_flags": ["-inmemoryDataFlushInterval=5s", *FLAGS],
            "seed": opts.seed,
            "gomaxprocs": opts.cpus,
            "batch": opts.batch,
            "writers": opts.writers,
            "runs": opts.runs,
            "workloads": {},
        }
        names = SOURCES if opts.workload == "all" else (opts.workload,)
        for name in names:
            # Delete each workload's data files before building the next.
            with (
                tempfile.TemporaryDirectory(dir=tmp) as root,
                tempfile.TemporaryFile(dir=root) as f,
            ):
                data = Fixture(name, opts.rows, opts.batch, opts.seed, f)
                checks = {case.name: Check(case) for case in data.cases}
                verify = Check(data.persisted)
                engines = {}
                for engine in order:
                    print(
                        f"Checking {name}: {engine}, {data.n} rows, {len(checks)} queries",
                        file=sys.stderr,
                        flush=True,
                    )
                    node = Node(
                        engine, binaries[engine], Path(root) / engine, FLAGS, opts.cpus
                    )
                    engines[engine] = benchmark(node, data, checks, verify, opts)
                report["workloads"][name] = {
                    "input": {
                        "path": data.path,
                        "sha256": data.sha256,
                        "bytes": data.bytes,
                        "rows": data.n,
                        "streams": data.streams,
                        "first": data.first,
                        "last": data.last,
                        "batches": len(data.offsets) - 1,
                    },
                    "readback": verify.info,
                    "checks": {key: check.info for key, check in checks.items()},
                    "engines": engines,
                    "open_vlogs_over_victorialogs": ratios(engines),
                }
    return report


def arguments(args=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default=Path("bin/open-vlogs"), type=Path)
    parser.add_argument(
        "--reference",
        type=Path,
        default=os.getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY"),
        help="local path to a released VictoriaLogs v1.56.0 or v1.57.0 binary",
    )
    parser.add_argument("--workload", choices=["all", *SOURCES], default="all")
    parser.add_argument("--reference-first", action="store_true")
    parser.add_argument("--rows", type=int, default=5000, help="events per workload")
    parser.add_argument("--seed", type=int, default=20261225)
    parser.add_argument("--batch", type=int, default=512)
    parser.add_argument("--writers", type=int, default=2)
    parser.add_argument(
        "--runs", type=int, default=9, help="repeat passes after the first pass"
    )
    parser.add_argument(
        "--cpus", type=int, default=2, help="GOMAXPROCS for each server"
    )
    opts = parser.parse_args(args)
    if not opts.reference:
        parser.error("supply --reference or set OPEN_VLOGS_TEST_REFERENCE_BINARY")
    for field, low, high in [
        ("rows", 500, 1_000_000),
        ("batch", 16, 8192),
        ("writers", 1, 16),
        ("cpus", 1, 128),
        ("runs", 1, 200),
    ]:
        if not low <= getattr(opts, field) <= high:
            parser.error(f"--{field} must be in [{low}, {high}]")
    return opts


if __name__ == "__main__":
    emit(sys.stdout, run(arguments()))
