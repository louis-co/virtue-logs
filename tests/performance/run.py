#!/usr/bin/env python3
"""Compare two isolated log servers on the same verified synthetic events.

No existing URL or database is accepted. Only local executables are run.
The driver has no third-party dependencies. See docs/benchmarks.md.
"""

import argparse
import concurrent.futures
import datetime as dt
import hashlib
import http.client
import json
import math
import os
import pathlib
import platform
import random
import re
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from collections import Counter

PATH = pathlib.Path
SECOND = 1_000_000_000
START = (int(time.time()) // 86400 - 1) * 86400 * SECOND
SERVICES = (
    "checkout",
    "payments",
    "identity",
    "gateway",
    "inventory",
    "worker",
    "search",
    "delivery",
)
REGIONS = ("us-east", "us-west", "eu-central", "ap-southeast")
MESSAGES = (
    "GET /orders/%d HTTP/1.1 200",
    "Reserved item %d from local inventory",
    "Token refreshed for session %d",
    "Payment authorization completed for order %d",
    "Route matched /accounts/%d/profile",
    "Job %d finished in batch worker",
)
TENANT = {"AccountID": "28", "ProjectID": "4"}


def utc(ns):
    return dt.datetime.fromtimestamp(ns / SECOND, tz=dt.timezone.utc).isoformat(
        timespec="microseconds"
    )


def percentile(values, fraction):
    return sorted(values)[math.ceil(fraction * len(values)) - 1]


def millis(s):
    return round(s * 1000, 3)


def emit(stream, data):
    print(json.dumps(data, separators=(",", ":")), file=stream, flush=True)


class Dataset:
    def __init__(self, n, batch, kind, seed, start=START):
        self.start = start
        self.n = n
        self.kind = kind
        self.counts, self.totals, self.levels = Counter(), Counter(), Counter()
        self.batches = []
        self.bytes = 0
        buf = bytearray()
        rng = random.Random(seed)
        order = list(range(n))
        # Timestamp order within any batch must not be assumed. Keep batches
        # roughly chronological so selective time-range pruning is meaningful.
        for k in range(0, n, batch):
            group = order[k : k + batch]
            rng.shuffle(group)
            order[k : k + batch] = group
        self.delta = 1_000_000
        self.errors = self.phrases = 0
        self.rare = ""
        self.window = max(1, n // 20)
        for ordinal, i in enumerate(order):
            ns = self.start + i * self.delta
            x = rng.getrandbits(32)
            service = SERVICES[x % len(SERVICES)]
            region = REGIONS[(x >> 8) % len(REGIONS)]
            user = (x // 17) % 50_000
            status = 500 if i % 37 == 0 else 429 if i % 23 == 0 else 200
            level = "error" if status == 500 else "warn" if status == 429 else "info"
            duration = 8 + (x >> 13) % 800
            trace = f"{rng.getrandbits(64):016x}{i:016x}"
            if i == n // 2:
                self.rare = trace
            if level == "error" and service == "payments":
                self.errors += 1
            if status == 500:
                message = f"upstream deadline exceeded on attempt {i % 4 + 1}"
                self.phrases += 1
            else:
                message = MESSAGES[(x >> 20) % len(MESSAGES)] % user
            log = {
                "_time": ns,
                "_msg": message,
                "seq": i,
                "service": service,
                "region": region,
                "level": level,
                "status": status,
                "user_id": user,
                "duration_ms": duration,
                "trace_id": trace,
            }
            if kind == "wide":
                log["attributes"] = {
                    f"dimension_{j}": (x + j) % (31 + j) for j in range(48)
                }
                log[f"optional_{i % 101}"] = user
                log["request"] = {
                    "path": f"/orders/{user}",
                    "agent": f"test-{x % 7}",
                }
            elif kind == "sparse":
                log[f"key_{i % 200:03d}"] = user
                if status == 500:
                    log["exception"] = {"type": "UpstreamTimeout", "retry": True}
            self.counts[service] += 1
            self.totals[service] += duration
            self.levels[level] += 1
            buf += (
                json.dumps(log, ensure_ascii=False, separators=(",", ":")).encode()
                + b"\n"
            )
            if (ordinal + 1) % batch == 0 or ordinal + 1 == n:
                self.batches.append(bytes(buf))
                self.bytes += len(buf)
                buf.clear()

    def tests(self):
        def count(n):
            return lambda rows: len(rows) == 1 and int(rows[0]["n"]) == n

        def services(rows):
            return len(rows) == len(self.counts) and {
                r["service"]: (int(r["n"]), int(r["total_ms"])) for r in rows
            } == {k: (v, self.totals[k]) for k, v in self.counts.items()}

        def latest(rows):
            return len(rows) == 100 and sorted(int(row["seq"]) for row in rows) == list(
                range(self.n - 100, self.n)
            )

        def hits(rows):
            if len(rows) != 1:
                return False
            series = rows[0]["hits"]
            return {
                s["fields"]["level"]: sum(map(int, s["values"])) for s in series
            } == self.levels

        exact = 'trace_id:="' + self.rare + '"'
        start = self.n // 4
        end = start + self.window
        return [
            ("count", "query", {"query": "* | stats count() as n"}, count(self.n)),
            (
                "exact_trace",
                "query",
                {"query": exact},
                lambda r: len(r) == 1 and int(r[0]["seq"]) == self.n // 2,
            ),
            ("latest_100", "query", {"query": "*", "limit": 100}, latest),
            (
                "phrase",
                "query",
                {"query": '"deadline exceeded" | stats count() as n'},
                count(self.phrases),
            ),
            (
                "filter",
                "query",
                {"query": "service:=payments level:=error | stats count() as n"},
                count(self.errors),
            ),
            (
                "time_slice",
                "query",
                {
                    "query": "* | stats count() as n",
                    "start": utc(self.start + start * self.delta),
                    "end": utc(self.start + end * self.delta),
                },
                count(self.window),
            ),
            (
                "group",
                "query",
                {
                    "query": "* | stats by (service) count() as n, sum(duration_ms) as total_ms"
                },
                services,
            ),
            (
                "hits",
                "hits",
                {
                    "query": "*",
                    "field": "level",
                    "step": "10s",
                    "start": utc(self.start),
                    "end": utc(self.start + self.n * self.delta),
                },
                hits,
            ),
        ]


def linux_peak_rss(pid):
    # Linux wait4 can include the driver's RSS from before exec. VmHWM
    # belongs to the server's address space and disappears on exit.
    for line in PATH(f"/proc/{pid}/status").read_bytes().splitlines():
        if line.startswith(b"VmHWM:"):
            fields = line.split()
            if len(fields) == 3 and fields[2] == b"kB" and fields[1].isdigit():
                kb = int(fields[1])
                if 0 < kb < 1 << 53:
                    return kb * 1024
            break
    raise ValueError(f"missing or invalid VmHWM for server pid {pid}")


class Node:
    def __init__(self, name, executable, root, flags, cpus):
        self.name, self.bin, self.root, self.flags, self.cpus = (
            name,
            executable,
            root,
            flags,
            cpus,
        )
        self.db = root / "data"
        self.proc = None
        self.clients = threading.local()
        self.connections = []

    def start(self):
        self.root.mkdir(exist_ok=True)
        logfile = self.root / "startup.log"
        cmd = [
            str(self.bin),
            "-httpListenAddr=127.0.0.1:0",
            "-storageDataPath=" + str(self.db),
            "-inmemoryDataFlushInterval=5s",
            "-retentionPeriod=7d",
            *self.flags,
        ]
        started = time.monotonic()
        with logfile.open("wb") as log:
            self.proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                cwd=self.root,
                env={
                    "HOME": str(self.root),
                    "PATH": os.environ["PATH"],
                    "TZ": "UTC",
                    "GOMAXPROCS": str(self.cpus),
                },
            )
        try:
            while time.monotonic() - started < 30:
                output = logfile.read_text(errors="replace")
                if self.proc.poll() is not None:
                    raise RuntimeError("startup failed " + output[-1500:])
                match = re.search(
                    r"(?:started server at|listening at) http://127\.0\.0\.1:(\d+)/",
                    output,
                )
                if match:
                    self.port = int(match[1])
                    break
                time.sleep(0.01)
            else:
                raise TimeoutError("server never listened")
            self.call("/health")
        except BaseException:
            self.close_client()
            self.proc.kill()
            self.proc.wait()
            raise
        return millis(time.monotonic() - started)

    def close_client(self):
        client = getattr(self.clients, "connection", None)
        if client is not None:
            client.close()
            del self.clients.connection

    def stop(self):
        # Worker-local values disappear when the thread pool exits. Keep a
        # reference so that every connection is explicitly closed, even on
        # a failed assertion or before starting the same node again.
        for connection in self.connections:
            connection.close()
        self.connections.clear()
        self.clients = threading.local()
        # Always stop and reap the server, even if procfs is unavailable.
        rss_error = None
        if sys.platform == "linux":
            try:
                peak_rss = linux_peak_rss(self.proc.pid)
            except (OSError, ValueError) as exc:
                rss_error = exc
        os.kill(self.proc.pid, signal.SIGINT)
        deadline = time.monotonic() + 90
        while True:
            pid, status, usage = os.wait4(self.proc.pid, os.WNOHANG)
            if pid:
                break
            if time.monotonic() >= deadline:
                self.proc.kill()
                self.proc.wait()
                raise TimeoutError("server shutdown timed out")
            time.sleep(0.001)
        self.proc.returncode = os.waitstatus_to_exitcode(status)
        if self.proc.returncode != 0:
            raise RuntimeError(f"{self.name} exited {self.proc.returncode}")
        if rss_error is not None:
            raise RuntimeError("cannot measure server peak RSS") from rss_error
        if sys.platform != "linux":
            peak_rss = usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024)
        return {
            "peak_rss": peak_rss,
            "cpu_seconds": round(usage.ru_utime + usage.ru_stime, 4),
        }

    def call(self, path, data=None):
        c = getattr(self.clients, "connection", None)
        if c is None:
            c = self.clients.connection = http.client.HTTPConnection(
                "127.0.0.1", self.port, timeout=90
            )
            self.connections.append(c)
        headers = {**TENANT, "Accept-Encoding": "identity"}
        if isinstance(data, dict):
            headers["Content-Type"] = "application/x-www-form-urlencoded"
            data = urllib.parse.urlencode(data).encode()
        elif data:
            headers["Content-Type"] = "application/x-ndjson"
        c.request("POST" if data is not None else "GET", path, data, headers)
        resp = c.getresponse()
        content = resp.read()
        if (
            resp.getheader("X-Open-VLogs-Skipped", "0") != "0"
            or resp.status not in (200, 204)
            or resp.getheader("VL-Partial-Response", "false") != "false"
        ):
            raise RuntimeError(f"{self.name} {path} {resp.status} {content!r:.300}")
        return content

    def insert(self, payload):
        start = time.perf_counter()
        self.call("/insert/jsonline?_stream_fields=service,region", payload)
        return time.perf_counter() - start

    def query(self, test):
        name, api, args, check = test
        start = time.perf_counter()
        raw = self.call("/select/logsql/" + api, args)
        elapsed = time.perf_counter() - start
        rows = [json.loads(row) for row in raw.splitlines() if row]
        if not check(rows):
            raise ValueError(f"{self.name} failed {name}: {rows!r:.450}")
        return elapsed

    def run(self, data, concurrency, runs):
        print("Checking", self.name, data.kind, data.n, file=sys.stderr, flush=True)
        result = {
            "engine": self.name,
            "flags": self.flags,
            "binary_sha256": hashlib.sha256(self.bin.read_bytes()).hexdigest(),
            "version": subprocess.run(
                [str(self.bin), "-version"],
                capture_output=True,
                text=True,
                timeout=15,
                check=True,
            ).stdout.strip(),
        }
        result["start_ms"] = self.start()
        try:
            t0 = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
                durations = list(pool.map(self.insert, data.batches))
            t1 = time.perf_counter()
            self.call("/internal/force_flush", b"")
            t2 = time.perf_counter()
            result.update(
                {
                    "ack_rows_per_s": round(data.n / (t1 - t0)),
                    "ack_ms": millis(t1 - t0),
                    "batch_p50_ms": millis(statistics.median(durations)),
                    "batch_p95_ms": millis(percentile(durations, 0.95)),
                    "flush_ms": millis(t2 - t1),
                }
            )
        finally:
            result["ingest_process"] = self.stop()
        t3 = time.perf_counter()
        result["through_shutdown_rows_per_s"] = round(data.n / (t3 - t0))
        result["data_bytes"] = sum(
            x.stat().st_size for x in self.db.rglob("*") if x.is_file()
        )
        result["restart_ms"] = self.start()
        try:
            cases = data.tests()
            first = {}
            latencies = {case[0]: [] for case in cases}
            for case in cases:
                first[case[0]] = self.query(case)
            rng = random.Random(9)
            for _ in range(runs):
                rng.shuffle(cases)
                for case in cases:
                    latencies[case[0]].append(self.query(case))
            result["queries"] = {
                k: {
                    "first_ms": millis(first[k]),
                    "p50_ms": millis(statistics.median(values)),
                    "p95_ms": millis(percentile(values, 0.95)),
                    "samples_ms": list(map(millis, values)),
                }
                for k, values in latencies.items()
            }
        finally:
            result["query_process"] = self.stop()
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="bin/open-vlogs", type=PATH)
    parser.add_argument(
        "--reference", type=PATH, default=os.getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY")
    )
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--batch", type=int, default=1000)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--runs", type=int, default=9)
    parser.add_argument("--cpus", type=int, default=min(8, os.cpu_count() or 1))
    parser.add_argument("--seed", type=int, default=20261225)
    parser.add_argument(
        "--kind", choices=["service", "wide", "sparse"], default="service"
    )
    parser.add_argument(
        "--day",
        type=dt.date.fromisoformat,
        help="UTC event date (YYYY-MM-DD) within the seven-day retention window, default yesterday",
    )
    parser.add_argument("--reference-first", action="store_true")
    parser.add_argument(
        "--include-buffered",
        action="store_true",
        help="also time opt-in RAM acknowledgments in a separate process and database",
    )
    opts = parser.parse_args()
    if not (
        100 <= opts.rows <= 10_000_000
        and 1 <= opts.batch <= 100_000
        and 1 <= opts.writers <= 64
        and 1 <= opts.runs <= 500
        and 1 <= opts.cpus <= 256
    ):
        parser.error("invalid test parameter")
    start = START
    if opts.day:
        start = (opts.day - dt.date(1970, 1, 1)).days * 86400 * SECOND
        if not START - 5 * 86400 * SECOND <= start <= START + 86400 * SECOND:
            parser.error("choose today or one of the previous six UTC dates")
    fixtures = Dataset(opts.rows, opts.batch, opts.kind, opts.seed, start)
    digest = hashlib.sha256()
    for batch in fixtures.batches:
        digest.update(batch)
    report = {
        "dataset": opts.kind,
        "rows": opts.rows,
        "batch": opts.batch,
        "writers": opts.writers,
        "runs": opts.runs,
        "cpus": opts.cpus,
        "seed": opts.seed,
        "input_bytes": fixtures.bytes,
        "start": utc(start),
        "input_sha256": digest.hexdigest(),
        "platform": platform.platform(),
        "results": [],
    }
    targets = [("open-vlogs", opts.binary.resolve())]
    if opts.include_buffered:
        targets.append(("open-vlogs-buffered", opts.binary.resolve()))
    if opts.reference:
        targets.append(("victoria-logs", opts.reference.resolve()))
    if opts.reference_first:
        targets.reverse()
    with tempfile.TemporaryDirectory(prefix="ov-throughput-") as d:
        for name, executable in targets:
            report["results"].append(
                Node(
                    name,
                    executable,
                    PATH(d) / name,
                    ["-storage.durability=buffered"]
                    if name == "open-vlogs-buffered"
                    else [],
                    opts.cpus,
                ).run(fixtures, opts.writers, opts.runs)
            )
    emit(sys.stdout, report)


if __name__ == "__main__":
    main()
