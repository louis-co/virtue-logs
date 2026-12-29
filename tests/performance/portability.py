"""Check HTTP receipts and exact post-restart rows on a disposable local store."""

import argparse
import concurrent.futures
import gzip
import hashlib
import http.client
import json
import random
import signal
import subprocess
import tempfile
import time
from collections import Counter
from pathlib import Path

from run import TENANT, Node

SHAPES = (
    "flat",
    "objects",
    "unicode",
    "churn",
    "wide",
    "deep",
    "streams",
    "mixed",
    "numbers",
    "timestamps",
    "long",
    "duplicates",
)
# GOMAXPROCS, writers, rows per POST, compression, shutdown, extra server flags
PROFILES = {
    "evolution": (2, 4, 333, True, "kill", ["-storage.hotBytes=2MiB"]),
    "serial": (1, 1, 1, False, "clean", []),
    "small": (
        1,
        1,
        31,
        True,
        "clean",
        ["-memory.allowedBytes=16MiB", "-storage.hotBytes=256KiB"],
    ),
    "burst": (4, 8, 257, False, "kill", []),
    "boundary": (
        2,
        2,
        1025,
        True,
        "kill",
        ["-storage.hotBytes=512KiB", "-storage.compressedBufferBytes=0"],
    ),
    "buffered": (2, 4, 128, False, "clean", ["-storage.durability=buffered"]),
}
LOGS = (
    "Android",
    "Apache",
    "BGL",
    "HDFS",
    "HPC",
    "Hadoop",
    "Linux",
    "Mac",
    "OpenSSH",
    "OpenStack",
    "Windows",
    "Zookeeper",
)
ROUTE = "/insert/jsonline?_stream_fields=source"
BASE = 1704153600


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def event(shape, i, logs):
    if shape == "duplicates":
        i //= 3
    source = "app" + str(i % 9)
    message = f"request {i}"
    ns = BASE * 10**9 + i
    stamp = ns
    attrs = {}
    if shape == "evolution":
        # Independent per-row seeds let a failing example be regenerated.
        rng = random.Random(918273 + i)
        choices = [
            None,
            "",
            False,
            i,
            2**60 + i,
            "雪",
            [i, {"x": "<", "a": []}],
            {"v": i, "more": {"n": True}},
            ["a", None, True],
            {"v": "x"},
        ]
        for k in rng.sample(range(64), rng.randrange(1, 18)):
            attrs[f"dim_{k}"] = rng.choice(choices)
        attrs["vary"] = choices[i % len(choices)]
    elif shape == "objects":
        attrs = {
            "cart": {"items": [{"z": i, "a": [False, None, "<&>"]}, {}]},
            "other": [i, ["é", {"id": i}]],
        }
    elif shape == "unicode":
        message = 'Zürich 東京 🚲 שלום \n\t"\\\x00' + str(i)
        attrs = {"español": "🪵", "tags": ["\u2028", "a\tb", "&"]}
    elif shape == "churn":
        attrs = {f"k{i * 5 + j}": i + j for j in range(5)}
    elif shape == "wide":
        attrs = {f"field{j}": i * j for j in range(164)}
    elif shape == "deep":
        attrs = {"leaf": i}
        for _ in range(13):
            attrs = {"child": attrs}
    elif shape == "streams":
        source = "host" + str(i)
    elif shape == "mixed":
        attrs = {"state": [i, {"ok": True}, [], [None, {}], "", None, False][i % 7]}
    elif shape == "numbers":
        attrs = {"large": 2**63 + i, "negative": -(2**60) + i, "dec": i + 0.25}
    elif shape == "timestamps":
        # Unordered, multiple UTC days, equivalent numeric and ISO units.
        sec = BASE + (i % 3) * 86400 + i % 60
        stamp = [
            sec,
            sec * 1000,
            sec * 10**6,
            sec * 10**9,
            time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(sec)),
        ][i % 5]
        ns = sec * 10**9
    elif shape == "long":
        message += "x" * (65535 + i % 4)
    elif shape == "loghub":
        source, message = logs[i]
    elif shape not in ("flat", "duplicates"):
        raise ValueError(f"unknown shape {shape}")
    raw = {"seq": i, "source": source, "_time": stamp, "_msg": message, **attrs}
    if shape == "evolution":
        raw["timestamp"] = raw.pop("_time")
        raw["message"] = raw.pop("_msg")
    seconds, fraction = divmod(ns, 10**9)
    iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(seconds))
    if fraction:
        iso += ("." + str(fraction).zfill(9)).rstrip("0")
    expected = {
        "seq": str(i),
        "source": source,
        "_time": iso + "Z",
        "_msg": message,
        "_stream": '{source="' + source + '"}',
    }

    def flatten(values, prefix=""):
        for key, value in values.items():
            if isinstance(value, dict):
                flatten(value, prefix + key + ".")
            elif value is not None and value != "":
                text = value if isinstance(value, str) else compact(value)
                if isinstance(value, list):
                    for char in "<>&\u2028\u2029":
                        text = text.replace(char, f"\\u{ord(char):04x}")
                expected[prefix + key] = text

    flatten(attrs)
    return json.dumps(
        raw, ensure_ascii=False, separators=(",", ":")
    ).encode() + b"\n", expected


def fingerprint(row):
    return hashlib.sha256(compact(row).encode()).digest()


def post(port, job):
    route, body, encoding, count, bad = job
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    try:
        conn.request(
            "POST",
            route,
            body,
            {
                **TENANT,
                "Content-Encoding": encoding,
                "Content-Type": "application/x-ndjson",
            },
        )
        res = conn.getresponse()
        res.read()
        got = (
            res.status,
            res.getheader("X-Open-VLogs-Ingested"),
            res.getheader("X-Open-VLogs-Skipped"),
        )
        if got != (200, str(count), str(bad)):
            raise ValueError(f"receipt {got}, expected 200/{count}/{bad}")
    finally:
        conn.close()


def check(node, expected):
    raw = node.call(
        "/select/logsql/query", {"query": "*", "allow_partial_response": "0"}
    )
    found = Counter()
    for line in raw.splitlines():
        row = json.loads(line)
        if len(row.pop("_stream_id", "")) != 48:
            raise ValueError("missing stream ID")
        found[fingerprint(row)] += 1
    if found != expected:
        raise ValueError(
            f"missing {sum((expected - found).values())}, unexpected {sum((found - expected).values())}"
        )


def exercise(binary, profile, shape, logs, smoke):
    cpus, writers, batch, compress, stop, flags = PROFILES[profile]
    n = 96 if profile == "serial" or smoke else 2305
    route = ROUTE
    if shape == "evolution":
        n = 96 if smoke else 50000
        route += "&_time_field=timestamp&_msg_field=message"
    if shape == "long":
        n = min(n, 80)
    if shape == "loghub":
        n = len(logs)
    jobs, expected, pending = [], Counter(), []
    digest = hashlib.sha256()
    for i in range(n):
        line, row = event(shape, i, logs)
        expected[fingerprint(row)] += 1
        pending.append(line)
        if len(pending) == batch or i + 1 == n:
            bad = int(profile == "boundary")
            body = b"".join(pending)
            if bad:
                body = pending[0] + b"{invalid\n" + body[len(pending[0]) :]
            digest.update(body)
            jobs.append(
                (
                    route,
                    gzip.compress(body, mtime=0) if compress else body,
                    "gzip" if compress else "identity",
                    len(pending),
                    bad,
                )
            )
            pending.clear()
    with tempfile.TemporaryDirectory() as tmp:
        node = Node(
            "virtue", binary, Path(tmp) / "node", ["-retentionPeriod=20y", *flags], cpus
        )
        node.start()
        try:
            with concurrent.futures.ThreadPoolExecutor(writers) as pool:
                start = time.perf_counter()
                list(pool.map(lambda job: post(node.port, job), jobs))
                elapsed = time.perf_counter() - start
                if stop == "kill":
                    node.proc.kill()
                    if node.proc.wait(timeout=15) != -signal.SIGKILL:
                        raise RuntimeError("unexpected process exit")
                    node.close_client()
        finally:
            if node.proc.poll() is None:
                node.stop()
        node.start()
        try:
            check(node, expected)
        finally:
            node.stop()
    return {
        "profile": profile,
        "shape": shape,
        "rows": n,
        "batches": len(jobs),
        "skipped": sum(job[4] for job in jobs),
        "ack_ms": round(elapsed * 1000, 3),
        "input_sha256": digest.hexdigest(),
    }


def read_logs(directory):
    logs = []
    if directory:
        for source in LOGS:
            lines = (
                (directory / (source + ".log")).read_text(encoding="utf-8").splitlines()
            )
            if len(lines) != 2000:
                raise ValueError(f"expected 2000 lines for {source}")
            logs.extend((source, line) for line in lines)
    return logs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--profile", choices=PROFILES, action="append")
    parser.add_argument(
        "--loghub", type=Path, help="directory with 12 <source>.log samples"
    )
    parser.add_argument(
        "--smoke", action="store_true", help="short fixtures for emulators"
    )
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    logs = read_logs(args.loghub)
    failures = 0
    for profile in args.profile or PROFILES:
        shapes = ["evolution"] if profile == "evolution" else list(SHAPES)
        if logs and profile not in ("serial", "evolution"):
            shapes.append("loghub")
        for shape in shapes:
            try:
                result = exercise(binary, profile, shape, logs, args.smoke)
            except (
                OSError,
                ValueError,
                RuntimeError,
                http.client.HTTPException,
                subprocess.TimeoutExpired,
            ) as err:
                result = {"profile": profile, "shape": shape, "error": str(err)[:300]}
                failures += 1
            print(json.dumps(result), flush=True)
    if failures:
        raise SystemExit(f"{failures} checks failed")


if __name__ == "__main__":
    main()
