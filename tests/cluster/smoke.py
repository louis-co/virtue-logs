"""Exercise six real server processes with a storage outage and restart.

Run from the repository root after building bin/open-vlogs. All listeners are
on ephemeral loopback ports and all synthetic rows live in a fresh directory.
"""
import contextlib
import json
import os
import pathlib
import re
import selectors
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

BINARY = pathlib.Path(os.getenv("OV_BINARY", "bin/open-vlogs")).resolve()
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class Node:
    def __init__(self, root, name, *args):
        self.directory = root / name
        self.args = args
        self.process = None
        self.address = "127.0.0.1:0"

    def start(self):
        self.process = subprocess.Popen(
            [
                str(BINARY),
                "-httpListenAddr=" + self.address,
                "-storageDataPath=" + str(self.directory),
                "-inmemoryDataFlushInterval=1h",
                "-demo.disable",
                *self.args,
            ],
            env={"HOME": str(self.directory.parent), "PATH": os.environ["PATH"]},
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            with selectors.DefaultSelector() as events:
                events.register(self.process.stderr, selectors.EVENT_READ)
                if not events.select(timeout=10):
                    raise TimeoutError("server startup timed out")
                line = self.process.stderr.readline()
                match = re.search(r"listening at http://(127\.0\.0\.1:\d+)/", line)
                if not match:
                    raise RuntimeError(line)
                self.address = match.group(1)
            self.call("/health")
            return self
        except BaseException:
            self.stop(crash=True)
            raise

    def stop(self, crash=False):
        p, self.process = self.process, None
        if not p:
            return
        try:
            if p.poll() is None:
                p.send_signal(signal.SIGKILL if crash else signal.SIGINT)
                try:
                    p.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
                    raise
            if not crash and p.returncode:
                raise RuntimeError(p.stderr.read())
        finally:
            p.stderr.close()

    def call(self, path, data=None, status=200, headers=None):
        if isinstance(data, dict):
            data = urllib.parse.urlencode(data).encode()
        req = urllib.request.Request("http://" + self.address + path, data, headers or {})
        try:
            reply = HTTP.open(req, timeout=12)
        except urllib.error.HTTPError as err:
            reply = err
        with reply:
            body = reply.read().decode()
            if reply.status != status:
                raise RuntimeError((path, reply.status, body[:200]))
            if reply.headers.get("X-Open-VLogs-Error"):
                raise RuntimeError("incomplete response")
            return body, reply.headers

    def insert(self, n, start):
        events = (
            json.dumps(
                {
                    "service": ["db", "api", "queue"][i % 3],
                    "_msg": "Synthetic event " + str(i),
                    "sequence": i,
                    "level": "error" if i % 10 == 0 else "info",
                }
            )
            for i in range(start, start + n)
        )
        _, headers = self.call(
            "/insert/jsonline?_stream_fields=service",
            "\n".join(events).encode(),
            headers={"Content-Type": "application/x-ndjson"},
        )
        assert int(headers["X-Open-VLogs-Ingested"]) == n

    def query(self, query, **extra):
        text, _ = self.call("/select/logsql/query", {"query": query, **extra})
        return [json.loads(line) for line in text.splitlines()]


def exercise(root, stack):
    def node(name, *args):
        proc = Node(root, name, *args).start()
        stack.callback(proc.stop)
        return proc

    a = node("a")
    # A populated single node can become a shard without converting data.
    a.insert(120, 0)
    b = node("b", "-insert.disablePublic", "-select.disablePublic")
    nodes = "-storageNode=" + a.address + "," + b.address
    writer = node("writer", nodes, "-select.disable", "-insert.disableCompression")
    reader = node("reader", nodes, "-insert.disable", "-select.disableCompression")
    both = node("combined", nodes)
    single = node("baseline")
    assert not any(n.directory.exists() for n in (writer, reader, both))
    writer.call("/select/logsql/query", {"query": "*"}, status=404)
    reader.call("/insert/jsonline", b"{}", status=404)
    reader.call("/internal/rpc/insert", b"", status=404)
    writer.call("/internal/rpc/select/scan", b"", status=404)
    b.call("/select/logsql/query", {"query": "*"}, status=404)
    b.call("/insert/jsonline", b"{}", status=404)
    b.call("/internal/rpc/insert", b"", status=426)
    b.call("/internal/rpc/select/scan", b"", status=426)
    count = "* | stats count() as n"
    assert reader.query(count) == [{"n": "120"}]
    writer.insert(3000, 120)
    single.insert(3120, 0)
    assert reader.query(count) == [{"n": "3120"}]
    for query in [
        "* | stats by (service) count() events, quantile(0.95, sequence) as p95 | sort by (service)",
        "level:error | sort by (sequence desc) | limit 200 | fields sequence, _msg",
        "* | stats count_uniq(sequence) as cardinality",
    ]:
        assert reader.query(query) == single.query(query), query
    b.stop(crash=True)
    writer.insert(120, 3120)
    single.insert(120, 3120)
    reader.call("/select/logsql/query", {"query": count}, status=502)
    partial, h = reader.call(
        "/select/logsql/query", {"query": count, "allow_partial_response": "true"}
    )
    assert h.get("VL-Partial-Response") == "true"
    assert json.loads(partial)["n"] == "1740"
    b.start()
    assert reader.query(count) == [{"n": "3240"}]
    both.call("/internal/force_flush", b"")
    a.stop()
    a.start()
    actual = both.query("* | sort by (sequence) | fields sequence")
    assert [int(x["sequence"]) for x in actual] == list(range(3240))
    print("PASS: 3,240 event IDs, clean and crash recovery, split roles, partial reads and failover")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without Python optimization so assertions are enabled.")
    with tempfile.TemporaryDirectory(prefix="open-vlogs-cluster-") as tmp:
        with contextlib.ExitStack() as cleanup:
            exercise(pathlib.Path(tmp), cleanup)
