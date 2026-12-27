"""Rehearse a quiesced historical move between disjoint 2- and 3-node pools.

Build bin/open-vlogs and bin/ovmigrate, then run python3 tests/cluster/rebalance.py.
Every child and simulated transport fault is confined to loopback and a private
temporary directory. No third-party Python packages or external credentials.
"""

import collections
import contextlib
import datetime
import http.client
import http.server
import json
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import urllib.parse

from smoke import Node

MIGRATE = pathlib.Path(os.getenv("OV_MIGRATE_BINARY", "bin/ovmigrate")).resolve()
START = 1780315200123456789
END = START + 4_000_000_009
WIDTH = 2_000_000_000
TENANTS = ("0:0", "7:9", "7:10")
BATCH = 37


def stamp(ns):
    seconds, nanos = divmod(ns, 1_000_000_000)
    dt = datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc)
    return f"{dt:%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z"


def headers(tenant, mime="application/x-www-form-urlencoded"):
    account, project = tenant.split(":")
    return {"AccountID": account, "ProjectID": project, "Content-Type": mime}


def ingest(node, tenant, rows, labels="service,zone"):
    data = "\n".join(json.dumps(row) for row in rows).encode()
    _, h = node.call(
        "/insert/jsonline?_stream_fields=" + labels,
        data,
        headers=headers(tenant, "application/stream+json"),
    )
    assert int(h["X-Open-VLogs-Ingested"]) == len(rows)


def seed(old, new):
    # Equal values on two tenants exercise isolation. The third has a
    # deliberately empty middle window, also preserved in the plan.
    for t in TENANTS:
        rows = []
        for i in range(720):
            w = i % 3
            if w == 1 and t == TENANTS[-1]:
                continue
            width = min(WIDTH, END - START - w * WIDTH)
            event = {
                "_time": stamp(START + w * WIDTH + (0, 1, width - 1)[i // 3 % 3]),
                "_msg": 'synthetic order "alpha"\nsecond line ⚙',
                "id": str(i),
                "service": ("api", "worker", "db")[i % 3],
                "zone": 'west, "depot"\n' + str(i % 5),
            }
            if i % 11 == 0:
                event["trace"] = "rare"
            rows.append(event)
            if i % 29 == 0:
                rows.extend([event, event])
        ingest(old, t, rows)
        # Same timestamp and fields, different membership in the stream.
        ingest(old, t, rows[:3], "service")
        for pool, guard in [(old, "source"), (new, "destination")]:
            ingest(
                pool,
                t,
                [
                    {"_time": stamp(n), "_msg": guard + " guard", "service": "out"}
                    for n in (START - 1, END)
                ],
            )

    # A resource label must not be replaced by the visible record attribute.
    def attr(value):
        return {"key": "service.name", "value": {"stringValue": value}}

    otlp = {
        "resourceLogs": [
            {
                "resource": {"attributes": [attr("resource")]},
                "scopeLogs": [
                    {
                        "logRecords": [
                            {
                                "timeUnixNano": str(START + 3),
                                "body": {"stringValue": "shadowed"},
                                "attributes": [attr("attribute")],
                            }
                        ]
                    }
                ],
            }
        ]
    }
    _, h = old.call(
        "/insert/opentelemetry/v1/logs",
        json.dumps(otlp).encode(),
        headers=headers(TENANTS[1], "application/json"),
    )
    assert int(h["X-Open-VLogs-Ingested"]) == 1
    old.call("/internal/force_flush", b"")


def query(node, tenant, count=False, guards=False, partial=False, status=200):
    form = {
        "query": "* | stats count() as n" if count else "*",
        "allow_partial_response": "1" if partial else "0",
        "start": stamp(START - int(guards)),
        "end": stamp(END + int(guards)),
    }
    body, h = node.call("/select/logsql/query", form, status, headers(tenant))
    if status != 200:
        return
    assert h["VL-Partial-Response"] == str(partial).lower()
    if count:
        return int(json.loads(body)["n"])
    # Independent full-row multiset, with only the storage-local ID removed.
    items = collections.Counter()
    for line in body.splitlines():
        row = json.loads(line)
        assert row.pop("_stream_id") and row["_stream"] and row["_time"]
        if row["_msg"] == "shadowed":
            assert row["service.name"] == "attribute" and "resource" in row["_stream"]
        items[json.dumps(row, sort_keys=True)] += 1
    return items


def audit(peers, frontend, tenant, expected):
    combined = collections.Counter()
    counts = []
    for peer in peers:
        rows = query(peer, tenant)
        count = query(peer, tenant, count=True)
        assert count == sum(rows.values()) and count > 0
        combined.update(rows)
        counts.append(count)
    assert combined == expected == query(frontend, tenant)
    assert sum(counts) == query(frontend, tenant, count=True)
    return counts


class Tap:
    """Forward only the four required routes to a fixed loopback frontend."""

    def __init__(self, stack, node, writable=False):
        self.posts = self.stored = 0
        self.partial = self.drop = False
        self.pause_tenant = None
        self.committed = threading.Event()
        self.release = threading.Event()
        tap = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                path = urllib.parse.urlsplit(self.path).path
                native = path == "/insert/native"
                if path not in (
                    "/api/cluster/probe",
                    "/select/tenant_ids",
                    "/select/logsql/query",
                ) and not (writable and native):
                    self.send_error(405)
                    return
                if native:
                    tap.posts += 1
                data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                if path.startswith("/select/"):
                    form = urllib.parse.parse_qs(data.decode())
                    if form.get("allow_partial_response") != ["0"]:
                        self.send_error(400, "explicit complete reads required")
                        return
                hdr = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() not in ("accept-encoding", "host", "connection")
                }
                with contextlib.closing(
                    http.client.HTTPConnection(node.address, timeout=10)
                ) as conn:
                    conn.request("POST", self.path, data, headers=hdr)
                    res = conn.getresponse()
                    body = res.read()
                if native and data and res.status == 200:
                    tap.stored += int(res.getheader("X-Open-VLogs-Ingested"))
                    tenant = self.headers["AccountID"] + ":" + self.headers["ProjectID"]
                    if tap.drop or tenant == tap.pause_tenant:
                        tap.drop = False
                        if tenant == tap.pause_tenant:
                            tap.pause_tenant = None
                            tap.committed.set()
                            tap.release.wait(timeout=25)
                        with contextlib.suppress(OSError):
                            self.connection.shutdown(socket.SHUT_RDWR)
                        self.close_connection = True
                        return
                self.send_response(res.status)
                for key, value in res.getheaders():
                    if key.lower() in (
                        "connection",
                        "transfer-encoding",
                        "content-length",
                    ):
                        continue
                    if (
                        tap.partial
                        and path == "/select/logsql/query"
                        and key.lower() == "vl-partial-response"
                    ):
                        value = "true"
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = "http://127.0.0.1:" + str(server.server_port)
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.05}
        )
        thread.start()
        stack.callback(server.server_close)
        stack.callback(thread.join)
        stack.callback(server.shutdown)
        stack.callback(self.release.set)


def exercise(root, stack):
    def start(name, *args):
        node = Node(root, name, "-retentionPeriod=10y", "-futureRetention=10y", *args)
        node.start()
        stack.callback(node.stop)
        return node

    def members(nodes):
        return "-storageNode=" + ",".join(node.address for node in nodes)

    def configure(frontend, nodes):
        frontend.stop()
        frontend.args = (*frontend.args[:-1], members(nodes))
        frontend.start()

    old_nodes = [start(f"old-{i}") for i in range(2)]
    new_nodes = [start(f"new-{i}") for i in range(3)]
    options = ("-search.allowPartialResponse=true", "-storageNode.timeout=3s")
    old = start("original", *options, members(old_nodes))
    new = start("replacement", *options, members(new_nodes))
    seed(old, new)
    expected = {t: query(old, t) for t in TENANTS}
    old_with_guards = {t: query(old, t, guards=True) for t in TENANTS}
    new_guards = {t: query(new, t, guards=True) for t in TENANTS}
    for t in TENANTS:
        assert sum(new_guards[t].values()) == 2
        assert sum(old_with_guards[t].values()) == sum(expected[t].values()) + 2
        assert max(expected[t].values()) >= 3
    original = {t: audit(old_nodes, old, t, expected[t]) for t in TENANTS}
    total = sum(sum(v) for v in original.values())
    source, target = Tap(stack, old), Tap(stack, new, writable=True)
    state = root / "rebalance.json"
    args = [
        str(MIGRATE),
        "-rebalance",
        "-tenants",
        "all",
        "-json",
        "-source",
        source.url,
        "-destination",
        target.url,
        "-start",
        stamp(START),
        "-end",
        stamp(END),
        "-window",
        "2s",
        "-index-rows",
        "64",
        "-batch-rows",
        str(BATCH),
        "-timeout",
        "15s",
        "-state",
        str(state),
        "-temp-dir",
        str(root),
    ]
    env = {"HOME": str(root), "TZ": "UTC"}

    def run(code, *extra, reason=""):
        proc = subprocess.run(
            [*args, *extra],
            check=False,
            cwd=root,
            env=env,
            timeout=50,
            capture_output=True,
            text=True,
        )
        assert proc.returncode == code, (
            proc.returncode,
            proc.stdout[-450:],
            proc.stderr,
        )
        assert reason in proc.stderr, proc.stderr
        lines = [json.loads(line) for line in proc.stdout.splitlines()]
        summary = lines.pop()
        assert summary["type"] == "summary" and summary["complete"] == (code != 1)
        assert summary["windows"] == len(lines)
        if code != 1:
            assert summary["source_nodes"] == 2 and summary["destination_nodes"] == 3
            assert summary["source_rows"] == total and summary["tenants"] == 3
            assert len(lines) == len(TENANTS) * 3
            assert (
                sum(row["before"]["source"]["shadowed_stream_rows"] for row in lines)
                == 1
            )
            assert any(row["before"].get("used_disk_index") for row in lines)
            for i, row in enumerate(lines):
                assert row["type"] == "window" and row["tenant"] == TENANTS[i // 3]
                assert row["start"] == stamp(START + (i % 3) * WIDTH)
                assert row["end"] == stamp(min(END, START + (i % 3 + 1) * WIDTH))
        return summary

    preview = run(0)
    plan = preview["plan_sha256"]
    assert len(plan) == 64 and preview["missing"] == total and not preview["equal"]
    assert not run(2, "-verify", "-plan", plan)["equal"]
    write = ("-write", "-quiesced", "-plan", plan)
    resume = (*write, "-resume")
    run(1, "-write", "-quiesced", "-plan", "0" * 64, reason="reviewed plan")
    configure(new, new_nodes[:2])
    run(1, *write, reason="reviewed plan")
    configure(new, new_nodes)
    for node, front, tap in [(old_nodes[0], old, source), (new_nodes[1], new, target)]:
        tap.partial = True
        run(1, *write, reason="incomplete query")
        tap.partial = False
        node.stop(crash=True)
        query(front, TENANTS[0], count=True, status=502)
        query(front, TENANTS[0], count=True, partial=True)
        run(1, *write, reason="probe failed")
        node.start()
    assert not target.posts and not state.exists() and not source.posts

    # Lose the first successful data acknowledgement. WAL recovery must keep
    # the rows even though the writer stopped with an uncertain outcome.
    target.drop = True
    incomplete = run(1, *write, reason="uncertain batch")
    assert target.stored == BATCH and incomplete["acknowledged"] == 0
    assert json.loads(state.read_text())["pending"]["in_flight"] == BATCH
    checkpoint = state.read_bytes()
    for node in new_nodes:
        node.stop(crash=True)
    prior_posts = target.posts
    run(1, *resume, reason="probe failed")
    assert state.read_bytes() == checkpoint and target.posts == prior_posts
    for node in new_nodes:
        node.start()
    assert sum(query(n, TENANTS[0], count=True) for n in new_nodes) == BATCH

    # Kill the real migrator while the proxy holds the first committed
    # response for the next tenant. This also exercises the journal reset.
    target.pause_tenant = TENANTS[1]
    with subprocess.Popen(
        [*args, *resume],
        cwd=root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    ) as proc:
        try:
            assert target.committed.wait(timeout=20), "second tenant was never reached"
            proc.kill()
            assert proc.wait(timeout=10) != 0
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            target.release.set()
    partial = json.loads(state.read_text())
    assert partial["verified_windows"] == 3 and partial["next_ns"] == str(START)
    assert partial["pending"]["in_flight"] == BATCH
    partial_count = sum(original[TENANTS[0]]) + BATCH
    assert target.stored == partial_count

    for node in old_nodes + new_nodes:
        node.stop(crash=True)
        node.start()
    configure(new, new_nodes[::-1])
    configure(old, old_nodes[::-1])
    assert run(2, "-verify", "-plan", plan)["missing"] == total - partial_count
    applied = run(0, *resume)
    assert applied["acknowledged"] == total - partial_count and applied["equal"]
    assert target.stored == total
    for node in old_nodes + new_nodes:
        node.stop()
        node.start()
    posts = target.posts
    assert run(0, "-verify", "-plan", plan)["equal"]
    assert run(0, *resume)["acknowledged"] == 0
    assert target.posts == posts and source.posts == 0
    for t in TENANTS:
        assert audit(old_nodes, old, t, expected[t]) == original[t]
        counts = audit(new_nodes, new, t, expected[t])
        assert query(old, t, guards=True) == old_with_guards[t]
        assert query(new, t, guards=True) == expected[t] + new_guards[t]
        print(f"Tenant {t} old={original[t]} new={counts}")
    print(
        f"PASS {total} rows, {partial_count} durable at interruption, "
        f"{applied['acknowledged']} resumed, zero duplicate appends"
    )


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without Python optimization so assertions are enabled.")
    with (
        tempfile.TemporaryDirectory(prefix="open-vlogs-rebalance-") as directory,
        contextlib.ExitStack() as cleanup,
    ):
        exercise(pathlib.Path(directory), cleanup)
