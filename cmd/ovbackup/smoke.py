"""Exercise ovbackup against live, restored and date-selected server processes.

Build bin/open-vlogs and bin/ovbackup first, or set OV_BINARY and OV_BACKUP_BINARY.
All inputs, temporary credentials and stores are synthetic. Listeners are loopback only.
"""
import base64
import collections
import contextlib
import datetime
import hashlib
import json
import os
import pathlib
import platform
import re
import secrets
import selectors
import signal
import subprocess
import tarfile
import tempfile
import urllib.parse
import urllib.request


SERVER = pathlib.Path(os.getenv("OV_BINARY", "bin/open-vlogs")).resolve()
BACKUP = pathlib.Path(os.getenv("OV_BACKUP_BINARY", "bin/ovbackup")).resolve()
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))
TENANTS = [(7, 4), (7, 5)]
TODAY = datetime.datetime.now(datetime.timezone.utc).date()
DAYS = [TODAY - datetime.timedelta(days=age) for age in (11, 3, 1)]
ENV = {
    "PATH": os.environ["PATH"],
    "OPEN_VLOGS_USER": secrets.token_urlsafe(),
    "OPEN_VLOGS_PASSWORD": secrets.token_urlsafe(),
}


@contextlib.contextmanager
def server(directory, retention="45d"):
    p = subprocess.Popen(
        [
            str(SERVER),
            "-httpListenAddr=127.0.0.1:0",
            "-http.pathPrefix=/logs",
            "-storageDataPath=" + str(directory),
            "-retentionPeriod=" + retention,
            "-inmemoryDataFlushInterval=1h",
            "-demo.disable",
        ],
        env=ENV,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        with selectors.DefaultSelector() as events:
            events.register(p.stderr, selectors.EVENT_READ)
            if not events.select(timeout=15):
                raise TimeoutError("server startup timed out")
            line = p.stderr.readline()
            match = re.search(r"listening at (http://127\.0\.0\.1:\d+/logs)/", line)
            if not match:
                raise RuntimeError("unexpected server startup message " + line)
        base = match.group(1)
        with HTTP.open(base + "/ready", timeout=10) as reply:
            assert reply.status == 200
        yield base
    finally:
        try:
            if p.poll() is None:
                p.send_signal(signal.SIGINT)
                try:
                    p.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
                    raise
            if p.returncode:
                raise RuntimeError("server exited with status " + str(p.returncode))
        finally:
            p.stderr.close()


def call(base, path, body, tenant, content_type):
    cred = ENV["OPEN_VLOGS_USER"] + ":" + ENV["OPEN_VLOGS_PASSWORD"]
    req = urllib.request.Request(base + path, body, {
        "Authorization": "Basic " + base64.b64encode(cred.encode()).decode(),
        "AccountID": str(tenant[0]),
        "ProjectID": str(tenant[1]),
        "Content-Type": content_type,
    })
    with HTTP.open(req, timeout=12) as resp:
        data = resp.read()
        assert not resp.headers.get("X-Open-VLogs-Error")
        return data, resp.headers


def insert(base, tenant, rows):
    data = "".join(json.dumps(r) + "\n" for r in rows).encode()
    _, headers = call(base, "/insert/jsonline?_stream_fields=service,zone", data,
                      tenant, "application/x-ndjson")
    assert int(headers["X-Open-VLogs-Ingested"]) == len(rows)


def query(base, tenant, text):
    data = urllib.parse.urlencode({"query": text}).encode()
    reply, _ = call(base, "/select/logsql/query", data,
                    tenant, "application/x-www-form-urlencoded")
    return [json.loads(line) for line in reply.splitlines()]


def records(tenant, days):
    for day in days:
        for service, level in [("api", "error"), ("worker", "info")]:
            row = {
                "_time": day.isoformat() + "T03:04:05.123456789Z",
                "_msg": "Synthetic " + service + " event",
                "service": service,
                "zone": "zone-" + str(tenant[1]),
                "level": level,
                "request_id": str(tenant[1]) + "/" + day.isoformat(),
            }
            yield row
            if level == "error":
                yield row


def multiset(rows):
    return collections.Counter(json.dumps(row, sort_keys=True) for row in rows)


def validate(base, days):
    assert not query(base, (0, 0), "*")
    assert not query(base, (8, 4), "*")
    result = {}
    for tenant in TENANTS:
        expected = list(records(tenant, days))
        actual = query(base, tenant, "*")
        keys = list(expected[0])
        assert multiset({k: row[k] for k in keys} for row in actual) == multiset(expected)
        assert all(row["_stream"] and row["_stream_id"] for row in actual)
        assert query(base, tenant, "* | stats count() as n") == [{"n": str(len(expected))}]
        filtered = query(base, tenant, 'service:="api" level:="error"')
        assert multiset(filtered) == multiset(r for r in actual if r["service"] == "api")
        assert not query(base, tenant, 'zone:="unknown"')
        result[tenant] = multiset(actual)
    return result


def backup(command, archive, *args, fail=False):
    done = subprocess.run(
        [str(BACKUP), command, "-json", "-archive", str(archive), *args],
        stdin=subprocess.DEVNULL, capture_output=True, env=ENV, timeout=30,
    )
    if fail:
        assert done.returncode and not done.stdout
        return
    if done.returncode:
        raise RuntimeError(done.stderr.decode())
    return json.loads(done.stdout)


def check_tenants(report, days):
    def counts(dates):
        return [{"tenant": f"{a}:{p}", "rows": len(list(records((a, p), dates)))}
                for a, p in sorted(TENANTS)]

    assert report["tenants"] == counts(days)
    assert [p["day"] for p in report["partitions"]] == [d.strftime("%Y%m%d") for d in days]
    for partition, day in zip(report["partitions"], days):
        assert partition["tenants"] == counts([day])


def refused(directory, expected, *flags, days=DAYS):
    done = subprocess.run(
        [str(SERVER), "-storageDataPath=" + str(directory), "-demo.disable",
         "-inmemoryDataFlushInterval=1ms", "-httpListenAddr=127.0.0.1:0", *flags],
        stdin=subprocess.DEVNULL, capture_output=True, env=ENV, timeout=10, text=True,
    )
    assert done.returncode and expected in done.stderr, done.stderr
    assert "listening at" not in done.stderr and (directory / ".ov-restore-pending").is_file()
    assert sorted(p.name for p in (directory / "partitions").iterdir()) == [
        day.strftime("%Y%m%d") for day in days
    ]


def exercise(root):
    source, recovered, selected = [root / name for name in ("source", "recovered", "selected")]
    archive = root / "events.tar"
    with server(source) as base:
        for tenant in TENANTS:
            insert(base, tenant, list(records(tenant, DAYS)))
        initial = validate(base, DAYS)
        flags = [
            "-server", base, "-storageDataPath", str(source),
            "-httpAuth.usernameEnv=OPEN_VLOGS_USER",
            "-httpAuth.passwordEnv=OPEN_VLOGS_PASSWORD",
        ]
        plan = backup("create", archive, *flags, "-dry-run")
        assert plan["dry_run"] and "selected_rows" not in plan
        assert not archive.exists() and not list((source / "snapshots").glob("*/*"))
        result = backup("create", archive, *flags)
        assert result["payload_verified"] and result["selected_rows"] == 18
        assert result["warnings"] and len(result["partitions"]) == 3
        snapshots = sorted((source / "snapshots").glob("*/*"))
        assert len(snapshots) == 3
        insert(base, TENANTS[0], [{"_msg": "Only after snapshot"}])
        assert len(query(base, TENANTS[0], "*")) == 10
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    assert digest == result["archive_sha256"]
    with tarfile.open(archive) as tar:
        assert tar.getnames()[0:2] == ["OPEN-VLOGS.json", "OPEN-VLOGS.sha256"]
        assert all(m.isreg() for m in tar)
    inventory = backup("list", archive)
    assert inventory["selected_rows"] == 18 and not inventory["payload_verified"]
    assert "tenants" not in inventory and all("tenants" not in p for p in inventory["partitions"])
    verified = backup("verify", archive, "-sha256", digest)
    assert verified["payload_verified"] and verified["selected_rows"] == 18
    check_tenants(verified, DAYS)
    flags = ["-storageDataPath", str(recovered), "-retentionPeriod=45d"]
    backup("restore", archive, *flags, "-sha256", "0" * 64, fail=True)
    assert not recovered.exists()
    flags.extend(["-sha256", digest])
    plan = backup("restore", archive, *flags, "-dry-run")
    assert plan["payload_verified"] and not plan.get("warnings")
    check_tenants(plan, DAYS)
    assert not recovered.exists()
    if platform.system() in ("FreeBSD", "OpenBSD"):
        backup("restore", archive, *flags, fail=True)
        assert not recovered.exists()
        print("PASS live backup, verification and restore dry run. Atomic directory restore unavailable on BSD.")
        return
    restored = backup("restore", archive, *flags)
    assert restored["selected_rows"] == 18
    check_tenants(restored, DAYS)
    backup("restore", archive, *flags, fail=True)
    refused(recovered, "-retentionPeriod")
    for cap in ("-retention.maxDiskSpaceUsageBytes=1", "-retention.maxDiskUsagePercent=1e-20"):
        refused(recovered, cap.split("=")[0], "-retentionPeriod=45d", cap)
    # A safe policy alone cannot consume the guard if a later listener fails.
    refused(recovered, "listen unix", "-retentionPeriod=45d",
            "-httpListenAddr=unix:" + str(root / "absent" / "socket"))
    refused(recovered, "-retentionPeriod")
    with server(recovered) as base:
        assert validate(base, DAYS) == initial
    with server(recovered) as base:
        assert validate(base, DAYS) == initial
    day = DAYS[0].strftime("%Y%m%d")
    report = backup("restore", archive, "-storageDataPath", str(selected),
                    "-partitionPrefix", day, "-sha256", digest)
    assert report["selected_rows"] == 6 and report["warnings"]
    check_tenants(report, DAYS[:1])
    refused(selected, "-retentionPeriod", days=DAYS[:1])
    with server(selected) as base:
        validate(base, DAYS[:1])
    # After successful startup this is an ordinary store, including on restart.
    with server(selected, retention="7d") as base:
        assert not query(base, TENANTS[0], "*") and not (selected / "partitions" / day).exists()
    cold = backup("create", root / "cold.tar", "-snapshot", str(snapshots[0]))
    assert cold["selected_rows"] == 6 and cold["partitions"][0]["day"] == day
    print("PASS live and offline backup, full and selected restore, fresh server restart")
    print("18 rows, 3 UTC days, 2 tenants, nanoseconds, duplicates, filters, stream IDs, count()")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("smoke checks require Python assertions")
    with tempfile.TemporaryDirectory() as temp:
        exercise(pathlib.Path(temp).resolve())
