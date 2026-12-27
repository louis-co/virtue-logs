"""Exercise a released Logchef process against a restarted Open VLogs binary.

Run from the repository root. Set OV_BINARY or build bin/open-vlogs first.
No network destinations other than the disposable local processes are used.
"""

import argparse
import base64
import collections
import contextlib
import datetime as dt
import http.cookiejar
import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from relay import observe

ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = ROOT / "examples/logchef"
sys.path.insert(0, str(ROOT / "tests/cluster"))
from smoke import Node

EMAIL = "operator@example.invalid"
SOURCE = "/api/v1/teams/1/sources/1"  # Fresh metadata database, one team and source.


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Client:
    def __init__(self, base):
        self.base = base
        self.http = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            NoRedirect(),
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()),
        )

    def request(self, path, data=None):
        req = urllib.request.Request(self.base + path, headers={"Origin": self.base})
        if data is not None:
            req.add_header("Content-Type", "application/json")
            req.data = json.dumps(data).encode()
        try:
            return self.http.open(req, timeout=12)
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"{path} returned HTTP {e.code}") from e

    def api(self, path, data=None):
        with self.request(path, data) as r:
            result = json.loads(r.read(4 << 20))
        assert result["status"] == "success", path
        return result.get("data")


def put(store, rows, project="42"):
    body = "\n".join(json.dumps(r) for r in rows).encode()
    _, headers = store.call(
        "/insert/jsonline?_stream_fields=service,region",
        body,
        headers={
            "Content-Type": "application/x-ndjson",
            "AccountID": "7",
            "ProjectID": project,
        },
    )
    assert int(headers["X-Open-VLogs-Ingested"]) == len(rows)


def fixture(root, stack, windowed):
    store = Node(root, "logs").start()
    stack.callback(store.stop)
    rows = [
        json.loads(line)
        for line in (EXAMPLE / "orders.ndjson").read_text().splitlines()
    ]
    now = int(time.time())
    for i, row in enumerate(rows):
        row["_time"] = now - 170 + 17 * i
    if windowed:
        # A page boundary will divide two rows with the same timestamp.
        rows[1]["_time"] = rows[2]["_time"]
    put(store, rows)
    put(
        store,
        [
            dict(
                rows[0],
                order_id="excluded-tenant",
                level="error",
                region="tenant-only",
                foreign_only="excluded",
            )
        ],
        "43",
    )
    store.call("/internal/force_flush", b"")
    store.stop()
    return store.start()


@contextlib.contextmanager
def launch(binary, root, mode, windowed, port, upstream):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        client = Client(f"http://127.0.0.1:{s.getsockname()[1]}")
    cfg = (
        (EXAMPLE / "config.toml")
        .read_text()
        .replace("8125", client.base.rsplit(":", 1)[1])
    )
    sources = (EXAMPLE / "provisioning.toml").read_text().replace("9428", str(port))
    if windowed:
        sources = sources.replace("enabled = false", "enabled = true")
    if mode != "none":
        sources = sources.replace(
            "[[sources]]", '[[sources]]\nsecret_ref = "LOGCHEF_UPSTREAM_SECRET"'
        )
        auth = f'mode = "{mode}"'
        if mode == "basic":
            auth += '\nusername = "observer"'
        sources = sources.replace('mode = "none"', auth)
    (root / "config.toml").write_text(cfg)
    (root / "provisioning.toml").write_text(sources)
    password = secrets.token_urlsafe(24)
    settings = {
        "HOME": str(root),
        "TMPDIR": str(root),
        "PATH": os.environ["PATH"],
        "LOGCHEF_SERVER__HOST": "127.0.0.1",
        "LOGCHEF_AUTH__API_TOKEN_SECRET": secrets.token_hex(32),
        "LOGCHEF_AUTH__LOCAL__ADMIN_PASSWORD": password,
        "LOGCHEF_UPSTREAM_SECRET": upstream,
        "HTTP_PROXY": "http://127.0.0.1:1",
        "HTTPS_PROXY": "http://127.0.0.1:1",
        "NO_PROXY": "127.0.0.1,localhost",
        "DO_NOT_TRACK": "1",
    }
    child = subprocess.Popen(
        [binary, "-config", "config.toml"],
        cwd=root,
        env=settings,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if child.poll() is not None:
                raise RuntimeError(
                    f"Logchef exited ({mode}, {child.returncode}). Verify release and provisioning."
                )
            try:
                with client.request("/api/v1/meta"):
                    break
            except urllib.error.URLError:
                time.sleep(0.08)
        else:
            raise TimeoutError("Logchef startup")
        with client.request(
            "/api/v1/auth/local/login", {"email": EMAIL, "password": password}
        ):
            pass
        yield client, password
    finally:
        child.terminate()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def queries(client, bounds):
    client.api(SOURCE)
    quick = client.api(
        SOURCE + "/logchefql/query",
        {**bounds, "query": 'level="error" and service="checkout"', "interval": "10s"},
    )
    assert quick["generated_query_language"] == "logsql"
    assert sorted(r["order_id"] for r in quick["logs"]) == ["order-32", "order-33"]
    grouped = client.api(
        SOURCE + "/logchefql/query",
        {
            **bounds,
            "query": 'level="error" | count() as value by region',
            "interval": "1m",
        },
    )
    assert {r["region"]: int(r["value"]) for r in grouped["logs"]} == {
        "east": 1,
        "west": 1,
    }
    native = client.api(
        SOURCE + "/logs/query",
        {
            **bounds,
            "query_text": "* | stats by (region) count() as events | sort by (events desc)",
        },
    )
    assert native["data"] == [
        {"region": "east", "events": "3"},
        {"region": "west", "events": "2"},
    ]
    denied = client.api(
        SOURCE + "/logs/query",
        {**bounds, "query_text": 'env:="dev" or service:="catalog"'},
    )
    assert not denied["data"]
    params = urllib.parse.urlencode(
        dict(bounds, type="String", query_language="logchefql", limit=10)
    )
    vals = client.api(SOURCE + "/fields/region/values?" + params)
    assert {r["value"]: r["count"] for r in vals["values"]} == {"east": 3, "west": 2}
    histogram = client.api(
        SOURCE + "/logs/histogram",
        {**bounds, "query_text": "*", "window": "1m", "group_by": "level"},
    )
    counts = collections.Counter()
    for bucket in histogram["data"]:
        counts[bucket["group_value"]] += bucket["log_count"]
    assert counts == {"info": 2, "error": 2, "warn": 1}, counts


def alerts(client):
    spec = {
        "source_id": 1,
        "query_language": "logsql",
        "editor_mode": "native",
        "query": 'level:="error" | stats count() as value',
        "lookback_seconds": 300,
        "threshold_operator": "gt",
        "threshold_value": 1,
        "group_by": [],
        "no_data_policy": "zero",
    }
    instant = client.api("/api/v1/alerts/test", spec)
    assert instant["value"] == 2 and instant["threshold_met"]
    condition = 'level="error" and service="checkout"'
    result = client.api(
        "/api/v1/alerts/test",
        dict(
            spec,
            editor_mode="condition",
            query_language="logchefql",
            condition_json=condition,
            query=condition + " | count() as value by region",
            group_by=["region"],
        ),
    )
    assert not result["threshold_met"] and result["groups_total"] == 2
    assert {x["group"]["region"]: x["value"] for x in result["samples"]} == {
        "east": 1,
        "west": 1,
    }
    history = client.api(
        "/api/v1/alerts/backtest",
        dict(spec, range_seconds=3600, frequency_seconds=60, notify_on_resolve=False),
    )
    assert history["evaluations"] > 0 and not history["partial"]
    assert history["summary"]["episodes"] >= 1, history["summary"]


def windows(client, bounds):
    assert set(client.api(SOURCE + "/logs/stream-fields")) == {"service", "region"}
    for size, picker, want in [
        (3, [], [35, 34, 33, 32, 31]),
        (2, ['{"region":["east"]}'], [35, 34, 32]),
    ]:
        cursor, orders = "", []
        for _ in range(4):
            body = dict(
                bounds,
                query_text="",
                query_language="logchefql",
                limit=size,
                extra_stream_filters=picker,
                variables=[],
                cursor=cursor,
            )
            with client.request(SOURCE + "/logs/windowed", body) as r:
                assert r.headers.get_content_type() == "text/event-stream"
                frames = [
                    json.loads(s[6:])
                    for s in r.read(1 << 20).splitlines()
                    if s.startswith(b"data: ")
                ]
            for event in frames:
                assert event["type"] != "error" and event.get("status") != "failed"
                orders.extend(row["order_id"] for row in event.get("logs", []))
            end = frames[-1]
            assert end["type"] == "end"
            if end["complete"]:
                break
            assert end["cursor"] and end["cursor"] != cursor
            cursor = end["cursor"]
        # Both tied rows must occur exactly once, in either relative order.
        if not picker:
            orders[2:4] = sorted(orders[2:4], reverse=True)
        assert end["complete"] and orders == [f"order-{n}" for n in want], orders


def tail(client, store, ready):
    with client.request(SOURCE + "/logs/tail?query=*&query_language=logsql") as r:
        assert r.headers.get_content_type() == "text/event-stream" and ready.wait(3)
        event = {
            "_time": int(time.time()) - 8,
            "_msg": "paid",
            "service": "checkout",
            "region": "west",
            "env": "prod",
            "level": "info",
            "order_id": "order-36",
        }
        put(store, [dict(event, order_id="excluded-tenant")], "43")
        put(store, [dict(event, env="dev", order_id="excluded-dev"), event])
        for _ in range(12):
            line = r.readline(65536)
            if line.startswith(b"data: "):
                assert [row["order_id"] for row in json.loads(line[6:])] == ["order-36"]
                return
    raise AssertionError("No live event arrived")


def run(args, mode, windowed):
    secret = secrets.token_urlsafe(24)
    authorization = {
        "none": "",
        "bearer": "Bearer " + secret,
        "basic": "Basic " + base64.b64encode(("observer:" + secret).encode()).decode(),
    }[mode]
    with (
        tempfile.TemporaryDirectory(prefix="logchef-local-") as d,
        contextlib.ExitStack() as stack,
    ):
        root = Path(d)
        store = fixture(root, stack, windowed)
        port, ready, seen, problems = stack.enter_context(observe(store, authorization))
        try:
            client, password = stack.enter_context(
                launch(args.logchef.resolve(), root, mode, windowed, port, secret)
            )
            now = dt.datetime.now(dt.timezone.utc)
            bounds = {
                "start_time": (now - dt.timedelta(minutes=10)).isoformat(),
                "end_time": now.isoformat(),
                "timezone": "UTC",
                "limit": 100,
                "query_timeout": 30,
            }
            queries(client, bounds)
            alerts(client)
            if windowed:
                windows(client, bounds)
            if args.browser and mode == "none":
                subprocess.run(
                    [
                        "node",
                        Path(__file__).with_name("browser.cjs").resolve(),
                        client.base,
                    ],
                    input=password.encode(),
                    timeout=45,
                    cwd=root,
                    check=True,
                )
                # A fresh browser login can replace the previous local session.
                with client.request(
                    "/api/v1/auth/local/login", {"email": EMAIL, "password": password}
                ):
                    pass
            tail(client, store, ready)
            operations = {op for op, _ in seen}
            required = {"health", "field_names", "query", "hits", "stats_query", "tail"}
            required.add("stream_field_names" if windowed else "field_values")
            assert required <= operations, required - operations
            assert any(
                op == "query" and form.get("limit") == ["1"] for op, form in seen
            )
            if windowed:
                assert any("extra_stream_filters" in form for _, form in seen)
        finally:
            if problems:
                raise AssertionError(problems[:3])
        print(
            f"{mode}, windowed={windowed}: discovery, scope, searches, histogram, "
            "alerts, backtest and live tail passed."
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--logchef", required=True, type=Path, help="Local release executable"
    )
    parser.add_argument(
        "--browser", action="store_true", help="Also check the explorer with Playwright"
    )
    options = parser.parse_args()
    for auth, optimizer in (("none", False), ("basic", False), ("bearer", True)):
        run(options, auth, optimizer)
