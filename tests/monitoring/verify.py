"""Exercise a local Open VLogs store, router, Prometheus and optional Grafana.

Set OV_BINARY or build bin/open-vlogs. No credentials, existing data
directories, downloads or external destinations are used.
"""
import argparse
import contextlib
import http.server
import json
import math
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = ROOT / "examples" / "monitoring"
DASHBOARD = "open-vlogs-operations"
MODEL = json.loads((EXAMPLE / "grafana/dashboards" / (DASHBOARD + ".json")).read_text())
sys.path.insert(0, str(ROOT / "tests" / "cluster"))
from smoke import Node


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def request(url, payload=None):
    if not url.startswith("http://127.0.0.1:"):
        raise ValueError("loopback required")
    req = urllib.request.Request(url)
    if payload is not None:
        req.add_header("Content-Type", "application/json")
        req.data = json.dumps(payload).encode()
    try:
        with HTTP.open(req, timeout=5) as response:
            return json.loads(response.read(4 << 20))
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"HTTP {exc.code} {url}: {exc.read(512)!r}") from exc


def wait(predicate, description, timeout=30):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except (urllib.error.URLError, TimeoutError, RuntimeError) as exc:
            last = exc
        time.sleep(0.25)
    raise TimeoutError(f"{description}: {last}")


def address():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(s.getsockname()[1])


@contextlib.contextmanager
def linux_snapshot():
    # Exercise optional Linux series even on macOS or a host without CPU
    # quotas. The Go snapshot test checks every emitted value and type.
    data = Path(__file__).with_name("linux-snapshot.prom").read_bytes()
    data += b'open_vlogs_build_info{version="synthetic-linux"} 1\n'

    class Snapshot(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    with http.server.HTTPServer(("127.0.0.1", 0), Snapshot) as srv:
        worker = threading.Thread(target=srv.serve_forever, daemon=True)
        worker.start()
        try:
            yield "127.0.0.1:" + str(srv.server_port)
        finally:
            srv.shutdown()
            worker.join()


@contextlib.contextmanager
def process(directory, command, **env):
    settings = {"HOME": str(directory), "PATH": os.environ["PATH"], "TMPDIR": str(directory),
                "HTTP_PROXY": "http://127.0.0.1:1", "HTTPS_PROXY": "http://127.0.0.1:1",
                "NO_PROXY": "127.0.0.1,localhost", "DO_NOT_TRACK": "1", **env}
    with tempfile.TemporaryFile() as log:
        child = subprocess.Popen(command, cwd=directory, env=settings,
                                 stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        try:
            yield child
        except BaseException:
            log.seek(0)
            print(log.read().decode(errors="replace")[-2500:], file=sys.stderr)
            raise
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()


def targets(panels):
    for panel in panels:
        if panel["type"] == "row":
            yield from targets(panel["panels"])
        for target in panel.get("targets", []):
            yield panel["title"], target


def expression(target, instance=".+"):
    return target["expr"].replace("$instance", instance).replace("$__rate_interval", "5m")


def prom_query(base, expr):
    result = request(base + "/api/v1/query?" + urllib.parse.urlencode({"query": expr}))
    if result["status"] != "success":
        raise RuntimeError(result)
    return [float(s["value"][1]) for s in result["data"]["result"]]


def check_queries(base, store, router):
    rendered = list(targets(MODEL["panels"]))
    for name, target in rendered:
        values = prom_query(base, expression(target))
        if not values or not all(math.isfinite(x) for x in values):
            raise AssertionError((name, target["expr"], values))
        if name == "Rows stored":
            assert values == [100]
            assert prom_query(base, expression(target, store.address)) == [100]
            assert prom_query(base, expression(target, router.address)) == []
        elif name == "Dropped · 5 min":
            assert values[0] > 0
        elif name in ("Accepted / sec", "Rows scanned · p95"):
            assert max(values) > 0
        elif name in ("Memory-mapped files", "CPU pressure and throttling", "Process memory"):
            samples = prom_query(base, expression(target, "synthetic-linux"))
            assert len(samples) == 1 and math.isfinite(samples[0]), (name, samples)
            if name == "Memory-mapped files":
                assert samples[0] == {"A": 2, "B": 4, "C": 65530}[target["refId"]]
            elif name == "CPU pressure and throttling":
                assert samples == [0]  # The fixture's counters are static.
    print(f"Prometheus returned finite results for {len(rendered)} panel queries. "
          "The storage target has 100 rows and the router has no local storage series.")


def check_grafana(args, stack, root, prom_url, store):
    addr = address()
    base = "http://" + addr
    files = root / "provisioning"
    shutil.copytree(EXAMPLE / "grafana/provisioning", files)
    for category in ("plugins", "alerting"):
        (files / category).mkdir()
    for p in files.rglob("*.yaml"):
        text = p.read_text().replace("http://127.0.0.1:9090", prom_url)
        p.write_text(text.replace("/var/lib/grafana/dashboards/open-vlogs-operations",
                                  json.dumps(str(EXAMPLE / "grafana/dashboards"))))
    binary = args.grafana.resolve()
    stack.enter_context(process(
        root, [binary, "server", "--homepath", binary.parents[1]],
        GF_PATHS_PROVISIONING=str(files), GF_PATHS_DATA=str(root / "grafana-data"),
        GF_PATHS_BUNDLED_PLUGINS=str(binary.parents[1] / "data/plugins-bundled"),
        GF_PATHS_LOGS=str(root / "logs"), GF_PATHS_PLUGINS=str(root / "plugins"),
        GF_SERVER_HTTP_ADDR="127.0.0.1", GF_SERVER_HTTP_PORT=addr.split(":")[1],
        GF_SECURITY_DISABLE_INITIAL_ADMIN_CREATION="true", GF_SECURITY_DISABLE_GRAVATAR="true",
        GF_AUTH_ANONYMOUS_ENABLED="true", GF_AUTH_ANONYMOUS_ORG_ROLE="Viewer",
        GF_ANALYTICS_REPORTING_ENABLED="false", GF_ANALYTICS_CHECK_FOR_UPDATES="false",
        GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES="false", GF_PLUGINS_PREINSTALL_DISABLED="true",
        GF_PLUGINS_PLUGIN_ADMIN_ENABLED="false", GF_PLUGINS_PUBLIC_KEY_RETRIEVAL_DISABLED="true",
        GF_NEWS_NEWS_FEED_ENABLED="false", GF_SNAPSHOTS_EXTERNAL_ENABLED="false",
        GF_UNIFIED_ALERTING_ENABLED="false", GF_LOG_LEVEL="warn"))
    wait(lambda: request(base + "/api/health").get("database") == "ok", "Grafana startup")
    route = base + "/api/dashboards/uid/" + DASHBOARD
    wait(lambda: request(route)["dashboard"]["uid"] == DASHBOARD, "Grafana provisioning")
    actual = request(route)
    assert request(base + "/api/datasources/uid/open-vlogs-metrics/health")["status"] == "OK"
    checked = 0
    for name, target in targets(actual["dashboard"]["panels"]):
        now = int(time.time() * 1000)
        query = dict(target, expr=expression(target), instant=True, range=False,
                     intervalMs=15000, maxDataPoints=300)
        result = request(base + "/api/ds/query", {
            "queries": [query], "from": str(now - 3600000), "to": str(now)
        })["results"][query["refId"]]
        if result.get("error") or not any(f["data"]["values"][-1] for f in result["frames"]):
            raise AssertionError((name, result))
        checked += 1
    assert checked == len(list(targets(MODEL["panels"])))
    print(f"Grafana provisioned the dashboard and returned data for {checked} Prometheus queries.")
    if args.browser:
        cmd = ["node", Path(__file__).with_name("browser.cjs").resolve(),
               base + actual["meta"]["url"], store.address]
        if args.wait_for_alert:
            cmd.append("--warm")
        subprocess.run(cmd, check=True, timeout=90, cwd=root)


def verify(args, stack, root):
    prom = args.prometheus.resolve()
    tool = prom.with_name("promtool")
    for command in [["check", "config", EXAMPLE / "prometheus.yml"],
                    ["test", "rules", Path(__file__).with_name("rules.test.yml").resolve()]]:
        subprocess.run([tool, *command], cwd=ROOT, check=True)

    def node(name, *flags):
        n = Node(root, name, *flags).start()
        stack.callback(n.stop)
        return n

    # Exercise a node with HELP/TYPE metadata and a router without it.
    store = node("storage", "-metrics.exposeMetadata")
    router = node("router", "-storageNode=" + store.address,
                  "-rule=" + str(ROOT / "examples/alerts/service-health.yaml"))
    for i, n in enumerate((store, router)):
        n.insert(1, i)  # Establish the protocol label before the first scrape.
        n.query("* | stats count()")
    store.call("/internal/force_flush", b"")
    addr = address()
    base = "http://" + addr
    config = (EXAMPLE / "prometheus.yml").read_text()
    config = config.replace('["127.0.0.1:9428"]', json.dumps([store.address, router.address]))
    snapshot = stack.enter_context(linux_snapshot())
    config += f'\n      - targets: ["{snapshot}"]\n        labels: {{instance: "synthetic-linux"}}\n'
    config = config.replace("interval: 15s", "interval: 1s").replace("timeout: 10s", "timeout: 800ms")
    config = config.replace("interval: 30s", "interval: 1s")
    (root / "prometheus.yml").write_text(config)
    shutil.copyfile(EXAMPLE / "rules.yml", root / "rules.yml")
    stack.enter_context(process(root, [prom, "--config.file=prometheus.yml",
                                      "--web.listen-address=" + addr, "--storage.tsdb.path=tsdb"]))
    wait(lambda: prom_query(base, 'sum(up{job="open-vlogs"})') == [3], "two Open VLogs scrapes and the Linux fixture")
    wait(lambda: prom_query(base, 'rate(process_cgroup_cpu_throttled_seconds_total{instance="synthetic-linux"}[5m])') == [0],
         "two synthetic Linux samples")
    store.insert(47, 2)
    router.insert(49, 49)
    store.call("/internal/force_flush", b"")
    store.insert(2, 98)
    store.call("/insert/jsonline", b"invalid-json\n", status=400)
    store.call("/insert/jsonline?debug=1", b'{"_msg":"debug only"}\n')
    for n in (store, router):
        for _ in range(3):
            assert n.query("* | stats count() as n") == [{"n": "100"}]
            # An unfiltered count can use block metadata without reading columns.
            assert len(n.query('level:="error" | fields service,sequence')) == 10
    wait(lambda: prom_query(base, 'sum(vl_storage_rows{job="open-vlogs"})') == [100],
         "updated storage samples")
    state = "firing" if args.wait_for_alert else "pending"

    def rejected():
        items = request(base + "/api/v1/alerts")["data"]["alerts"]
        return any(item["state"] == state and item["labels"]["alertname"] == "OpenVLogsRejectedRows"
                   and item["labels"]["reason"] == "invalid"
                   and item["labels"]["instance"] == store.address for item in items)

    wait(rejected, "real rejected-row alert " + state, timeout=80)
    active = request(base + "/api/v1/rules")["data"]["groups"]
    rules = [r for group in active for r in group["rules"]]
    assert len(rules) == 15 and all(r["health"] == "ok" for r in rules), rules
    print("All 15 rules evaluated. Rejected-row alert is " + state + ".")
    check_queries(base, store, router)
    if args.grafana:
        check_grafana(args, stack, root, base, store)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prometheus", type=Path, required=True, help="Executable next to promtool")
    parser.add_argument("--grafana", type=Path, help="Executable in an unpacked Grafana release")
    parser.add_argument("--browser", action="store_true", help="Open the local Grafana dashboard with Playwright")
    parser.add_argument("--wait-for-alert", action="store_true", help="Wait one minute for an actual firing alert")
    args = parser.parse_args()
    if args.browser and not args.grafana:
        parser.error("--browser requires --grafana")
    with tempfile.TemporaryDirectory(prefix="open-vlogs-monitoring-") as directory, contextlib.ExitStack() as stack:
        verify(args, stack, Path(directory))
