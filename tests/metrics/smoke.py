#!/usr/bin/env python3
"""Check scrape and push exposition with the Prometheus client parser."""

import argparse
import gzip
import http.server
import pathlib
import sys
import tempfile
import threading
import time

from prometheus_client.parser import text_string_to_metric_families

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "performance"))
from run import Dataset, Node


def parse(body, pushed=False):
    output = {}
    for f in text_string_to_metric_families(body.decode()):
        if not f.documentation or f.type == "unknown":
            raise ValueError(f"missing metadata for {f.name}")
        for sample in f.samples:
            labels = dict(sample.labels)
            extra = labels.pop("cluster", None)
            if extra != ("loopback" if pushed else None):
                raise ValueError("push label missing or leaked to local scrape")
            key = (sample.name, tuple(sorted(labels.items())))
            if key in output:
                raise ValueError(f"duplicate metric {key}")
            output[key] = sample.value
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary", type=pathlib.Path, default=pathlib.Path("bin/open-vlogs")
    )
    args = parser.parse_args()
    deliveries = []

    class Receiver(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            if (
                self.headers.get("Content-Encoding") != "gzip"
                or self.headers.get("X-Job") != "unit"
            ):
                self.send_error(400)
                return
            data = gzip.decompress(self.rfile.read(int(self.headers["Content-Length"])))
            deliveries.append(data)
            self.send_response(503 if len(deliveries) == 1 else 204)
            self.end_headers()

        def log_message(self, *_):
            pass

    with (
        tempfile.TemporaryDirectory(prefix="ov-metrics-") as d,
        http.server.HTTPServer(("127.0.0.1", 0), Receiver) as receiver,
    ):
        thread = threading.Thread(target=receiver.serve_forever, daemon=True)
        thread.start()
        endpoint = f"http://127.0.0.1:{receiver.server_port}/receive"
        node = Node(
            "open-vlogs",
            args.binary.resolve(),
            pathlib.Path(d),
            [
                "-metrics.exposeMetadata",
                "-pushmetrics.interval=100ms",
                "-pushmetrics.url=" + endpoint,
                '-pushmetrics.extraLabel=cluster="loopback"',
                "-pushmetrics.header=X-Job:unit",
            ],
            4,
        )
        try:
            node.start()
            try:
                data = Dataset(512, 128, "service", 20261225)
                for b in data.batches:
                    node.insert(b)
                node.call("/internal/force_flush", b"")
                for _ in range(3):
                    for case in data.tests():
                        node.query(case)
                node.call("/internal/partition/snapshot/create", b"")
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if (
                        len(deliveries) >= 3
                        and b'vl_snapshots{cluster="loopback"} 1\n' in deliveries[-1]
                    ):
                        break
                    time.sleep(0.02)
                else:
                    raise TimeoutError("expected compressed pushes and recovery")
                scrape = node.call("/metrics")
                for content in [scrape, deliveries[-1], node.call("/flags")]:
                    if (
                        endpoint.encode() in content
                        or b"X-Job" in content
                        or data.rare.encode() in content
                    ):
                        raise ValueError("sensitive content in a public report")
                for body, pushed in [(scrape, False), (deliveries[-1], True)]:
                    s = parse(body, pushed)

                    def lookup(name, s=s, **kv):
                        return s[name, tuple(sorted(kv.items()))]

                    assert lookup("vl_rows_ingested_total", type="jsonline") == 512
                    assert (
                        lookup("vl_http_requests_total", path="/insert/jsonline") == 4
                    )
                    assert lookup("vl_storage_per_query_processed_rows_count") == 24
                    assert lookup("vl_storage_rows") == 512
                    assert lookup("vl_snapshots") == 1
                    assert lookup("vm_cache_entries", type="storage/columns") > 0
                    assert lookup("open_vlogs_push_errors_total", node="0") == 1
                    assert lookup("open_vlogs_push_last_success_seconds", node="0") > 0
                    print(
                        "PASS", "push" if pushed else "scrape", len(s), "unique series"
                    )
            finally:
                node.stop()
        finally:
            receiver.shutdown()
            thread.join()


if __name__ == "__main__":
    main()
