"""Offline unit tests and an opt-in, paired loopback smoke test."""

import hashlib
import io
import json
import os
import tempfile
import unittest
from unittest.mock import Mock

from benchmark import Check, arguments, run, write_batches
from workloads import SOURCES, Case, Fixture


class WorkloadsTest(unittest.TestCase):
    def test_reproducible_input_and_batch_boundaries(self):
        for name in SOURCES:
            with self.subTest(name=name):
                a = Fixture(name, 501, 128, 7, io.BytesIO())
                b = Fixture(name, 501, 83, 7, io.BytesIO())
                c = Fixture(name, 501, 128, 8, io.BytesIO())
                body = a.file.getvalue()
                self.assertEqual(body, b.file.getvalue())
                self.assertEqual(a.sha256, hashlib.sha256(body).hexdigest())
                self.assertNotEqual(a.sha256, c.sha256)
                self.assertEqual(a.cases, b.cases)
                sizes = [body[i:j].count(b"\n") for i, j in zip(a.offsets, a.offsets[1:])]
                self.assertEqual(sizes, [128, 128, 128, 117])
                self.assertEqual(len({q.name for q in a.cases}), len(a.cases))
                for case in a.cases:
                    self.assertEqual(bool(case.expected), case.name != "needle")
                    self.assertEqual(case.params["allow_partial_response"], "0")

    def test_public_shapes(self):
        def sample(name):
            data = Fixture(name, 501, 128, 9, io.BytesIO())
            return [json.loads(line) for line in data.file.getvalue().splitlines()]

        pods = sample("kubernetes")
        self.assertTrue(all(30 <= len(event) <= 40 for event in pods))
        self.assertEqual(len({(row["host"], row["app"]) for row in pods}), len(pods))
        changes = sample("jetstream")
        self.assertTrue(all(isinstance(row["time_us"], int) for row in changes))
        self.assertTrue(any("text" in row["commit"].get("record", {}) for row in changes))
        self.assertEqual(
            {r["commit"]["operation"] for r in changes}, {"create", "update", "delete"}
        )
        traffic = sample("hits")
        self.assertTrue(all(row["UserID"] > 2**53 for row in traffic))
        self.assertEqual(len({row["EventDate"] for row in traffic}), 2)
        self.assertEqual(sum(row["ResolutionWidth"] for row in traffic), 1600 * len(traffic))

    def test_duplicate_and_order_checks(self):
        rows = [{"a": 7}, {"a": 7}, {"a": 11}]
        body = b'{"a":"11"}\n{"a":"7"}\n{"a":"7"}\n'
        check = Check(Case("duplicates", "*", rows))
        self.assertEqual(check.validate(body), check.info["expected_sha256"])
        with self.assertRaises(ValueError):
            check.validate(body[:-10])
        with self.assertRaises(ValueError):
            check.validate(body.replace(b'"11"', b'"7"'))
        with self.assertRaises(ValueError):
            Check(Case("ranked", "*", rows, ordered=True)).validate(body)

    def test_full_row_checks(self):
        check = Check(Case("source", "*", [{"_msg": "event", "_stream": "{}"}], full_logs=True))
        raw = b'{"_msg":"event","_stream":"{}","_stream_id":"engine1"}\n'
        self.assertEqual(check.validate(raw), check.validate(raw.replace(b"engine1", b"engine2")))
        for bad in (
            raw.replace(b"engine1", b""),
            raw.replace(b"event", b"changed"),
            raw.replace(b"{}", b"{other}"),
        ):
            with self.assertRaises(ValueError):
                check.validate(bad)

    def test_short_input_fails_before_upload(self):
        with tempfile.TemporaryFile() as f:
            data = Fixture("hits", 501, 512, 1, f)
            f.truncate(data.bytes - 1)
            node = Mock()
            with self.assertRaisesRegex(IOError, "short read"):
                write_batches(node, data, 1)
            node.call.assert_not_called()
            node.close_client.assert_called_once()


@unittest.skipUnless(
    os.environ.get("OPEN_VLOGS_CANONICAL_BINARY")
    and os.environ.get("OPEN_VLOGS_TEST_REFERENCE_BINARY"),
    "set both binary paths to run the disposable paired test",
)
class PairedTest(unittest.TestCase):
    def test_round_trip(self):
        result = run(
            arguments(
                [
                    "--binary",
                    os.environ["OPEN_VLOGS_CANONICAL_BINARY"],
                    "--rows",
                    "501",
                    "--batch",
                    "128",
                    "--runs",
                    "2",
                    "--cpus",
                    "2",
                ]
            )
        )
        self.assertFalse(result["os_page_cache_cleared"])
        self.assertEqual(set(result["workloads"]), set(SOURCES))
        for data in result["workloads"].values():
            self.assertEqual(set(data["engines"]), {"open_vlogs", "victorialogs"})
            self.assertEqual(data["input"]["batches"], 4)
            for report in data["engines"].values():
                self.assertGreater(report["storage"]["data_bytes"], 0)
                self.assertGreater(report["max_process_peak_rss"], 0)
                ing = report["ingest"]
                self.assertGreaterEqual(ing["end_to_end_ms"], ing["through_shutdown_ms"])
                self.assertGreaterEqual(ing["through_shutdown_ms"], ing["through_flush_ms"])
                self.assertGreaterEqual(ing["through_flush_ms"], ing["ack_ms"])
                self.assertEqual(ing["readback_sha256"], data["readback"]["expected_sha256"])
                self.assertEqual(set(report["queries"]), set(data["checks"]))
                for name, q in report["queries"].items():
                    self.assertEqual(q["observed_sha256"], data["checks"][name]["expected_sha256"])
                    self.assertGreaterEqual(q["p95_ms"], q["p50_ms"])
                    self.assertEqual(len(q["samples_ms"]), result["runs"])
                    self.assertGreater(q["process_cold_usage"]["peak_rss"], 0)


if __name__ == "__main__":
    unittest.main()
