import json
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import Mock

from portability import LOGS, SHAPES, check, event, fingerprint, read_logs


class PortabilityTest(unittest.TestCase):
    def test_shapes(self):
        for shape in (*SHAPES, "evolution"):
            with self.subTest(shape=shape):
                line, row = event(shape, 2, [])
                self.assertEqual(len(line.splitlines()), 1)
                self.assertEqual(json.loads(line)["seq"], int(row["seq"]))
        self.assertEqual(event("duplicates", 1, []), event("duplicates", 2, []))
        self.assertEqual(
            event("unicode", 1, [])[1]["tags"], r'["\u2028","a\tb","\u0026"]'
        )
        self.assertEqual(event("numbers", 1, [])[1]["large"], "9223372036854775809")
        self.assertEqual(
            event("flat", 1, [])[1]["_time"], "2024-01-02T00:00:00.000000001Z"
        )

    def test_recovery_checks_values_and_multiplicity(self):
        node = Mock()
        a, b = (event("flat", i, [])[1] for i in range(2))
        expected = Counter(map(fingerprint, (a, a, b)))

        def read(*rows):
            node.call.return_value = b"".join(
                json.dumps(dict(row, _stream_id="a" * 48)).encode() + b"\n"
                for row in rows
            )
            check(node, expected)

        read(b, a, a)
        with self.assertRaisesRegex(ValueError, "missing 1, unexpected 1"):
            read(b, b, a)
        with self.assertRaisesRegex(ValueError, "missing 1, unexpected 1"):
            read(a, a, dict(b, _msg="changed"))

    def test_incomplete_sample(self):
        with tempfile.TemporaryDirectory() as root:
            (Path(root) / (LOGS[0] + ".log")).write_text("one\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "expected 2000"):
                read_logs(Path(root))
