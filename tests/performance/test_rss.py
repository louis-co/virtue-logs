from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

from run import Node, linux_peak_rss


class PeakRSSTest(unittest.TestCase):
    def test_units_and_unavailable(self):
        with patch("pathlib.Path.read_bytes", return_value=b"VmRSS: 1 kB\nVmHWM:\t123 kB\n"):
            self.assertEqual(linux_peak_rss(123), 123 * 1024)
        for data in (b"", b"VmHWM: 0 kB", b"VmHWM: 3 MB", b"VmHWM: -1 kB"):
            with patch("pathlib.Path.read_bytes", return_value=data):
                with self.assertRaises(ValueError):
                    linux_peak_rss(123)

    @unittest.skipUnless(sys.platform == "linux", "requires Linux procfs")
    def test_server_peak_excludes_driver(self):
        parent = b"x" * (128 << 20)
        node = Node("small", None, Path("."), [], 1)
        code = """
import signal, sys
signal.signal(signal.SIGINT, lambda *_: sys.exit(0))
print('ready', flush=True)
signal.pause()
"""
        with subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE) as child:
            node.proc = child
            try:
                self.assertEqual(child.stdout.readline(), b"ready\n")
                peak = node.stop()["peak_rss"]
                self.assertGreater(peak, 0)
                self.assertLess(peak, len(parent) // 2)
            finally:
                if child.poll() is None:
                    child.kill()


if __name__ == "__main__":
    unittest.main()
