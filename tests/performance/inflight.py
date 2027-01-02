"""Kill a local server during writes. Audit acknowledged and ambiguous requests."""

import argparse
import concurrent.futures
import http.client
import json
import signal
import tempfile
import threading
from pathlib import Path

from portability import ROUTE, event
from run import TENANT, Node

WRITERS = 32


def drill(binary, threshold):
    with tempfile.TemporaryDirectory() as tmp:
        flags = ["-retentionPeriod=20y", "-storage.hotBytes=256KiB"]
        node = Node("virtue", binary, Path(tmp) / "node", flags, 2)
        ready = threading.Event()
        stopping = threading.Event()
        lock = threading.Lock()
        accepted, attempted = set(), set()

        def worker(i):
            conn = http.client.HTTPConnection("127.0.0.1", node.port, timeout=10)
            try:
                while not stopping.is_set():
                    body, _ = event("objects", i, [])
                    with lock:
                        attempted.add(i)
                    conn.request(
                        "POST",
                        ROUTE,
                        body,
                        {**TENANT, "Content-Type": "application/x-ndjson"},
                    )
                    res = conn.getresponse()
                    res.read()
                    if (
                        res.status != 200
                        or res.getheader("X-Open-VLogs-Ingested") != "1"
                        or res.getheader("X-Open-VLogs-Skipped") != "0"
                    ):
                        raise ValueError("unexpected receipt")
                    with lock:
                        accepted.add(i)
                        if len(accepted) >= threshold:
                            ready.set()
                    i += WRITERS
            except (OSError, http.client.HTTPException):
                if not stopping.is_set():
                    raise
            finally:
                conn.close()

        node.start()
        try:
            with concurrent.futures.ThreadPoolExecutor(WRITERS) as pool:
                jobs = [pool.submit(worker, i) for i in range(WRITERS)]
                try:
                    if not ready.wait(30):
                        raise TimeoutError("too few accepted rows")
                finally:
                    stopping.set()
                    node.proc.kill()
                if node.proc.wait(timeout=10) != -signal.SIGKILL:
                    raise RuntimeError("unexpected server exit")
                node.close_client()
                for job in jobs:
                    job.result()
        finally:
            if node.proc.poll() is None:
                node.stop()

        node.start()
        try:
            raw = node.call(
                "/select/logsql/query", {"query": "*", "allow_partial_response": "0"}
            )
            seen = set()
            for line in raw.splitlines():
                row = json.loads(line)
                seq = int(row["seq"])
                if (
                    len(row.pop("_stream_id")) != 48
                    or row != event("objects", seq, [])[1]
                ):
                    raise ValueError(f"changed row {seq}")
                if seq in seen:
                    raise ValueError(f"duplicate row {seq}")
                seen.add(seq)
            # A committed row may survive even if the response never arrived.
            if not accepted <= seen <= attempted:
                raise ValueError(
                    f"missing {len(accepted - seen)}, unexpected {len(seen - attempted)}"
                )
            return {
                "acknowledged": len(accepted),
                "recovered": len(seen),
                "attempted": len(attempted),
            }
        finally:
            node.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    for trial in range(12):
        print(
            json.dumps(drill(args.binary.resolve(strict=True), 350 + trial * 73)),
            flush=True,
        )
