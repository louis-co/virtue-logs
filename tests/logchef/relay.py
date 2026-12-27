"""Observe a released Logchef client's synthetic requests to Open VLogs."""

import contextlib
import http.client
import http.server
import threading
import urllib.parse

SCOPE = '{service="checkout"} env:="prod"'


@contextlib.contextmanager
def observe(store, authorization):
    """Forward only the expected query API. Never record authentication values."""
    ready = threading.Event()
    seen = []
    problems = []

    class Relay(http.server.BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            if self.path != "/health":
                self.send_error(404)
                return
            self.forward(b"", {})

        def do_POST(self):
            if not self.path.startswith("/select/logsql/"):
                self.send_error(404)
                return
            n = int(self.headers.get("Content-Length", 0))
            if not 0 < n < 65536:
                self.send_error(413)
                return
            data = self.rfile.read(n)
            params = urllib.parse.parse_qs(data.decode())
            if (
                self.headers.get_content_type() != "application/x-www-form-urlencoded"
                or params.get("extra_filters") != [SCOPE]
            ):
                problems.append(self.path + " missing form type or source scope")
                self.send_error(400)
                return
            self.forward(data, params)

        def forward(self, data, params):
            if (
                self.headers.get_all("AccountID") != ["7"]
                or self.headers.get_all("ProjectID") != ["42"]
                or self.headers.get("Authorization", "") != authorization
            ):
                problems.append(self.path + " incorrect tenant or authentication")
                self.send_error(403)
                return
            operation = self.path.rsplit("/", 1)[-1]
            seen.append((operation, params))
            # The synthetic credential belongs only at this local boundary.
            forwarded = {
                k: self.headers[k]
                for k in ("AccountID", "ProjectID", "Content-Type")
                if k in self.headers
            }
            conn = http.client.HTTPConnection(store.address, timeout=12)
            try:
                conn.request(self.command, self.path, data, forwarded)
                with conn.getresponse() as reply:
                    self.send_response(reply.status)
                    self.send_header(
                        "Content-Type", reply.getheader("Content-Type") or "text/plain"
                    )
                    self.end_headers()
                    if operation == "tail":
                        ready.set()
                        for line in reply:
                            self.wfile.write(line)
                            self.wfile.flush()
                    else:
                        self.wfile.write(reply.read(4 << 20))
            except (ConnectionError, TimeoutError):
                if operation != "tail":
                    raise
            finally:
                conn.close()

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Relay) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server.server_port, ready, seen, problems
        finally:
            server.shutdown()
            thread.join()
