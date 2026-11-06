import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class HealthState:
    def __init__(self, stale_after_seconds, clock=time.monotonic):
        self.clock, self.stale_after = clock, stale_after_seconds
        self.lock = threading.Lock()
        self.updated = clock()
        self.state, self.reason = "starting", "initializing"

    def update(self, state, reason):
        with self.lock:
            self.state, self.reason, self.updated = state, reason, self.clock()

    def snapshot(self):
        with self.lock:
            fresh = self.clock() - self.updated <= self.stale_after
            live = fresh and self.state not in {"failed", "stopped"}
            return {"state": self.state, "reason": self.reason, "live": live,
                    "ready": live and self.state == "ready"}


class HealthServer:
    def __init__(self, host, port, state):
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path not in {"/healthz", "/readyz"}:
                    self.send_error(404)
                    return
                status = state.snapshot()
                ok = status["live" if self.path == "/healthz" else "ready"]
                data = json.dumps(status).encode()
                self.send_response(200 if ok else 503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer((host, port), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def start(self):
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

