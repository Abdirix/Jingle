"""Small dependency-free liveness/readiness server for controller pods."""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class HealthState:
    def __init__(self):
        self._lock = threading.Lock()
        self._live = True
        self._ready = False
        self._role = "starting"
        self._reason = "initializing"
        self._changed_at = time.time()

    def update(self, *, live=None, ready=None, role=None, reason=None):
        with self._lock:
            if live is not None:
                self._live = bool(live)
            if ready is not None:
                self._ready = bool(ready)
            if role is not None:
                self._role = str(role)
            if reason is not None:
                self._reason = str(reason)
            self._changed_at = time.time()

    def snapshot(self):
        with self._lock:
            return {
                "live": self._live,
                "ready": self._ready,
                "role": self._role,
                "reason": self._reason,
                "changed_at": self._changed_at,
            }


class HealthServer:
    def __init__(self, state: HealthState, host: str = "0.0.0.0", port: int = 8080):
        self.state = state
        state_ref = state

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # pylint: disable=invalid-name
                snapshot = state_ref.snapshot()
                if self.path == "/livez":
                    ok = snapshot["live"]
                elif self.path == "/readyz":
                    ok = snapshot["ready"]
                elif self.path == "/status":
                    ok = True
                else:
                    self.send_error(404)
                    return
                payload = json.dumps(snapshot, sort_keys=True).encode("utf-8")
                self.send_response(200 if ok else 503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, _format, *_args):
                return

        self._server = ThreadingHTTPServer((host, port), Handler)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="jingle-health-server",
            daemon=True,
        )

    def start(self):
        self._thread.start()

    def stop(self):
        self._server.shutdown()
        self._server.server_close()
        if self._thread.is_alive() and self._thread is not threading.current_thread():
            self._thread.join(timeout=2)
