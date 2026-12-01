"""Local read-only HTTP service for run directories."""

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from . import record

STATIC = Path(__file__).resolve().parent / "static"
ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/replay.js": ("replay.js", "text/javascript; charset=utf-8"),
    "/style.css": ("style.css", "text/css; charset=utf-8"),
}
SECURITY_HEADERS = {
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": (
        "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; "
        "connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    ),
}


class Handler(BaseHTTPRequestHandler):
    server_version = "xgovernor-viewer"
    sys_version = ""

    def log_message(self, format, *args):  # noqa: A002 - BaseHTTPRequestHandler API
        pass

    def _send(self, status, body, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in SECURITY_HEADERS.items():
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, status, value):
        body = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
        self._send(status, body, "application/json; charset=utf-8")

    def _host_allowed(self):
        # Refuse DNS-rebinding requests: only loopback names for our own port.
        port = self.server.server_address[1]
        host = (self.headers.get("Host") or "").lower()
        return host in {f"127.0.0.1:{port}", f"localhost:{port}", f"[::1]:{port}"}

    def do_HEAD(self):  # noqa: N802 - BaseHTTPRequestHandler API
        self.do_GET()

    def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler API
        if not self._host_allowed():
            self._send(HTTPStatus.FORBIDDEN, b"", "text/plain")
            return
        url = urlsplit(self.path)
        if url.path in ASSETS:
            name, content_type = ASSETS[url.path]
            self._send(HTTPStatus.OK, (STATIC / name).read_bytes(), content_type)
            return
        if url.path == "/api/runs":
            self._json(HTTPStatus.OK, {"runs": record.list_runs(self.server.runs_dir)})
            return
        prefix = "/api/runs/"
        if url.path.startswith(prefix) and "/" not in url.path[len(prefix):]:
            query = parse_qs(url.query)
            try:
                after = int(query.get("after", ["0"])[0])
            except ValueError:
                after = -1
            if after < 0:
                self._json(HTTPStatus.BAD_REQUEST, {"error": "after must be a non-negative integer"})
                return
            try:
                value = record.read_record(self.server.runs_dir, url.path[len(prefix):], after)
            except record.NotFound:
                self._json(HTTPStatus.NOT_FOUND, {"error": "run not found"})
                return
            self._json(HTTPStatus.OK, value)
            return
        self._send(HTTPStatus.NOT_FOUND, b"", "text/plain")

    def _refuse(self):
        self._send(HTTPStatus.METHOD_NOT_ALLOWED, b"", "text/plain")

    do_POST = do_PUT = do_DELETE = do_PATCH = _refuse  # noqa: N815


def make_server(runs_dir, port=0):
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.daemon_threads = True
    server.runs_dir = Path(runs_dir)
    return server
