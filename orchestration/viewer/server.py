"""Local read-only HTTP service for run directories."""

import json
import secrets
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs

from . import record

STATIC = Path(__file__).resolve().parent / "static"
ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/replay.js": ("replay.js", "text/javascript; charset=utf-8"),
    "/turn-traces.js": ("turn-traces.js", "text/javascript; charset=utf-8"),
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
UNAUTHORIZED = b'{"code":"unauthorized","message":"Viewer authentication required."}'


class Handler(BaseHTTPRequestHandler):
    server_version = "xgovernor-viewer"
    sys_version = ""

    def log_message(self, format, *args):  # noqa: A002 - BaseHTTPRequestHandler API
        pass

    def send_error(self, code, message=None, explain=None):
        # Parser errors can contain the raw request line, including credentials.
        self._send(code, b"", "text/plain")

    def _send(self, status, body, content_type, headers=()):
        if self.request_version == "HTTP/0.9":
            self.request_version = "HTTP/1.0"
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in SECURITY_HEADERS.items():
            self.send_header(name, value)
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, status, value):
        body = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
        self._send(status, body, "application/json; charset=utf-8")

    def parse_request(self):
        if not super().parse_request():
            return False
        hosts = self.headers.get_all("Host", [])
        origins = self.headers.get_all("Origin", [])
        if (
            self.headers.defects
            or hosts != [self.server.host]
            or origins not in ([], [self.server.origin])
        ):
            self._send(HTTPStatus.FORBIDDEN, b"", "text/plain")
            return False
        return True

    def _session_allowed(self):
        values = []
        for header in self.headers.get_all("Cookie", []):
            for field in header.split(";"):
                name, _, value = field.strip().partition("=")
                if name == self.server.cookie_name:
                    values.append(value)
        return len(values) == 1 and secrets.compare_digest(
            values[0].encode("iso-8859-1"), self.server.session_token.encode("ascii")
        )

    def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler API
        # Use the exact request target, before any normalization by the HTTP parser.
        path, _, query = self.requestline.split()[1].partition("?")
        prefix = self.server.path_prefix
        if path == "/" and self.command == "GET" and self.server.exchange(query):
            cookie = f"{self.server.cookie_name}={self.server.session_token}"
            self._send(HTTPStatus.SEE_OTHER, b"", "text/plain", (
                ("Location", prefix),
                ("Set-Cookie", f"{cookie}; Path={prefix}; HttpOnly; SameSite=Strict"),
            ))
            return
        if not path.startswith(prefix) or not self._session_allowed():
            self._send(HTTPStatus.UNAUTHORIZED, UNAUTHORIZED, "application/json; charset=utf-8")
            return
        path = "/" + path[len(prefix):]
        if path in ASSETS:
            name, content_type = ASSETS[path]
            self._send(HTTPStatus.OK, (STATIC / name).read_bytes(), content_type)
            return
        if path == "/api/runs":
            self._json(HTTPStatus.OK, {"runs": record.list_runs(self.server.runs_dir)})
            return
        prefix = "/api/runs/"
        if path.startswith(prefix) and "/" not in path[len(prefix):]:
            query = parse_qs(query)
            try:
                after = int(query.get("after", ["0"])[0])
                offset = int(query.get("offset", ["0"])[0])
            except ValueError:
                after = -1
            if after < 0:
                self._json(HTTPStatus.BAD_REQUEST, {"error": "after must be a non-negative integer"})
                return
            try:
                value = record.read_record(self.server.runs_dir, path[len(prefix):], after,
                                           offset, query.get("patch", ["1"])[0] != "0")
            except record.NotFound:
                self._json(HTTPStatus.NOT_FOUND, {"error": "run not found"})
                return
            self._json(HTTPStatus.OK, value)
            return
        self._send(HTTPStatus.NOT_FOUND, b"", "text/plain")

    do_HEAD = do_GET  # noqa: N815

    def _refuse(self):
        self._send(HTTPStatus.METHOD_NOT_ALLOWED, b"", "text/plain")

    do_POST = do_PUT = do_DELETE = do_PATCH = _refuse  # noqa: N815


class ViewerServer(ThreadingHTTPServer):
    def __init__(self, runs_dir, port):
        self.runs_dir = Path(runs_dir)
        self.access_token = secrets.token_hex(32)
        self.session_token = secrets.token_hex(32)
        instance = secrets.token_hex(16)
        self.path_prefix = f"/{instance}/"
        self.cookie_name = f"xg_viewer_{instance}"
        self._exchange_lock = threading.Lock()
        super().__init__(("127.0.0.1", port), Handler)
        self.host = f"127.0.0.1:{self.server_address[1]}"
        self.origin = f"http://{self.host}"

    def exchange(self, query):
        with self._exchange_lock:
            if self.access_token is None:
                return False
            expected = f"access={self.access_token}".encode("ascii")
            if not secrets.compare_digest(query.encode("iso-8859-1"), expected):
                return False
            self.access_token = None
            return True

    def handle_error(self, request, client_address):
        # Request processing failures must never dump request data.
        pass


def make_server(runs_dir, port=0):
    return ViewerServer(runs_dir, port)
