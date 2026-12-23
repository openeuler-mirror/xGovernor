"""Read-only HTTP service for run directories."""

import errno
import json
import os
import re
import secrets
import socket
import stat
import tempfile
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address
from pathlib import Path
from urllib.parse import parse_qs

from . import record

DEFAULT_PORT = 38765
MAX_PORT = 65535
AUTHORITY = re.compile(
    r"(\[[a-f0-9:.]+\]|[a-z0-9._-]+)(?::([0-9]{1,5}))?", re.ASCII | re.IGNORECASE,
)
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


def _authority(value):
    """Return the host, port, and optional IP literal from an HTTP authority."""
    match = AUTHORITY.fullmatch(value)
    if match is None or (match[2] is not None and int(match[2]) > MAX_PORT):
        return None
    host, port = match.groups()
    address = None
    try:
        address = ip_address(host.removeprefix("[").removesuffix("]"))
    except ValueError:
        if host.startswith("["):
            return None
    return host, port, address


def _read_token(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb") as token_file:
        status = os.fstat(token_file.fileno())
        if (
            not stat.S_ISREG(status.st_mode)
            or status.st_uid != os.geteuid()
            or stat.S_IMODE(status.st_mode) != 0o600
        ):
            raise ValueError(f"Token file must be a regular file owned by the current user with mode 0600: {path}")
        token = token_file.read().strip()
    if not re.fullmatch(rb"[A-Za-z0-9_-]+", token):
        raise ValueError(f"Token file must contain a URL-safe access token: {path}")
    return token.decode("ascii")


def _load_or_create_token(path):
    try:
        return _read_token(path)
    except FileNotFoundError:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    token = secrets.token_hex(32)
    with tempfile.NamedTemporaryFile(dir=path.parent) as pending:
        os.fchmod(pending.fileno(), 0o600)
        pending.write(token.encode("ascii") + b"\n")
        pending.flush()
        # Publish a complete token without replacing one created by another viewer.
        try:
            os.link(pending.name, path)
        except FileExistsError:
            return _read_token(path)
    return token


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
        host = hosts[0].lower() if len(hosts) == 1 else ""
        authority = _authority(host)
        allowed_origins = [f"http://{host}"]
        if authority and authority[0] == self.server.public_host:
            allowed_origins.append(f"https://{host}")
        if (
            self.headers.defects
            or authority is None
            or not self.server.accepts_host(authority[0], authority[2])
            or (origins and (len(origins) != 1 or origins[0].lower() not in allowed_origins))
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
        if self.server.access_token is not None:
            prefix = self.server.path_prefix
            if path == "/" and self.command == "GET" and secrets.compare_digest(
                query.encode("iso-8859-1"), f"access={self.server.access_token}".encode("ascii")
            ):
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
            data = (STATIC / name).read_bytes()
            # Release wheels embed display modes. Source runs read the checkout.
            catalog = STATIC.parents[1] / "algorithms/common/resources/catalog.json"
            if name == "replay.js" and catalog.is_file():
                algorithms = json.loads(catalog.read_bytes())["algorithms"]
                displays = {k: v["display"] for k, v in algorithms.items()}
                data = f"const displays = {json.dumps(displays)};\n".encode() + data
            self._send(HTTPStatus.OK, data, content_type)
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
            except record.UnsupportedRecord as error:
                self._json(HTTPStatus.BAD_REQUEST, {"error": f"Unsupported run record ({error})"})
                return
            self._json(HTTPStatus.OK, value)
            return
        self._send(HTTPStatus.NOT_FOUND, b"", "text/plain")

    do_HEAD = do_GET  # noqa: N815

    def _refuse(self):
        self._send(HTTPStatus.METHOD_NOT_ALLOWED, b"", "text/plain")

    do_POST = do_PUT = do_DELETE = do_PATCH = _refuse  # noqa: N815


class ViewerServer(ThreadingHTTPServer):
    def __init__(self, runs_dir, address, port, public_host):
        self.runs_dir = Path(runs_dir)
        self.access_token = None
        self.token_file = None
        self.loopback = address.is_loopback
        self.public_host = None if address.is_loopback else public_host
        host = str(address)
        if address.version == 6:
            self.address_family = socket.AF_INET6
            host = f"[{host}]"
        self.listener_host = None if address.is_unspecified else host
        super().__init__((str(address), port), Handler)
        access_host = self.public_host if address.is_unspecified and self.public_host else host
        self.access_url = f"http://{access_host}:{self.server_address[1]}/"

    def accepts_host(self, host, address):
        if self.loopback:
            return host == "localhost" or (address is not None and address.is_loopback)
        return host in (self.listener_host, self.public_host)

    def enable_token(self, path):
        self.token_file = path.absolute()
        self.access_token = _load_or_create_token(self.token_file)
        self.session_token = secrets.token_hex(32)
        instance = secrets.token_hex(16)
        self.path_prefix = f"/{instance}/"
        self.cookie_name = f"xg_viewer_{instance}"

    def handle_error(self, request, client_address):
        # Request processing failures must never dump request data.
        pass


def make_server(runs_dir, port=None, *, listen="127.0.0.1", public_host=None, token_file=None):
    if listen.startswith("[") and listen.endswith("]"):
        listen = listen[1:-1]
    try:
        address = ip_address("127.0.0.1" if listen.lower() == "localhost" else listen)
        if getattr(address, "scope_id", None):
            raise ValueError
    except ValueError:
        raise ValueError("--listen must be an IPv4 address, an IPv6 address, or localhost") from None
    if public_host is not None:
        public_host = public_host.lower()
        authority = _authority(public_host)
        if authority is None or authority[1] is not None:
            raise ValueError("--public-host must be a hostname or IP address without a port")
        if authority[2] is not None and authority[2].is_unspecified:
            raise ValueError("--public-host must be a reachable hostname or IP address")
    if address.is_unspecified and public_host is None:
        raise ValueError("--public-host is required with a wildcard listen address")
    if port is not None and not 0 <= port <= MAX_PORT:
        raise ValueError(f"--port {port} is outside the valid range 0–{MAX_PORT}")

    runs_dir = Path(runs_dir).resolve()
    candidates = range(DEFAULT_PORT, MAX_PORT + 1) if port is None else (port,)
    for candidate in candidates:
        try:
            server = ViewerServer(runs_dir, address, candidate, public_host)
        except OSError as error:
            if error.errno != errno.EADDRINUSE:
                raise
            if port is not None:
                raise ValueError(f"Port {port} is already in use on {address}. Choose a different --port.") from error
        else:
            break
    else:
        raise ValueError(f"No free port on {address} from {DEFAULT_PORT} to {MAX_PORT}. Specify --port.")

    if not address.is_loopback:
        path = Path(token_file) if token_file is not None else runs_dir.parent / "viewer" / runs_dir.name / "access-token"
        try:
            server.enable_token(path)
        except Exception:
            server.server_close()
            raise
    return server
