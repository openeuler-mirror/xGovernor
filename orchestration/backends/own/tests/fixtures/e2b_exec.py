"""Loopback control plane and envd for receipt-driven Host exec."""
import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Event
from urllib.parse import urlsplit


def frame(event):
    payload = json.dumps({"event": event}).encode()
    return bytes(1) + len(payload).to_bytes(4, "big") + payload


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body=b""):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/fixture/reconnected":
            self.reply(200 if self.server.reconnected.wait(5) else 504)
            return
        assert self.path in ("/sandboxes/branch", "/sandboxes/sibling")
        self.reply(200, b'{"state":"running"}')

    def do_DELETE(self):
        assert self.path == "/sandboxes/branch" and self.server.stopped
        if not self.server.delete_attempted:
            self.server.delete_attempted = True
            self.reply(400, b'{"message":"fixture delete failed"}')
            return
        self.reply(204)
        self.server.shutdown()

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path in ("/sandboxes/branch/timeout", "/sandboxes/sibling/timeout"):
            self.reply(204)
            return
        url = urlsplit(self.path)
        assert url.hostname == "49983-branch.fixture.invalid"
        if url.path.endswith("/SendSignal"):
            assert json.loads(body)["process"]["tag"] == self.server.lost_tag
            self.server.stopped = True
            self.reply(200, b"{}")
            return
        if url.path.endswith("/Connect"):
            assert json.loads(body[5:])["process"]["tag"] == self.server.lost_tag
            self.server.reconnected.set()
            self.reply(404)
            return
        assert url.path.endswith("/Start")
        start = json.loads(body[5:])
        args = start["process"]["args"]
        self.send_response(200)
        self.end_headers()
        prefix = bytes.fromhex(args[3])
        if args[-1] == "receipt":
            stdout = b"receipt"
            receipt = b"\x01" + prefix[1:] + json.dumps([7, False, len(stdout), 0]).encode() + b"\0"
            self.wfile.write(frame({"data": {"stdout": base64.b64encode(prefix + stdout + receipt).decode()}}))
            self.wfile.write(frame({"end": {"exitCode": 0}}))
            self.wfile.flush()
            self.rfile.read(1)  # Only the consumer can end this response.
        else:
            assert args[-1] == "disconnect"
            self.server.lost_tag = start["tag"]
            self.wfile.write(frame({"data": {"stdout": base64.b64encode(prefix + b"partial").decode()}}))
            self.wfile.write(b"\x02\0\0\0\x02{}")
            self.wfile.flush()
            self.rfile.read(1)  # Transport ended; HTTP EOF is withheld.

    def log_message(self, *_args):
        pass


with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
    server.stopped = False
    server.delete_attempted = False
    server.reconnected = Event()
    print(f"http://127.0.0.1:{server.server_port}", flush=True)
    print("", flush=True)  # This fixture uses an in-memory ledger.
    server.serve_forever()
