"""Local control and process endpoints for the cold-attachment diff test."""
import base64
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from urllib.parse import urlsplit


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/sandboxes/fixture":
            self.send_error(404)
            return
        self.server.attachments += 1
        self.reply(b'{"state":"running"}', "application/json")

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/sandboxes/fixture/timeout":
            self.reply(b"", "application/json", status=204)
            return

        url = urlsplit(self.path)
        assert url.hostname == "49983-fixture.fixture.invalid"
        assert url.path == "/process.Process/Start"
        assert body[0] == 0 and int.from_bytes(body[1:5], "big") == len(body) - 5
        start = json.loads(body[5:])
        process = start["process"]
        assert process["cwd"] is None
        guard_args = process["args"]
        assert process["cmd"] == "python3" and guard_args[:2] == ["-Iu", "-c"]
        prefix = bytes.fromhex(guard_args[3])
        assert prefix == f"\0XGOVERNOR-GUARD:{start['tag']}\0".encode()
        assert int(guard_args[4]) > 0
        assert guard_args[6] == "/custom/repo"
        args = guard_args[8:]
        assert args[:4] == ["python3", "-I", "-B", "-c"]
        assert args[4] == self.server.diff_script.read_text()
        assert self.server.attachments in (1, 2)
        directory = self.server.workspace / str(self.server.attachments)
        names = ["tracked.txt", "z-link"]
        size = sum((directory / name).lstat().st_size for name in names)
        assert args[5:] in (["manifest", ""], ["read", str(size), *names])
        result = subprocess.check_output(
            [sys.executable, "-I", "-B", str(self.server.diff_script), *args[5:]],
            cwd=directory,
            timeout=3,
        )
        receipt = b"\x01" + prefix[1:] + json.dumps([0, False, len(result), 0]).encode() + b"\0"
        data = {"event": {"data": {"stdout": base64.b64encode(prefix + result + receipt).decode("ascii")}}}
        end = {"event": {"end": {"exitCode": 0}}}
        self.reply(frame(data) + frame(end), "application/connect+json")

    def reply(self, body, content_type, status=200):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


def frame(event):
    payload = json.dumps(event).encode("utf-8")
    return bytes(1) + len(payload).to_bytes(4, "big") + payload


with tempfile.TemporaryDirectory() as temporary, HTTPServer(("127.0.0.1", 0), Handler) as server:
    root = Path(temporary)
    server.workspace = root
    server.diff_script = Path(sys.argv[1]).resolve()
    server.attachments = 0
    for index, text in (("1", "before\n"), ("2", "after\n")):
        folder = root / index
        folder.mkdir()
        (folder / "tracked.txt").write_text(text)
        (folder / "z-link").symlink_to("tracked.txt" if index == "1" else "missing")
    print(f"http://127.0.0.1:{server.server_port}", flush=True)
    print(root, flush=True)
    server.timeout = 6
    for _ in range(8):
        server.handle_request()
    assert server.attachments == 2
