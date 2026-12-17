"""The local service reads run directories read-only and only by listed run ID."""

import http.client
import io
import json
import os
import select
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import closing, redirect_stderr
from pathlib import Path

from xgovernor_viewer import record
from xgovernor_viewer.server import DEFAULT_PORT, make_server

RUN = "9e978a0d-a206-4cb4-a0b6-833edd599ff0"


def event(sequence, kind="lifecycle", payload=None):
    return {"run_id": RUN, "sequence": sequence, "source": {"source": "run-manager", "source_sequence": sequence},
            "timestamp": "2026-11-19T09:27:29Z", "type": kind, "payload": payload or {"status": "running", "summary": "", "cleanup": "pending"}}


class ServerTest(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.runs = self.directory / "runs"
        directory = self.runs / RUN
        directory.mkdir(parents=True)
        (directory / "state.json").write_text(json.dumps({"run_id": RUN, "status": "running", "summary": "", "backend": "e2b", "cleanup": "pending", "source_session": None, "patch_view": {"status": "unregistered"}}))
        (directory / "config.json").write_text(json.dumps({"goal": "g", "code_source": {"kind": "task", "task": "swe_bench", "reference": "r"}}))
        (directory / "events.jsonl").write_text("".join(json.dumps(event(n)) + "\n" for n in (1, 2, 3)))
        (directory / "workspace.tar").write_bytes(b"x" * 10)
        secret = self.directory / "secret"
        secret.mkdir()
        (secret / "state.json").write_text("{}")
        (secret / "key").write_text("SECRET")
        os.symlink(secret / "key", directory / "selected.patch")
        os.symlink(secret / "state.json", directory / "selection.json")
        (directory / "usage.json").write_text("{broken")
        os.symlink(secret, self.runs / "11111111-1111-4111-8111-111111111111")
    def start_server(self, **options):
        self.server = make_server(self.runs, port=0, **options)
        self.port = self.server.server_address[1]
        self.addCleanup(self.server.server_close)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.shutdown)

    def request(self, method, path, headers=(), default_host=True):
        with closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)) as connection:
            connection.putrequest(method, path, skip_host=not default_host)
            for name, value in headers:
                connection.putheader(name, value)
            connection.endheaders()
            response = connection.getresponse()
            return response.status, response.headers, response.read()

    def sign_in(self, headers=()):
        launch_path = f"/?access={self.server.access_token}"
        status, headers, _ = self.request("GET", launch_path, headers, default_host=not headers)
        self.assertEqual(status, 303)
        return headers

    def get(self, path):
        status, _, body = self.request("GET", path)
        return status, body

    def test_authentication_precedes_reads(self):
        self.start_server(listen="0.0.0.0", public_host="viewer.example")
        host = [("Host", "viewer.example")]
        headers = self.sign_in(host)
        path = headers["Location"] + f"api/runs/{RUN}"
        self.assertEqual(self.request("GET", path, host, default_host=False)[0], 401)
        authenticated = host + [("Cookie", headers["Set-Cookie"].split(";", 1)[0])]
        status, _, body = self.request("GET", path, authenticated, default_host=False)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["run"]["run_id"], RUN)

    def test_request_handling_never_logs_the_launch_credential(self):
        self.start_server(listen="0.0.0.0", public_host="localhost")
        secret = self.server.access_token
        launch_path = f"/?access={secret}"
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            self.sign_in([("Host", "localhost")])
            self.assertEqual(self.request("GET", launch_path)[0], 403)
            with socket.create_connection(("127.0.0.1", self.port), timeout=5) as connection:
                connection.sendall(f"GET {launch_path} HTTP/9.9\r\n\r\n".encode())
                self.assertIn(b"505", connection.recv(1024))
        self.assertNotIn(secret, stderr.getvalue())

    def test_checks_host_origin_and_method_before_serving(self):
        self.start_server()
        path = "/api/runs"
        denied = [("Origin", "http://viewer.example")]
        self.assertEqual(self.request("GET", path, denied)[0], 403)

    def test_rejects_a_directory_without_patch_metadata(self):
        (self.runs / RUN / "state.json").write_text(json.dumps({"run_id": RUN}))
        self.start_server()
        status, body = self.get(f"/api/runs/{RUN}")
        self.assertEqual(status, 400)

    def test_rejects_unreadable_run_json(self):
        self.start_server()
        directory = self.runs / RUN
        (directory / "selection.json").unlink()
        for name in ("config.json", "selection.json", "cleanup.json"):
            with self.subTest(name=name):
                (directory / name).write_text("{broken")
                self.assertEqual(self.get(f"/api/runs/{RUN}")[0], 400)
                (directory / name).write_text("{}")
        (directory / "config.json").unlink()
        self.assertEqual(self.get(f"/api/runs/{RUN}")[0], 400)

    def test_patch_validation_defers_content_but_not_missing_files(self):
        directory = self.runs / RUN
        patch = directory / "selected.patch"
        patch.unlink()
        view = {"status": "delivered", "bytes": 1}
        (directory / "state.json").write_text(json.dumps({"run_id": RUN, "patch_view": view}))
        self.start_server()
        path = f"/api/runs/{RUN}"
        self.assertEqual(json.loads(self.get(path + "?patch=0")[1])["patch_view"]["status"], "damaged")
        patch.write_bytes(b"\xff")
        deferred = json.loads(self.get(path + "?patch=0")[1])
        self.assertEqual(deferred["patch_view"], view)
        self.assertIsNone(deferred["patch"])
        loaded = json.loads(self.get(path)[1])
        self.assertEqual(loaded["patch_view"]["status"], "damaged")
        self.assertEqual(loaded["omitted"][0], {"artifact_id": "selected.patch", "bytes": 0, "reason": "damaged"})

    def test_omitted_patch_keeps_size_and_reason(self):
        view = {"status": "omitted", "bytes": 25}
        (self.runs / RUN / "state.json").write_text(json.dumps({"run_id": RUN, "patch_view": view}))
        value = record.read_record(self.runs, RUN)
        self.assertIsNone(value["patch"])
        self.assertEqual(value["omitted"][0], {"artifact_id": "selected.patch", "bytes": 25, "reason": "size_limit"})

    def test_record_follows_a_cursor(self):
        self.start_server()
        status, body = self.get(f"/api/runs/{RUN}?after=2")
        self.assertEqual(status, 200)
        value = json.loads(body)
        self.assertEqual(value["format"], record.FORMAT)
        self.assertEqual([item["sequence"] for item in value["events"]], [3])
        self.assertEqual(value["omitted"], [{"artifact_id": "workspace.tar", "bytes": 10, "reason": "binary"}])
        self.assertIsNone(value["result"])

    def test_files_inside_a_run_are_read_only_when_regular(self):
        self.start_server()
        status, body = self.get(f"/api/runs/{RUN}")
        self.assertEqual(status, 200)
        self.assertNotIn(b"SECRET", body)
        value = json.loads(body)
        self.assertIsNone(value["patch"])
        self.assertEqual(self.get("/api/runs/..%2Fsecret")[0], 404)


class ViewerCommandTest(unittest.TestCase):
    def test_default_port_advances_and_explicit_conflict_fails(self):
        with tempfile.TemporaryDirectory() as directory, make_server(directory, DEFAULT_PORT):
            command = [sys.executable, "-I", "-m", "xgovernor_viewer", "serve", "--runs-dir", directory]
            with subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE) as viewer:
                try:
                    self.assertTrue(select.select([viewer.stdout], [], [], 5)[0])
                    url = viewer.stdout.readline().decode().strip()
                    port = int(url.removeprefix("http://127.0.0.1:").removesuffix("/"))
                    self.assertGreater(port, DEFAULT_PORT)
                    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as client:
                        client.request("GET", "/api/runs")
                        self.assertEqual(client.getresponse().status, 200)
                finally:
                    viewer.terminate()
                    viewer.wait(timeout=5)

if __name__ == "__main__":
    unittest.main()
