"""The local service reads run directories read-only and only by listed run ID."""

import http.client
import io
import json
import os
import pty
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr
from pathlib import Path
from unittest.mock import patch

from xgovernor_viewer import record
from xgovernor_viewer.server import make_server

RUN = "9e978a0d-a206-4cb4-a0b6-833edd599ff0"


def event(sequence, kind="lifecycle", payload=None):
    return {"run_id": RUN, "sequence": sequence, "source": {"source": "run-manager", "source_sequence": sequence},
            "timestamp": "2026-11-19T09:27:29Z", "type": kind, "payload": payload or {"status": "running", "summary": "", "cleanup": "pending"}}


class ServerTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.runs = Path(self.temporary.name) / "runs"
        directory = self.runs / RUN
        directory.mkdir(parents=True)
        (directory / "state.json").write_text(json.dumps({"run_id": RUN, "status": "running", "summary": "", "backend": "e2b", "cleanup": "pending", "source_session": None}))
        (directory / "config.json").write_text(json.dumps({"goal": "g", "code_source": {"kind": "task", "task": "swe_bench", "reference": "r"}}))
        (directory / "events.jsonl").write_text("".join(json.dumps(event(n)) + "\n" for n in (1, 2, 3)))
        (directory / "workspace.tar").write_bytes(b"x" * 10)
        secret = Path(self.temporary.name) / "secret"
        secret.mkdir()
        (secret / "state.json").write_text("{}")
        (secret / "key").write_text("SECRET")
        os.symlink(secret / "key", directory / "selected.patch")
        os.symlink(secret / "state.json", directory / "selection.json")
        (directory / "usage.json").write_text("{broken")
        os.symlink(secret, self.runs / "11111111-1111-4111-8111-111111111111")
        self.server = make_server(self.runs)
        self.port = self.server.server_address[1]
        self.launch_path = f"/?access={self.server.access_token}"
        self.cookie = None
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.temporary.cleanup()

    def request(self, method, path, headers=(), default_host=True):
        with closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)) as connection:
            connection.putrequest(method, path, skip_host=not default_host)
            for name, value in headers:
                connection.putheader(name, value)
            connection.endheaders()
            response = connection.getresponse()
            return response.status, response.headers, response.read()

    def sign_in(self):
        status, headers, _ = self.request("GET", self.launch_path)
        self.assertEqual(status, 303)
        self.prefix = headers["Location"]
        self.cookie = headers["Set-Cookie"].split(";", 1)[0]
        return headers

    def get(self, path):
        if self.cookie is None:
            self.sign_in()
        status, _, body = self.request("GET", self.prefix + path[1:], [("Cookie", self.cookie)])
        return status, body

    def assert_private_response(self, headers):
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertEqual(headers["Referrer-Policy"], "no-referrer")

    def test_authentication_precedes_reads(self):
        headers = self.sign_in()
        self.assert_private_response(headers)
        self.assertRegex(self.prefix, r"^/[0-9a-f]{32}/$")
        self.assertEqual(
            headers["Set-Cookie"], f"{self.cookie}; Path={self.prefix}; HttpOnly; SameSite=Strict",
        )
        self.assertRegex(self.cookie, r"^xg_viewer_[0-9a-f]{32}=[0-9a-f]{64}$")
        with (
            patch.object(Path, "read_bytes", autospec=True, side_effect=Path.read_bytes) as assets,
            patch.object(record, "_read", wraps=record._read) as reads,
            patch.object(record, "run_directory", wraps=record.run_directory) as lookup,
        ):
            for path in ("", "style.css", "app.js", "replay.js", "api/runs", f"api/runs/{RUN}"):
                for method in ("GET", "HEAD"):
                    status, headers, body = self.request(method, self.prefix + path)
                    self.assertEqual(status, 401)
                    self.assert_private_response(headers)
                    self.assertEqual(body, b"" if method == "HEAD" else
                                     b'{"code":"unauthorized","message":"Viewer authentication required."}')
            invalid_cookie = self.cookie.split("=")[0] + "=invalid"
            for cookie in (invalid_cookie, f"{invalid_cookie}; {self.cookie}"):
                self.assertEqual(self.request("GET", self.prefix, [("Cookie", cookie)])[0], 401)
            self.assertEqual(self.request("GET", "/api/runs", [("Cookie", self.cookie)])[0], 401)
            assets.assert_not_called()
            reads.assert_not_called()
            lookup.assert_not_called()
            print(f"Unauthenticated reads: assets={assets.call_count}, records={reads.call_count}, "
                  f"run lookups={lookup.call_count}")
            for path in ("/", "/", "/app.js", "/api/runs", f"/api/runs/{RUN}?after=2"):
                self.assertEqual(self.get(path)[0], 200)
            cookie = [("Cookie", self.cookie)]
            self.assertEqual(self.request("HEAD", self.prefix + "api/runs", cookie)[::2], (200, b""))
            self.assertGreater(assets.call_count, 0)
            self.assertGreater(reads.call_count, 0)
            lookup.assert_called_once()
            print(f"Authenticated reads: assets={assets.call_count}, records={reads.call_count}, "
                  f"run lookups={lookup.call_count}")

    def test_exchange_is_single_use(self):
        self.assertEqual(self.request("HEAD", self.launch_path)[0], 401)
        for path in (self.launch_path + "&" + self.launch_path[2:],
                     self.launch_path.replace("/?", "/index.html?"),
                     "/" + self.launch_path):
            self.assertEqual(self.request("GET", path)[0], 401)

        parallel = 8
        ready = threading.Barrier(parallel)

        def exchange(_):
            ready.wait(timeout=5)
            return self.request("GET", self.launch_path)[0]

        with ThreadPoolExecutor(max_workers=parallel) as pool:
            statuses = sorted(pool.map(exchange, range(parallel)))
        self.assertEqual(statuses, [303] + [401] * (parallel - 1))
        self.assertEqual(self.request("GET", self.launch_path)[0], 401)
        print(f"Concurrent exchange statuses: {statuses}")

    def test_request_handling_never_logs_the_launch_credential(self):
        secret = self.server.access_token
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            self.sign_in()
            self.assertEqual(self.request("GET", self.launch_path)[0], 401)
            with socket.create_connection(("127.0.0.1", self.port), timeout=5) as connection:
                connection.sendall(f"GET {self.launch_path} HTTP/9.9\r\n\r\n".encode())
                self.assertIn(b"505", connection.recv(1024))
        self.assertNotIn(secret, stderr.getvalue())

    def test_checks_host_origin_and_method_before_serving(self):
        self.sign_in()
        host = ("Host", f"127.0.0.1:{self.port}")
        origin = ("Origin", f"http://{host[1]}")
        cookie = [("Cookie", self.cookie)]
        path = self.prefix + "api/runs"
        with patch.object(record, "list_runs", wraps=record.list_runs) as listing:
            for headers in ([], [host, host], [("Host", f"localhost:{self.port}")],
                            [host, origin, origin], [host, ("Origin", origin[1] + ".invalid")]):
                status, response, _ = self.request("GET", path, headers + cookie, default_host=False)
                self.assertEqual(status, 403)
                self.assert_private_response(response)
            for method in ("POST", "PUT", "PATCH", "DELETE"):
                self.assertEqual(self.request(method, path, cookie)[0], 405)
            listing.assert_not_called()
            self.assertEqual(self.request("GET", path, [origin] + cookie)[0], 200)
            listing.assert_called_once()

    def test_lists_only_real_run_directories(self):
        status, body = self.get("/api/runs")
        self.assertEqual(status, 200)
        runs = json.loads(body)["runs"]
        self.assertEqual([run["run_id"] for run in runs], [RUN])
        self.assertEqual(runs[0]["task"], "swe_bench: r")

    def test_record_follows_a_cursor(self):
        status, body = self.get(f"/api/runs/{RUN}?after=2")
        self.assertEqual(status, 200)
        value = json.loads(body)
        self.assertEqual(value["format"], record.FORMAT)
        self.assertEqual([item["sequence"] for item in value["events"]], [3])
        self.assertEqual(value["omitted"], [{"artifact_id": "workspace.tar", "bytes": 10, "reason": "binary"}])
        self.assertIsNone(value["result"])

    def test_files_inside_a_run_are_read_only_when_regular(self):
        status, body = self.get(f"/api/runs/{RUN}")
        self.assertEqual(status, 200)
        self.assertNotIn(b"SECRET", body)
        value = json.loads(body)
        self.assertIsNone(value["patch"])
        self.assertIsNone(value["selection"])
        self.assertIsNone(value["usage"])
        (self.runs / RUN / "selected.patch").unlink()
        (self.runs / RUN / "selected.patch").write_text("+line\n")
        projection = self.runs / RUN / "state.json"
        state = json.loads(projection.read_bytes())
        state["patch_view"] = {"status": "delivered", "bytes": len(b"+line\n")}
        projection.write_text(json.dumps(state))
        self.assertEqual(json.loads(self.get(f"/api/runs/{RUN}")[1])["patch"], "+line\n")
        for damaged in (b"+line\nMORE", b"\xffline\n"):
            with self.subTest(damaged=damaged):
                (self.runs / RUN / "selected.patch").write_bytes(damaged)
                value = json.loads(self.get(f"/api/runs/{RUN}")[1])
                self.assertIsNone(value["patch"])
                self.assertEqual(value["patch_view"], {"status": "damaged"})
                self.assertEqual(value["omitted"][0]["reason"], "damaged")

        with_bom = "\ufeff\ufeff+change\n".encode()
        (self.runs / RUN / "selected.patch").write_bytes(with_bom)
        state["patch_view"]["bytes"] = len(with_bom)
        projection.write_text(json.dumps(state))
        self.assertEqual(json.loads(self.get(f"/api/runs/{RUN}")[1])["patch"], "\ufeff+change\n")

        state["status"] = "interrupted"
        state["patch_view"] = {"status": "omitted", "bytes": 8 * 1024 * 1024 + 1}
        state["record"] = {"result": None, "last_sequence": 2}
        projection.write_text(json.dumps(state))
        bounded = json.loads(self.get(f"/api/runs/{RUN}")[1])
        self.assertEqual(bounded["run"]["status"], "interrupted")
        self.assertIsNone(bounded["patch"])
        self.assertEqual(bounded["omitted"][0]["reason"], "size_limit")
        self.assertEqual([event["sequence"] for event in bounded["events"]], [1, 2])

    def test_refuses_paths_and_symlinks(self):
        for path in ("/api/runs/..%2Fsecret", "/api/runs/../secret", "/api/runs/11111111-1111-4111-8111-111111111111",
                     f"/api/runs/{RUN}/events.jsonl", "/state.json"):
            self.assertEqual(self.get(path)[0], 404, path)
        self.assertEqual(self.get(f"/api/runs/{RUN}?after=-1")[0], 400)


class TerminalOwnershipTest(unittest.TestCase):
    @unittest.skipUnless(os.geteuid() == 0, "requires changing PTY ownership")
    def test_foreign_tty_prevents_both_entrypoints_from_listening(self):
        with tempfile.TemporaryDirectory() as directory, closing(socket.socket()) as occupied:
            occupied.bind(("127.0.0.1", 0))
            occupied.listen()
            port = str(occupied.getsockname()[1])
            commands = [
                [sys.executable, "-I", "-m", "xgovernor_viewer", "serve", "--runs-dir", directory],
            ]
            if cli := os.environ.get("XG_VIEWER_TEST_CLI"):
                commands.append([cli, "view"])
            for command in commands:
                with self.subTest(command=command[0]):
                    master, terminal = pty.openpty()
                    try:
                        os.fchown(terminal, 65534, -1)
                        self.assertTrue(os.isatty(terminal))
                        self.assertNotEqual(os.fstat(terminal).st_uid, os.geteuid())
                        result = subprocess.run(
                            command + ["--port", port],
                            stdout=terminal, stderr=subprocess.PIPE, timeout=5, check=False,
                        )
                    finally:
                        os.close(terminal)
                        os.close(master)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(b"terminal owned by the current user", result.stderr)
                    self.assertNotIn(b"Address already in use", result.stderr)


if __name__ == "__main__":
    unittest.main()
