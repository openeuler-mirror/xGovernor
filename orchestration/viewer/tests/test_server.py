"""The local service reads run directories read-only and only by listed run ID."""

import http.client
import io
import json
import os
import pty
import select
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

    def assert_private_response(self, headers):
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertEqual(headers["Referrer-Policy"], "no-referrer")

    def test_authentication_precedes_reads(self):
        self.start_server(listen="0.0.0.0", public_host="viewer.example")
        host = [("Host", "viewer.example")]
        headers = self.sign_in(host)
        self.assert_private_response(headers)
        prefix = headers["Location"]
        cookie = headers["Set-Cookie"].split(";", 1)[0]
        self.assertRegex(prefix, r"^/[0-9a-f]{32}/$")
        self.assertEqual(
            headers["Set-Cookie"], f"{cookie}; Path={prefix}; HttpOnly; SameSite=Strict",
        )
        self.assertRegex(cookie, r"^xg_viewer_[0-9a-f]{32}=[0-9a-f]{64}$")
        with (
            patch.object(Path, "read_bytes", autospec=True, side_effect=Path.read_bytes) as assets,
            patch.object(record, "_read", wraps=record._read) as reads,
            patch.object(record, "run_directory", wraps=record.run_directory) as lookup,
        ):
            for path in ("", "style.css", "app.js", "replay.js", "api/runs", f"api/runs/{RUN}"):
                for method in ("GET", "HEAD"):
                    status, headers, body = self.request(method, prefix + path, host, default_host=False)
                    self.assertEqual(status, 401)
                    self.assert_private_response(headers)
                    self.assertEqual(body, b"" if method == "HEAD" else
                                     b'{"code":"unauthorized","message":"Viewer authentication required."}')
            invalid_cookie = cookie.split("=")[0] + "=invalid"
            for value in (invalid_cookie, f"{invalid_cookie}; {cookie}"):
                response = self.request("GET", prefix, host + [("Cookie", value)], default_host=False)
                self.assertEqual(response[0], 401)
            authenticated = host + [("Cookie", cookie), ("Origin", "https://viewer.example")]
            self.assertEqual(self.request("GET", "/api/runs", authenticated, default_host=False)[0], 401)
            assets.assert_not_called()
            reads.assert_not_called()
            lookup.assert_not_called()
            for path in ("", "", "app.js", "api/runs", f"api/runs/{RUN}?after=2"):
                response = self.request("GET", prefix + path, authenticated, default_host=False)
                self.assertEqual(response[0], 200)
                self.assertIsNone(response[1].get("Access-Control-Allow-Origin"))
            self.assertEqual(self.request("HEAD", prefix + "api/runs", authenticated, default_host=False)[::2], (200, b""))
            self.assertGreater(assets.call_count, 0)
            self.assertGreater(reads.call_count, 0)
            lookup.assert_called_once()

    def test_access_link_is_reusable_across_clients_and_server_instances(self):
        self.start_server(listen="0.0.0.0", public_host="viewer.example")
        host = [("Host", f"viewer.example:{self.port}")]
        token_file = self.directory / "viewer" / self.runs.name / "access-token"
        self.assertEqual(token_file.stat().st_mode & 0o777, 0o600)
        launch_path = f"/?access={self.server.access_token}"
        self.assertEqual(self.request("HEAD", launch_path, host, default_host=False)[0], 401)
        for path in (launch_path + "&" + launch_path[2:], launch_path.replace("/?", "/index.html?"),
                     "/" + launch_path, "/?access=invalid"):
            self.assertEqual(self.request("GET", path, host, default_host=False)[0], 401)

        parallel = 8
        ready = threading.Barrier(parallel)

        def exchange(_):
            ready.wait(timeout=5)
            headers = self.sign_in(host)
            cookie = headers["Set-Cookie"].split(";", 1)[0]
            return self.request("GET", headers["Location"] + "api/runs",
                                host + [("Cookie", cookie)], default_host=False)[0]

        with ThreadPoolExecutor(max_workers=parallel) as pool:
            statuses = sorted(pool.map(exchange, range(parallel)))
        self.assertEqual(statuses, [200] * parallel)
        token = self.server.access_token
        self.start_server(listen="0.0.0.0", public_host="viewer.example", token_file=token_file)
        self.assertEqual(self.server.access_token, token)
        self.sign_in([("Host", f"viewer.example:{self.port}")])

    def test_sibling_run_directories_have_distinct_default_credentials(self):
        options = {"listen": "0.0.0.0", "public_host": "viewer.example"}
        self.start_server(**options)
        host = [("Host", "viewer.example")]
        self.sign_in(host)
        first_token = self.server.access_token
        first_file = self.server.token_file
        self.runs = self.directory / "other-runs"
        self.runs.mkdir()
        self.start_server(**options)
        self.assertEqual(first_file, self.directory / "viewer" / "runs" / "access-token")
        self.assertEqual(self.server.token_file, self.directory / "viewer" / "other-runs" / "access-token")
        self.assertEqual(first_file.read_text().strip(), first_token)
        launch = f"/?access={first_token}"
        self.assertEqual(self.request("GET", launch, host, default_host=False)[0], 401)
        self.sign_in(host)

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

    def test_loopback_opens_without_token_or_cookie_on_forwarded_ports(self):
        self.start_server()
        for authority in ("127.0.0.1", "127.0.0.2:45678", "localhost:45678", "[::1]:45679"):
            host = [("Host", authority)]
            status, headers, _ = self.request("GET", "/", host, default_host=False)
            self.assertEqual(status, 200)
            self.assertIsNone(headers.get("Set-Cookie"))
            self.assertEqual(self.request("GET", "/api/runs", host, default_host=False)[0], 200)
        self.assertFalse((self.directory / "viewer").exists())

    def test_wildcard_listener_requires_a_reachable_published_host(self):
        with self.assertRaisesRegex(ValueError, "--public-host is required"):
            make_server(self.runs, port=0, listen="0.0.0.0")
        with self.assertRaisesRegex(ValueError, "--public-host must be a reachable"):
            make_server(self.runs, port=0, listen="0.0.0.0", public_host="0.0.0.0")
        self.start_server(listen="0.0.0.0", public_host="192.0.2.15")
        self.assertEqual(self.server.access_url, f"http://192.0.2.15:{self.port}/")
        self.sign_in([("Host", f"192.0.2.15:{self.port}")])

    def test_checks_host_origin_and_method_before_serving(self):
        self.start_server()
        host = ("Host", f"127.0.0.1:{self.port}")
        origin = ("Origin", f"http://{host[1]}")
        path = "/api/runs"
        with patch.object(record, "list_runs", wraps=record.list_runs) as listing:
            for headers in ([], [host, host], [("Host", f"viewer.example:{self.port}")],
                            [("Host", "127.0.0.2.invalid:45678")], [("Host", "[::1]:65536")],
                            [host, origin, origin], [host, ("Origin", origin[1] + ".invalid")]):
                status, response, _ = self.request("GET", path, headers, default_host=False)
                self.assertEqual(status, 403)
                self.assert_private_response(response)
            for method in ("POST", "PUT", "PATCH", "DELETE"):
                self.assertEqual(self.request(method, path)[0], 405)
            listing.assert_not_called()
            self.assertEqual(self.request("GET", path, [origin])[0], 200)
            listing.assert_called_once()

    def test_lists_only_real_run_directories(self):
        self.start_server()
        status, body = self.get("/api/runs")
        self.assertEqual(status, 200)
        runs = json.loads(body)["runs"]
        self.assertEqual([run["run_id"] for run in runs], [RUN])
        self.assertEqual(runs[0]["task"], "swe_bench: r")

    def test_rejects_a_directory_without_patch_metadata(self):
        (self.runs / RUN / "state.json").write_text(json.dumps({"run_id": RUN}))
        self.start_server()
        status, body = self.get(f"/api/runs/{RUN}")
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(body)["error"], f"Unsupported run record ({RUN})")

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
        self.start_server()
        for path in ("/api/runs/..%2Fsecret", "/api/runs/../secret", "/api/runs/11111111-1111-4111-8111-111111111111",
                     f"/api/runs/{RUN}/events.jsonl", "/state.json"):
            self.assertEqual(self.get(path)[0], 404, path)
        self.assertEqual(self.get(f"/api/runs/{RUN}?after=-1")[0], 400)


class ViewerCommandTest(unittest.TestCase):
    def test_default_port_advances_and_explicit_conflict_fails(self):
        with tempfile.TemporaryDirectory() as directory, make_server(directory, DEFAULT_PORT):
            command = [sys.executable, "-I", "-m", "xgovernor_viewer", "serve", "--runs-dir", directory]
            result = subprocess.run(command + ["--port", str(DEFAULT_PORT)], capture_output=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(f"Port {DEFAULT_PORT} is already in use".encode(), result.stderr)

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

    def test_public_viewer_keeps_credentials_out_of_startup_output(self):
        with tempfile.TemporaryDirectory() as directory:
            token_file = Path(directory) / "token"
            token_file.write_text("fixture-token\n")
            token_file.chmod(0o600)
            module = [sys.executable, "-I", "-m", "xgovernor_viewer", "serve"]
            options = ["--runs-dir", directory, "--listen", "0.0.0.0", "--public-host", "viewer.example",
                       "--port", "0", "--token-file", str(token_file)]
            commands = [module]
            if cli := os.environ.get("XG_VIEWER_TEST_CLI"):
                commands.append([cli, "view"])
            for command in commands:
                with self.subTest(command=command[0]), subprocess.Popen(
                    command + options, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                ) as viewer:
                    try:
                        self.assertTrue(select.select([viewer.stdout], [], [], 5)[0])
                        address = viewer.stdout.readline()
                        self.assertRegex(address, rb"^http://viewer\.example:[0-9]+/\n$")
                        self.assertEqual(viewer.stdout.readline(), f"Access token file: {token_file}\n".encode())
                    finally:
                        viewer.terminate()
                        stdout, stderr = viewer.communicate(timeout=5)
                    self.assertNotIn(b"fixture-token", stdout + stderr)

            share = module + options + ["--show-share-link"]
            result = subprocess.run(share, capture_output=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b"requires a private terminal", result.stderr)
            self.assertNotIn(b"fixture-token", result.stdout + result.stderr)

            master, terminal = pty.openpty()
            try:
                os.fchmod(terminal, 0o600)
                with subprocess.Popen(share, stdin=subprocess.DEVNULL, stdout=terminal) as viewer:
                    try:
                        self.assertTrue(select.select([master], [], [], 5)[0])
                        output = os.read(master, 4096)
                        self.assertRegex(output, rb"http://viewer\.example:[0-9]+/\?access=fixture-token")
                    finally:
                        viewer.terminate()
                        viewer.wait(timeout=5)
            finally:
                os.close(terminal)
                os.close(master)

    @unittest.skipUnless(os.geteuid() == 0, "requires changing PTY ownership")
    def test_foreign_tty_allows_viewing_but_rejects_printing_share_links(self):
        with tempfile.TemporaryDirectory() as directory:
            commands = [
                [sys.executable, "-I", "-m", "xgovernor_viewer", "serve", "--runs-dir", directory],
            ]
            if cli := os.environ.get("XG_VIEWER_TEST_CLI"):
                commands.append([cli, "view", "--runs-dir", directory])
            for command in commands:
                with self.subTest(command=command[0]):
                    master, terminal = pty.openpty()
                    try:
                        os.fchown(terminal, 65534, -1)
                        os.fchmod(terminal, 0o600)
                        with subprocess.Popen(command + ["--port", "0"], stdout=terminal) as viewer:
                            try:
                                self.assertTrue(select.select([master], [], [], 5)[0])
                                self.assertRegex(os.read(master, 4096), rb"^http://127\.0\.0\.1:[0-9]+/\r?\n")
                            finally:
                                viewer.terminate()
                                viewer.wait(timeout=5)
                        result = subprocess.run(
                            command + ["--listen", "0.0.0.0", "--public-host", "viewer.example",
                                       "--show-share-link"],
                            stdout=terminal, stderr=subprocess.PIPE, timeout=5, check=False,
                        )
                    finally:
                        os.close(terminal)
                        os.close(master)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(b"requires a private terminal", result.stderr)


if __name__ == "__main__":
    unittest.main()
