"""The local service reads run directories read-only and only by listed run ID."""

import http.client
import json
import os
import tempfile
import threading
import unittest
from pathlib import Path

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
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.temporary.cleanup()

    def get(self, path, host=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        connection.request("GET", path, headers={"Host": host or f"127.0.0.1:{self.port}"})
        response = connection.getresponse()
        body = response.read()
        connection.close()
        return response.status, body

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
        self.assertEqual(json.loads(self.get(f"/api/runs/{RUN}")[1])["patch"], "+line\n")

    def test_refuses_paths_symlinks_and_foreign_hosts(self):
        for path in ("/api/runs/..%2Fsecret", "/api/runs/../secret", "/api/runs/11111111-1111-4111-8111-111111111111",
                     f"/api/runs/{RUN}/events.jsonl", "/state.json"):
            self.assertEqual(self.get(path)[0], 404, path)
        self.assertEqual(self.get(f"/api/runs/{RUN}?after=-1")[0], 400)
        self.assertEqual(self.get("/api/runs", host="attacker.example")[0], 403)
        self.assertEqual(self.get("/", host=f"localhost:{self.port}")[0], 200)


if __name__ == "__main__":
    unittest.main()
