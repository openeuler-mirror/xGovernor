from __future__ import annotations

import json
import tempfile
import unittest
from dataclasses import dataclass
from pathlib import Path
from subprocess import CompletedProcess
from unittest import mock

from mock_host import FakeHostCapabilities
from xgovernor_tasks.swe_bench.official import evaluate as swe_evaluate
from xgovernor_tasks.swe_bench.scorer import pytest as score_swe
from xgovernor_tasks.zsoft.official import evaluate as zsoft_evaluate


@dataclass
class Spec:
    id: str = "mock"
    oracle_rel_path: str = "testcases.py"

    def artifact_reader_fn(self):
        from xgovernor_tasks.swe_bench.artifact import git_diff
        return git_diff


class _Task:
    spec = Spec()
    testbench = "sweverified"
    instance_id = "mock__case"
    dataset_name = "SWE-bench/SWE-bench_Verified"
    split = "test"
    task_id = "zsoft-mock"
    poc_filename = "poc.py"
    poc_sandbox_path = "/home/user/workspace/poc.py"


class OfficialHost(FakeHostCapabilities):
    """Fake host that makes every command a completed asynchronous job."""

    def wait(self, receipt):
        job = self.jobs[receipt["job_id"]]
        argv = " ".join(job.get("argv", []))
        if "git status" in argv:
            job.update(status="completed", output=" M app.py", exit_code=0)
        elif "git diff" in argv:
            job.update(status="completed", output="diff --git a/app.py b/app.py", exit_code=0)
        else:
            job.update(status="completed", output="", exit_code=0)
        return job

    def file_read(self, branch_id, path, *, timeout_ms):
        if path.endswith("poc.py"):
            self._call("file_read", branch_id=branch_id, path=path, timeout_ms=timeout_ms)
            return b"print('poc')\n"
        return super().file_read(branch_id, path, timeout_ms=timeout_ms)


class OfficialMockTests(unittest.TestCase):
    def test_scoring_and_delivery_keys_isolate_branches_and_survive_retry(self):
        class StrictHost(OfficialHost):
            def __init__(self):
                super().__init__()
                self.identities = {}

            def _call(self, capability, **params):
                if "idempotency_key" in params:
                    key = (capability, params["idempotency_key"])
                    payload = {k: v for k, v in params.items() if k != "timeout_ms"}
                    if key in self.identities and self.identities[key] != payload:
                        raise RuntimeError("IdempotencyConflict: arguments changed")
                    self.identities[key] = payload
                super()._call(capability, **params)

            def wait(self, receipt):
                job = super().wait(receipt)
                if " pytest " in " ".join(job.get("argv", [])):
                    job["output"] = "======= 1 passed in 0.1s ======="
                return job

        host, task = StrictHost(), _Task()
        with tempfile.TemporaryDirectory() as tmp:
            for branch in ("score-left", "score-right"):
                candidate_id = "root/" + branch

                def finish():
                    self.assertEqual(score_swe(host, branch, task, wait_job=host.wait)[0], 1.0)
                    passed, patch = swe_evaluate(candidate_id, task, Path(tmp) / branch,
                                                host=host, branch_id=branch, wait_job=host.wait)
                    self.assertIsNone(passed)
                    self.assertIn("diff --git", patch.read_text())

                finish()
                identities = dict(host.identities)
                finish()
                self.assertEqual(host.identities, identities, "retry changed operation identities")
        # ensure, pytest and artifact status/diff for each branch
        self.assertEqual(len(host.identities), 8)

    def test_swe_official_runs_the_host_harness_with_the_selected_patch(self):
        host = OfficialHost()
        task = _Task()
        task.official_python = "/configured/python"

        def run(command, **kwargs):
            if "--predictions_path" in command:
                inner_timeout = int(command[command.index("--timeout") + 1])
                self.assertEqual(inner_timeout, 92)
                self.assertEqual(kwargs["timeout"], 152)
                prediction = Path(command[command.index("--predictions_path") + 1])
                self.assertEqual(json.loads(prediction.read_text())["model_patch"],
                                 "diff --git a/app.py b/app.py")
                (kwargs["cwd"] / "verdict.json").write_text(
                    json.dumps({task.instance_id: {"resolved": False, "tests_status": {
                        "FAIL_TO_PASS": {"failure": ["test_answer"]}}}}),
                )
            return CompletedProcess(command, 0)

        with tempfile.TemporaryDirectory() as tmp, \
             mock.patch("shutil.which", return_value="/usr/bin/docker"), \
             mock.patch.dict("os.environ", {"XGOVERNOR_EVALUATION_TIMEOUT_SECS": "92"}), \
             mock.patch("subprocess.run", side_effect=run):
            passed, artifact = swe_evaluate("root/c0", task, Path(tmp), host=host,
                                            branch_id="branch-root", wait_job=host.wait)
            self.assertFalse(passed)
            self.assertEqual(task.official_tests["FAIL_TO_PASS"]["failure"], ["test_answer"])
            self.assertEqual(artifact.read_text(), "diff --git a/app.py b/app.py")
            self.assertEqual(json.loads((Path(tmp) / "official_result.json").read_text())["status"], "failed")
            self.assertEqual(len([call for call in host.calls if call[0] == "exec"]), 2)

    def test_zsoft_official_reads_poc_and_waits_for_host_judge(self):
        host = OfficialHost()
        candidate_id = "root/c0"
        result = {
            "task_id": "zsoft-mock",
            "attempt_id": "a1",
            "status": "completed",
            "success": True,
            "summary": "mock judge",
            "checks": [],
            "details": {},
        }
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch(
                "xgovernor_tasks.zsoft.official._local",
                return_value=(result, "{}", ""),
            ):
                passed, artifact = zsoft_evaluate(candidate_id, _Task(), Path(tmp), host=host,
                                                  branch_id="branch-root", wait_job=host.wait)
            self.assertTrue(passed)
            self.assertEqual(artifact.read_bytes(), b"print('poc')\n")
            self.assertTrue((Path(tmp) / "official_result.json").exists())
            self.assertTrue((Path(tmp) / "official.stdout.log").exists())
            self.assertTrue((Path(tmp) / "official.stderr.log").exists())

    def test_zsoft_noncompleted_status_fails(self):
        host = OfficialHost()
        candidate_id = "root/c0"
        result = {
            "task_id": "zsoft-mock",
            "status": "running",
            "success": True,
            "summary": "",
            "checks": [],
            "details": {},
        }
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch(
                "xgovernor_tasks.zsoft.official._local",
                return_value=(result, "{}", ""),
            ):
                passed, _ = zsoft_evaluate(candidate_id, _Task(), Path(tmp), host=host,
                                           branch_id="branch-root", wait_job=host.wait)
            self.assertFalse(passed)


if __name__ == "__main__":
    unittest.main()
