"""A prepared SWE workspace can be scored and exported without Git metadata."""

import shlex
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from xgovernor_tasks.common import interface
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.swe_bench.task import SweTask

PRODUCT_PATCH = "--- a/product.py\n+++ b/product.py\n@@ -1 +1 @@\n-answer = 0\n+answer = 1\n"
ORACLE_PATCH = "--- /dev/null\n+++ b/testcases.py\n@@ -0,0 +1 @@\n+assert True\n"
CACHE_PATCH = (
    "Binary files /dev/null and b/pkg/__pycache__/product.cpython-311.pyc differ\n"
    "--- /dev/null\n+++ b/.pytest_cache/v/cache/nodeids\n@@ -0,0 +1 @@\n+[]\n"
)


class PreparedWorkspace:
    def __init__(self, work):
        self.repository = work / "repo"
        self.repository.mkdir()
        python = work / "bin" / "python"
        python.parent.mkdir()
        python.write_text(
            '#!/bin/bash\nset -eu\n'
            'if [ "$*" = "-c import pytest" ]; then exit 0; fi\n'
            '[ "$*" = "-m pytest -p no:cacheprovider testcases.py" ]\n'
            'test -f testcases.py\n'
            'printf "====== 1 passed in 0.01s ======\\n"\n'
        )
        python.chmod(0o755)
        self.mounts = {
            "/opt/miniconda3/envs/testbed/bin": python.parent,
            "/testbed": self.repository,
        }
        self.home = work / "test-user"
        self.home.mkdir()
        (self.home / ".bash_logout").write_text("false\n")
        self.results = []
        self.diff_calls = []

    def fork(self, state_id, **kwargs):
        return {"branch_id": "candidate"}

    def exec(self, branch_id, argv, *, cwd, timeout_ms, **kwargs):
        def mount(value):
            for path, local in self.mounts.items():
                value = value.replace(path, str(local))
            return value

        argv = [mount(arg) for arg in argv]
        if argv[:2] == ["bash", "-lc"]:
            argv[2] = f"export HOME={shlex.quote(str(self.home))}\n" + argv[2]
        result = subprocess.run(
            argv, cwd=self.mounts[cwd],
            capture_output=True, text=True, timeout=timeout_ms / 1000,
        )
        self.results.append({"exit_code": result.returncode, "output": result.stdout + result.stderr})
        return {"job_id": str(len(self.results) - 1)}

    def wait(self, receipt):
        return self.results[int(receipt["job_id"])]

    def snapshot(self, branch_id, **kwargs):
        return {"state_id": "task-root"}

    def release(self, branch_id, **kwargs):
        pass

    def diff(self, branch_id, base_state_id, **kwargs):
        self.diff_calls.append((branch_id, base_state_id))
        return CACHE_PATCH + PRODUCT_PATCH + ORACLE_PATCH


class SwePreparedRootTest(unittest.TestCase):
    def test_historyless_materialization_scoring_and_official_patch(self):
        row = {"instance_id": "sample__repo-1", "base_commit": "a" * 40}
        task = SweTask(MODES.get("sweverified"), testbench="sweverified", row=row, split="test")
        with tempfile.TemporaryDirectory() as work:
            host = PreparedWorkspace(Path(work))
            self.assertEqual(interface.prepare(
                task, host, "base", "run", remaining_ms=lambda: 10_000, wait_job=host.wait,
            ), "task-root")
            self.assertEqual(task.testcases_path, "/testbed/testcases.py")
            self.assertEqual(task.runner, str(host.home / ".swe-bench/run_in_instance.sh"))
            (host.repository / "testcases.py").write_text("assert True\n")
            self.assertEqual(interface.evaluate(task, host, "candidate", None, wait_job=host.wait),
                             (1.0, "====== 1 passed in 0.01s ======\n", True))
            passed, patch = interface.official_evaluate(
                task, "selected", Path(work) / "official", host=host, branch_id="candidate", wait_job=host.wait,
            )
            self.assertIsNone(passed)
            self.assertEqual(task.official_status, "not_run")
            self.assertEqual(task.official_reason, "swebench_python is not configured")
            self.assertEqual(patch.read_text(), PRODUCT_PATCH)
            self.assertEqual((patch.parent / "status.txt").read_text(), f"Base commit: {row['base_commit']}\n")
            self.assertEqual(host.diff_calls, [("candidate", "base")])
            self.assertFalse((host.repository / ".git").exists())

            task.row["base_commit"] = ""
            with self.assertRaisesRegex(RuntimeError, "task materialization failed \\(exit 1\\)"):
                interface.prepare(task, host, "base", "invalid", remaining_ms=lambda: 10_000, wait_job=host.wait)


    def test_delivery_rejects_binary_summary_with_reason(self):
        row = {"instance_id": "sample__repo-1", "base_commit": "a" * 40}
        task = SweTask(MODES.get("sweverified"), testbench="sweverified", row=row, split="test")
        task.historyless_base_state_id = "base"
        host = SimpleNamespace(diff=lambda *args, **kwargs: "Binary files a/data.bin and b/data.bin differ\n")
        with self.assertRaisesRegex(RuntimeError, "data.bin: Git binary patch unavailable"):
            interface.export(task, "selected", host=host, branch_id="candidate", wait_job=None)
