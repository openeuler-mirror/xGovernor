"""Generic operations behave the same in worktrees and sandbox path layouts."""

import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest
from unittest.mock import Mock, patch

from xgovernor_tasks.common import interface
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.paths import SANDBOX_PATHS, WORKTREE_PATHS
from xgovernor_tasks.generic.artifact import generic_files, generic_repo
from xgovernor_tasks.generic.task import ORACLE_PATH, GenericTask


class CommandWorkspace:
    def __init__(self, repository, paths):
        self.repository = repository
        self.paths = paths
        self.results = []

    def exec(self, branch_id, argv, *, cwd, timeout_ms, idempotency_key):
        if cwd != self.paths.repository:
            raise ValueError(f"unexpected working directory {cwd}")
        env = os.environ.copy()
        if self.paths == WORKTREE_PATHS:
            env["BASH_ENV"] = str(self.repository / "shell-startup.sh")
        result = subprocess.run(
            argv, cwd=self.repository, env=env, capture_output=True, text=True,
            timeout=None if timeout_ms is None else timeout_ms / 1000,
        )
        self.results.append({"exit_code": result.returncode, "output": result.stdout + result.stderr})
        return {"job_id": str(len(self.results) - 1)}

    def file_read(self, _branch, path, **_kwargs):
        return (self.repository / path).read_bytes()

    def wait(self, receipt):
        return self.results[int(receipt["job_id"])]


class GenericPathsTest(unittest.TestCase):
    def test_same_verifier_scores_under_both_layouts(self):
        with tempfile.TemporaryDirectory() as work:
            repository = Path(work)
            (repository / "shell-startup.sh").write_text('printf "FAIL startup\\n"\n')
            (repository / "answer.txt").write_text("correct\n")
            verifier = repository / ORACLE_PATH
            verifier.parent.mkdir()
            verifier.write_text(
                '[ "$(cat answer.txt)" = correct ] || exit 2\n'
                'printf "PASS answer\\nFAIL extra\\n"\n'
                'exit 1\n'
            )
            spec = MODES.get("generic")
            results = []
            for paths in (SANDBOX_PATHS, WORKTREE_PATHS):
                host = CommandWorkspace(repository, paths)
                task = GenericTask(spec, task_id="score", paths=paths)
                results.append(interface.evaluate(task, host, "candidate", None, wait_job=host.wait))
        self.assertEqual(results, [(0.5, "PASS answer\nFAIL extra\n", False)] * 2)

    def test_repository_artifact_preserves_whitespace_paths(self):
        with tempfile.TemporaryDirectory() as work:
            repository = Path(work)
            name = " answer\n" + "long-name-" * 6 + "file.py "
            (repository / name).write_text("answer = 42\n")
            (repository / "verify.sh").write_text("echo 'repository check'\n")
            verifier = repository / ORACLE_PATH
            verifier.parent.mkdir()
            verifier.write_text("echo 'generated check'\n")
            for relative in ("__pycache__/greeting.pyc", ".pytest_cache/nodeids",
                             "mcts-verify.Ab12cd/output", "fixtures/__pycache__"):
                path = repository / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("fixture\n")
            host = CommandWorkspace(repository, WORKTREE_PATHS)
            task = GenericTask(MODES.get("generic"), task_id="artifact", paths=WORKTREE_PATHS)

            def wait_with_wrapped_output(receipt):
                job = host.wait(receipt)
                return {**job, "output": textwrap.fill(job["output"], width=76) + "\n"}

            kwargs = dict(host=host, branch_id="candidate", wait_job=wait_with_wrapped_output)
            _, material, _ = generic_repo("candidate", task, with_identity=True, **kwargs)
            self.assertIn(f"### ./{name}\nanswer = 42", material)
            self.assertNotIn(ORACLE_PATH, material)
            self.assertEqual(generic_files("candidate", task, **kwargs), {
                name: "answer = 42\n", "verify.sh": "echo 'repository check'\n",
                "fixtures/__pycache__": "fixture\n",
            })

    def test_repository_artifact_reports_nul_bytes_as_binary(self):
        host = Mock()
        host.file_read.return_value = b"text with a NUL\x00"
        with patch("xgovernor_tasks.generic.artifact._list_files", return_value=["file.bin"]):
            status, artifact = generic_repo(
                "candidate", object(), host=host, branch_id="branch", wait_job=lambda job: job,
            )
        self.assertIn("file.bin", status)
        self.assertNotIn("text with a NUL", artifact)
