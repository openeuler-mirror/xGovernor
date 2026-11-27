"""Generic operations behave the same in worktrees and sandbox path layouts."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from xgovernor_tasks.common import interface
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.paths import SANDBOX_PATHS, WORKTREE_PATHS
from xgovernor_tasks.generic.task import GenericTask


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
            argv, cwd=self.repository, env=env, capture_output=True, text=True, timeout=timeout_ms / 1000,
        )
        self.results.append({"exit_code": result.returncode, "output": result.stdout + result.stderr})
        return {"job_id": str(len(self.results) - 1)}

    def wait(self, receipt):
        return self.results[int(receipt["job_id"])]


class GenericPathsTest(unittest.TestCase):
    def test_same_verifier_scores_under_both_layouts(self):
        with tempfile.TemporaryDirectory() as work:
            repository = Path(work)
            (repository / "shell-startup.sh").write_text('printf "FAIL startup\\n"\n')
            (repository / "answer.txt").write_text("correct\n")
            (repository / "verify.sh").write_text(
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
        self.assertEqual(results, [(0.5, "PASS answer\nFAIL extra\n")] * 2)
