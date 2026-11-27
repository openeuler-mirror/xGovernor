"""Verify patch delivery against the workspace diff formats."""

import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from xgovernor_tasks.common.patch_export import filter_workspace_patch
from xgovernor_tasks.swe_bench.artifact import git_diff


class PatchExportTest(unittest.TestCase):
    def test_preserves_git_executable_modes(self):
        patch = (
            "diff --git a/old.sh b/old.sh\nold mode 100644\nnew mode 100755\n"
            "diff --git a/new.sh b/new.sh\nnew file mode 100755\n"
            "--- /dev/null\n+++ b/new.sh\n@@ -0,0 +1 @@\n+#!/bin/sh\n"
        )
        self.assertEqual(filter_workspace_patch(patch), patch)

    def test_git_headers_keep_all_hunks_with_their_file(self):
        modified = "diff --git a/main.py b/main.py\n--- a/main.py\n+++ b/main.py\n@@ -1 +1 @@\n-old\n+new\n"
        name = r"new \303\251.py"
        added = (
            f'diff --git "a/{name}" "b/{name}"\n'
            f'new file mode 100644\n--- /dev/null\n+++ "b/{name}"\n@@ -0,0 +1 @@\n+added\n'
        )
        empty = "diff --git a/__init__.py b/__init__.py\nnew file mode 100644\n"
        deleted = (
            "diff --git a/old.py b/old.py\ndeleted file mode 100644\n"
            "--- a/old.py\n+++ /dev/null\n@@ -1 +0,0 @@\n-old\n"
        )
        binary = r'Binary files /dev/null and "b/pkg/__pycache__/new \303\251.pyc" differ' + "\n"
        patch = modified + added + empty + binary + deleted
        self.assertEqual(filter_workspace_patch(patch, reject_binary=True), modified + added + empty + deleted)

    def test_git_export_keeps_tracked_edits_in_skipped_directories(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)

            def git(*args):
                subprocess.run(["git", *args], cwd=repo, capture_output=True, check=True)

            git("init", "-q")
            (repo / "build").mkdir()
            (repo / "build/x.py").write_text("x = 0\n")
            (repo / "build/remove.py").write_text("removed = True\n")
            git("add", ".")
            git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "base")
            (repo / "build/x.py").write_text("x = 1\n")
            (repo / "build/remove.py").unlink()
            (repo / "build/new.py").write_text("cache = True\n")

            def exec_in_repo(branch_id, argv, **kwargs):
                result = subprocess.run(argv, cwd=repo, capture_output=True, text=True)
                return {"exit_code": result.returncode, "output": result.stdout + result.stderr}

            task = SimpleNamespace(spec=SimpleNamespace(oracle_rel_path="testcases.py"))
            host = SimpleNamespace(exec=exec_in_repo)
            _, patch = git_diff("candidate", task, host=host, branch_id="branch", wait_job=lambda job: job)
            self.assertIn("+++ b/build/x.py\n", patch)
            self.assertIn("--- a/build/remove.py\n+++ /dev/null\n", patch)
            self.assertNotIn("build/new.py", patch)
