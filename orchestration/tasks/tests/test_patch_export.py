"""Verify patch delivery against the workspace diff formats."""

import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from xgovernor_tasks.common import interface
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.patch_export import filter_workspace_patch, task_patch
from xgovernor_tasks.swe_bench.artifact import git_diff


class PatchExportTest(unittest.TestCase):
    def test_generic_patch_excludes_cache_and_private_directories(self):
        def added(path):
            return (
                f"diff --git a/{path} b/{path}\n"
                f"new file mode 100644\n--- /dev/null\n+++ b/{path}\n"
                "@@ -0,0 +1 @@\n+content\n"
            )

        product = "".join(added(path) for path in ("verify.sh", "fixtures/__pycache__", "debug.log"))
        excluded = "".join(added(path) for path in (
            ".xgovernor/verify.sh", "scratch/mcts-solver.Ab12cd/debug.log",
            "__pycache__/greeting.cpython-311.pyc", ".pytest_cache/v/cache/nodeids", "build/output",
        ))
        tracked_cache = (
            "diff --git a/.pytest_cache/metadata b/.pytest_cache/metadata\n"
            "--- a/.pytest_cache/metadata\n+++ b/.pytest_cache/metadata\n"
            "@@ -1 +1 @@\n-old\n+new\n"
        )
        self.assertEqual(task_patch(MODES.get("generic"), excluded + product + tracked_cache), product)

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


    def test_swe_delivery_and_official_use_same_applicable_binary_patch(self):
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            repo = work / "repo"
            repo.mkdir()

            def git(*args, **kwargs):
                return subprocess.run(["git", *args], cwd=repo, capture_output=True, check=True, **kwargs)

            git("init", "-q")
            git("-c", "user.name=Test", "-c", "user.email=test@example.com",
                "commit", "--allow-empty", "-qm", "base")
            data = b"\x00\x80binary\xff"
            target = repo / "data file.bin"
            target.write_bytes(data)

            execute = subprocess.run

            def exec_in_repo(branch_id, argv, **kwargs):
                result = execute(argv, cwd=repo, capture_output=True, text=True)
                return {"exit_code": result.returncode, "output": result.stdout}

            host = SimpleNamespace(exec=exec_in_repo)
            task = SimpleNamespace(spec=MODES.get("sweverified"), instance_id="sample__repo-1",
                                   testbench="sweverified", dataset_name="example", split="test",
                                   official_python="/fake/python")
            kwargs = {"host": host, "branch_id": "candidate", "wait_job": lambda job: job}
            _, product = interface.export(task, "selected", **kwargs)

            def evaluate(command, **kwargs):
                if "--predictions_path" in command:
                    predictions = Path(command[command.index("--predictions_path") + 1])
                    payload = json.loads(predictions.read_bytes())["model_patch"].encode("utf-8")
                    self.assertEqual(payload, product.encode("utf-8"))
                    (kwargs["cwd"] / "verdict.json").write_text(json.dumps({"resolved_ids": [task.instance_id]}))
                return subprocess.CompletedProcess(command, 0)

            with patch("shutil.which", return_value="/usr/bin/docker"), \
                 patch("xgovernor_tasks.swe_bench.official.subprocess.run", side_effect=evaluate):
                passed, artifact = interface.official_evaluate(task, "selected", work / "official", **kwargs)
            self.assertTrue(passed)
            self.assertEqual(artifact.read_bytes(), product.encode("utf-8"))
            self.assertIn(b"GIT binary patch", artifact.read_bytes())
            target.unlink()
            git("apply", input=artifact.read_bytes())
            self.assertEqual(target.read_bytes(), data)
