"""Verify patch delivery against the workspace diff formats."""

import unittest

from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.patch_export import filter_workspace_patch, task_patch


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
