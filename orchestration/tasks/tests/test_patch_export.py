"""Verify patch delivery against the workspace diff formats."""

import sys
import unittest
from unittest.mock import patch

from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.patch_export import main, task_patch


class PatchExportTest(unittest.TestCase):
    def test_missing_module_during_task_discovery(self):
        with patch.object(sys, "argv", ["patch_export", "generic"]), patch(
            "importlib.import_module", side_effect=ModuleNotFoundError(name="_ctypes")
        ), self.assertRaises(SystemExit) as failure:
            main()
        for detail in ("ctypes", sys.executable, "xg-go check"):
            self.assertIn(detail, str(failure.exception))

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
