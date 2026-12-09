#!/usr/bin/env python3
"""模式注册层最小测试：内置模式注册完整、字段正确、可实例化 adapter。"""
from __future__ import annotations

import unittest

from xgovernor_tasks.common import mode


class ModeRegistryTest(unittest.TestCase):
    def test_builtin_modes_registered(self) -> None:
        self.assertEqual(sorted(mode.MODES.all()), ["generic"])

    def test_generic_spec(self) -> None:
        spec = mode.MODES.get("generic")
        self.assertEqual(spec.load_task, "generic_task")
        self.assertEqual(spec.scorer, "generic_test")
        self.assertEqual(spec.materialize, "generic-clean-root")
        self.assertEqual(spec.artifact_reader, "generic_repo")
        self.assertEqual(spec.oracle_rel_path, ".xgovernor/verify.sh")
        self.assertEqual(spec.oracle_host_name, "verify.sh")
        self.assertIsNone(spec.official_eval)
        self.assertEqual(spec.runtime_backend, "docker")

    def test_registry_names_resolve(self) -> None:
        spec = mode.MODES.get("generic")
        self.assertIsNotNone(spec.scorer_fn())
        self.assertIsNotNone(spec.materializer())
        self.assertIsNotNone(spec.artifact_reader_fn())
        self.assertIsNotNone(spec.loader())
        self.assertIsNone(spec.official_fn())

    def test_unknown_mode_raises(self) -> None:
        with self.assertRaises(SystemExit):
            mode.MODES.get("no-such-mode")

if __name__ == "__main__":
    unittest.main()
