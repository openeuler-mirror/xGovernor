from __future__ import annotations

import copy
import unittest

from xgovernor_mcts.bridge import launch_spec


class LaunchCommandTest(unittest.TestCase):
    def test_unknown_mode_raises(self) -> None:
        with self.assertRaises(launch_spec.LaunchSpecError):
            launch_spec.build_command("no-such-mode", {"task_id": "x"})

class RequiredEnvTest(unittest.TestCase):
    def test_command_does_not_contain_llm_credentials(self) -> None:
        command = launch_spec.build_command(
            "generic", {"task_id": "repair"}
        )
        self.assertFalse(
            any(
                part.startswith("XGOVERNOR_LLM_")
                or part.startswith("--llm")
                for part in command
            )
        )


class ManifestTest(unittest.TestCase):
    def setUp(self) -> None:
        self.manifest = launch_spec.load_manifest()

    def test_manifest_rejects_parent_traversal(self) -> None:
        payload = copy.deepcopy(self.manifest)
        payload["modes"]["generic"]["profiles"]["solver-step"]["source"] = (
            "../secret/prompts/prompt_solver_step.txt"
        )
        with self.assertRaises(launch_spec.LaunchSpecError):
            launch_spec.validate_manifest(payload)

if __name__ == "__main__":
    unittest.main()
