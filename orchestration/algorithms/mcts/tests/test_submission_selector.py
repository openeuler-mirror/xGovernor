from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import patch

from xgovernor_mcts.engine.submission_selector import Candidate, _build_prompt, _parse_winner


def _payload(winner: str) -> str:
    labels = ["candidate_01", "candidate_02"]
    evaluations = [
        {
            "candidate": label,
            "eligible": True,
            "coverage": [],
            "task_alignment": 34 if label == winner else 20,
            "root_cause": 24 if label == winner else 15,
            "regression_safety": 24 if label == winner else 15,
            "implementation_quality": 14 if label == winner else 10,
            "fatal_flaws": [],
            "reason": "ok",
        }
        for label in labels
    ]
    import json
    return json.dumps({"requirements": [], "evaluations": evaluations})


class SubmissionSelectorParsingTests(unittest.TestCase):
    def test_material_limit_includes_truncation_notice(self) -> None:
        candidate = Candidate("candidate_01", SimpleNamespace(node_id="root"), "", "", "x" * 50)
        with (
            patch("xgovernor_mcts.engine.submission_selector.task_ops.describe", return_value="task"),
            patch("xgovernor_mcts.engine.submission_selector.limits.selection_material_chars", return_value=35),
        ):
            second = Candidate("candidate_02", SimpleNamespace(node_id="child"), "", "", "second")
            prompt = _build_prompt(None, [candidate, second])
        self.assertIn("artifact omitted (material limit reached)", prompt)
        self.assertNotIn("(empty artifact)", prompt)
        material = prompt.split("artifact:\n", 1)[1].split("\n\n[candidate_02]", 1)[0]
        self.assertEqual(len(material), 35)
        self.assertTrue(material.endswith("\n... (material limit reached)"))

    def test_parses_plain_json(self) -> None:
        winner = _parse_winner(_payload("candidate_02"), {"candidate_01", "candidate_02"})
        self.assertEqual(winner, "candidate_02")

    def test_parses_fenced_json(self) -> None:
        raw = "```json\n" + _payload("candidate_01") + "\n```"
        winner = _parse_winner(raw, {"candidate_01", "candidate_02"})
        self.assertEqual(winner, "candidate_01")

    def test_ignores_braces_in_reasoning_before_final_json(self) -> None:
        raw = (
            "Let me analyze.\n"
            'static const char *OPTIONS[] = {"listening_ports", "8081"};\n'
            + _payload("candidate_02")
        )
        winner = _parse_winner(raw, {"candidate_01", "candidate_02"})
        self.assertEqual(winner, "candidate_02")


if __name__ == "__main__":
    unittest.main()
