from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from xgovernor_mcts.engine.mcts_coordinator import Node
from xgovernor_mcts.engine.submission_selector import Candidate, _build_prompt, _parse_selection, select_node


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

    def test_parses_plain_selection(self) -> None:
        winner = _parse_selection("SELECTED: candidate_02", {"candidate_01", "candidate_02"})
        self.assertEqual(winner, "candidate_02")

    def test_parses_last_selection_line(self) -> None:
        raw = "reasoning...\nSELECTED: candidate_01\nbut reconsider\nSELECTED: candidate_02"
        winner = _parse_selection(raw, {"candidate_01", "candidate_02"})
        self.assertEqual(winner, "candidate_02")

    def test_rejects_missing_selection(self) -> None:
        with self.assertRaises(ValueError):
            _parse_selection("no selection here", {"candidate_01", "candidate_02"})

    def test_selects_and_falls_back_only_to_readable_candidates(self) -> None:
        root = Node("root")
        unreadable = Node("unreadable", depth=3, state_id="a", score=1.0)
        preferred = Node("preferred", depth=2, state_id="b", score=1.0)
        other = Node("other", depth=1, state_id="c", score=1.0)

        def read(node, *args, **kwargs):
            if node is unreadable:
                raise RuntimeError("cannot read candidate")
            return "", node.node_id

        for readable in ([preferred], [other, preferred]):
            with self.subTest(readable=len(readable)), \
                 patch("xgovernor_mcts.engine.submission_selector._read_artifact", side_effect=read):
                root.children = [unreadable, *readable]
                host = Mock()
                host.fork.side_effect = RuntimeError("review fork failed")
                selected = select_node(root, None, unreadable, host=host, wait_job=Mock())
                self.assertIs(selected, preferred)
                self.assertEqual(host.fork.call_count, int(len(readable) > 1))


if __name__ == "__main__":
    unittest.main()
