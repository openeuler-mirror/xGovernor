from __future__ import annotations

import ast
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from xgovernor_algorithm_common.engine.candidate import Candidate
from xgovernor_algorithm_common.engine.submission_selector import collect_candidates, select_node


class SubmissionSelectorParsingTests(unittest.TestCase):
    def test_selects_and_falls_back_only_to_readable_candidates(self) -> None:
        unreadable = Candidate("unreadable", depth=3, state_id="a", score=1.0)
        preferred = Candidate("preferred", depth=2, state_id="b", score=1.0)
        other = Candidate("other", depth=1, state_id="c", score=1.0)

        def read(node, *args, **kwargs):
            if node is unreadable:
                raise RuntimeError("cannot read candidate")
            return node.node_id

        for readable in ([preferred], [other, preferred]):
            with self.subTest(readable=len(readable)), \
                 patch("xgovernor_algorithm_common.engine.submission_selector._read_artifact", side_effect=read):
                nodes = [unreadable, *readable]
                host = Mock()
                host.fork.side_effect = RuntimeError("review fork failed")
                selected = select_node(nodes, None, unreadable, base_state_id="root", host=host, wait_job=Mock())
                self.assertIs(selected, preferred)
                self.assertEqual(host.fork.call_count, int(len(readable) > 1))


    def test_selector_can_choose_beyond_ten_unique_patches(self):
        nodes = [Candidate(str(i), state_id=f"s{i}", score=1) for i in range(12)]
        host = Mock()
        with patch("xgovernor_algorithm_common.engine.submission_selector._read_artifact",
                   side_effect=lambda node, *a, **kw: node.state_id):
            winner = select_node(nodes, "task", nodes[0], base_state_id="root", host=host,
                                 selector_branch_id="author",
                                 wait_job=lambda receipt: {"output": "SELECTED: candidate_12"})
        self.assertIs(winner, nodes[-1])
        self.assertIn("[candidate_12]", host.agent_turn.call_args.args[1])

    def test_truncated_repair_cannot_override_fallback(self):
        nodes = [Candidate(str(i), state_id=f"s{i}", score=1) for i in range(2)]
        wait = Mock(side_effect=[{"output": "invalid"},
                                 {"output": "SELECTED: candidate_02", "truncated": True}])
        with patch("xgovernor_algorithm_common.engine.submission_selector._read_artifact",
                   side_effect=lambda node, *a, **kw: node.state_id):
            winner = select_node(nodes, "task", nodes[0], base_state_id="root",
                                 host=Mock(), selector_branch_id="author", wait_job=wait)
        self.assertEqual(wait.call_count, 2)
        self.assertIs(winner, nodes[0])

    def test_limit_applies_after_deduplication_and_representative_ranking(self):
        nodes = [Candidate("first", state_id="a", score=1),
                 Candidate("second", state_id="b", score=1),
                 Candidate("deeper", state_id="a", depth=2, score=1)]
        notes = []
        with patch("xgovernor_algorithm_common.engine.submission_selector._read_artifact",
                   side_effect=lambda node, *a, **kw: node.state_id):
            result = collect_candidates(nodes, "task", base_state_id="root", max_candidates=1,
                                        on_exclusion=notes.append)
        self.assertEqual([c.node for c in result], [nodes[-1]])
        self.assertTrue(any("second" in note for note in notes))


class DependencyTests(unittest.TestCase):
    def test_shared_packages_do_not_import_concrete_algorithms(self):
        root = Path(__file__).resolve().parents[3]
        for package in ("algorithms/common", "sdk", "tasks"):
            for path in (root / package).rglob("*.py"):
                if {"build", "tests"} & set(path.relative_to(root).parts):
                    continue
                for node in ast.walk(ast.parse(path.read_text())):
                    if isinstance(node, ast.ImportFrom):
                        names = [node.module or ""]
                    elif isinstance(node, ast.Import):
                        names = [alias.name for alias in node.names]
                    else:
                        continue
                    for name in names:
                        self.assertNotIn(name.split(".")[0], {"xgovernor_mcts", "xgovernor_bon"}, path)


if __name__ == "__main__":
    unittest.main()
