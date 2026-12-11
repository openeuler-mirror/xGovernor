from __future__ import annotations

import unittest
from unittest.mock import Mock, patch

from xgovernor_mcts.engine.mcts_coordinator import Node
from xgovernor_mcts.engine.submission_selector import select_node


class SubmissionSelectorParsingTests(unittest.TestCase):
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
