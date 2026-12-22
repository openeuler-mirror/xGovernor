"""P5 versioned global rescore tests."""
from __future__ import annotations

import unittest
from unittest.mock import patch

from xgovernor_mcts.engine.mcts_coordinator import Coordinator, ExpansionFailed, Node
from xgovernor_algorithm_common.engine.submission_selector import candidate_eligible, collect_candidates


def make_coord(**overrides):
    root = Node("root", state_id="s")
    kwargs = dict(
        host=object(),
        run_context=object(),
        step=lambda *a: None,
        max_expansions=1,
        branching=2,
        max_concurrent=1,
    )
    kwargs.update(overrides)
    return Coordinator(root, **kwargs), root


class DrainEpochTests(unittest.TestCase):
    def test_retest_failure_and_untested_nodes_are_excluded_at_target_version(self):
        events = []
        coordinator, root = make_coord(search_policy="versioned",
                                       observe=lambda name, **data: events.append((name, data)))
        stale = Node("stale", parent=root, state_id="stale-state")
        scored = Node("scored", parent=root, state_id="scored-state")
        stale.record_evaluation(0, 1.0, "old", True)
        root.children = [stale, scored]

        def rescore(node, revision):
            if node is stale:
                raise ExpansionFailed("scoring execution rejected")
            return 0.5, "current", False, revision

        coordinator.set_rescore_fn(rescore)
        coordinator.note_revision(1)
        coordinator._drain_epoch_if_ready([], {})
        untested = Node("untested", parent=root, state_id="untested-state")
        untested.record_evaluation(0, 1.0, "old", True)
        root.children.append(untested)
        target = coordinator.required_revision
        self.assertEqual(target, 1)
        self.assertFalse(candidate_eligible(stale, target))
        self.assertFalse(candidate_eligible(untested, target))
        with patch("xgovernor_algorithm_common.engine.submission_selector._read_artifact", return_value="patch") as read:
            candidates = collect_candidates(root.children, None, base_state_id=root.state_id, min_score=0.5, required_revision=target)
        self.assertEqual([candidate.node.node_id for candidate in candidates], [scored.node_id])
        read.assert_called_once()
        self.assertEqual(stale.retest_failures, {1: "scoring execution rejected"})
        self.assertEqual(events[0][0], "evaluation_failed")
        self.assertEqual(events[1][1]["node_count"], 1)


if __name__ == "__main__":
    unittest.main()
