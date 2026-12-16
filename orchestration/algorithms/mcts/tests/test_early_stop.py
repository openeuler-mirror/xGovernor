"""Early stopping counts a Solver and its direct children at one Oracle revision."""
import unittest

from xgovernor_mcts.engine.mcts_coordinator import Coordinator, Node


def child(parent, score=1.0, revision=0):
    key = f"{parent.node_id}/c{len(parent.children)}"
    node = Node(key, parent=parent, state_id=key)
    node.record_evaluation(revision, score, "", score == 1.0)
    parent.children.append(node)
    return node


class EarlyStopTests(unittest.TestCase):
    def setUp(self):
        self.root = Node("root", state_id="root")
        self.coord = Coordinator(self.root, host=None, run_context=object(), step=None,
                                 max_expansions=3, branching=2, early_stop_revision=lambda: 0)
        self.coord.expansion_count = 2

    def test_root_and_children_from_different_parents_do_not_count(self):
        self.root.record_evaluation(0, 1.0, "", True)
        left, right = child(self.root), child(self.root)
        child(left)
        child(right)
        self.assertEqual(self.coord._full_score_group(0), [])

    def test_only_eligible_full_scores_on_the_same_revision_count(self):
        parent = child(self.root, score=0.5)
        first, second = child(parent), child(parent)
        self.assertEqual(self.coord._full_score_group(0), [])
        parent.record_evaluation(1, 1.0, "", True)
        first.record_evaluation(1, 1.0, "", True)
        self.assertEqual(self.coord._full_score_group(1), [])
        second.record_evaluation(1, 0.5, "", False)
        self.assertEqual(self.coord._full_score_group(1), [])
        second.record_evaluation(1, 1.0, "", True)
        second.retest_failures[1] = "retest failed"
        self.assertEqual(self.coord._full_score_group(1), [])
        third = child(parent, revision=1)
        self.assertEqual(self.coord._full_score_group(1),
                         [parent.node_id, first.node_id, third.node_id])

    def test_patience_includes_parent(self):
        parent = child(self.root)
        self.coord.early_stop_patience = 1
        self.assertEqual(self.coord._full_score_group(0), [parent.node_id])
        self.coord.early_stop_patience = 2
        self.assertEqual(self.coord._full_score_group(0), [])
        first = child(parent)
        self.assertEqual(self.coord._full_score_group(0), [parent.node_id, first.node_id])

    def test_busy_author_defers_a_matching_group(self):
        parent = child(self.root)
        child(parent)
        child(parent)
        self.coord.early_stop_revision = lambda: None
        self.assertIsNotNone(self.coord._choose_parent())
        self.assertEqual(self.coord.early_stop_nodes, [])
        self.coord.early_stop_revision = lambda: 0
        self.assertIsNone(self.coord._choose_parent())
        self.assertEqual(self.coord.required_revision, 0)
