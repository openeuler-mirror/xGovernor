"""P5 versioned global rescore tests."""
from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import patch

from test_benchmark_strategy import ExecutorStub, ScriptedHost
from xgovernor_mcts.bridge.event_validator import load_validator
from xgovernor_mcts.engine.executor import BenchmarkStrategy
from xgovernor_mcts.engine.mcts_coordinator import Coordinator, ExpansionFailed, Node, recompute_values
from xgovernor_mcts.engine.submission_selector import candidate_eligible, collect_candidates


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


class RecomputeValuesTests(unittest.TestCase):
    def test_refreshes_value_preserves_visits(self):
        root = Node("root")
        c0 = Node("root/c0", parent=root, depth=1)
        c0.score, c0.value, c0.visits = 0.5, 10.0, 1
        c1 = Node("root/c1", parent=root, depth=1)
        c1.score, c1.value, c1.visits = 1.0, 20.0, 1
        root.children = [c0, c1]
        root.visits = 2
        recompute_values(root)
        self.assertEqual(c0.value, 0.5)
        self.assertEqual(c1.value, 1.0)
        self.assertEqual(root.value, 1.5)
        self.assertEqual(c0.visits, 1)
        self.assertEqual(c1.visits, 1)
        self.assertEqual(root.visits, 2)

    def test_failed_child_contributes_zero(self):
        root = Node("root")
        c0 = Node("root/c0", parent=root, depth=1, failed=True)
        c0.score = 0.9
        c1 = Node("root/c1", parent=root, depth=1)
        c1.score = 0.3
        root.children = [c0, c1]
        recompute_values(root)
        self.assertEqual(root.value, 0.3)


class NoteRevisionTests(unittest.TestCase):
    def test_versioned_pends_epoch(self):
        coordinator, _ = make_coord(search_policy="versioned")
        coordinator.note_revision(0)
        coordinator.note_revision(1)
        self.assertEqual(coordinator.latest_revision, 1)
        self.assertEqual(coordinator._pending_epoch_revision, 1)

    def test_default_never_pends_epoch(self):
        coordinator, _ = make_coord(search_policy="default")
        coordinator.note_revision(1)
        self.assertEqual(coordinator.latest_revision, 1)
        self.assertIsNone(coordinator._pending_epoch_revision)

    def test_older_revision_is_ignored(self):
        coordinator, _ = make_coord(search_policy="versioned")
        coordinator.note_revision(3)
        coordinator.note_revision(2)
        self.assertEqual(coordinator.latest_revision, 3)
        self.assertEqual(coordinator._pending_epoch_revision, 3)


class DrainEpochTests(unittest.TestCase):
    def test_skips_while_busy(self):
        coordinator, _ = make_coord(search_policy="versioned")
        coordinator.note_revision(1)
        coordinator._drain_epoch_if_ready([object()], {})
        self.assertEqual(coordinator._pending_epoch_revision, 1)
        self.assertFalse(coordinator.epoch_in_progress)

    def test_rescores_completed_nodes_when_idle(self):
        coordinator, root = make_coord(search_policy="versioned")
        child = Node("root/c0", parent=root, depth=1)
        child.state_id = "s0"
        root.children = [child]
        calls = []
        def rescore(node, revision):
            calls.append((node.node_id, revision))
            return 1.0, "ok", True, revision
        coordinator.set_rescore_fn(rescore)
        coordinator.note_revision(1)
        coordinator._drain_epoch_if_ready([], {})
        self.assertIsNone(coordinator._pending_epoch_revision)
        self.assertEqual(calls, [("root/c0", 1)])
        self.assertEqual(child.score, 1.0)
        self.assertEqual(child.oracle_version, 1)
        self.assertEqual(child.feedback, "ok")

    def test_no_nodes_does_not_call_rescore(self):
        coordinator, _ = make_coord(search_policy="versioned")
        called = []
        coordinator.set_rescore_fn(lambda n, r: called.append(r) or (1.0, "ok", True, r))
        coordinator.note_revision(0)
        coordinator._drain_epoch_if_ready([], {})
        self.assertEqual(called, [])
        self.assertIsNone(coordinator._pending_epoch_revision)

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
        with patch("xgovernor_mcts.engine.submission_selector._read_artifact", return_value=("", "patch")) as read:
            candidates = collect_candidates(root, None, min_score=0.5, required_revision=target)
        self.assertEqual([candidate.node.node_id for candidate in candidates], [scored.node_id])
        read.assert_called_once()
        self.assertEqual(stale.retest_failures, {1: "scoring execution rejected"})
        self.assertEqual(events[0][0], "evaluation_failed")
        self.assertEqual(events[1][1]["node_count"], 1)


class RescoreEventTests(unittest.TestCase):
    def test_emits_the_revision_of_the_script_actually_scored(self):
        task = SimpleNamespace(spec=SimpleNamespace(
            id="generic", oracle_rel_path="verify.sh", snapshot_scoring_oracle=True,
            evaluation_checks=lambda line: [{"result": "pass", "line": line}],
        ))
        strategy = BenchmarkStrategy(task)
        strategy._published_oracle = (2, b"verify v2", "author-state")
        executor = ExecutorStub(ScriptedHost())
        node = Node("root/c0", state_id="state-root")
        with patch("xgovernor_mcts.engine.executor.task_ops.evaluate", return_value=(1, "PASS")) as score:
            strategy.rescore_node(executor, node, 1)
            strategy._rescore_all(executor, Node("root", children=[node]), 2)
        self.assertEqual([call.args[3] for call in score.call_args_list], [b"verify v2"] * 2)
        validator = load_validator()
        for (name, data), purpose in zip(executor.events, ("epoch_retest", "challenge_retest"), strict=True):
            self.assertEqual((name, data["revision"], data["purpose"]), ("evaluation", 2, purpose))
            self.assertEqual(data["checks"], [{"result": "pass", "line": "PASS"}])
            validator.validate({"type": "extension", "payload": {
                "namespace": "mcts", "version": "1", "schema": "urn:xgovernor:mcts:events:1",
                "name": name, "data": data,
            }})


class RunPolicyTests(unittest.TestCase):
    def test_versioned_forces_concurrent(self):
        coordinator, _ = make_coord(search_policy="versioned", max_concurrent=1)
        coordinator._run_concurrent = lambda: "concurrent"
        coordinator._run_serial = lambda: "serial"
        self.assertEqual(coordinator.run(), "concurrent")

    def test_default_single_worker_stays_serial(self):
        coordinator, _ = make_coord(search_policy="default", max_concurrent=1)
        coordinator._run_concurrent = lambda: "concurrent"
        coordinator._run_serial = lambda: "serial"
        self.assertEqual(coordinator.run(), "serial")


if __name__ == "__main__":
    unittest.main()
