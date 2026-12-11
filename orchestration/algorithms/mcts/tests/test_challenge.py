"""P6 challenge-mode tests."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock


from xgovernor_mcts.engine.mcts_coordinator import Coordinator, Node
from xgovernor_mcts.engine.executor import BenchmarkStrategy
from xgovernor_sdk.protocol import ProtocolError


SCHEMA_PATH = Path(__file__).resolve().parents[1] / "resources" / "events-v1.schema.json"
SCHEMA = json.loads(SCHEMA_PATH.read_text())


def make_coord(**overrides):
    class StubContext:
        cancelled = False

    root = Node("root", state_id="s")
    kwargs = dict(
        host=object(),
        run_context=StubContext(),
        step=lambda *a: None,
        max_expansions=2,
        branching=2,
        max_concurrent=1,
    )
    kwargs.update(overrides)
    return Coordinator(root, **kwargs), root


class RunChallengeTests(unittest.TestCase):
    """run_challenge must force an author revision and rescore the whole tree,
    even when no solver emitted a <query> finding."""

    def _strategy(self):
        task = SimpleNamespace(
            spec=SimpleNamespace(id="generic", oracle_rel_path="verify.sh"),
            oracle_host_path=None,
            issue_text=lambda: "goal",
            prompt_repo="/repo",
        )
        strategy = BenchmarkStrategy(task, scorer=lambda *args, **kwargs: (1.0, "ok"))
        strategy._published_oracle = (0, b"verify", "state-author")
        return strategy

    def _executor(self, coordinator, strategy):
        class Stub:
            pass
        executor = Stub()
        executor.coordinator = coordinator
        executor.strategy = strategy
        executor.search_policy = "default"
        executor.challenge_mode = "any_pass"
        executor.events = []
        executor.emit = Mock()
        executor.check = Mock()

        def extension(name, **data):
            executor.events.append((name, data))
        executor.extension = extension
        return executor

    def test_forces_author_revision_and_full_rescore_without_findings(self):
        coordinator, root = make_coord(challenge=True, branching=3)
        c0 = Node("root/c0", parent=root, batch_id=7, score=1.0, state_id="s0")
        c1 = Node("root/c1", parent=root, batch_id=7, score=1.0, state_id="s1")
        c2 = Node("root/c2", parent=root, batch_id=7, score=1.0, state_id="s2")
        root.children = [c0, c1, c2]

        strategy = self._strategy()
        strategy._challenge_evidence = lambda executor, root: "evidence"

        def fake_sync_author(executor, query, triggers, *, reason):
            self.assertEqual(reason, "Full-score challenge")
            strategy._published_oracle = (1, b"verify-v2", "state-author")
            return True
        strategy._sync_author = fake_sync_author
        strategy._rescore_all = lambda executor, root, revision: ["root/c0", "root/c1"]

        executor = self._executor(coordinator, strategy)
        success, passed = strategy.run_challenge(executor, 7)

        self.assertTrue(success)
        self.assertEqual(passed, ["root/c0", "root/c1"])
        names = [name for name, _ in executor.events]
        self.assertIn("challenge_started", names)
        self.assertIn("challenge_result", names)
        self.assertTrue(coordinator.challenge_satisfied)

    def test_rejected_author_snapshot_leaves_challenge_incomplete_and_preserves_oracle(self):
        coordinator, root = make_coord(challenge=True)
        root.children = [Node("root/c0", parent=root, batch_id=7, score=1.0, state_id="s0")]
        strategy = self._strategy()
        strategy.author_round = 2
        strategy._challenge_evidence = Mock(return_value="evidence")
        strategy._rescore_all = Mock()
        executor = self._executor(coordinator, strategy)
        host = executor.host = Mock()
        executor.context = SimpleNamespace(run_id="run")
        executor.operation_timeout_ms = lambda: None
        executor.wait_job = lambda _: {"output": "revised"}
        host.fork.return_value = {"branch_id": "revision"}
        host.agent_turn.return_value = {"job_id": "author-job"}
        host.file_read.return_value = b"#!/bin/sh\nexit 1\n"
        host.snapshot.side_effect = ProtocolError("host RPC host.snapshot failed: -32603 snapshot rejected")
        with tempfile.TemporaryDirectory() as tmp:
            oracle = strategy.task.oracle_host_path = Path(tmp) / "verify.sh"
            oracle.write_bytes(strategy.oracle_bytes)
            self.assertEqual(strategy.run_challenge(executor, 7), (False, []))
            self.assertEqual(oracle.read_bytes(), b"verify")
            host.release.assert_called_once()
            host.snapshot.side_effect = ProtocolError("invalid snapshot result")
            with self.assertRaisesRegex(ProtocolError, "invalid snapshot result"):
                strategy.run_challenge(executor, 7)
        self.assertEqual(strategy._published_oracle, (0, b"verify", "state-author"))
        self.assertFalse(coordinator.challenge_satisfied)
        strategy._rescore_all.assert_not_called()
        self.assertIn(("challenge_result", {
            "parent_id": "root", "success": False, "mode": "any_pass", "passed_nodes": [],
            "reason": "author_revision_failed",
        }), executor.events)


if __name__ == "__main__":
    unittest.main()
