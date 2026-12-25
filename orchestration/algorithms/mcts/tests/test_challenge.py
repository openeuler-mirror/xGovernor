"""P6 challenge-mode tests."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock


from xgovernor_algorithm_common.engine.strategy import RunCancelled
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
        executor.context = SimpleNamespace(run_id="run", root_state_id="s")
        executor.operation_timeout_ms = lambda: None
        executor.host = Mock()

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
        strategy._challenge_evidence = Mock(return_value="evidence")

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

    def test_repeated_challenges_isolate_branches_and_distinguish_unavailable_evidence(self):
        coordinator, root = make_coord(challenge=True)
        root.children = [Node(str(i), parent=root, batch_id=i, state_id=f"s{i}") for i in (1, 2)]
        strategy = self._strategy()
        strategy._sync_author = Mock(return_value=True)
        executor = self._executor(coordinator, strategy)
        host = executor.host
        host.fork.side_effect = [{"branch_id": "a"}, OSError("fork failed"),
                                 {"branch_id": "b"}, OSError("fork failed")]
        host.diff.side_effect = ["", ProtocolError("rejected", method="host.diff", code=-32603)]
        for batch in (1, 2):
            strategy.run_challenge(executor, batch)
        for op, count in ((host.fork, 4), (host.release, 2)):
            self.assertEqual(len({c.kwargs["idempotency_key"] for c in op.call_args_list}), count)
        first, second = [c.args[1] for c in strategy._sync_author.call_args_list]
        self.assertNotEqual(first, second)
        self.assertEqual(executor.emit.call_count, 3)

    def test_evidence_stops_on_cancellation_or_transport_and_protocol_errors(self):
        coordinator, root = make_coord(challenge=True)
        root.children = [Node(str(i), parent=root, batch_id=1, state_id=f"s{i}") for i in (1, 2)]
        strategy = self._strategy()
        for error in (RunCancelled(), TimeoutError(), ConnectionError(), ProtocolError("invalid result")):
            with self.subTest(error=error):
                executor = self._executor(coordinator, strategy)
                host = executor.host
                host.fork.return_value = {"branch_id": "a"}
                if isinstance(error, RunCancelled):
                    executor.check.side_effect = [None, error]
                    host.diff.return_value = ""
                else:
                    host.diff.side_effect = error
                with self.assertRaises(type(error)) as caught:
                    strategy.run_challenge(executor, 1)
                self.assertIs(caught.exception, error)
                host.fork.assert_called_once()
                host.release.assert_called_once()

    def test_rejected_author_snapshot_leaves_challenge_incomplete_and_preserves_oracle(self):
        coordinator, root = make_coord(challenge=True)
        root.children = [Node("root/c0", parent=root, batch_id=7, score=1.0, state_id="s0")]
        strategy = self._strategy()
        strategy.author_round = 2
        strategy._challenge_evidence = Mock(return_value="evidence")
        strategy._rescore_all = Mock()
        executor = self._executor(coordinator, strategy)
        host = executor.host
        executor.wait_job = lambda _: {"output": "revised"}
        host.fork.return_value = {"branch_id": "revision"}
        host.agent_turn.return_value = {"job_id": "author-job"}
        host.file_read.side_effect = [strategy.oracle_bytes, b"#!/bin/sh\nexit 1\n"] * 2
        host.snapshot.side_effect = ProtocolError("snapshot rejected", method="host.snapshot", code=-32603)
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
