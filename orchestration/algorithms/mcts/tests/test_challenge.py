"""P6 challenge-mode tests."""
from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import jsonschema

from xgovernor_mcts.engine.mcts_coordinator import Coordinator, Node
from xgovernor_mcts.engine.executor import BenchmarkStrategy, RunExecutor
from xgovernor_mcts.bridge.memory_host import AuthorWorker
from xgovernor_sdk.rpc_transport import MockTransport
from xgovernor_sdk.protocol import ProtocolError

from test_plugin_safety_gates import _params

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


class BatchSaturationTests(unittest.TestCase):
    def test_saturated_requires_full_branch_and_all_pass(self):
        coordinator, _ = make_coord(challenge=True)
        coordinator.batch_scores[1] = [("root/c0", 1.0), ("root/c1", 1.0)]
        self.assertTrue(coordinator._batch_saturated(1))
        coordinator.batch_scores[1] = [("root/c0", 1.0), ("root/c1", 0.0)]
        self.assertFalse(coordinator._batch_saturated(1))
        coordinator.batch_scores[1] = [("root/c0", 1.0)]
        self.assertFalse(coordinator._batch_saturated(1))

    def test_disabled_without_challenge(self):
        coordinator, _ = make_coord(challenge=False)
        coordinator.batch_scores[1] = [("root/c0", 1.0), ("root/c1", 1.0)]
        self.assertFalse(coordinator._batch_saturated(1))


class MaybeChallengeTests(unittest.TestCase):
    def test_dedup_within_revision(self):
        coordinator, _ = make_coord(challenge=True)
        coordinator.latest_revision = 0
        calls = []
        coordinator.set_challenge_fn(calls.append)
        coordinator._maybe_challenge(1)
        coordinator._maybe_challenge(1)
        self.assertEqual(calls, [1])

    def test_new_revision_allows_rechallenge(self):
        coordinator, _ = make_coord(challenge=True)
        coordinator.latest_revision = 0
        calls = []
        coordinator.set_challenge_fn(calls.append)
        coordinator._maybe_challenge(1)
        coordinator.latest_revision = 1
        coordinator._maybe_challenge(1)
        self.assertEqual(calls, [1, 1])


class ChallengeStateTests(unittest.TestCase):
    def test_finish_challenge_sets_satisfied(self):
        coordinator, _ = make_coord(challenge=True)
        self.assertFalse(coordinator.challenge_satisfied)
        coordinator.finish_challenge(True)
        self.assertTrue(coordinator.challenge_satisfied)
        self.assertTrue(coordinator._stop_requested())

    def test_failure_keeps_running(self):
        coordinator, _ = make_coord(challenge=True)
        coordinator.finish_challenge(False)
        self.assertFalse(coordinator.challenge_satisfied)
        self.assertFalse(coordinator._stop_requested())

    def test_challenge_forces_concurrent(self):
        coordinator, _ = make_coord(challenge=True, max_concurrent=1)
        coordinator._run_concurrent = lambda: "concurrent"
        coordinator._run_serial = lambda: "serial"
        self.assertEqual(coordinator.run(), "concurrent")


class BatchNodesTests(unittest.TestCase):
    def test_returns_parent_and_matching_children(self):
        coordinator, root = make_coord(challenge=True)
        c0 = Node("root/c0", parent=root, batch_id=7)
        c1 = Node("root/c1", parent=root, batch_id=7)
        c2 = Node("root/c2", parent=root, batch_id=8)
        root.children = [c0, c1, c2]
        parent, children = coordinator.batch_nodes(7)
        self.assertIs(parent, root)
        self.assertEqual([child.node_id for child in children], ["root/c0", "root/c1"])


class ChallengeSchemaTests(unittest.TestCase):
    def _extension(self, name, data):
        return {
            "type": "extension",
            "payload": {
                "namespace": "mcts",
                "version": "1",
                "schema": "urn:xgovernor:mcts:events:1",
                "name": name,
                "data": data,
            },
        }

    def test_challenge_events_are_valid(self):
        jsonschema.validate(self._extension(
            "challenge_started", {"parent_id": "root", "revision": 1}), SCHEMA)
        jsonschema.validate(self._extension(
            "challenge_result",
            {"parent_id": "root", "success": True, "mode": "any_pass",
             "passed_nodes": ["root/c0"]}), SCHEMA)

    def test_challenge_satisfied_stop_reason_is_valid(self):
        jsonschema.validate(self._extension(
            "search_stopped",
            {"reason": "challenge_satisfied"}), SCHEMA)


class ChallengeRunExecutorTests(unittest.TestCase):
    def test_disabled_when_fork_policy_not_fixed(self):
        ex = RunExecutor(_params(), MockTransport(), lambda *_: None,
                         managed_parameters={"challenge": True, "fork_policy": "dynamic"})
        self.assertFalse(ex.challenge)

    def test_kept_when_fork_policy_fixed(self):
        ex = RunExecutor(_params(), MockTransport(), lambda *_: None,
                         managed_parameters={"challenge": True, "fork_policy": "fixed"})
        self.assertTrue(ex.challenge)

    def test_kept_when_fork_policy_pre_write(self):
        ex = RunExecutor(_params(), MockTransport(), lambda *_: None,
                         managed_parameters={"challenge": True, "fork_policy": "pre_write"})
        self.assertTrue(ex.challenge)

    def test_background_author_protocol_error_fails_run(self):
        events = []
        strategy = SimpleNamespace(
            prepare=lambda _: None, oracle_ready=threading.Event(),
            _memory=SimpleNamespace(has_unfetched=lambda: True, is_merge_pending=lambda: False),
            _consume_memory=Mock(side_effect=ProtocolError("invalid revision reply")),
        )

        def start(executor):
            strategy._author_worker = AuthorWorker(strategy, executor)
            strategy._author_worker.start()

        strategy._author_init = start
        strategy.stop_author_worker = lambda _: strategy._author_worker.stop()
        executor = RunExecutor(_params(), MockTransport(), lambda m, d: events.append((m, d)),
                               strategy=strategy, managed_parameters={})
        with patch.object(Coordinator, "run"):
            executor.run()
        self.assertEqual(events[-1][0], "plugin.failed")
        self.assertEqual(events[-1][1]["failure"], {
            "code": "ProtocolError", "message": "invalid revision reply",
        })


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

    def test_no_revision_change_returns_false(self):
        coordinator, root = make_coord(challenge=True, branching=3)
        c0 = Node("root/c0", parent=root, batch_id=7, score=1.0, state_id="s0")
        c1 = Node("root/c1", parent=root, batch_id=7, score=1.0, state_id="s1")
        c2 = Node("root/c2", parent=root, batch_id=7, score=1.0, state_id="s2")
        root.children = [c0, c1, c2]

        strategy = self._strategy()
        strategy._challenge_evidence = lambda executor, root: "evidence"
        strategy._sync_author = lambda executor, query, triggers, **kwargs: True  # no revision
        executor = self._executor(coordinator, strategy)

        success, passed = strategy.run_challenge(executor, 7)
        self.assertFalse(success)
        self.assertEqual(passed, [])
        self.assertFalse(coordinator.challenge_satisfied)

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
