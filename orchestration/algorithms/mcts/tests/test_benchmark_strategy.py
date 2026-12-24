from __future__ import annotations

import hashlib
import tempfile
import time
import unittest
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import patch

from xgovernor_sdk.host_api import RunContext
from xgovernor_sdk.protocol import ProtocolError
from xgovernor_mcts.engine.mcts_coordinator import Node
from xgovernor_mcts.engine.executor import BenchmarkStrategy
from mock_host import FakeHostCapabilities
from xgovernor_tasks.common.benchmark_util import Evaluation


CHECK_OUTPUT = "PASS a\nPASS b\nPASS c\nFAIL d"


@dataclass
class Spec:
    oracle_rel_path: str = "testcases.py"


class Task:
    spec = Spec()
    def __init__(self, oracle_path): self.oracle_host_path = oracle_path
    def bootstrap_prepare(self, host, branch_id): pass
    def materialize_script(self): return "materialize"
    def init_author(self): return "author: create tests"
    def init_solver(self): return "solver: implement solution"
    def step_solver(self, prior):
        if not prior.get("pytest_output"):
            raise ValueError("parent retest evidence required")
        return "solver: use benchmark evidence\n" + prior["pytest_output"]
    def step_author(self, prior, node_id=""):
        return "author: revise tests\n" + prior["memory"]


class ScriptedHost(FakeHostCapabilities):
    def __init__(self):
        super().__init__()
        self.counter = 0
        self.job_data = {}
        self.snapshots = {}

    def fork(self, parent_state_id, *, timeout_ms, idempotency_key):
        result = super().fork(parent_state_id, timeout_ms=timeout_ms, idempotency_key=idempotency_key)
        files = self.snapshots.get(parent_state_id)
        if files is None:  # The initial root is supplied directly by the host.
            files = {path: data for (branch, path), data in self.files.items()
                     if branch == self.states[parent_state_id]}
        for path, data in files.items():
            self.files[result["branch_id"], path] = data
        return result

    def snapshot(self, branch_id, *, timeout_ms, idempotency_key):
        result = super().snapshot(branch_id, timeout_ms=timeout_ms, idempotency_key=idempotency_key)
        self.snapshots[result["state_id"]] = dict((path, data) for (branch, path), data in self.files.items() if branch == branch_id)
        return result

    def agent_turn(self, branch_id, text, *, timeout_ms, idempotency_key, profile=None):
        receipt = super().agent_turn(branch_id, text, timeout_ms=timeout_ms, idempotency_key=idempotency_key, profile=profile)
        self.job_data[receipt["job_id"]] = ("agent", branch_id, text, profile)
        return receipt

    def exec(self, branch_id, argv, *, cwd, timeout_ms, idempotency_key):
        receipt = super().exec(branch_id, argv, cwd=cwd, timeout_ms=timeout_ms, idempotency_key=idempotency_key)
        self.job_data[receipt["job_id"]] = ("exec", branch_id, argv, cwd)
        return receipt


class ExecutorStub:
    def __init__(self, host):
        self.host = host
        self.context = RunContext("mcts", "run", "state-root", set(host.granted))
        self.deadline = time.monotonic() + 60
        self.tokens = 0
        self.events = []

    def operation_timeout_ms(self): return max(1, int((self.deadline-time.monotonic())*1000))
    def check(self): pass
    def emit(self, method, params): self.events.append((method, params))

    def extension(self, name, **data): self.events.append((name, data))

    def wait_job(self, receipt):
        self.assert_valid_receipt(receipt)
        kind, branch_id, payload, extra = self.host.job_data[receipt["job_id"]]
        if kind == "agent":
            if extra == "author-init":
                self.host.files[(branch_id, "/home/user/workspace/repo/testcases.py")] = b"def test_generated():\n    assert True\n"
                output = "oracle created"
            elif extra == "author-step":
                self.host.files[(branch_id, "/home/user/workspace/repo/testcases.py")] = b"def test_generated():\n    assert 1 == 1\n"
                output = "oracle revised"
            else:
                output = "<solution>patch</solution><reflection>tested</reflection><query></query>"
            self.host.jobs[receipt["job_id"]].update(status="completed", output=output, usage={"total_tokens": 7})
            return self.host.jobs[receipt["job_id"]]
        command = " ".join(payload)
        output = "" if "testcases.py" not in command else CHECK_OUTPUT
        code = 0 if "testcases.py" not in command else 1
        self.host.jobs[receipt["job_id"]].update(status="completed", output=output, exit_code=code, usage={})
        return self.host.jobs[receipt["job_id"]]

    @staticmethod
    def assert_valid_receipt(receipt):
        if not isinstance(receipt, dict) or not receipt.get("job_id"):
            raise AssertionError("host exec/agent_turn must return a job receipt")


class BenchmarkStrategyTests(unittest.TestCase):
    def test_failed_revision_discards_session_and_restores_last_publication_once(self):
        with tempfile.TemporaryDirectory() as tmp, patch(
            "xgovernor_mcts.engine.executor.BenchmarkStrategy.start_author_worker",
        ):
            host = ScriptedHost()
            executor = ExecutorStub(host)
            strategy = BenchmarkStrategy(Task(Path(tmp) / "testcases.py"))
            strategy.initialize(executor)
            original = strategy.author_branch_id
            self.assertTrue(strategy._sync_author(executor, "update"))
            self.assertEqual(strategy.author_branch_id, original)
            state = strategy.author_state_id
            published = strategy.oracle_bytes
            self.assertEqual(strategy.oracle_version, 1)

            path = "/home/user/workspace/repo/testcases.py"
            def corrupt(receipt):
                host.files[original, path] = b"if ("
                return {"output": "DONE"}

            with patch.object(executor, "wait_job", side_effect=corrupt):
                self.assertFalse(strategy._sync_author(executor, "bad edit"))
            self.assertNotIn(original, host.branches)
            self.assertIsNone(strategy.author_branch_id)
            self.assertEqual(strategy.author_state_id, state)
            self.assertEqual(strategy.task.oracle_host_path.read_bytes(), published)

            # Ignored files may be omitted from a worktree snapshot.
            del host.snapshots[state][path]

            def check_restored(branch, *args, **kwargs):
                self.assertEqual(host.files[branch, path], published)
                return {"job_id": "retry"}

            with patch.object(host, "agent_turn", side_effect=check_restored), \
                 patch.object(executor, "wait_job", return_value={"output": "DONE"}):
                self.assertTrue(strategy._sync_author(executor, "retry"))
                restored = strategy.author_branch_id
                self.assertNotEqual(restored, original)
                self.assertTrue(strategy._sync_author(executor, "next"))
                self.assertEqual(strategy.author_branch_id, restored)
            self.assertEqual([p["parent_state_id"] for op, p in host.calls if op == "fork"
                              and p["idempotency_key"].startswith("author-revision:")], [state])
            strategy.stop_author_worker(executor)
            strategy.stop_author_worker(executor)
            for branch in (original, restored):
                self.assertEqual(sum(op == "release" and p["branch_id"] == branch
                                     for op, p in host.calls), 1)

    def test_unreadable_revision_branch_is_released_without_overwriting_the_oracle(self):
        host = ScriptedHost()
        executor = ExecutorStub(host)
        strategy = BenchmarkStrategy(Task(None))
        strategy._published_oracle = (1, b"x = 1", "state-root")
        with patch.object(host, "file_read", side_effect=PermissionError()):
            self.assertFalse(strategy._sync_author(executor, "retry"))
        self.assertEqual(host.branches, {"branch-root"})
        self.assertFalse(host.job_data or host.files)

    def test_oracle_transport_failure_propagates_after_releasing_revision_branch(self):
        host = ScriptedHost()
        executor = ExecutorStub(host)
        strategy = BenchmarkStrategy(Task(None))
        strategy._published_oracle = (1, b"x = 1", "state-root")
        for error in (TimeoutError(), ConnectionError()):
            with self.subTest(error=error), patch.object(host, "file_read", side_effect=error):
                with self.assertRaises(type(error)) as caught:
                    strategy._sync_author(executor, "retry")
                self.assertIs(caught.exception, error)
                self.assertEqual(host.branches, {"branch-root"})

    def test_checks_shell_oracle_before_publication_and_distinguishes_revision_outcomes(self):
        class ShellExecutor(ExecutorStub):
            script = b"if true; then\n"

            def wait_job(self, receipt):
                job = super().wait_job(receipt)
                _, branch, _, profile = self.host.job_data[receipt["job_id"]]
                if profile in {"author-init", "author-step"}:
                    self.host.files[(branch, "/home/user/workspace/repo/verify.sh")] = self.script
                return job

        with tempfile.TemporaryDirectory() as tmp, \
             patch("xgovernor_mcts.engine.executor.BenchmarkStrategy.start_author_worker"), \
             patch.object(BenchmarkStrategy, "rescue_attempts", 0):
            task = Task(Path(tmp) / "verify.sh")
            task.spec = Spec("verify.sh")
            host = ScriptedHost()
            executor = ShellExecutor(host)
            strategy = BenchmarkStrategy(task)
            with self.assertRaisesRegex(RuntimeError, "did not create valid oracle"):
                strategy.initialize(executor)
            self.assertIsNone(strategy.author_state_id)

            executor.script = b"#!/bin/bash\necho PASS\n"
            strategy = BenchmarkStrategy(task)
            strategy.initialize(executor)
            original = task.oracle_host_path.read_bytes()
            self.assertTrue(strategy._sync_author(executor, "same script"))
            executor.script = b"if true; then\n"
            self.assertFalse(strategy._sync_author(executor, "invalid script"))
            self.assertEqual(task.oracle_host_path.read_bytes(), original)
            with patch.object(host, "agent_turn", side_effect=ProtocolError("rejected", method="host.agent_turn", code=-32603)):
                self.assertFalse(strategy._sync_author(executor, "rejected revision"))
            self.assertEqual(strategy.oracle_version, 0)
            executor.script = b"#!/bin/bash\necho PASS changed\n"
            self.assertTrue(strategy._sync_author(executor, "updated script"))
            self.assertEqual(strategy.oracle_version, 1)
            self.assertIn(b"PASS changed", task.oracle_host_path.read_bytes())
            phases = [data["phase"] for name, data in executor.events if name == "author_round"]
            self.assertEqual(phases[1::2], ["failed", "completed", "unchanged", "failed", "failed", "completed"])

    def test_incomplete_solver_requires_a_scored_workspace_deliverable(self):
        for has_file in (False, True):
            with self.subTest(has_file=has_file), tempfile.TemporaryDirectory() as tmp:
                oracle = Path(tmp) / "testcases.py"
                task = Task(oracle)
                host = ScriptedHost()
                executor = ExecutorStub(host)
                strategy = BenchmarkStrategy(task, lambda *a, **kw: Evaluation(1.0, "checked", True), oracle=oracle)
                strategy.initialize(executor)
                original_wait = executor.wait_job

                def complete(receipt):
                    kind, branch_id, prompt, profile = host.job_data[receipt["job_id"]]
                    if kind != "agent" or profile != "solver-init":
                        return original_wait(receipt)
                    return {"output": "<solution>partial</solution><query>partial</query>",
                            "outcome": "model_output_limit"}

                executor.wait_job = complete
                root = Node("root", state_id=strategy.search_root_state_id)
                branch = host.fork(root.state_id, timeout_ms=1000, idempotency_key="child")
                child = Node("root/c0", branch_id=branch["branch_id"], parent=root)
                if has_file:
                    product_patch = "--- /dev/null\n+++ b/answer.py\n@@ -0,0 +1 @@\n+answer = 42\n"
                    with patch.object(host, "diff", return_value=product_patch):
                        candidate = strategy.expand(executor, root, child, host)
                    self.assertEqual(candidate.score, 1.0)
                    self.assertEqual((candidate.output, candidate.query), ("", ""))
                    self.assertEqual(child.stop_reason, "model_output_limit")
                else:
                    with patch.object(host, "diff", return_value=""), self.assertRaisesRegex(RuntimeError, "without a product change"):
                        strategy.expand(executor, root, child, host)
                strategy.stop_author_worker(executor)

    def test_measurements_distinguish_scripts_and_keep_failed_retests_separate(self):
        from xgovernor_algorithm_common.engine.candidate import ExpansionFailed
        with tempfile.TemporaryDirectory() as tmp:
            strategy = BenchmarkStrategy(Task(Path(tmp) / "testcases.py"))
            executor = ExecutorStub(ScriptedHost())
            node = Node("a", state_id="solution")
            with patch.object(strategy, "_score_candidate", side_effect=[
                    Evaluation(0.5, "first", False), Evaluation(1, "second", True),
                    ExpansionFailed("unavailable")]):
                for script in [b"one", b"two"]:
                    strategy.measure(executor, None, node, node.state_id, "scope", script, "solver", 0)
                with self.assertRaises(ExpansionFailed):
                    strategy.measure(executor, None, node, node.state_id, "scope", b"three", "epoch_retest", 1)
            first, second, failed = executor.events
            self.assertNotEqual(first[1]["oracle_sha256"], second[1]["oracle_sha256"])
            self.assertEqual(failed[0], "evaluation_failed")
            self.assertEqual(failed[1]["oracle_sha256"], hashlib.sha256(b"three").hexdigest())
            self.assertNotIn("score", failed[1])
            self.assertEqual(list(node.measurements), [0])

    def test_revision_during_scoring_keeps_the_observed_script_and_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "testcases.py"
            task = Task(path)
            task.spec = Spec()
            task.spec.snapshot_scoring_oracle = True
            host = ScriptedHost()
            executor = ExecutorStub(host)
            observed = []
            wait = executor.wait_job

            def revise(receipt):
                job = wait(receipt)
                kind, branch, _, profile = host.job_data[receipt["job_id"]]
                if kind == "agent" and profile == "author-step":
                    script = f"def test_revision(): assert {len(observed) + 1} > 0\n"
                    host.files[branch, "/home/user/workspace/repo/testcases.py"] = script.encode()
                return job

            executor.wait_job = revise

            def score(host, branch, task, oracle, *, wait_job):
                previous = path.read_bytes()
                strategy._sync_author(executor, "revise the checks")
                observed.append(oracle)
                self.assertEqual(oracle, previous)
                return 1.0, "checked"

            strategy = BenchmarkStrategy(task, score, oracle=path)
            with patch("xgovernor_mcts.engine.executor.BenchmarkStrategy.start_author_worker"):
                strategy.initialize(executor)
                root = Node("root", state_id=strategy.search_root_state_id)
                first = Node("first", parent=root, branch_id=host.fork(
                    root.state_id, timeout_ms=1000, idempotency_key="first")["branch_id"])
                result = strategy.expand(executor, root, first, host)
                self.assertEqual(result.oracle_version, 0)
                self.assertNotEqual(observed[0], path.read_bytes())
                first.state_id, first.oracle_version = result.state_id, result.oracle_version
                second = Node("second", parent=first, branch_id=host.fork(
                    first.state_id, timeout_ms=1000, idempotency_key="second")["branch_id"])
                result = strategy.expand(executor, first, second, host)
                retest, = [data for name, data in executor.events
                           if name == "evaluation" and data["purpose"] == "parent_retest"]
                self.assertEqual((retest["revision"], result.oracle_version), (1, 2))
                measurements = [d for k, d in executor.events if k == "evaluation"]
                self.assertEqual([e["oracle_sha256"] for e in measurements],
                                 [hashlib.sha256(data).hexdigest() for data in observed])
                self.assertEqual(first.measurements[1], {k: retest[k] for k in first.measurements[1]})
                self.assertEqual(strategy.oracle_version, 3)
                self.assertEqual(len(set(observed + [path.read_bytes()])), 4)

if __name__ == "__main__":
    unittest.main()
