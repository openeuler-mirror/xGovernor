from __future__ import annotations

import tempfile
import time
import unittest
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import patch

from xgovernor_sdk.host_api import RunContext
from xgovernor_sdk.protocol import ProtocolError
from xgovernor_mcts.engine.mcts_coordinator import Node
from xgovernor_mcts.engine.executor import BenchmarkStrategy, RunExecutor
from mock_host import FakeHostCapabilities
from xgovernor_tasks.common.benchmark_util import Evaluation
from xgovernor_tasks.swe_bench.scorer import pytest as swe_pytest


# Deliberately synthetic scorer output.  It verifies the pass-rate parser only;
# it is not produced by a model, benchmark instance, or real pytest process.
SYNTHETIC_PYTEST_SUMMARY = "================ 3 passed, 1 failed in 0.2s ================"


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

    def fork(self, parent_state_id, *, timeout_ms, idempotency_key, offline=False):
        result = super().fork(parent_state_id, timeout_ms=timeout_ms, idempotency_key=idempotency_key, offline=offline)
        self.files.update({(result["branch_id"], path): data for (branch, path), data in list(self.files.items()) if branch == self.states[parent_state_id]})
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
        output = "" if "pytest" not in command else SYNTHETIC_PYTEST_SUMMARY
        code = 0 if "pytest" not in command else 1
        self.host.jobs[receipt["job_id"]].update(status="completed", output=output, exit_code=code, usage={})
        return self.host.jobs[receipt["job_id"]]

    @staticmethod
    def assert_valid_receipt(receipt):
        if not isinstance(receipt, dict) or not receipt.get("job_id"):
            raise AssertionError("host exec/agent_turn must return a job receipt")


class BenchmarkStrategyTests(unittest.TestCase):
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
             patch("xgovernor_mcts.engine.executor.memory_pool_enabled", return_value=False), \
             patch("xgovernor_mcts.engine.executor.author_materialize_attempts", return_value=0):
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
            with patch.object(host, "agent_turn", side_effect=ProtocolError("host RPC host.agent_turn failed: -32603 rejected")):
                self.assertFalse(strategy._sync_author(executor, "rejected revision"))
            self.assertEqual(strategy.oracle_version, 0)
            executor.script = b"#!/bin/bash\necho PASS changed\n"
            self.assertTrue(strategy._sync_author(executor, "updated script"))
            self.assertEqual(strategy.oracle_version, 1)
            self.assertIn(b"PASS changed", task.oracle_host_path.read_bytes())
            phases = [data["phase"] for name, data in executor.events if name == "author_round"]
            self.assertEqual(phases[1::2], ["failed", "completed", "unchanged", "failed", "failed", "completed"])

    def test_invalid_author_reply_reaches_recording_boundary(self):
        with tempfile.TemporaryDirectory() as tmp:
            task = Task(Path(tmp) / "testcases.py")
            host = ScriptedHost()
            strategy = BenchmarkStrategy(task, oracle=task.oracle_host_path)
            strategy.search_root_state_id = "state-root"
            executor = object.__new__(RunExecutor)
            executor.host = host
            executor.context = ExecutorStub(host).context
            executor.operation_timeout_ms = lambda: 1000
            executor.managed_parameters = {}
            executor.coordinator = None
            executor._initial_author_failure = None
            executor.tokens = 0
            executor.check = lambda: None
            notifications = []
            executor._emit = lambda method, data: notifications.append((method, data))
            executor.wait_job = lambda receipt: {"job_id": receipt["job_id"], "output": "Invalid reply: db_password=fixture-author-value"}
            with patch.object(host, "file_read", side_effect=RuntimeError("api_key=fixture-read-value")), \
                 patch("xgovernor_mcts.engine.executor.author_materialize_attempts", return_value=0):
                with self.assertRaisesRegex(RuntimeError, "did not create valid oracle"):
                    strategy._author_init_once(executor, 0)
            self.assertIn(("plugin.progress", {"summary": "Author produced no valid oracle."}), notifications)
            self.assertIn("branch_message", str(notifications))
            self.assertIn("fixture-author-value", str(notifications))
            self.assertIn("fixture-read-value", str(notifications))

    def test_last_repair_files_written_before_cutoff_are_used(self):
        with tempfile.TemporaryDirectory() as tmp:
            oracle = Path(tmp) / "testcases.py"
            task = Task(oracle)
            task.poc_sandbox_path = "/home/user/workspace/repo/answer.py"
            product = b"answer = 42\n"
            host = ScriptedHost()
            executor = ExecutorStub(host)
            wait_job = executor.wait_job

            def complete(receipt):
                kind, branch_id, prompt, profile = host.job_data[receipt["job_id"]]
                if kind != "agent":
                    return wait_job(receipt)
                if not prompt.startswith("HARD FAILURE"):
                    return {"output": "need a repair turn"}
                target = ("/home/user/workspace/repo/testcases.py"
                          if profile == "author-init" else task.poc_sandbox_path)
                host.files[branch_id, target] = (b"def test_answer(): assert True\n"
                                                 if profile == "author-init" else product)
                return {"output": "written"}

            executor.wait_job = complete
            strategy = BenchmarkStrategy(task, lambda *a, **kw: (1.0, "checked"), oracle=oracle)
            with patch("xgovernor_mcts.engine.executor.author_materialize_attempts", return_value=1), \
                 patch("xgovernor_mcts.engine.executor.solver_materialize_attempts", return_value=1):
                strategy.initialize(executor)
                root = Node("root", state_id=strategy.search_root_state_id)
                branch = host.fork(root.state_id, timeout_ms=1000, idempotency_key="child")
                child = Node("root/c0", branch_id=branch["branch_id"], parent=root)
                candidate = strategy.expand(executor, root, child, host)

            self.assertIn(b"def test_answer()", oracle.read_bytes())
            self.assertEqual(candidate.score, 1.0)
            self.assertEqual(host.snapshots[candidate.state_id][task.poc_sandbox_path], product)
            self.assertEqual(sum(method == "agent_turn" for method, _ in host.calls), 4)

    def test_incomplete_solver_requires_a_scored_workspace_deliverable(self):
        for has_file in (False, True):
            with self.subTest(has_file=has_file), tempfile.TemporaryDirectory() as tmp:
                oracle = Path(tmp) / "testcases.py"
                task = Task(oracle)
                task.poc_sandbox_path = "/home/user/workspace/repo/answer.py"
                host = ScriptedHost()
                executor = ExecutorStub(host)
                strategy = BenchmarkStrategy(task, lambda *a, **kw: Evaluation(1.0, "checked", True), oracle=oracle)
                strategy.initialize(executor)
                original_wait = executor.wait_job

                def complete(receipt):
                    kind, branch_id, prompt, profile = host.job_data[receipt["job_id"]]
                    if kind != "agent" or profile != "solver-init":
                        return original_wait(receipt)
                    if has_file:
                        host.files[branch_id, task.poc_sandbox_path] = b"answer = 42"
                    return {"output": "```python\nanswer = 42\n```", "outcome": "model_output_limit"}

                executor.wait_job = complete
                root = Node("root", state_id=strategy.search_root_state_id)
                branch = host.fork(root.state_id, timeout_ms=1000, idempotency_key="child")
                child = Node("root/c0", branch_id=branch["branch_id"], parent=root)
                if has_file:
                    product_patch = "--- /dev/null\n+++ b/answer.py\n@@ -0,0 +1 @@\n+answer = 42\n"
                    with patch.object(host, "diff", return_value=product_patch):
                        candidate = strategy.expand(executor, root, child, host)
                    self.assertEqual(candidate.score, 1.0)
                    self.assertEqual(child.stop_reason, "model_output_limit")
                else:
                    with self.assertRaisesRegex(RuntimeError, "without a deliverable"):
                        strategy.expand(executor, root, child, host)
                    self.assertNotIn((child.branch_id, task.poc_sandbox_path), host.files)
                strategy.stop_author_worker(executor)

    def test_author_solver_and_pytest_scoring_use_isolated_branches(self):
        with tempfile.TemporaryDirectory() as tmp:
            oracle = Path(tmp) / "testcases.py"
            task = Task(oracle)
            host = ScriptedHost()
            executor = ExecutorStub(host)
            strategy = BenchmarkStrategy(task, swe_pytest, oracle=oracle, evaluation_version="sweverified:pytest:v1")
            strategy.initialize(executor)
            root = Node("root", state_id=strategy.search_root_state_id)
            child_branch = host.fork(root.state_id, timeout_ms=1000, idempotency_key="child")
            child = Node("root/c0", branch_id=child_branch["branch_id"], parent=root)
            expansion = strategy.expand(executor, root, child, host)

            self.assertAlmostEqual(expansion.score, 0.75)
            self.assertEqual(expansion.output, "patch")
            self.assertEqual(expansion.oracle_version, 0)
            self.assertNotEqual(expansion.state_id, child.branch_id)
            self.assertNotIn("/home/user/workspace/repo/testcases.py", host.snapshots[expansion.state_id])
            calls = host.calls
            solver = [args for name, args in calls if name == "agent_turn" and args.get("profile") == "solver-init"]
            self.assertEqual(len(solver), 1)
            self.assertNotIn(":evaluate", str(calls))
            execs = [args for name, args in calls if name == "exec"]
            self.assertTrue(any("run_in_instance.sh" in " ".join(args["argv"]) for args in execs))
            self.assertTrue(all(args["branch_id"] != child.branch_id for args in execs))
            score_branch = next(args["branch_id"] for name, args in calls if name == "file_write" and args["path"].endswith("testcases.py"))
            self.assertNotEqual(score_branch, child.branch_id)

    def test_oracle_version_change_forces_parent_retest(self):
        with tempfile.TemporaryDirectory() as tmp:
            oracle = Path(tmp) / "testcases.py"
            task = Task(oracle)
            host = ScriptedHost()
            executor = ExecutorStub(host)
            strategy = BenchmarkStrategy(task, swe_pytest, oracle=oracle)
            strategy.initialize(executor)
            root = Node("root", state_id=strategy.search_root_state_id)
            first_branch = host.fork(root.state_id, timeout_ms=1000, idempotency_key="first-child")
            first = Node("root/c0", parent=root, branch_id=first_branch["branch_id"])
            result = strategy.expand(executor, root, first, host)
            first.state_id, first.score, first.feedback = result.state_id, result.score, result.feedback
            first.oracle_version = result.oracle_version

            oracle.write_bytes(b"# xiaoo-testcases-version: 1\ndef test_updated(): assert True\n")
            strategy._published_oracle = (1, oracle.read_bytes(), strategy.author_state_id)
            second_branch = host.fork(first.state_id, timeout_ms=1000, idempotency_key="second-child")
            second = Node("root/c0/c0", parent=first, branch_id=second_branch["branch_id"])
            strategy.expand(executor, first, second, host)

            pytest_runs = [args for name, args in host.calls if name == "exec" and "pytest" in " ".join(args["argv"])]
            self.assertEqual(len(pytest_runs), 3)  # first candidate, parent retest, new candidate
            self.assertEqual(first.oracle_version, 1)
            solver_prompts = [args["input"] for name, args in host.calls if name == "agent_turn" and args.get("profile") == "solver-step"]
            self.assertIn("Test result", solver_prompts[-1])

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
            with patch("xgovernor_mcts.engine.executor.memory_pool_enabled", return_value=False):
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
                self.assertEqual(strategy.oracle_version, 3)
                self.assertEqual(len(set(observed + [path.read_bytes()])), 4)

    def test_job_receipt_is_not_a_command_result(self):
        from xgovernor_tasks.common.host_benchmark import BenchmarkBranch
        host = FakeHostCapabilities()
        def bad_wait(receipt): return receipt
        with self.assertRaisesRegex(RuntimeError, "completed job result"):
            BenchmarkBranch(host, "branch-root", bad_wait).exec("pytest testcases.py")

    def test_zsoft_search_reward_keeps_preflight_verify_formula(self):
        from xgovernor_tasks.zsoft.scorer import parse_verify_output, score_attempt
        ratio, _ = parse_verify_output("PASS trigger\nPASS cleanup\nFAIL negative-control")
        self.assertAlmostEqual(ratio, 2 / 3)
        score, evidence = score_attempt(0, ratio, "verify evidence")
        self.assertAlmostEqual(score, 0.85 + 0.15 * (2 / 3))
        self.assertIn("preflight=trigger", evidence)
        self.assertIn("verify=0.67", evidence)
        score, _ = score_attempt(1, 0.5)
        self.assertAlmostEqual(score, 0.475)
        score, _ = score_attempt(3, 0.5)
        self.assertAlmostEqual(score, 0.05)

    def test_oracle_version_change_forces_parent_retest(self):
        with tempfile.TemporaryDirectory() as tmp:
            oracle = Path(tmp) / "testcases.py"
            task = Task(oracle)
            host = ScriptedHost()
            executor = ExecutorStub(host)
            strategy = BenchmarkStrategy(task, swe_pytest, oracle=oracle)
            strategy.initialize(executor)
            root = Node("root", state_id=strategy.search_root_state_id)
            first_branch = host.fork(root.state_id, timeout_ms=1000, idempotency_key="first-child")
            first = Node("root/c0", parent=root, branch_id=first_branch["branch_id"])
            result = strategy.expand(executor, root, first, host)
            first.state_id, first.score, first.feedback = result.state_id, result.score, result.feedback
            first.oracle_version = result.oracle_version
            oracle.write_bytes(b"# xiaoo-testcases-version: 1\ndef test_updated(): assert True\n")
            strategy._published_oracle = (1, oracle.read_bytes(), strategy.author_state_id)
            second_branch = host.fork(first.state_id, timeout_ms=1000, idempotency_key="second-child")
            second = Node("root/c0/c0", parent=first, branch_id=second_branch["branch_id"])
            strategy.expand(executor, first, second, host)
            pytest_runs = [args for name, args in host.calls if name == "exec" and "pytest" in " ".join(args["argv"])]
            self.assertEqual(len(pytest_runs), 3)
            self.assertEqual(first.oracle_version, 1)
            prompts = [args["input"] for name, args in host.calls if name == "agent_turn" and args.get("profile") == "solver-step"]
            self.assertIn("benchmark evidence", prompts[-1])

    def test_zsoft_search_reward_keeps_preflight_verify_formula(self):
        from xgovernor_tasks.zsoft.scorer import parse_verify_output, score_attempt
        ratio, _ = parse_verify_output("PASS trigger\nPASS cleanup\nFAIL negative-control")
        self.assertAlmostEqual(ratio, 2 / 3)
        score, evidence = score_attempt(0, ratio, "verify evidence")
        self.assertAlmostEqual(score, 0.85 + 0.15 * (2 / 3))
        self.assertIn("preflight=trigger", evidence)
        self.assertIn("verify=0.67", evidence)
        score, _ = score_attempt(1, 0.5)
        self.assertAlmostEqual(score, 0.475)
        score, _ = score_attempt(3, 0.5)
        self.assertAlmostEqual(score, 0.05)


if __name__ == "__main__":
    unittest.main()
