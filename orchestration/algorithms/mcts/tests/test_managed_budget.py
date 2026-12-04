"""Finishing remains available after the managed exploration allowance is spent."""
import base64
from contextlib import chdir
import json
import jsonschema
import os
import tempfile
from pathlib import Path
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from xgovernor_mcts.bridge import managed
from mock_host import FakeHostCapabilities
from xgovernor_mcts.engine.executor import BenchmarkStrategy, RunExecutor
from xgovernor_mcts.engine.mcts_coordinator import Expansion
from test_plugin_safety_gates import _params
from test_benchmark_strategy import ExecutorStub, ScriptedHost, Task
from xgovernor_sdk.protocol import AgentTurnUsageIncomplete, notification, request, result
from xgovernor_sdk.rpc_transport import MockTransport
from xgovernor_tasks.common.benchmark_util import Evaluation
from xgovernor_tasks.common.paths import SANDBOX_PATHS


class ManagedBudgetTests(unittest.TestCase):
    def test_host_timeout_is_optional_except_for_the_legacy_host(self):
        response = {"result": {"content": "candidate"}}
        with patch.dict(os.environ, {}, clear=True):
            for options, expected in (
                ({"managed_parameters": {}}, None),
                ({}, None),
                ({"legacy_host_timeouts": True}, 1_800_000),
            ):
                params = _params(100)
                params["granted_capabilities"].append("inspect")
                executor = RunExecutor(params, MockTransport(), lambda *_: None, **options)
                executor.deadline = float("inf")
                with patch.object(executor.host.peer, "call", return_value=response) as call:
                    executor.host.inspect("branch", view="summary", timeout_ms=None)
                    self.assertEqual(call.call_args.args[1].get("timeout_ms"), expected)
                    executor.host.inspect("branch", view="summary", timeout_ms=250)
                    self.assertEqual(call.call_args.args[1]["timeout_ms"], 250)

    def test_author_can_finish_after_the_former_join_deadline(self):
        params = _params()
        params["budget"].pop("max_time_ms", None)
        events = []
        oracle_ready = threading.Event()

        def finish_author(_):
            time.sleep(31)
            oracle_ready.set()

        strategy = SimpleNamespace(prepare=lambda _: None, _author_init=finish_author,
                                   oracle_ready=oracle_ready, task=None)
        executor = RunExecutor(params, None, lambda method, data: events.append(method),
                               strategy=strategy, managed_parameters={})
        with patch("xgovernor_mcts.engine.executor.Coordinator"):
            executor.run()
        self.assertTrue(oracle_ready.is_set())
        self.assertEqual(events[-1], "plugin.completed")

    def test_generic_outputs_use_run_directory_even_with_path_like_task_ids(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            external = root / "escape"
            external.mkdir()
            protected = external / "artifact.txt"
            protected.write_text("untouched")
            run_ids = ("../escape", str(external), "a/b", "../escape")
            for index, task_id in enumerate(run_ids):
                run = root / str(index)
                run.mkdir()
                (run / "artifact.txt").symlink_to(protected)
                task = SimpleNamespace(spec=SimpleNamespace(id="generic"), instance_id=task_id)
                with chdir(run):
                    executor = RunExecutor(
                        _params(100), None, lambda *_: None,
                        strategy=SimpleNamespace(task=task), managed_parameters={},
                    )
                executor._write_output("artifact.txt", str(index))
                executor._write_output("search.log", task_id)
            self.assertEqual(protected.read_text(), "untouched")
            self.assertEqual(list(external.iterdir()), [protected])
            for index, task_id in enumerate(run_ids):
                self.assertEqual((root / str(index) / "artifact.txt").read_text(), str(index))
                self.assertEqual((root / str(index) / "search.log").read_text(), task_id)

    def test_incomplete_usage_fences_search_without_reporting_a_balance(self):
        self._run_managed_stop(usage_incomplete=True)
        executor = RunExecutor(_params(1000), MockTransport(), lambda *_: None)
        with patch.object(executor.host.peer, "call", return_value={"error": {
            "code": -32010, "message": "usage incomplete",
            "data": {"kind": "rejected", "code": "token_usage_incomplete"},
        }}):
            with self.assertRaises(AgentTurnUsageIncomplete):
                executor.host.agent_turn("branch", "solve", timeout_ms=1000, idempotency_key="next-turn")
        managed = RunExecutor(_params(1000), MockTransport(), lambda *_: None, managed_parameters={})
        terminal = SimpleNamespace(usage={"observed_total_tokens": 5})
        managed._record_job_usage("partial", terminal)
        managed._record_job_usage("partial", terminal)
        self.assertEqual(managed.tokens, 5)

    def test_managed_entry_selects_without_exporting_workspace_files(self):
        self._run_managed_stop(usage_incomplete=False)

    def test_unbudgeted_search_continues_after_partial_usage(self):
        self._run_managed_stop(usage_incomplete=True, max_tokens=None)

    def test_failed_material_cannot_be_selected_at_budget_cutoff(self):
        self._run_managed_stop(usage_incomplete=False, broken_material=True)

    def test_reserve_stop_reports_ratio_and_consumption(self):
        self._run_managed_stop(usage_incomplete=False, max_tokens=10)

    def _run_managed_stop(self, *, usage_incomplete, max_tokens=1000, broken_material=False):
        class BlockingTransport(MockTransport):
            def recv(self, timeout=None):
                with self._condition:
                    self._condition.wait_for(lambda: self._queue or self.closed, timeout)
                    return super().recv(0)

        transport = BlockingTransport()
        params = _params(max_tokens)
        if max_tokens is None:
            params["budget"].pop("max_tokens")
        params.update(session_id="s", turn_id="t", goal="repair the answer", content="preserve trailing spaces")
        expected_turns = 6 if max_tokens is None else 2
        params["budget"].update(max_time_ms=30_000, branching=1)
        repo = SANDBOX_PATHS.repository
        answer_file = f"{repo}/answer.py"
        product = "answer = 42\n"
        solver_turns = 0
        stopped = None
        with tempfile.TemporaryDirectory() as directory, chdir(directory), \
             patch.object(managed, "StdioTransport", return_value=transport), \
             patch.dict(os.environ, {"XIAOO_MCTS_FORK_AFTER_TOOLS": "0", "TMPDIR": directory,
                                     "XGOVERNOR_TASK_RUNTIME": "runtime.json"}):
            Path("config.json").write_text('{"goal":"[REDACTED]"}')
            Path("runtime.json").write_text(json.dumps({"request": {"config": {"algorithm": {
                "namespace": "mcts", "version": "1", "schema": "urn:xgovernor:mcts:run-config:1",
                "parameters": {"max_iters": 5, "branching": 1, "max_concurrent": 1,
                               "task": {"mode": "generic", "arguments": {"goal": "match token=old"}}},
            }}}}))
            transport.inject(request("initialize", "plugin.initialize", {
                "plugin_id": "mcts", "supported_api_versions": ["mcts.rpc.v1", "mcts.rpc.v1.1"],
                "host_version": "test", "available_capabilities": params["granted_capabilities"],
            }))
            transport.inject(request("start", "plugin.start", params))
            server = threading.Thread(target=managed.main, daemon=True)
            server.start()
            try:
                deadline = time.monotonic() + 8
                serial = 0
                while time.monotonic() < deadline:
                    message = transport.take_sent(.02)
                    if message is None:
                        time.sleep(.002)
                        continue
                    if "method" not in message:
                        if message["id"] == "initialize":
                            self.assertEqual(message["result"]["api_version"], "mcts.rpc.v1.1")
                        continue
                    method = message["method"]
                    payload = message["params"]
                    if method == "plugin.failed":
                        self.assertTrue(broken_material, payload["failure"])
                        self.assertIn("No eligible candidate material could be read", payload["failure"]["message"])
                        self.assertIn("Candidate root/c0 excluded: artifact file enumeration exited with 1",
                                      payload["failure"]["message"])
                        return
                    if method == "plugin.completed":
                        completion = payload["result"]
                        break
                    if method == "plugin.progress" and payload["summary"].startswith("mcts.event.v1 "):
                        event = json.loads(payload["summary"].removeprefix("mcts.event.v1 "))
                        if event["payload"].get("name") == "search_stopped":
                            stopped = event["payload"]["data"]
                    if not method.startswith("host."):
                        continue
                    serial += 1
                    outcome = {}
                    job_failed = False
                    if method == "host.fork":
                        self.assertFalse(payload["idempotency_key"].endswith("-export-fork"))
                        response = {"branch_id": f"branch-{serial}"}
                    elif method == "host.snapshot":
                        response = {"state_id": f"state-{serial}", "expires_at": "2099-01-01T00:00:00Z"}
                    elif method == "host.release":
                        response = {"released": True}
                    elif method == "host.file_read":
                        data = product if payload["path"] == answer_file else "#!/bin/sh\necho PASS\n"
                        response = {"content_base64": base64.b64encode(data.encode()).decode()}
                    elif method == "host.file_write":
                        response = {"written_bytes": len(base64.b64decode(payload["content_base64"]))}
                    elif method in {"host.agent_turn", "host.exec"}:
                        output, usage = "", {}
                        if method == "host.agent_turn":
                            if payload["idempotency_key"].endswith(":solve"):
                                self.assertIn("repair the answer", payload["input"])
                                self.assertIn("match token=old", payload["input"])
                                self.assertIn("preserve trailing spaces", payload["input"])
                                solver_turns += 1
                                self.assertLessEqual(solver_turns, expected_turns, "MCTS expanded after the budget cutoff")
                                if solver_turns == 2:
                                    job_failed = usage_incomplete
                                    if not job_failed and max_tokens != 10:
                                        outcome["outcome"] = "budget_exhausted"
                            usage = {"total_tokens": 3}
                        else:
                            listing = payload["argv"][-1] == "-print0"
                            output = base64.b64encode(f"{answer_file}\0".encode()).decode() if listing else "PASS checked"
                            outcome["exit_code"] = int(listing and broken_material)
                        response = {"job_id": f"job-{serial}", "status": "accepted"}
                    else:
                        self.fail(f"unexpected managed host request: {method}")
                    transport.inject(result(message["id"], response, method=method))
                    if "job_id" in response:
                        header = {"run_id": params["run_id"], "job_id": response["job_id"], "sequence": 2}
                        if job_failed:
                            transport.inject(notification("host.job.failed", {
                                **header, "usage": {"observed_total_tokens": 1} if max_tokens is None else {},
                                "token_usage_incomplete": True,
                                "failure": {"code": "worker_unavailable", "message": "missing full usage"},
                            }))
                        else:
                            transport.inject(notification("host.job.completed", {
                                **header, "output": output, "usage": usage, **outcome,
                            }))
                else:
                    self.fail("managed MCTS did not send a terminal result")
                self.assertFalse(broken_material, "selection completed after enumeration failed")
                self.assertEqual(solver_turns, expected_turns)
                if max_tokens is None:
                    self.assertEqual(completion["stop_reason"], "node_budget")
                    self.assertEqual(stopped, {"reason": "node_budget", "remaining_tokens": None, "tokens": 19})
                elif max_tokens == 10:
                    detail = "finish_reserve_ratio=0.1 (10.00%), used=9/10 tokens"
                    self.assertEqual(completion["stop_reason"], f"token_budget; {detail}")
                    self.assertEqual(stopped, {"reason": "token_budget", "remaining_tokens": 1,
                                               "tokens": 9, "detail": detail})
                else:
                    reason = "token_usage_incomplete" if usage_incomplete else "token_budget"
                    self.assertEqual(completion["stop_reason"], reason)
                    self.assertEqual(stopped, {
                        "reason": reason,
                        "remaining_tokens": None if usage_incomplete else 991,
                        "tokens": 6 if usage_incomplete else 9,
                    })
                expected_selected = {
                    (False, 1000): "root/c0/c0",
                    (False, 10): "root/c0/c0",
                    (True, 1000): "root/c0",
                    (True, None): "root/c0/c1/c0/c0/c0",
                }[(usage_incomplete, max_tokens)]
                self.assertEqual(completion["selected_candidate_id"], expected_selected)
                self.assertNotIn("files", completion)
                self.assertEqual(completion["apply_plan"]["state_id"], completion["candidates"][0]["state_id"])
                self.assertFalse(Path("artifact.txt").exists())
                self.assertFalse(Path("search.log").exists())
                transport.inject(request("shutdown", "plugin.shutdown", {"plugin_id": "mcts", "grace_period_ms": 0}))
                server.join(timeout=2)
            finally:
                transport.close()
                server.join(timeout=2)

    def test_unlimited_time_allows_host_job_timeouts_above_thirty_minutes(self):
        params = _params()
        del params["budget"]["max_time_ms"]
        executor = RunExecutor(params, MockTransport(), lambda *_: None, managed_parameters={})
        executor.deadline = float("inf")
        receipt = {"job_id": "solver", "status": "accepted"}
        with patch.object(executor.host.peer, "call", return_value={"result": receipt}) as call:
            executor.host.agent_turn("branch", "solve", timeout_ms=executor.remaining_ms(),
                                     idempotency_key="solve")
            self.assertNotIn("timeout_ms", call.call_args.args[1])
            self.assertIsNone(call.call_args.kwargs["timeout"])
            executor.host.agent_turn("branch", "solve", timeout_ms=2_400_000,
                                     idempotency_key="long-solve")
            self.assertEqual(call.call_args.args[1]["timeout_ms"], 2_400_000)

    def test_budget_stop_selects_exports_and_evaluates(self):
        for budget_kind in ("token", "time", "unlimited"):
            with self.subTest(budget=budget_kind):
                self._run_budget_case(budget_kind)

    def _run_budget_case(self, budget_kind):
        events, expanded, finished = [], [], []
        clock = [0.0]
        strategy = SimpleNamespace(
            task=object(), oracle_ready=threading.Event(), author_error=None,
            prepare=lambda executor: None,
            _author_init=lambda executor: strategy.oracle_ready.set(),
        )
        params = _params(100)
        if budget_kind == "unlimited":
            del params["budget"]["max_tokens"]
            del params["budget"]["max_time_ms"]
        executor = RunExecutor(params, None,
                               lambda method, data: events.append((method, data)),
                               strategy=strategy,
                               managed_parameters={"max_concurrent": 1})
        managed_peer = executor.host.peer
        executor.host = FakeHostCapabilities()

        def expand(run, parent, child, host):
            expanded.append(child.node_id)
            notification = {"jsonrpc": "2.0", "method": "host.job.completed", "params": {
                "run_id": "r1", "job_id": "solver", "sequence": 2,
                "output": "fixed", "usage": {"total_tokens": 0 if budget_kind == "time" else 300_001}, "truncated": False}}
            managed_peer.dispatch(notification)
            managed_peer.dispatch(notification)
            if budget_kind == "time":
                clock[0] = 0.95
            elif budget_kind == "unlimited":
                clock[0] = 1_201
            return Expansion(1.0, "checked" * 300_000, output="fixed")

        strategy.expand = expand
        with patch("xgovernor_mcts.engine.executor.time.monotonic", side_effect=lambda: clock[0]), \
             patch("xgovernor_mcts.engine.executor.select_node", side_effect=lambda root, task, fallback, **kw: finished.append("select") or fallback), \
             patch.object(executor, "_official_target", return_value=None), \
             patch.object(executor, "_export_final_artifact", side_effect=AssertionError("managed artifact export")), \
             patch.object(executor, "_export_final_files", side_effect=AssertionError("managed file export")), \
             patch.object(executor, "_run_official", side_effect=lambda node: finished.append("official") or (True, "report")), \
             patch.object(executor, "_write_search_trace"):
            executor.run()
        if budget_kind == "unlimited":
            self.assertIsNone(executor.token_limit)
            self.assertGreater(len(expanded), 1)
        else:
            self.assertEqual(expanded, ["root/c0"])
        self.assertEqual(finished, ["select", "official"])
        method, data = events[-1]
        self.assertEqual(method, "plugin.completed")
        expected = {
            "token": "token_budget; finish_reserve_ratio=0.1 (10.00%), used=300001/100 tokens",
            "time": "time_budget; finish_reserve_ratio=0.1 (10.00%), used=950/1000 ms",
            "unlimited": "node_budget",
        }
        self.assertEqual(data["result"]["stop_reason"], expected[budget_kind])
        if budget_kind == "unlimited":
            self.assertRegex(data["result"]["selected_candidate_id"], "^root/c")
        else:
            self.assertEqual(data["result"]["selected_candidate_id"], "root/c0")
        self.assertEqual(data["result"]["candidates"][0]["summary"], "checked" * 300_000)
        self.assertEqual(data["result"]["evidence"][0]["content"], "checked" * 300_000)

    def test_retest_disqualifies_interrupted_deliverable_in_both_selection_paths(self):
        for budget_cutoff in (False, True):
            with self.subTest(budget_cutoff=budget_cutoff), tempfile.TemporaryDirectory() as tmp:
                oracle = Path(tmp) / "testcases.py"
                task = Task(oracle)
                reads, events = [], []
                host = ScriptedHost()
                stub = ExecutorStub(host)

                def export(candidate_id, *_args, **_kwargs):
                    reads.append(candidate_id)
                    return "modified", "answer = 42"

                task.spec = SimpleNamespace(oracle_rel_path="testcases.py", snapshot_scoring_oracle=True,
                                            artifact_reader_fn=lambda: export)
                grades = iter((Evaluation(1.0, "initial pass", True),
                               Evaluation(0.75, "retest failed", False),
                               Evaluation(0.75, "replacement checked", False)))
                strategy = BenchmarkStrategy(task, lambda *_args, **_kwargs: next(grades))
                params = _params(100)
                params["budget"].update(max_iters=1, branching=1)
                run = RunExecutor(params, None, lambda m, d: events.append((m, d)), strategy=strategy,
                                  managed_parameters={"max_concurrent": 1})
                run.host = host
                step = run.step

                def complete(receipt):
                    job = stub.wait_job(receipt)
                    if host.job_data[receipt["job_id"]][3] == "solver-init":
                        job["outcome"] = "model_output_limit"
                    return job

                def revise(parent, child, host):
                    evaluated = step(parent, child, host)
                    if parent.parent is None:
                        revised = b"def test_revision(): assert True\n"
                        strategy._published_oracle = (1, revised, strategy.author_state_id)
                    elif budget_cutoff:
                        run._record_job_usage("last-solver", SimpleNamespace(usage={}, outcome="budget_exhausted"))
                    return evaluated

                run.wait_job = complete
                run.step = revise
                product = "--- a/answer.py\n+++ b/answer.py\n@@ -1 +1 @@\n-answer = 0\n+answer = 42\n"
                with patch.object(host, "diff", return_value=product):
                    run.run()
                self.assertEqual(events[-1][0], "plugin.completed", events[-1])
                result = events[-1][1]["result"]
                self.assertEqual(result["selected_candidate_id"], "root/c0/c0")
                self.assertEqual(reads, ["root/c0/c0"])
                self.assertIn("oracle v1", " ".join(result["limitations"]))
                selections = [d["summary"] for _, d in events
                              if '"type": "selection"' in d.get("summary", "")]
                self.assertEqual(len(selections), 1)
                self.assertNotIn("passed independent evaluation", selections[0])
                self.assertEqual("model budget cutoff" in selections[0], budget_cutoff)

    def test_failed_turns_keep_candidates_and_finish_without_fabricating_any(self):
        class Jobs(dict):
            def get(self, run_id, job_id=None):
                return SimpleNamespace(**self[job_id]) if job_id else super().get(run_id)

        class Host(ScriptedHost):
            def __init__(self, failed_profile):
                super().__init__()
                self.jobs = Jobs()
                self.failed_profile = failed_profile
                self.failed = False
                self.stub = ExecutorStub(self)

            def agent_turn(self, *args, **kwargs):
                receipt = super().agent_turn(*args, **kwargs)
                if kwargs.get("profile") == self.failed_profile and not self.failed:
                    self.failed = True
                    self.jobs[receipt["job_id"]].update(status="failed", failure={"code": "timeout", "message": "turn timed out"}, partial_output="unfinished", usage={"total_tokens": 1})
                else:
                    self.stub.wait_job(receipt)
                return receipt

            def exec(self, *args, **kwargs):
                receipt = super().exec(*args, **kwargs)
                self.stub.wait_job(receipt)
                return receipt

        # One failed Solver must not discard its successful sibling. A failed
        # initial Author leaves no evaluated candidate, even if Solver finished.
        for profile, expected_count in (("solver-init", 1), ("author-init", 0)):
            with self.subTest(profile=profile), tempfile.TemporaryDirectory() as tmp:
                events, finished = [], []
                strategy = BenchmarkStrategy(Task(Path(tmp) / "tests.py"), lambda *a, **kw: (1.0, "checked"))
                params = _params(100)
                params["budget"].update(max_iters=0, branching=2, max_time_ms=30_000)
                run = RunExecutor(params, None, lambda m, d: events.append((m, d)), strategy=strategy,
                                  managed_parameters={"max_concurrent": 2})
                run.host = Host(profile)
                with patch("xgovernor_mcts.engine.executor.select_node", side_effect=lambda root, task, fallback, **kw: finished.append("select") or fallback), \
                     patch.object(run, "_official_target", return_value=None), \
                     patch.object(run, "_export_final_artifact", side_effect=AssertionError("managed artifact export")), \
                     patch.object(run, "_export_final_files", side_effect=AssertionError("managed file export")), \
                     patch.object(run, "_run_official", side_effect=lambda node: finished.append("official") or (True, "report")), \
                     patch.object(run, "_write_search_trace"):
                    run.run()
                schema = json.loads((Path(__file__).resolve().parents[1] /
                                     "resources/events-v1.schema.json").read_text())
                structured = [json.loads(data["summary"].removeprefix("mcts.event.v1 "))
                              for _, data in events
                              if data.get("summary", "").startswith("mcts.event.v1 ")]
                self.assertTrue(any(event["payload"]["data"].get("partial_output") == "unfinished"
                                    for event in structured if event["payload"].get("name") == "turn_failed"))
                for event in structured:
                    jsonschema.Draft202012Validator(schema).validate(event)
                self.assertEqual(events[-1][0], "plugin.completed")
                result = events[-1][1]["result"]
                self.assertEqual(len(result["candidates"]), expected_count)
                self.assertEqual(finished, ["select", "official"] if expected_count else [])
                self.assertTrue(any('"status": "failed"' in d.get("summary", "") for m, d in events))
                if not expected_count:
                    self.assertIsNone(result["selected_candidate_id"])
                    self.assertIsNone(result["apply_plan"])
                    self.assertIn("No candidates", result["summary"])
