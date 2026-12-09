"""Verify managed search and selection through the host protocol."""
import base64
from contextlib import chdir
import json
import os
import tempfile
from pathlib import Path
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from xgovernor_mcts.bridge import event_validator, managed
from xgovernor_mcts.engine.executor import BenchmarkStrategy, HostJobFailed, RunExecutor
from xgovernor_mcts.engine.mcts_coordinator import Expansion
from test_plugin_safety_gates import _params
from test_benchmark_strategy import ExecutorStub, ScriptedHost, Task
from xgovernor_sdk.protocol import ProtocolError, error, notification, request, result
from xgovernor_sdk.host_api import FakeClock
from xgovernor_sdk.rpc_transport import MockTransport
from xgovernor_tasks.common.benchmark_util import Evaluation


class _RunJobs(dict):
    def get(self, run_id, job_id=None):
        return SimpleNamespace(**self[job_id]) if job_id else super().get(run_id)


class _RunMockHost(ScriptedHost):
    def __init__(self):
        super().__init__()
        self.jobs = _RunJobs()
        self.stub = ExecutorStub(self)

    def exec(self, *args, **kwargs):
        receipt = super().exec(*args, **kwargs)
        self.stub.wait_job(receipt)
        return receipt


class ManagedSearchTests(unittest.TestCase):
    def test_host_timeout_is_optional_except_for_the_legacy_host(self):
        response = {"result": {"content": "candidate"}}
        with patch.dict(os.environ, {}, clear=True):
            for options, expected in (
                ({"managed_parameters": {}}, None),
                ({}, None),
                ({"legacy_host_timeouts": True}, 1_800_000),
            ):
                params = _params()
                params["granted_capabilities"].append("inspect")
                executor = RunExecutor(params, MockTransport(), lambda *_: None, **options)
                with patch.object(executor.host.peer, "call", return_value=response) as call:
                    executor.host.inspect("branch", view="summary", timeout_ms=None)
                    self.assertEqual(call.call_args.args[1].get("timeout_ms"), expected)
                    executor.host.inspect("branch", view="summary", timeout_ms=250)
                    self.assertEqual(call.call_args.args[1]["timeout_ms"], 250)

    def test_author_can_finish_after_the_former_join_deadline(self):
        params = _params()
        events = []
        oracle_ready = threading.Event()

        def finish_author(_):
            time.sleep(31)
            oracle_ready.set()

        strategy = SimpleNamespace(prepare=lambda _: None, _author_init=finish_author,
                                   oracle_ready=oracle_ready, task=None)
        executor = RunExecutor(params, None, lambda method, data: events.append(method),
                               strategy=strategy, managed_parameters={})
        with patch("xgovernor_mcts.engine.executor.Coordinator.run"):
            executor.run()
        self.assertTrue(oracle_ready.is_set())
        self.assertEqual(events[-1], "plugin.failed")
        self.assertNotIn("plugin.completed", events)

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
                        _params(), None, lambda *_: None,
                        strategy=SimpleNamespace(task=task), managed_parameters={},
                    )
                executor._write_output("artifact.txt", str(index))
                executor._write_output("search.log", task_id)
            self.assertEqual(protected.read_text(), "untouched")
            self.assertEqual(list(external.iterdir()), [protected])
            for index, task_id in enumerate(run_ids):
                self.assertEqual((root / str(index) / "artifact.txt").read_text(), str(index))
                self.assertEqual((root / str(index) / "search.log").read_text(), task_id)

    def test_managed_search_continues_after_partial_usage(self):
        self._run_managed_search()

    def test_failed_material_cannot_be_selected(self):
        self._run_managed_search(broken_material=True)

    def _run_managed_search(self, *, broken_material=False):
        class BlockingTransport(MockTransport):
            def recv(self, timeout=None):
                with self._condition:
                    self._condition.wait_for(lambda: self._queue or self.closed, timeout)
                    return super().recv(0)

        transport = BlockingTransport()
        params = _params()
        params.update(session_id="s", turn_id="t", goal="repair the answer", content="preserve trailing spaces")
        params["search"]["branching"] = 1
        answer_file = "./answer.py"
        product = "answer = 42\n"
        solver_turns = 0
        stopped = None
        details = {}
        validator = event_validator.load_validator()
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
                "plugin_id": "mcts", "supported_api_versions": ["mcts.rpc.v1"],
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
                            self.assertEqual(message["result"]["api_version"], "mcts.rpc.v1")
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
                        validator.validate(event)
                        if name := event["payload"].get("name"):
                            details.setdefault(name, []).append(event["payload"]["data"])
                            if name == "search_stopped":
                                stopped = event["payload"]["data"]
                    if not method.startswith("host."):
                        continue
                    serial += 1
                    outcome = {}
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
                            usage = (
                                {"observed_total_tokens": 1}
                                if payload["idempotency_key"].endswith(":solve") and solver_turns == 2
                                else {"total_tokens": 3}
                            )
                        else:
                            listing = payload["idempotency_key"].startswith(
                                ("artifact:list:", "artifact-files:list:")
                            )
                            output = base64.b64encode(b"answer.py\0").decode() if listing else "PASS checked"
                            outcome["exit_code"] = int(listing and broken_material)
                        response = {"job_id": f"job-{serial}", "status": "accepted"}
                    else:
                        self.fail(f"unexpected managed host request: {method}")
                    transport.inject(result(message["id"], response, method=method))
                    if "job_id" in response:
                        header = {"run_id": params["run_id"], "job_id": response["job_id"], "sequence": 2}
                        transport.inject(notification("host.job.completed", {
                            **header, "output": output, "usage": usage, **outcome,
                        }))
                else:
                    self.fail("managed MCTS did not send a terminal result")
                self.assertFalse(broken_material, "selection completed after enumeration failed")
                self.assertEqual(solver_turns, 6)
                author = details["author_round"][1]
                self.assertEqual((author["round"], author["revision"]), (0, 0))
                self.assertIn("+++ v0", author["revision_diff"])
                self.assertIn({"node_id": "author", "round": 0, "attempt": 0, "summary": "", "tools": []},
                              details["branch_message"])
                first_fork = details["node_stage"][0]
                self.assertEqual((first_fork["stage"], first_fork["round"]), ("forking", 1))
                self.assertEqual(details["evaluation"][0]["checks"], [{"result": "pass", "line": "PASS checked"}])
                self.assertEqual(completion["stop_reason"], "node_budget")
                self.assertEqual(stopped, {"reason": "node_budget", "tokens": 19})
                self.assertEqual(completion["selected_candidate_id"], "root/c0/c0/c0/c0/c0/c0")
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
        executor = RunExecutor(params, MockTransport(), lambda *_: None, managed_parameters={})
        receipt = {"job_id": "solver", "status": "accepted"}
        with patch.object(executor.host.peer, "call", return_value={"result": receipt}) as call:
            executor.host.agent_turn("branch", "solve", timeout_ms=executor.operation_timeout_ms(),
                                     idempotency_key="solve")
            self.assertNotIn("timeout_ms", call.call_args.args[1])
            self.assertIsNone(call.call_args.kwargs["timeout"])
            executor.host.agent_turn("branch", "solve", timeout_ms=2_400_000,
                                     idempotency_key="long-solve")
            self.assertEqual(call.call_args.args[1]["timeout_ms"], 2_400_000)

    def test_retest_disqualifies_interrupted_deliverable(self):
        with tempfile.TemporaryDirectory() as tmp:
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
            params = _params()
            params["search"].update(max_iters=1, branching=1)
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

    def _run_with_fork_rejections(self, rejected, *, max_concurrent=3):
        fork_started = threading.Barrier(3) if max_concurrent > 1 else None
        first_rejection = threading.Event()
        first_node = "root/c1" if fork_started is not None else "root/c0"
        events, released = [], []

        def emit(method, data):
            events.append((method, data))
            if '"stage": "fork_failed"' in data.get("summary", ""):
                first_rejection.set()

        def host_call(method, params, *, timeout):
            if method == "host.release":
                released.append(params["branch_id"])
                return result("host", {"released": True}, method=method)
            self.assertEqual(method, "host.fork")
            node_id = params["idempotency_key"].split(":")[1]
            if fork_started is not None:
                fork_started.wait(5)
            if node_id in rejected:
                if node_id != first_node:
                    self.assertTrue(first_rejection.wait(5))
                return error("host", -32603, f"creation rejected for {node_id}")
            return result("host", {"branch_id": node_id}, method=method)

        def expand(executor, parent, child, host):
            self.assertTrue(first_rejection.wait(5))
            return Expansion(float(child.node_id.endswith("2")), "checked", state_id=child.node_id)

        params = _params()
        params["search"]["max_iters"] = 0
        strategy = SimpleNamespace(prepare=lambda _: None, _author_init=lambda _: None,
                                   oracle_ready=threading.Event(), expand=expand)
        run = RunExecutor(params, MockTransport(), emit, strategy=strategy,
                          managed_parameters={"max_concurrent": max_concurrent})
        with patch.object(run.host.peer, "call", side_effect=host_call):
            run.run()
        failed = {node.node_id for node in run.coordinator.root.children if node.failed}
        self.assertEqual(failed, rejected)
        self.assertCountEqual(released, {"root/c0", "root/c1", "root/c2"} - rejected)
        return events

    def test_rejected_search_fork_keeps_evaluated_siblings(self):
        events = self._run_with_fork_rejections({"root/c1"})
        prefix = "mcts.event.v1 "
        search_events = [json.loads(data["summary"].removeprefix(prefix))
                         for _, data in events if data.get("summary", "").startswith(prefix)]
        scored = [event["payload"]["node_id"] for event in search_events if event["type"] == "score"]
        self.assertCountEqual(scored, ["root/c0", "root/c2"])
        terminal, payload = events[-1]
        self.assertEqual(terminal, "plugin.completed")
        self.assertEqual(payload["result"]["selected_candidate_id"], "root/c2")
        self.assertIn(
            "Failed node root/c1: host RPC host.fork failed: -32603 creation rejected for root/c1",
            payload["result"]["limitations"],
        )

    def test_all_search_forks_rejected_report_first_failure(self):
        for concurrency, first_node in ((3, "root/c1"), (1, "root/c0")):
            with self.subTest(concurrency=concurrency):
                events = self._run_with_fork_rejections(
                    {"root/c0", "root/c1", "root/c2"}, max_concurrent=concurrency,
                )
                terminal, payload = events[-1]
                self.assertEqual(terminal, "plugin.failed")
                self.assertEqual(payload["failure"]["code"], "NoCandidates")
                self.assertEqual(
                    payload["failure"]["message"],
                    f"No evaluated candidates. First failed node {first_node}: "
                    f"host RPC host.fork failed: -32603 creation rejected for {first_node}",
                )

    def test_all_failed_solver_turns_report_first_observed_reason_only(self):
        first_failure = threading.Event()
        entered = threading.Barrier(3)
        events = []

        def emit(method, payload):
            events.append((method, payload))
            if '"name": "turn_failed"' in payload.get("summary", ""):
                first_failure.set()

        def expand(executor, parent, child, host):
            child.stage = "solving"
            entered.wait(5)
            if child.node_id != "root/c2":
                self.assertTrue(first_failure.wait(5))
            raise HostJobFailed({"failure": {"code": "model", "message": f"{child.node_id} rejected\nprovider detail"}})

        params = _params()
        params["search"]["max_iters"] = 0
        strategy = SimpleNamespace(prepare=lambda _: None, _author_init=lambda _: None,
                                   oracle_ready=threading.Event(), expand=expand)
        run = RunExecutor(params, MockTransport(), emit, strategy=strategy, managed_parameters={})
        run.host = ScriptedHost()
        run.run()

        self.assertEqual(events[-1][0], "plugin.failed")
        self.assertEqual(events[-1][1]["failure"], {
            "code": "NoCandidates",
            "message": "No evaluated candidates. First failed node root/c2: root/c2 rejected",
        })
        self.assertEqual({node.node_id for node in run.coordinator.root.children if node.failed},
                         {"root/c0", "root/c1", "root/c2"})
        self.assertNotIn("plugin.completed", [method for method, _ in events])

    def test_busy_solver_release_keeps_sibling_or_preserves_original_failure(self):
        busy = ProtocolError("host RPC host.release failed: -32009 BranchBusy: unresolved job")
        original = HostJobFailed({"failure": {"code": "operation_result_unknown", "message": "Solver cleanup unknown"}})

        cases = ((True, None), (False, None), (True, busy),
                 (True, ProtocolError("host RPC host.release failed: -32603 rejected")))
        for turn_failed, retry_result in cases:
            with self.subTest(turn_failed=turn_failed, retry_result=retry_result):
                events, attempts, finished = [], [], threading.Event()

                class Host(ScriptedHost):
                    def __init__(self):
                        super().__init__()
                        self.jobs = _RunJobs()

                    def release(self, branch_id, *, timeout_ms, idempotency_key):
                        if ":root/c0:release" in idempotency_key:
                            attempts.append((idempotency_key, timeout_ms))
                            if len(attempts) == 1:
                                raise busy
                            if retry_result is not None:
                                raise retry_result
                        super().release(branch_id, timeout_ms=timeout_ms, idempotency_key=idempotency_key)
                        if ":root/c1:release" in idempotency_key:
                            finished.set()

                def expand(executor, parent, child, host):
                    child.stage = "solving"
                    if child.node_id == "root/c0":
                        self.assertTrue(finished.wait(5))
                        if turn_failed:
                            raise original
                        return Expansion(1.0, "discarded", state_id=child.node_id)
                    if retry_result is not None:
                        receipt = host.agent_turn(child.branch_id, "solve", timeout_ms=None,
                                                  idempotency_key="sibling-turn")
                        host.jobs[receipt["job_id"]]["status"] = "running"
                        finished.set()
                        executor.wait_job(receipt)
                        self.fail("in-flight sibling was not cancelled")
                    return Expansion(1.0, "checked", state_id=child.node_id)

                params = _params()
                params["search"].update(max_iters=0, branching=2)
                params["granted_capabilities"].append("cancel_job")
                strategy = SimpleNamespace(prepare=lambda _: None, _author_init=lambda _: None,
                                           oracle_ready=threading.Event(), expand=expand)
                run = RunExecutor(params, MockTransport(), lambda m, d: events.append((m, d)),
                                  strategy=strategy, managed_parameters={"max_concurrent": 2})
                run.host = Host()
                with patch.dict(os.environ, {"XGOVERNOR_HOST_OPERATION_TIMEOUT_MS": "1500"}), \
                     patch("xgovernor_mcts.engine.mcts_coordinator.SystemClock", return_value=FakeClock()):
                    run.run()
                self.assertEqual(len(attempts), 2)
                self.assertNotEqual(attempts[0][0], attempts[1][0])
                self.assertEqual([timeout for _, timeout in attempts], [1500, 500])
                terminal, payload = events[-1]
                if retry_result is None:
                    self.assertEqual(terminal, "plugin.completed")
                    self.assertEqual(payload["result"]["selected_candidate_id"], "root/c1")
                    self.assertEqual([node.node_id for node in run.coordinator.root.children if node.failed],
                                     ["root/c0"])
                    scored = [json.loads(data["summary"].removeprefix("mcts.event.v1 "))["payload"]["node_id"]
                              for _, data in events if '"type": "score"' in data.get("summary", "")]
                    self.assertEqual(scored, ["root/c1"])
                    self.assertEqual(run.host.branches, {"branch-root"})
                else:
                    self.assertEqual(terminal, "plugin.failed")
                    self.assertIsNotNone(run.coordinator.first_error)
                    self.assertEqual(payload["failure"], {"code": "HostJobFailed", "message": str(original)})
                    self.assertEqual(sum(method == "cancel_job" for method, _ in run.host.calls), 1)
                summaries = "\n".join(data.get("summary", "") for _, data in events[:-1])
                self.assertIn("release busy", summaries)
                self.assertIn("release confirmed" if retry_result is None else "release unconfirmed", summaries)

    def test_initial_author_failure_cancels_running_solvers(self):
        author_started = threading.Event()
        solvers_started = threading.Event()
        solver_jobs = []
        author_jobs = []
        jobs_lock = threading.Lock()

        class Host(_RunMockHost):
            def agent_turn(self, *args, **kwargs):
                receipt = super().agent_turn(*args, **kwargs)
                job_id = receipt["job_id"]
                self.jobs[job_id].update(status="running", usage={})
                with jobs_lock:
                    if kwargs["profile"] == "author-init":
                        author_jobs.append(job_id)
                        author_started.set()
                    else:
                        solver_jobs.append(job_id)
                        if len(solver_jobs) == 2:
                            solvers_started.set()
                return receipt

        with tempfile.TemporaryDirectory() as tmp:
            events = []
            strategy = BenchmarkStrategy(Task(Path(tmp) / "tests.py"))
            params = _params()
            params["granted_capabilities"].append("cancel_job")
            run = RunExecutor(params, None, lambda m, d: events.append((m, d)), strategy=strategy,
                              managed_parameters={"max_concurrent": 2})
            host = run.host = Host()
            run.thread.start()
            try:
                self.assertTrue(author_started.wait(2))
                self.assertTrue(solvers_started.wait(2))
                host.jobs[author_jobs[0]].update(
                    status="failed", failure={"code": "upstream", "message": "HTTP 502\nupstream detail"},
                )
                run.thread.join(2)
                self.assertFalse(run.thread.is_alive())
            finally:
                if run.thread.is_alive():
                    run.cancel("test cleanup")
                    run.thread.join(2)
            self.assertEqual(len(solver_jobs), 2)
            cancelled = [data["job_id"] for method, data in host.calls if method == "cancel_job"]
            self.assertCountEqual(cancelled, solver_jobs)
            self.assertEqual(host.branches, {"branch-root"})
            terminal, data = events[-1]
            self.assertEqual(terminal, "plugin.failed")
            self.assertEqual(data["failure"]["message"], "Initial Author failed: HTTP 502")

    def test_candidate_rpc_rejection_keeps_scored_siblings(self):
        class Host(_RunMockHost):
            def __init__(self, method, rejected_key):
                super().__init__()
                self.method = method
                self.rejected_key = rejected_key
                self.forks = {}

            def _call(self, capability, **params):
                if capability == self.method and params.get("idempotency_key") == self.rejected_key:
                    raise ProtocolError(f"host RPC host.{capability} failed: -32603 rejected operation")
                super()._call(capability, **params)

            def agent_turn(self, *args, **kwargs):
                receipt = super().agent_turn(*args, **kwargs)
                self.stub.wait_job(receipt)
                return receipt

            def fork(self, *args, **kwargs):
                branch = super().fork(*args, **kwargs)
                self.forks[branch["branch_id"]] = kwargs["idempotency_key"]
                return branch

            def exec(self, *args, **kwargs):
                receipt = super().exec(*args, **kwargs)
                if self.method == "exec_job" and kwargs["idempotency_key"] == self.rejected_key:
                    self.jobs[receipt["job_id"]].update(
                        status="failed", failure={"code": "execution", "message": "rejected operation"},
                    )
                return receipt

        def score(host, branch, *args, wait_job):
            wait_job(host.exec(branch, ["score"], cwd="/", timeout_ms=None,
                               idempotency_key=f"{host.forks[branch]}:exec"))
            return 1.0, "checked"

        cases = (
            ("agent_turn", "root/c0:solve", "solving"),
            ("snapshot", "root/c0:solution", "snapshotting"),
            ("fork", "root/c0:score-fork", "scoring"),
            ("exec", "root/c0:score-fork:exec", "scoring"),
            ("exec_job", "root/c0:score-fork:exec", "scoring"),
            ("file_write", "root/c0/c0:oracle-v0", "preparing"),
        )
        for method, key, stage in cases:
            with self.subTest(method=method), tempfile.TemporaryDirectory() as tmp:
                events = []
                params = _params()
                params["search"].update(max_iters=int(method == "file_write"), branching=2)
                strategy = BenchmarkStrategy(Task(Path(tmp) / "tests.py"), score)
                run = RunExecutor(params, None, lambda m, d: events.append((m, d)), strategy=strategy,
                                  managed_parameters={"max_concurrent": 1})
                host = run.host = Host(method, f"{params['run_id']}:{key}")
                with patch("xgovernor_mcts.engine.executor.select_node", side_effect=lambda root, task, fallback, **kw: fallback):
                    run.run()
                self.assertEqual(events[-1][0], "plugin.completed")
                self.assertEqual(host.branches, {"branch-root"})
                prefix = "mcts.event.v1 "
                failures = [json.loads(data["summary"].removeprefix(prefix))["payload"]["data"]
                            for _, data in events if '"failed_stage"' in data.get("summary", "")]
                self.assertEqual([(failure["stage"], failure["failed_stage"]) for failure in failures],
                                 [("failed", stage)])
                self.assertIn("rejected operation", failures[0]["reason"])
                if method == "exec_job":
                    self.assertFalse(any('"name": "turn_failed"' in data.get("summary", "")
                                         for _, data in events))

    def test_malformed_receipt_aborts_search_and_cancels_inflight_solver(self):
        solver_started = threading.Event()
        author_started = threading.Event()
        solver_jobs = []
        author_jobs = []

        class Host(_RunMockHost):
            def agent_turn(self, *args, **kwargs):
                if kwargs["idempotency_key"].endswith("root/c0:solve"):
                    if not solver_started.wait(3):
                        raise AssertionError("sibling Solver did not start")
                    if not author_started.wait(3):
                        raise AssertionError("Author did not start")
                    raise ProtocolError("invalid Solver receipt")
                receipt = super().agent_turn(*args, **kwargs)
                job_id = receipt["job_id"]
                self.jobs[job_id].update(status="running", usage={})
                if kwargs["profile"] == "solver-init":
                    solver_jobs.append(job_id)
                    solver_started.set()
                else:
                    author_jobs.append(job_id)
                    author_started.set()
                return receipt

        with tempfile.TemporaryDirectory() as tmp:
            events = []
            params = _params()
            params["granted_capabilities"].append("cancel_job")
            strategy = BenchmarkStrategy(Task(Path(tmp) / "tests.py"))
            run = RunExecutor(params, None, lambda m, d: events.append((m, d)), strategy=strategy,
                              managed_parameters={"max_concurrent": 2})
            host = run.host = Host()
            run.thread.start()
            try:
                run.thread.join(5)
                self.assertFalse(run.thread.is_alive())
            finally:
                if run.thread.is_alive():
                    run.cancel("test cleanup")
                    run.thread.join(3)
            terminal, payload = events[-1]
            self.assertEqual((terminal, payload["failure"]["message"]), ("plugin.failed", "invalid Solver receipt"))
            cancelled = [data["job_id"] for method, data in host.calls if method == "cancel_job"]
            self.assertCountEqual(cancelled, solver_jobs + author_jobs)
            self.assertEqual(len(cancelled), 2)
            self.assertFalse(any(data.get("idempotency_key", "").endswith("root/c2:fork") for _, data in host.calls))
            self.assertEqual(host.branches, {"branch-root"})

    def test_failed_solver_or_author_revision_keeps_candidates(self):
        class Host(_RunMockHost):
            def __init__(self, failed_profile):
                super().__init__()
                self.failed_profile = failed_profile
                self.failed = False
                self.revision_forks = []

            def fork(self, parent_state_id, *, idempotency_key, **kwargs):
                if idempotency_key.startswith("author-revision:"):
                    self.revision_forks.append(idempotency_key)
                    if self.failed:
                        raise ProtocolError("host RPC host.fork failed: -32603 fork rejected\nmore details")
                return super().fork(parent_state_id, idempotency_key=idempotency_key, **kwargs)

            def agent_turn(self, *args, **kwargs):
                receipt = super().agent_turn(*args, **kwargs)
                profile = kwargs.get("profile")
                job = self.jobs[receipt["job_id"]]
                if profile == self.failed_profile and not self.failed:
                    self.failed = True
                    job.update(status="failed", failure={"code": "timeout", "message": "turn timed out\nmore details"},
                               partial_output="unfinished", usage={"total_tokens": 1})
                else:
                    self.stub.wait_job(receipt)
                    if self.failed_profile == "author-step" and len(self.revision_forks) < 2 and profile == "solver-init":
                        job["output"] += "<query>check boundary cases</query>"
                return receipt

        for profile, concurrency in (("solver-init", 2), ("author-step", 1)):
            with self.subTest(profile=profile), tempfile.TemporaryDirectory() as tmp:
                events, finished, scored = [], [], []

                def score(*args, **kwargs):
                    scored.append(strategy.oracle_version)
                    return 1.0, "checked"

                strategy = BenchmarkStrategy(Task(Path(tmp) / "tests.py"), score)
                params = _params()
                params["search"].update(max_iters=0, branching=3 if profile == "author-step" else 2)
                run = RunExecutor(params, None, lambda m, d: events.append((m, d)), strategy=strategy,
                                  managed_parameters={"max_concurrent": concurrency})
                run.host = Host(profile)
                with patch.dict(os.environ, {"XIAOO_MCTS_MEMORY_POOL": "0"}), \
                     patch("xgovernor_mcts.engine.executor.select_node", side_effect=lambda root, task, fallback, **kw: finished.append("select") or fallback), \
                     patch.object(run, "_official_target", return_value=None), \
                     patch.object(run, "_export_final_artifact", side_effect=AssertionError("managed artifact export")), \
                     patch.object(run, "_export_final_files", side_effect=AssertionError("managed file export")), \
                     patch.object(run, "_run_official", side_effect=lambda node: finished.append("official") or (True, "report")), \
                     patch.object(run, "_write_search_trace"):
                    run.run()
                validator = event_validator.load_validator()
                structured = [json.loads(data["summary"].removeprefix("mcts.event.v1 "))
                              for _, data in events
                              if data.get("summary", "").startswith("mcts.event.v1 ")]
                for event in structured:
                    validator.validate(event)
                self.assertEqual(events[-1][0], "plugin.completed")
                result = events[-1][1]["result"]
                self.assertEqual(len(result["candidates"]), 1)
                self.assertEqual(finished, ["select", "official"])
                failed_nodes = [event["payload"]["role"] for event in structured
                                if event["type"] == "node" and event["payload"]["status"] == "failed"]
                if profile == "solver-init":
                    self.assertEqual(failed_nodes, ["solver"])
                    self.assertTrue(any(event["payload"]["data"].get("partial_output") == "unfinished"
                                        for event in structured if event["payload"].get("name") == "turn_failed"))
                    self.assertEqual(scored, [0])
                else:
                    failed_rounds = [event["payload"]["data"] for event in structured
                                     if event["payload"].get("name") == "author_round"
                                     and event["payload"]["data"]["phase"] == "failed"]
                    self.assertEqual([(r["round"], r["revision"], r["reason"]) for r in failed_rounds], [
                        (1, 0, "turn timed out"), (2, 0, "host RPC host.fork failed: -32603 fork rejected"),
                    ])
                    self.assertEqual(failed_nodes, [])
                    self.assertEqual(len(set(run.host.revision_forks)), 2)
                    self.assertEqual(scored, [0, 0, 0])
