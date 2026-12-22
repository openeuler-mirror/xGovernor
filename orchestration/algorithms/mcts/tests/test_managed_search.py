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

import jsonschema

from xgovernor_mcts.bridge import managed
from xgovernor_mcts.bridge.event_validator import load_validator
from xgovernor_mcts.engine.executor import BenchmarkStrategy, RunExecutor
from xgovernor_algorithm_common.engine.strategy import HostJobFailed
from xgovernor_mcts.engine.mcts_coordinator import Expansion, ExpansionStopped
from test_memory_integration import _dedup_complete, _query
from test_plugin_safety_gates import _params
from test_benchmark_strategy import ExecutorStub, ScriptedHost, Task
from xgovernor_sdk.protocol import ProtocolError, error, notification, request, result
from xgovernor_sdk.rpc_transport import MockTransport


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

    def test_unknown_role_fails_at_start(self):
        events = {}
        roles = {"solver-init": {"model": "a"}, "typo": {"model": "b"}}
        RunExecutor(_params(), MockTransport(), events.__setitem__, strategy=SimpleNamespace(),
                    managed_parameters={"task": {"mode": "generic"}, "roles": roles}).run()
        failure = events["plugin.failed"]["failure"]
        self.assertEqual(failure["code"], "LaunchSpecError")
        self.assertIn("typo", failure["message"])

    def test_managed_search_continues_after_partial_usage(self):
        completion, turns, stopped = self._run_managed_search()
        self.assertEqual((completion["stop_reason"], turns), ("node_budget", 6))
        self.assertEqual(stopped["reason"], "node_budget")

    def test_selection_limit_only_restricts_review_material(self):
        for options, excluded in (({}, 0), ({"selection_max_candidates": 3}, 9)):
            with self.subTest(options=options):
                result, turns, _ = self._run_managed_search(max_iters=3, branching=3, **options)
                self.assertEqual(turns, 12)
                self.assertEqual(len(result["limitations"]), excluded)
                self.assertEqual(result["selected_candidate_id"], "root/c0")

    def test_early_stop_returns_selected_artifact_and_reports_saved_budget(self):
        for concurrency in (1, 3):
            with self.subTest(max_concurrent=concurrency):
                completion, turns, stopped = self._run_managed_search(
                    early_stop=True, branching=2, max_iters=2, max_concurrent=concurrency,
                    scheduling_policy="batch",
                )
                self.assertEqual((completion["stop_reason"], turns), ("early_stop_satisfied", 4))
                self.assertEqual(stopped["reason"], "early_stop_satisfied")
                parent, *children = stopped["consecutive_nodes"]
                self.assertIn(parent, ("root/c0", "root/c1"))
                self.assertCountEqual(children, [f"{parent}/c0", f"{parent}/c1"])
                self.assertEqual(stopped["oracle_version"], 0)
                self.assertEqual(stopped["patience"], 3)
                self.assertEqual(stopped["expansion_count"], 2)
                self.assertEqual(stopped["remaining_expansions"], 1)

    def test_early_stop_does_not_count_a_chain_as_two_direct_children(self):
        completion, turns, stopped = self._run_managed_search(early_stop=True)
        self.assertEqual((completion["stop_reason"], turns), ("node_budget", 6))
        self.assertNotIn("consecutive_nodes", stopped)

    def test_pipeline_cancels_only_uncommitted_solver_and_score_jobs(self):
        # Delay the winning pair until both jobs on the other branch are live.
        jobs, branches, events = {}, {}, []
        active = threading.Event()
        cancelled = threading.Event()
        requests = set()

        class Host(_RunMockHost):
            def hold(self, kind, receipt):
                job = self.jobs[receipt["job_id"]]
                job.update(status="running", output="<query>discard me</query>")
                jobs[kind] = receipt["job_id"]
                if len(jobs) == 2:
                    active.set()

            def fork(self, state, **kwargs):
                branch = super().fork(state, **kwargs)
                branches[branch["branch_id"]] = kwargs["idempotency_key"].split(":")[1]
                return branch

            def agent_turn(self, branch, text, **kwargs):
                receipt = super().agent_turn(branch, text, **kwargs)
                self.stub.wait_job(receipt)
                if branches[branch] == "root/c1/c0":
                    self.hold("solver", receipt)
                return receipt

            def cancel_job(self, job_id, **kwargs):
                requests.add(job_id)
                if len(requests) == 2:
                    cancelled.set()
                return {"status": "cancelling", "job_id": job_id}

        def score(host, branch, task, oracle, *, wait_job):
            if branches[branch].startswith("root/c0/"):
                self.assertTrue(active.wait(4))
            if branches[branch] == "root/c1/c1":
                receipt = host.exec(branch, ["verify"], cwd=".", timeout_ms=None, idempotency_key="score")
                host.hold("score", receipt)
                wait_job(receipt)
            return 1.0, "pass"

        with tempfile.TemporaryDirectory() as tmp:
            params = _params()
            params["granted_capabilities"].append("cancel_job")
            strategy = BenchmarkStrategy(Task(Path(tmp) / "tests.py"), score)
            run = RunExecutor(params, None, lambda m, d: events.append((m, d)), strategy=strategy,
                              managed_parameters={"max_iters": 2, "branching": 2, "max_concurrent": 4, "early_stop": True})
            host = run.host = Host()
            with patch("xgovernor_algorithm_common.engine.executor.select_node", side_effect=lambda r, t, f, **kw: f) as selector, \
                 patch.object(strategy, "ingest_memory", wraps=strategy.ingest_memory) as ingest:
                run.thread.start()
                try:
                    self.assertTrue(cancelled.wait(6), events[-3:])
                    self.assertEqual(requests, set(jobs.values()))
                    self.assertFalse(selector.called)
                    for job_id in requests:
                        self.assertIn(host.jobs[job_id]["branch_id"], host.branches)
                    host.jobs[jobs["solver"]].update(status="failed", failure={"message": "cancelled"})
                    host.jobs[jobs["score"]].update(status="completed")
                    run.thread.join(5)
                    self.assertFalse(run.thread.is_alive())
                finally:
                    if run.thread.is_alive():
                        run.cancel("cleanup")
                        run.thread.join(5)
                self.assertFalse(ingest.called)
                self.assertEqual(selector.call_count, 1)
                self.assertEqual(host.branches, {"branch-root"})
                self.assertEqual(events[-1][0], "plugin.completed", events[-1])
                self.assertEqual(run.coordinator.root.visits, 4)
                self.assertEqual(run.coordinator.early_stop_nodes[0], "root/c0")
                validator = load_validator()
                extensions = []
                for method, data in events:
                    if event := data.get("event"):
                        validator.validate(event)
                        extensions.append(event["payload"])
                stopped, = [p["data"] for p in extensions if p.get("name") == "search_stopped"]
                self.assertEqual(stopped["reason"], "early_stop_satisfied")
                self.assertEqual(stopped["remaining_expansions"], 0)
                self.assertEqual(stopped["expansion_count"], 3)
                self.assertEqual([p["data"]["action"] for p in extensions
                                  if p.get("name") == "scheduler"][-2:], ["early_stop", "drained"])

    def test_stop_waits_for_natural_completion_if_cancel_is_unavailable(self):
        for granted in (True, False):
            with self.subTest(granted=granted):
                params = _params()
                if granted:
                    params["granted_capabilities"].append("cancel_job")
                run = RunExecutor(params, None, lambda *_: None, managed_parameters={})
                stop = threading.Event()
                stop.set()
                run.coordinator = SimpleNamespace(solver_stop=stop, first_error=None)
                host = run.host = _RunMockHost()
                host.jobs["slow"] = {"status": "running", "usage": {"total_tokens": 17}}
                original = host.jobs.get
                polls = 0

                def get(*args):
                    nonlocal polls
                    polls += 1
                    if polls == 4:
                        host.jobs["slow"]["status"] = "completed"
                    return original(*args)

                with patch.object(host.jobs, "get", side_effect=get), \
                     patch.object(host, "cancel_job", side_effect=RuntimeError("rejected")) as cancel, \
                     self.assertRaisesRegex(ExpansionStopped, "early_stop"):
                    run.wait_job({"job_id": "slow"}, solver=SimpleNamespace(node_id="slow"))
                self.assertEqual(cancel.call_count, int(granted))
                self.assertEqual(polls, 4)
                self.assertEqual(run.tokens, 17)

    def _run_managed_search(self, *, max_iters=5, branching=1, **options):
        class BlockingTransport(MockTransport):
            def recv(self, timeout=None):
                with self._condition:
                    self._condition.wait_for(lambda: self._queue or self.closed, timeout)
                    return super().recv(0)

        transport = BlockingTransport()
        params = _params()
        params["granted_capabilities"].append("diff")
        params.update(session_id="s", turn_id="t", goal="repair the answer", content="preserve trailing spaces")
        answer_file = "./answer.py"
        product = "answer = 42\n"
        solver_turns = 0
        stopped = None
        with tempfile.TemporaryDirectory() as directory, chdir(directory), \
             patch.object(managed, "StdioTransport", return_value=transport), \
             patch.dict(os.environ, {"TMPDIR": directory, "XGOVERNOR_TASK_RUNTIME": "runtime.json"}):
            Path("config.json").write_text('{"goal":"[REDACTED]"}')
            Path("runtime.json").write_text(json.dumps({"request": {"config": {"algorithm": {
                "namespace": "mcts", "version": "1", "schema": "urn:xgovernor:mcts:run-config:1",
                "parameters": {"max_iters": max_iters, "branching": branching, "max_concurrent": 1,
                               **options,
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
                author_branch = None
                released = []
                checker_branches = set()
                solver_branches = set()
                while time.monotonic() < deadline:
                    message = transport.take_sent(.02)
                    if message is None:
                        time.sleep(.002)
                        continue
                    if "method" not in message:
                        continue
                    method = message["method"]
                    payload = message["params"]
                    if method == "plugin.failed":
                        self.fail(payload["failure"])
                    if method == "plugin.progress" and "event" in payload:
                        event = payload["event"]
                        detail = event["payload"]
                        if detail.get("name") == "node_stage" and detail["data"]["stage"] == "pending_score":
                            self.assertEqual(payload["candidate"], {
                                "candidate_id": detail["data"]["node_id"],
                                "state_ref": detail["data"]["state_ref"], "status": "pending",
                            })
                        if detail.get("name") == "evaluation" and detail["data"]["purpose"] == "solver":
                            self.assertEqual(payload["candidate"]["status"], "scored")
                        if event["payload"].get("name") == "search_stopped":
                            schema = managed.SCHEMA_PATH.with_name("events-v1.schema.json")
                            jsonschema.validate(event, json.loads(schema.read_text()))
                            stopped = event["payload"]["data"]
                    if method == "plugin.completed":
                        self.assertEqual(released.count(author_branch), 1)
                        completion = payload["result"]
                        break
                    if not method.startswith("host."):
                        continue
                    if method == "host.agent_turn" and payload["idempotency_key"].startswith("selector:"):
                        self.assertIsNotNone(author_branch)
                        self.assertEqual(payload["branch_id"], author_branch)
                        self.assertNotIn(author_branch, released)
                        prompt = payload["input"]
                        self.assertEqual(prompt.count("You are the final submission reviewer"), 1)
                        self.assertEqual(prompt.count("SELECTED: candidate_XX"), 1)
                        if payload["idempotency_key"].startswith("selector:turn:"):
                            limit = options.get("selection_max_candidates", solver_turns)
                            self.assertEqual(prompt.count("diff --git a/answer.py b/answer.py"),
                                             min(limit, solver_turns))
                            self.assertNotIn(".xgovernor/verify.sh", prompt)
                            self.assertNotIn("### ./", prompt)
                    if method == "host.agent_turn" and payload["idempotency_key"].endswith(":author:init"):
                        author_branch = payload["branch_id"]
                    if method == "host.release":
                        released.append(payload["branch_id"])
                    serial += 1
                    outcome = {}
                    if method == "host.fork":
                        response = {"branch_id": f"branch-{serial}"}
                    elif method == "host.snapshot":
                        response = {"state_id": f"state-{serial}", "expires_at": "2099-01-01T00:00:00Z"}
                    elif method == "host.release":
                        response = {"released": True}
                    elif method == "host.diff":
                        response = {"content": (
                            "diff --git a/answer.py b/answer.py\n"
                            "--- a/answer.py\n+++ b/answer.py\n@@ -1 +1 @@\n"
                            f"-answer = 0\n+answer = {serial}\n"
                            "diff --git a/.xgovernor/verify.sh b/.xgovernor/verify.sh\n"
                            "new file mode 100755\n--- /dev/null\n+++ b/.xgovernor/verify.sh\n"
                            "@@ -0,0 +1 @@\n+echo PASS\n"
                        )}
                    elif method == "host.file_read":
                        data = product if payload["path"] == answer_file else "#!/bin/sh\necho PASS\n"
                        response = {"content_base64": base64.b64encode(data.encode()).decode()}
                    elif method == "host.file_write":
                        if payload["path"].endswith(".xgovernor/verify.sh"):
                            checker_branches.add(payload["branch_id"])
                            self.assertNotIn(payload["branch_id"], solver_branches)
                        response = {"written_bytes": len(base64.b64decode(payload["content_base64"]))}
                    elif method in {"host.agent_turn", "host.exec"}:
                        output, usage = "", {}
                        if payload["idempotency_key"].startswith("selector:repair:"):
                            output = "SELECTED: candidate_01"
                        if method == "host.agent_turn":
                            if payload["idempotency_key"].endswith(":author:init"):
                                prompt = payload["input"]
                                self.assertTrue(prompt.startswith("You are the verification author for a generic code task."))
                                self.assertEqual(prompt.count("Repository: ."), 1)
                                self.assertIn("Run the verification script once to validate its mechanism.", prompt)
                                self.assertIn("Do not implement or simulate the expected product solution", prompt)
                                self.assertIn("FAIL <name> <diagnostic>", prompt)
                                self.assertIn("Redact credentials and secrets", prompt)
                                spec, = [json.loads(line) for line in prompt.splitlines() if line.startswith("{")]
                                self.assertEqual(spec["acceptance_requirements"],
                                                 "repair the answer\n\nmatch token=old\n\npreserve trailing spaces")
                            if payload["idempotency_key"].endswith(":solve"):
                                solver_branches.add(payload["branch_id"])
                                self.assertNotIn(payload["branch_id"], checker_branches)
                                solver_turns += 1
                                if payload["idempotency_key"].count("/c") == 1:
                                    self.assertEqual(payload["input"], (
                                        "Repository: .\n\n"
                                        "Task: finish requirement below. Keep debug logs, scratch tests, "
                                        "and other temporary files outside the repository.\n"
                                        ' Create a private directory with `mktemp -d "${TMPDIR:-/tmp}/mcts-solver.XXXXXX"`\n'
                                        " and remove it when finished. Before returning, clean up temporary files your\n"
                                        " tools created in the repository so the snapshot contains only product changes.\n\n"
                                        "repair the answer\n\nmatch token=old\n\npreserve trailing spaces\n\n"
                                        "Work inside the repository with the tools available to you."
                                    ))
                                else:
                                    prompt = payload["input"]
                                    self.assertEqual(payload["profile"], "solver-step")
                                    self.assertTrue(prompt.startswith(
                                        "Continue the previous attempt based on the verification results below."
                                    ))
                                    self.assertIn("score=1.0\n\nPASS checked", prompt)
                                    self.assertIn("Fix the product code if necessary.", prompt)
                                    self.assertIn("If you identify a checker defect, report it to the Author using <query>.", prompt)
                                    self.assertTrue(prompt.endswith("Keep the original task requirements."))
                                    self.assertNotIn(params["goal"], prompt)
                            usage = (
                                {"observed_total_tokens": 1}
                                if payload["idempotency_key"].endswith(":solve") and solver_turns == 2
                                else {"total_tokens": 3}
                            )
                        else:
                            if payload["idempotency_key"].startswith("generic-test:"):
                                self.assertIn(payload["branch_id"], checker_branches)
                                self.assertNotEqual(payload["branch_id"], author_branch)
                            listing = payload["idempotency_key"].startswith(
                                ("artifact:list:", "artifact-files:list:")
                            )
                            output = base64.b64encode(b"answer.py\0").decode() if listing else "PASS checked"
                            outcome["exit_code"] = 0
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
                self.assertIsNotNone(completion["selected_candidate_id"])
                self.assertTrue(completion["apply_plan"]["state_id"])
                transport.inject(request("shutdown", "plugin.shutdown", {"plugin_id": "mcts", "grace_period_ms": 0}))
                server.join(timeout=2)
            finally:
                transport.close()
                server.join(timeout=2)
            return completion, solver_turns, stopped

    def _run_with_fork_rejections(self, rejected, *, max_concurrent=3):
        fork_started = threading.Barrier(3) if max_concurrent > 1 else None
        first_rejection = threading.Event()
        first_node = "root/c1" if fork_started is not None else "root/c0"
        events, released = [], []

        def emit(method, data):
            events.append((method, data))
            if data.get("event", {}).get("payload", {}).get("data", {}).get("stage") == "fork_failed":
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
        strategy = SimpleNamespace(prepare=lambda _: None, _author_init=lambda _: None,
                                   oracle_ready=threading.Event(), expand=expand)
        run = RunExecutor(params, MockTransport(), emit, strategy=strategy,
                          managed_parameters={"max_iters": 0, "max_concurrent": max_concurrent})
        with patch.object(run.host.peer, "call", side_effect=host_call):
            run.run()
        failed = {node.node_id for node in run.coordinator.root.children if node.failed}
        self.assertEqual(failed, rejected)
        self.assertCountEqual(released, {"root/c0", "root/c1", "root/c2"} - rejected)
        return events

    def test_all_failed_solver_turns_report_first_observed_reason_only(self):
        first_failure = threading.Event()
        entered = threading.Barrier(3)
        events = []

        def emit(method, payload):
            events.append((method, payload))
            if payload.get("event", {}).get("payload", {}).get("name") == "turn_failed":
                first_failure.set()

        def expand(executor, parent, child, host):
            child.stage = "solving"
            entered.wait(5)
            if child.node_id != "root/c2":
                self.assertTrue(first_failure.wait(5))
            raise HostJobFailed({"failure": {"code": "model", "message": f"{child.node_id} rejected\nprovider detail"}})

        params = _params()
        strategy = SimpleNamespace(prepare=lambda _: None, _author_init=lambda _: None,
                                   oracle_ready=threading.Event(), expand=expand)
        run = RunExecutor(params, MockTransport(), emit, strategy=strategy, managed_parameters={"max_iters": 0})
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
            self.assertIn("HTTP 502", data["failure"]["message"])

    def test_final_revision_finishes_before_selection(self):
        self._run_with_pending_memory("author-step")

    def test_final_merge_releases_without_starting_a_revision(self):
        self._run_with_pending_memory("memory-merge")

    def test_cancel_during_final_revision(self):
        self._run_with_pending_memory("author-step", cancel=True)

    def _run_with_pending_memory(self, profile, *, cancel=False):
        started = threading.Event()
        events = []

        class Host(_RunMockHost):
            def agent_turn(self, branch_id, text, **kwargs):
                receipt = super().agent_turn(branch_id, text, **kwargs)
                job = self.stub.wait_job(receipt)
                if kwargs["profile"] == "solver-init":
                    job["output"] = _query("test_bug")
                elif kwargs["profile"] == "memory-merge":
                    job["output"] = _dedup_complete([{"content": text}])
                if kwargs["profile"] == profile:
                    job["status"] = "running"
                    self.pending = job
                    started.set()
                return receipt

        with tempfile.TemporaryDirectory() as tmp:
            params = _params()
            strategy = BenchmarkStrategy(Task(Path(tmp) / "tests.py"), lambda *a, **kw: (1.0, "checked"))
            run = RunExecutor(params, None, lambda m, d: events.append(m), strategy=strategy,
                              managed_parameters={"max_iters": 0, "branching": 1})
            host = run.host = Host()
            # Keep the final batch open until the background job is running.
            record = run.record_completed

            def wait_for_background(*args):
                record(*args)
                self.assertTrue(started.wait(5))

            run.record_completed = wait_for_background

            def select(root, task, fallback, **kwargs):
                author = next(data["branch_id"] for _, data in host.calls if data.get("profile") == "author-init")
                self.assertEqual(kwargs["selector_branch_id"], author)
                self.assertEqual(host.branches, {"branch-root", author})
                return fallback

            with patch("xgovernor_algorithm_common.engine.executor.select_node", side_effect=select) as selector:
                run.thread.start()
                try:
                    self.assertTrue(started.wait(5))
                    self.assertTrue(strategy._author_worker._stop.wait(5))
                    self.assertFalse(selector.called)
                    self.assertFalse({"plugin.completed", "plugin.cancelled", "plugin.failed"} & set(events))
                    if cancel:
                        run.cancel("cancel")
                    else:
                        host.pending["status"] = "completed"
                    run.thread.join(5)
                    self.assertFalse(run.thread.is_alive())
                finally:
                    if run.thread.is_alive():
                        run.cancel("test cleanup")
                        run.thread.join(5)
                self.assertEqual(events[-1], "plugin.cancelled" if cancel else "plugin.completed")
                self.assertEqual(selector.call_count, 0 if cancel else 1)
                self.assertEqual(host.branches, {"branch-root"})
                if profile == "memory-merge":
                    self.assertNotIn("author-step", [data.get("profile") for _, data in host.calls])

    def _run_candidate_rejections(self, rejected, *, max_concurrent=1):
        class Host(_RunMockHost):
            def agent_turn(self, *args, **kwargs):
                key = kwargs["idempotency_key"]
                rejection = rejected.get(key.split(":")[1]) if key.endswith(":solve") else None
                if rejection == "host.agent_turn":
                    raise ProtocolError("rejected operation", method="host.agent_turn", code=-32603)
                receipt = super().agent_turn(*args, **kwargs)
                job = self.stub.wait_job(receipt)
                if rejection == "host.diff":
                    job["outcome"] = "model_output_limit"
                return receipt

            def diff(self, *args, **kwargs):
                raise ProtocolError("rejected operation", method="host.diff", code=-32603)

            def snapshot(self, *args, **kwargs):
                key = kwargs["idempotency_key"]
                if key.endswith(":solution") and rejected.get(key.split(":")[1]) == "host.snapshot":
                    raise ProtocolError("state export rejected", method="host.snapshot", code=-32602)
                return super().snapshot(*args, **kwargs)

            def fork(self, *args, **kwargs):
                key = kwargs["idempotency_key"]
                if key.endswith(":score-fork") and rejected.get(key.split(":")[1]) == "host.fork":
                    raise ProtocolError("rejected operation", method="host.fork", code=-32603)
                return super().fork(*args, **kwargs)

        with tempfile.TemporaryDirectory() as directory:
            events = []
            params = _params()
            params["granted_capabilities"].append("diff")
            strategy = BenchmarkStrategy(Task(Path(directory) / "tests.py"), lambda *a, **kw: (1.0, "checked"))
            run = RunExecutor(params, None, lambda m, d: events.append((m, d)), strategy=strategy,
                              managed_parameters={"max_iters": 0, "branching": 2, "max_concurrent": max_concurrent})
            host = run.host = Host()
            with patch("xgovernor_algorithm_common.engine.executor.select_node", side_effect=lambda root, task, fallback, **kw: fallback):
                run.run()
            self.assertEqual(host.branches, {"branch-root"})
            stages = {"host.agent_turn": "solving", "host.fork": "scoring",
                      "host.diff": "pending_score", "host.snapshot": "snapshotting"}
            self.assertEqual(
                {n.node_id: n.stage for n in run.coordinator.root.children if n.failed},
                {node: stages[method] for node, method in rejected.items()},
            )
            return events[-1]

    def test_pipeline_scores_sibling_after_solution_snapshot_rejection(self):
        terminal, payload = self._run_candidate_rejections({"root/c0": "host.snapshot"}, max_concurrent=2)
        self.assertEqual(terminal, "plugin.completed")
        self.assertEqual(payload["result"]["selected_candidate_id"], "root/c1")
        self.assertEqual(payload["result"]["candidates"][0]["score"], 1.0)

    def test_candidate_rpc_rejection_keeps_scored_siblings(self):
        for method, rejected, selected in (
            ("host.agent_turn", "root/c0", "root/c1"),
            ("host.fork", "root/c1", "root/c0"),
            ("host.diff", "root/c1", "root/c0"),
        ):
            with self.subTest(method=method):
                terminal, payload = self._run_candidate_rejections({rejected: method})
                self.assertEqual(terminal, "plugin.completed")
                self.assertEqual(payload["result"]["selected_candidate_id"], selected)

    def test_all_rejected_candidates_report_first_failure(self):
        terminal, payload = self._run_candidate_rejections({"root/c0": "host.diff", "root/c1": "host.fork"})
        self.assertEqual(terminal, "plugin.failed")
        self.assertEqual(payload["failure"]["code"], "NoCandidates")
        self.assertIn("host.diff", payload["failure"]["message"])
