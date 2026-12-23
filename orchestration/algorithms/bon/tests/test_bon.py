"""Run the generic task and real sampling, scoring and selection against controlled host jobs."""
import os
import tempfile
import threading
import unittest
from collections import Counter
from unittest.mock import patch

import jsonschema
from xgovernor_bon.managed import Sampler, normalize_parameters, load_validator
from xgovernor_algorithm_common.engine.strategy import BenchmarkStrategy
from xgovernor_sdk.job_registry import JobState
from xgovernor_sdk.protocol import CAPABILITIES, ProtocolError, RpcErrorCode
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.generic.task import GenericTask


class Host:
    def __init__(self):
        self.jobs = self
        self.results = {}
        self.turns = []
        self.forks = {}
        self.releases = []
        self.errors = {}
        self.scores = {}
        self.pending = threading.Event()
        self.published = threading.Event()
        self.release_gate = threading.Event()
        self.block_author = self.block_release = self.invalid_script = self.duplicate = False
        self.answer = "invalid"
        self.interrupted = False

    def fork(self, state, *, idempotency_key, **kwargs):
        if error := self.errors.pop(idempotency_key, None):
            raise error
        self.forks[idempotency_key] = state
        return {"branch_id": idempotency_key}

    def release(self, branch, **kwargs):
        if branch == "r:root/c0:fork" and self.block_release:
            if not self.release_gate.wait(5):
                raise TimeoutError("release gate")
        self.releases.append(branch)
        if error := self.errors.pop(branch + ":release", None):
            raise error

    def job(self, key, **kwargs):
        self.results[key] = JobState("r", key, status="completed", **kwargs)
        return {"job_id": key}

    def get(self, run, key):
        return self.results[key]

    def agent_turn(self, branch, text, *, profile, idempotency_key, **kwargs):
        self.turns.append((branch, profile, text))
        if profile == "author-init" and self.block_author and not self.pending.wait(5):
            raise TimeoutError("waiting for solutions")
        if profile == "solver-init" and self.errors.get(branch + ":job"):
            self.results[branch] = JobState("r", branch, status="failed", failure={"message": "timeout"})
            return {"job_id": branch}
        output = self.answer if profile == "submission-selector" else "<query>change the oracle</query>"
        return self.job(idempotency_key, output=output,
                        outcome="max_turns" if self.interrupted and profile == "solver-init" else None)

    def file_read(self, *args, **kwargs):
        return b"" if self.invalid_script else b"echo PASS answer\n"

    def file_write(self, *args, **kwargs):
        pass

    def snapshot(self, branch, *, idempotency_key, **kwargs):
        if branch == "r:author:init:fork":
            self.published.set()
        return {"state_id": idempotency_key}

    def exec(self, branch, argv, *, idempotency_key, **kwargs):
        scoring = branch.endswith(":score-fork")
        if scoring and not self.published.is_set():
            raise RuntimeError("premature scoring")
        passed = not scoring or self.scores.get(branch.split(":")[1], False)
        return self.job(idempotency_key, exit_code=int(not passed), output="PASS x" if passed else "FAIL x")

    def diff(self, branch, base, **kwargs):
        value = "same" if self.duplicate else branch
        return f"--- a/file\n+++ b/file\n@@ -1 +1 @@\n-old\n+{value}\n"


class Sampling(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.enterContext(patch.dict(os.environ, TMPDIR=tmp.name))
        self.host = Host()
        self.events = []
        self.two_pending = threading.Event()
        self.last_dispatched = threading.Event()
        self.validator = load_validator()

    def emit(self, method, data):
        if event := data.get("event"):
            self.validator.validate(event)
        self.events.append((method, data))
        if data.get("event", {}).get("payload", {}).get("node_id") == "root/c3":
            self.last_dispatched.set()
        if data.get("candidate", {}).get("status") == "pending" and len(self.pending()) >= 2:
            self.two_pending.set()

    def pending(self):
        return [p["candidate"]["candidate_id"] for _, p in self.events
                if p.get("candidate", {}).get("status") == "pending"]

    def executor(self, n, width=1, **options):
        task = GenericTask(MODES.get("generic"), task_id="test", goal="fix")
        executor = Sampler(dict(plugin_id="bon", run_id="r", root_state_id="input",
                                granted_capabilities=list(CAPABILITIES)), None, self.emit,
                           strategy=BenchmarkStrategy(task, oracle=task.oracle_host_path),
                           managed_parameters=normalize_parameters([dict(n=n, max_concurrent=width, **options)]))
        executor.host = self.host
        return executor

    def terminal(self, method="plugin.completed"):
        self.assertEqual(self.events[-1][0], method, self.events[-1])
        return self.events[-1][1]

    def test_parameters(self):
        self.assertEqual(normalize_parameters([]), dict(n=6, max_concurrent=3, task={"mode": "generic"}))
        self.assertEqual(normalize_parameters([{"n": 9}, {"n": 1}])["n"], 1)
        self.assertEqual(normalize_parameters([{"n": 2**64 - 1}])["n"], 2**64 - 1)
        for options in ({"n": 0}, {"n": True}, {"n": 1 << 64}, {"max_concurrent": 0},
                        {"selection_max_candidates": 0},
                        {"roles": {"solver-step": {"model": "x"}}}, {"early_stop": False},
                        {"branching": 1}, {"max_iters": 1}, {"challenge": False}, {"preset": "Low"}):
            with self.subTest(options=options), self.assertRaises(jsonschema.ValidationError):
                normalize_parameters([options])

    def test_slots_cover_pending_and_release_and_order_survives_slow_first(self):
        self.host.block_author = self.host.block_release = True
        run = self.executor(4, 2)
        run.thread.start()
        try:
            self.assertTrue(self.two_pending.wait(3), self.events[-1:])
            self.assertFalse(self.host.published.is_set())
            self.assertCountEqual(self.pending(), ["root/c0", "root/c1"])
            self.host.pending.set()
            self.assertTrue(self.last_dispatched.wait(3))
            self.assertNotIn("r:root/c0:fork", self.host.releases)
        finally:
            self.host.pending.set()
            self.host.release_gate.set()
            run.thread.join(5)
        result = self.terminal()["result"]
        self.assertEqual(result["selected_candidate_id"], "root/c0")
        self.assertEqual(result["candidates"][0]["score"], 0)
        self.assertEqual(result["stop_reason"], "node_budget")
        roles = Counter(role for _, role, _ in self.host.turns)
        self.assertEqual(roles, {"author-init": 1, "solver-init": 4, "submission-selector": 2})
        self.assertEqual(len({text for _, role, text in self.host.turns if role == "solver-init"}), 1)
        for i in range(4):
            key = f"r:root/c{i}"
            self.assertEqual(self.host.forks[key + ":fork"], "r:task-root-clean")
            self.assertEqual(self.host.forks[key + ":score-fork"], key + ":solution")
        self.assertCountEqual(self.host.releases, self.host.forks.keys())

    def test_rejection_terminal_timeout_and_recovered_busy_consume_slots(self):
        self.host.errors = {
            "r:root/c0:fork": ProtocolError("denied", method="host.fork"),
            "r:root/c1:fork:job": True,
            "r:root/c2:fork:release": ProtocolError("busy", method="host.release", code=RpcErrorCode.BRANCH_BUSY),
        }
        self.executor(4).run()
        self.assertEqual(self.terminal()["result"]["selected_candidate_id"], "root/c3")
        self.assertEqual(self.host.releases.count("r:root/c2:fork"), 2)
        self.assertNotIn("r:root/c4:fork", self.host.forks)

    def test_no_evaluation(self):
        self.host.errors["r:root/c0:fork:job"] = True
        self.executor(1).run()
        error = self.terminal("plugin.failed")["failure"]
        self.assertEqual(error["code"], "NoCandidates")
        self.assertIn("root/c0", error["message"])
        self.assertTrue(any(p.get("event", {}).get("payload", {}).get("data", {}).get("reason")
                            == "no_candidates" for _, p in self.events))

    def test_author_failure_preserves_snapshot(self):
        self.host.invalid_script = self.host.block_author = True
        run = self.executor(4, 2)
        run.thread.start()
        self.two_pending.wait(3)
        self.host.pending.set()
        run.thread.join(5)
        self.assertEqual(self.terminal("plugin.failed")["failure"]["code"], "InitialAuthorFailed")
        self.assertEqual(len(self.pending()), 2)

    def test_fatal_errors_stop_dispatch(self):
        for key, error in (("fork", TimeoutError()), ("fork:release", RuntimeError()), ("fork", ProtocolError("bad"))):
            self.host.errors["r:root/c0:" + key] = error
            self.executor(2).run()
            self.assertEqual(self.terminal("plugin.failed")["failure"]["code"], type(error).__name__)
            self.assertNotIn("r:root/c1:fork", self.host.forks)

    def test_cancel_pending(self):
        self.host.block_author = True
        run = self.executor(3, 2)
        run.thread.start()
        self.assertTrue(self.two_pending.wait(3))
        run.cancel("stop")
        self.host.pending.set()
        run.thread.join(5)
        self.terminal("plugin.cancelled")
        self.assertNotIn("plugin.completed", dict(self.events))

    def test_interrupted_requires_passing_score(self):
        self.host.interrupted = True
        self.host.scores["root/c1"] = True
        self.executor(2).run()
        self.assertEqual(self.terminal()["result"]["selected_candidate_id"], "root/c1")

    def test_duplicate_material_keeps_first(self):
        self.host.duplicate = True
        self.executor(2, 5).run()
        self.assertEqual(self.terminal()["result"]["selected_candidate_id"], "root/c0")
        self.assertFalse(any(role == "submission-selector" for _, role, _ in self.host.turns))

    def test_selection_limit_does_not_reduce_sampling(self):
        self.host.answer = "SELECTED: candidate_02"
        self.executor(2, selection_max_candidates=1).run()
        self.assertEqual(self.terminal()["result"]["selected_candidate_id"], "root/c0")
        roles = Counter(role for _, role, _ in self.host.turns)
        self.assertEqual(roles["solver-init"], 2)
        self.assertEqual(roles["submission-selector"], 0)

    def test_author_selects_once(self):
        self.host.answer = "SELECTED: candidate_02"
        self.executor(2).run()
        self.assertEqual(self.terminal()["result"]["selected_candidate_id"], "root/c1")
        self.assertEqual([b for b, role, _ in self.host.turns if role == "submission-selector"],
                         ["r:author:init:fork"])
