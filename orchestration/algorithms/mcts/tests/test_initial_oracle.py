"""Initial verification scripts produced by incomplete Author turns."""

import json
import os
import tempfile
import unittest
from unittest.mock import patch

from test_benchmark_strategy import ExecutorStub, ScriptedHost
from xgovernor_mcts.bridge.event_validator import load_validator
from xgovernor_mcts.engine.executor import BenchmarkStrategy, ExpansionStopped
from xgovernor_algorithm_common.roles.task_prompts import prompts_for
from xgovernor_sdk.protocol import ProtocolError
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.paths import WORKTREE_PATHS
from xgovernor_tasks.generic.task import GenericTask, ORACLE_PATH


VALID = b"echo 'FAIL private-check expected 42'\nexit 1\n"
LIMIT = "model_output_limit"


class InitialOracleTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.enterContext(patch.dict(os.environ, {
            "TMPDIR": directory.name,
        }))
        self.enterContext(patch("xgovernor_mcts.engine.executor.BenchmarkStrategy.start_author_worker"))
        self.task = GenericTask(MODES.get("generic"), task_id="repair", paths=WORKTREE_PATHS,
                                goal='1. Edit "answer".\n2. Run the build.\n"}\n3. Commit the result.')
        self.host = ScriptedHost()
        self.executor = ExecutorStub(self.host)
        self.strategy = BenchmarkStrategy(self.task)
        self.strategy.rescue_attempts = 1
        self.addCleanup(self.strategy.stop_author_worker, self.executor)

    def test_instructions_are_quoted_as_one_specification(self):
        prompts = prompts_for(self.task)
        request = prompts.init_author()
        record, = [json.loads(line) for line in request.splitlines() if line.startswith("{")]
        self.assertEqual(record, {"acceptance_requirements": self.task.issue_text()})
        self.assertNotIn(self.task.issue_text(), request)
        self.assertIn(self.task.issue_text(), prompts.init_solver())

    def author(self, *scripts, outcome=LIMIT, read_error="not found"):
        self.strategy.prepare(self.executor)
        turns = iter(scripts)

        def complete(receipt):
            _, branch, _, _ = self.host.job_data[receipt["job_id"]]
            script = next(turns)
            if script is not None:
                self.host.files[branch, f"./{ORACLE_PATH}"] = script
            return {"outcome": outcome, "output": "private-reply"}

        def read(branch, path, **kwargs):
            if (branch, path) not in self.host.files:
                raise ProtocolError("file read rejected", method="host.file_read", code=-32603,
                                    data={"kind": "rejected", "code": "internal",
                                          "message": f"{read_error}: private-path"})
            return self.host.files[branch, path]

        with patch.object(self.executor, "wait_job", side_effect=complete), \
             patch.object(self.host, "file_read", side_effect=read):
            self.strategy._author_init(self.executor)

    def repair_prompts(self):
        return [p["input"] for op, p in self.host.calls
                if op == "agent_turn" and ":rescue:" in p["idempotency_key"]]

    def stages(self):
        validator = load_validator()
        stages = []
        for name, data in self.executor.events:
            if name != "node_stage":
                continue
            validator.validate({"type": "extension", "payload": {
                "namespace": "mcts", "version": "1", "schema": "urn:xgovernor:mcts:events:1",
                "name": name, "data": data,
            }})
            self.assertNotIn("private-", json.dumps(data))
            stages.append((data["attempt"], data["stage"]))
        return stages

    def test_limit_publishes_valid_script_once_without_repair(self):
        self.author(VALID)
        self.assertIsNone(self.strategy.author_error)
        published = self.host.snapshots[self.strategy.author_state_id]
        self.assertIn(VALID, published[f"./{ORACLE_PATH}"])
        self.assertEqual(len(self.host.snapshots), 2)  # Clean root and v0.
        self.assertEqual(self.stages(), [(0, LIMIT), (0, "oracle_valid")])

    def test_missing_script_repaired_even_when_repair_hits_limit(self):
        self.author(None, VALID)
        self.assertIsNone(self.strategy.author_error)
        self.assertIn(VALID, self.task.oracle_host_path.read_bytes())
        self.assertEqual(self.stages(), [(0, LIMIT), (0, "oracle_missing"), (1, LIMIT), (1, "oracle_valid")])
        repair, = self.repair_prompts()
        self.assertIn(ORACLE_PATH, repair)
        self.assertNotIn(self.task.issue_text(), repair)

    def test_repeated_limits_guide_creation_then_incremental_repair(self):
        with patch.object(self.strategy, "rescue_attempts", 3):
            self.author(None, b"", b"if true; then\n", VALID)
        self.assertIsNone(self.strategy.author_error)
        create, empty, repair = self.repair_prompts()
        self.assertIn("create", create.lower())
        self.assertIn("empty", empty.lower())
        self.assertIn("in place", repair.lower())
        for prompt in (create, empty, repair):
            self.assertIn("output limit", prompt.lower())
            self.assertIn("shorten", prompt.lower())
            self.assertIn("minimal runnable", prompt.lower())
            self.assertIn("small edits", prompt.lower())

    def test_ordinary_repairs_do_not_suggest_an_output_limit(self):
        with patch.object(self.strategy, "rescue_attempts", 2):
            self.author(None, b"if true; then\n", VALID, outcome=None)
        self.assertIsNone(self.strategy.author_error)
        missing, invalid = self.repair_prompts()
        for prompt in (missing, invalid):
            self.assertNotIn("output limit", prompt.lower())
            self.assertNotIn("shorten", prompt.lower())
            self.assertNotIn("small edits", prompt.lower())

    def test_read_failure_does_not_claim_the_file_is_absent(self):
        self.author(None, VALID, read_error="permission denied")
        self.assertIsNone(self.strategy.author_error)
        self.assertIn((0, "oracle_unavailable"), self.stages())
        repair, = self.repair_prompts()
        self.assertNotIn("does not exist", repair)
        self.assertNotIn("private-path", str(self.executor.events))

    def test_invalid_script_exhausts_repairs_without_publication(self):
        self.author(b"if true; then\n", b"if private-check; then\n")
        self.assertIsInstance(self.strategy.author_error, RuntimeError)
        self.assertIn(LIMIT, str(self.strategy.author_error))
        self.assertIsNone(self.strategy.author_state_id)
        self.assertFalse(self.task.oracle_host_path.exists())
        self.assertEqual(self.stages(), [(0, LIMIT), (0, "oracle_incomplete"), (1, LIMIT), (1, "oracle_incomplete")])

    def test_write_failure_is_distinct_from_validation_failure(self):
        with patch.object(self.host, "file_write", side_effect=OSError("private-credential")):
            self.author(VALID)
        self.assertIsInstance(self.strategy.author_error, OSError)
        self.assertIsNone(self.strategy.author_state_id)
        self.assertFalse(self.task.oracle_host_path.exists())
        self.assertEqual(self.stages(), [(0, LIMIT), (0, "oracle_valid"), (0, "oracle_publish_failed")])

    def test_turn_budget_stop_still_aborts_before_publication(self):
        self.author(VALID, outcome="max_turns")
        self.assertIsInstance(self.strategy.author_error, ExpansionStopped)
        self.assertIsNone(self.strategy.author_state_id)
