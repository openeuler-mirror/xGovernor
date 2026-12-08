from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from xgovernor_mcts.bridge.memory_host import HostMergeClient
from xgovernor_mcts.engine.branch_release import BranchReleaseFailed, release_branch
from xgovernor_mcts.engine.executor import BenchmarkStrategy, HostJobFailed, RunExecutor
from xgovernor_mcts.engine.mcts_coordinator import Node
from xgovernor_mcts.engine.submission_selector import select_node
from xgovernor_sdk.host_api import FakeClock
from xgovernor_sdk.protocol import ProtocolError

from test_benchmark_strategy import ExecutorStub, ScriptedHost, Task
from test_plugin_safety_gates import _params


def busy():
    return ProtocolError("host RPC host.release failed: -32009 BranchBusy: unresolved job")


def failed_job():
    return HostJobFailed({"failure": {"code": "operation_result_unknown", "message": "original error"}})


class BusyHost(ScriptedHost):
    def __init__(self):
        super().__init__()
        self.busy_prefix = None
        self.refusals = []
        self.recover = True

    def release(self, branch_id, *, timeout_ms, idempotency_key):
        if (self.busy_prefix is not None and self.busy_prefix in idempotency_key
                and (":after-busy:" not in idempotency_key or not self.recover)):
            self.refusals.append(branch_id)
            raise busy()
        super().release(branch_id, timeout_ms=timeout_ms, idempotency_key=idempotency_key)


class BranchReleaseTests(unittest.TestCase):
    def setUp(self):
        self.host = BusyHost()
        clock = patch("xgovernor_mcts.engine.branch_release.SystemClock", return_value=FakeClock())
        self.addCleanup(clock.stop)
        clock.start()
        timeout = patch("xgovernor_mcts.limits.host_operation_ms", return_value=1500)
        self.addCleanup(timeout.stop)
        timeout.start()

    def test_unknown_release_is_not_reissued_and_preserves_original_failure(self):
        host = Mock()
        host.release.side_effect = TimeoutError("release response lost")
        original = failed_job()
        with self.assertRaises(BranchReleaseFailed) as failed:
            with release_branch(host, "branch", timeout_ms=1500, idempotency_key="release"):
                raise original
        self.assertIs(failed.exception.original, original)
        host.release.assert_called_once()

    def test_without_operation_deadline_waits_for_confirmation_or_run_stop(self):
        host = Mock()
        host.release.side_effect = [busy(), busy(), None]
        with patch("xgovernor_mcts.limits.host_operation_ms", return_value=None):
            with release_branch(host, "branch", timeout_ms=None, idempotency_key="release"):
                pass
            self.assertEqual([call.kwargs["timeout_ms"] for call in host.release.call_args_list],
                             [None, None, None])

            host.release.reset_mock(side_effect=True)
            host.release.side_effect = busy()
            check = Mock(side_effect=RuntimeError("run stopped"))
            with self.assertRaises(BranchReleaseFailed):
                with release_branch(host, "branch", timeout_ms=None, idempotency_key="release", check=check):
                    pass
            host.release.assert_called_once()

    def test_author_init_and_revision_share_confirmed_release(self):
        with tempfile.TemporaryDirectory() as tmp:
            strategy = BenchmarkStrategy(Task(Path(tmp) / "testcases.py"))
            executor = ExecutorStub(self.host)
            strategy.search_root_state_id = "state-root"
            executor.wait_job = Mock(side_effect=failed_job())
            self.host.busy_prefix = "author:init:release"
            strategy._author_init(executor)
            self.assertIsInstance(strategy.author_error, HostJobFailed)
            self.assertIsNone(strategy.author_state_id)
            self.assertEqual(len(self.host.refusals), 1)
            self.assertEqual(self.host.branches, {"branch-root"})

            strategy._published_oracle = (0, b"def test_old(): pass\n", "state-root")
            self.host.busy_prefix = "author-revision:"
            self.assertFalse(strategy._sync_author(executor, "revise", ("root/c0",)))
            self.assertEqual(strategy.oracle_version, 0)
            self.assertEqual(self.host.branches, {"branch-root"})
            self.host.recover = False
            executor.operation_timeout_ms = lambda: 1500
            with self.assertRaises(BranchReleaseFailed):
                strategy._sync_author(executor, "try again", ("root/c0",))
            self.assertEqual(strategy.oracle_version, 0)

    def test_scoring_and_retests_keep_the_job_failure_after_recovery(self):
        executor = ExecutorStub(self.host)
        strategy = BenchmarkStrategy(Task(Path("unused")), Mock(side_effect=failed_job()))
        self.host.busy_prefix = "-release"
        node = Node("root/c0", state_id="state-root")
        with self.assertRaises(HostJobFailed):
            strategy._score_candidate(executor, self.host, node.state_id, "score", None)
        for purpose in ("epoch_retest", "challenge_retest"):
            with self.subTest(purpose=purpose), self.assertRaises(HostJobFailed):
                strategy.rescore_node(executor, node, 1, purpose=purpose)
        self.assertEqual(len(self.host.refusals), 3)
        self.assertEqual(self.host.branches, {"branch-root"})

    def test_selector_excludes_failed_material_and_falls_back_after_review(self):
        children = [Node(f"root/c{i}", state_id="state-root", score=1.0) for i in range(3)]
        root = Node("root", children=children)
        wait_job = Mock(side_effect=failed_job())

        def export(task, candidate_id, **kwargs):
            if candidate_id == "root/c2":
                raise failed_job()
            return "modified", candidate_id

        with patch("xgovernor_mcts.engine.submission_selector.task_ops.export", side_effect=export):
            self.host.busy_prefix = ":artifact-release"
            self.assertIs(select_node(root, None, children[0], host=self.host, wait_job=wait_job), children[0])
            self.assertEqual(len(self.host.refusals), 3)
            self.host.busy_prefix = "selector:release"
            self.assertIs(select_node(root, None, children[0], host=self.host, wait_job=wait_job), children[0])
            self.assertEqual(len(self.host.refusals), 4)
            self.assertEqual(self.host.branches, {"branch-root"})
            self.host.recover = False
            with self.assertRaises(BranchReleaseFailed) as failed:
                select_node(root, None, children[0], host=self.host, wait_job=wait_job)
            self.assertIsInstance(failed.exception.original, HostJobFailed)

    def test_evidence_and_delivery_only_degrade_after_confirmed_release(self):
        task = Task(Path("unused"))
        strategy = BenchmarkStrategy(task)
        executor = RunExecutor(_params(), None, Mock(), strategy=strategy)
        executor.host = self.host
        node = Node("root/c0", state_id="state-root")
        root = Node("root", children=[node])
        with patch.object(self.host, "diff", side_effect=failed_job()):
            self.host.busy_prefix = "challenge-evidence-release"
            self.assertIn("(no product change)", strategy._challenge_evidence(executor, root))
        with patch.object(executor, "_official_target", return_value=Mock()), \
             patch("xgovernor_mcts.engine.executor.task_ops.official_evaluate", side_effect=failed_job()):
            self.host.busy_prefix = "official-release"
            with self.assertRaises(HostJobFailed):
                executor._run_official(node)
            self.assertIsNone(executor._run_official(node))
        with patch("xgovernor_mcts.engine.executor.task_ops.artifact_reader", return_value=Mock()), \
             patch("xgovernor_mcts.engine.executor.task_ops.export", side_effect=failed_job()):
            self.host.busy_prefix = "export-release"
            self.assertEqual(executor._export_final_artifact(node), "")
            self.assertEqual(executor._export_final_files(node), {})
            self.assertEqual(len(self.host.refusals), 4)
            self.assertEqual(self.host.branches, {"branch-root"})
            self.host.recover = False
            with self.assertRaises(BranchReleaseFailed):
                executor._export_final_artifact(node)

    def test_background_release_failure_is_reported_before_degradation(self):
        on_release_failure = Mock()
        client = HostMergeClient(
            host=self.host, wait_job=Mock(side_effect=failed_job()), run_id="run",
            author_state_id=lambda: "state-root", on_release_failure=on_release_failure,
        )
        self.host.busy_prefix = "memory-merge:release"
        with self.assertRaises(HostJobFailed):
            client.complete([{"content": "merge"}])
        on_release_failure.assert_not_called()
        self.host.recover = False
        with self.assertRaises(BranchReleaseFailed) as failed:
            client.complete([{"content": "merge"}])
        on_release_failure.assert_called_once_with(failed.exception)
        self.assertIsInstance(failed.exception.original, HostJobFailed)
