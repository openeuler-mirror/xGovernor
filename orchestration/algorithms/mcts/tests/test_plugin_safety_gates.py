from __future__ import annotations

import unittest

from xgovernor_mcts.engine.mcts_coordinator import Node
from xgovernor_mcts.engine.executor import RunExecutor


class _Spec:
    def __init__(self, official_fn):
        self._official_fn = official_fn

    def official_fn(self):
        return self._official_fn


class _Task:
    def __init__(self, official_fn=None):
        self.spec = _Spec(official_fn)


class _Strategy:
    def __init__(self, task):
        self.task = task


class _OfficialHost:
    def __init__(self, fork_error=None):
        self.fork_error = fork_error
        self.fork_calls = 0
        self.release_calls = 0

    def fork(self, *args, **kwargs):
        self.fork_calls += 1
        if self.fork_error is not None:
            raise self.fork_error
        return {"branch_id": "branch-official"}

    def release(self, *args, **kwargs):
        self.release_calls += 1


class _Job:
    def __init__(self, status="completed", usage=None, sequence=2):
        self.status = status
        self.usage = usage or {}
        self.sequence = sequence
        self.failure = None
        self.output = ""


def _params():
    return {
        "plugin_id": "mcts",
        "run_id": "r1",
        "root_state_id": "state-root",
        "granted_capabilities": ["snapshot", "fork", "agent_turn", "exec", "file_read", "file_write", "release"],
        "search": {"max_iters": 5, "branching": 3},
    }


class OfficialOnceGateTests(unittest.TestCase):
    def test_failed_official_is_not_retried(self):
        calls = []
        def official(*args, **kwargs):
            calls.append(args[0])
            raise RuntimeError("official boom")
        executor = RunExecutor(_params(), None, lambda *args: None, strategy=_Strategy(_Task(official)))
        executor.host = _OfficialHost()
        selected = Node("root/c0", state_id="state-1")

        with self.assertRaises(RuntimeError):
            executor._run_official(selected)
        self.assertIsNone(executor._run_official(selected))
        self.assertEqual(calls, ["root/c0"])
        self.assertTrue(executor.official_started)
        self.assertFalse(executor.official_done)

class TokenUsageDedupTests(unittest.TestCase):
    def test_failed_job_usage_is_counted_once_before_raising(self):
        executor = RunExecutor(_params(), None, lambda *args: None)
        job = _Job(status="failed", usage={"input_tokens": 3, "output_tokens": 2})
        job.failure = {"code": "host-error", "message": "bad"}
        executor.host = type("Host", (), {
            "jobs": type("Jobs", (), {"get": lambda self, run_id, job_id: job})(),
        })()

        with self.assertRaises(RuntimeError):
            executor.wait_job({"job_id": "j2"})
        with self.assertRaises(RuntimeError):
            executor.wait_job({"job_id": "j2"})
        self.assertEqual(executor.tokens, 5)


if __name__ == "__main__":
    unittest.main()
