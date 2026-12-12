import unittest
from pathlib import Path

from test_benchmark_strategy import ExecutorStub, ScriptedHost, Task
from xgovernor_mcts.engine.executor import BenchmarkStrategy, RunExecutor
from xgovernor_mcts.engine.mcts_coordinator import Coordinator, Node


class PreWriteTests(unittest.TestCase):
    def test_rejected_write_resumes_two_branches_from_idle_snapshot(self):
        class Host(ScriptedHost):
            def agent_turn(self, branch_id, text, *, tool_policy=None, **kwargs):
                receipt = super().agent_turn(branch_id, text, **kwargs)
                job_id = receipt["job_id"]
                if tool_policy and tool_policy["write"] == "ask":
                    decision = RunExecutor._permission(executor, {"category": "write", "job_id": job_id})
                    if decision == "reject":
                        self.jobs[job_id]["outcome"] = "policy_rejected"
                else:
                    self.files[branch_id, "answer"] = branch_id.encode()
                return receipt

        host = Host()
        executor = ExecutorStub(host)
        executor.event = executor.extension
        executor.rejected_writes = set()
        strategy = BenchmarkStrategy(Task(Path("oracle")))
        strategy.oracle_ready.set()
        strategy._score_candidate = lambda *args, solver=None: (1, "")
        root = Node("root")
        executor.coordinator = Coordinator(root, host=host, run=executor.context,
            step=lambda *args: strategy.expand(executor, *args), max_expansions=1,
            branching=2, fork_policy="pre_write")
        executor.coordinator.run()
        forks = [args["parent_state_id"] for method, args in host.calls if method == "fork"]
        prefix = root.children[0].fork_source
        self.assertIn(("node_stage", {"node_id": prefix, "stage": "stopped",
                                      "reason": "policy_rejected", "state_ref": forks[1]}), executor.events)
        self.assertTrue(any(name == "node" and e["node_id"] == prefix and e["status"] == "stopped"
                            for name, e in executor.events))
        self.assertEqual(forks[1:], [next(iter(host.snapshots))] * 2)
        self.assertEqual(len({host.snapshots[c.state_id]["answer"] for c in root.children}), 2)
