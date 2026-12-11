import unittest
import threading

from xgovernor_sdk.host_api import RunContext
from xgovernor_mcts.engine.mcts_coordinator import Node
from xgovernor_mcts.engine.mcts_coordinator import Expansion, Coordinator as HostCoordinator


class P2PortableCoreTests(unittest.TestCase):
    def test_concurrent_queue_runs_sibling_rollouts_in_parallel(self):
        host = _TimingHostCapabilities()
        root = Node("root", state_id="state-root")
        run = RunContext("mcts", "run-concurrent", "state-root", set(host.granted))
        barrier = threading.Barrier(3)
        active = 0
        max_active = 0
        lock = threading.Lock()

        def step(parent, child, capabilities):
            nonlocal active, max_active
            barrier.wait(timeout=2.0)
            with lock:
                active += 1
                max_active = max(max_active, active)
            threading.Event().wait(0.02)
            with lock:
                active -= 1
            return Expansion(1.0, "synthetic", output="candidate", query="")

        HostCoordinator(
            root,
            host=host,
            run=run,
            step=step,
            max_expansions=1,
            branching=3,
            max_concurrent=3,
        ).run()
        self.assertEqual(len(root.children), 3)
        self.assertGreaterEqual(max_active, 3)


class _TimingHostCapabilities:
    granted = set()

    def fork(self, parent_state_id, *, timeout_ms, idempotency_key):
        return {"branch_id": f"branch-{idempotency_key}"}

    def snapshot(self, branch_id, *, timeout_ms, idempotency_key):
        return {"state_id": f"state-{idempotency_key}"}

    def release(self, branch_id, *, timeout_ms, idempotency_key):
        return None


if __name__ == "__main__":
    unittest.main()
