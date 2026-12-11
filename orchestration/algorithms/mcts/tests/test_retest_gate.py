from __future__ import annotations

import threading
import time
import unittest

from xgovernor_mcts.engine.retest_gate import RetestGate


class RetestGateTests(unittest.TestCase):
    def test_concurrent_same_key_runs_once_and_coalesces(self) -> None:
        gate = RetestGate()
        calls: list[int] = []
        lock = threading.Lock()
        barrier = threading.Barrier(2)

        def compute() -> tuple[float, str]:
            with lock:
                calls.append(1)
            time.sleep(0.05)
            return (1.0, "evidence")

        results: list[tuple[float, str]] = []

        def worker() -> None:
            barrier.wait()
            results.append(gate.run("state-a", 3, compute))

        threads = [threading.Thread(target=worker) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(calls, [1])
        self.assertEqual([score for score, _ in results], [1.0, 1.0])
        self.assertEqual([evidence for _, evidence in results], ["evidence", "evidence"])
        self.assertEqual(gate.stats(), {"computes": 1, "coalesced": 1})

if __name__ == "__main__":
    unittest.main()
