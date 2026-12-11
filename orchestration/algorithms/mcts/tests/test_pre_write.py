"""P4 pre-write first-layer fork tests."""
from __future__ import annotations

import unittest
from collections import deque

from xgovernor_mcts.engine.mcts_coordinator import (
    Coordinator, Node, SolverInput, _Job,
)


class StubContext:
    cancelled = False


class StubFuture:
    def __init__(self, done=False):
        self._done = done

    def done(self):
        return self._done


def make_coord(**overrides):
    root = Node("root", state_id="s")
    kwargs = dict(
        host=object(),
        run_context=StubContext(),
        step=lambda *a: None,
        max_expansions=2,
        branching=3,
        max_concurrent=1,
    )
    kwargs.update(overrides)
    return Coordinator(root, **kwargs), root


class AppendRequestedSiblingTests(unittest.TestCase):
    def _setup(self):
        coordinator, root = make_coord(fork_policy="pre_write", branching=3)
        source = Node("root/c0", parent=root, depth=1)
        source.solver_input = SolverInput("head-state", "prompt", "solver-step", 0)
        source.solver_running = True
        return coordinator, root, source

    def test_root_write_completes_batch(self):
        coordinator, root, source = self._setup()
        source.batch_id = 7
        source.search_round = 1
        root.pending_children = 1
        future = StubFuture()
        job = _Job(root, source)
        queue = deque()
        coordinator._progress.put((source, {
            "sequence": 1, "tools": [{"name": "edit"}], "new_text": "x"}))
        coordinator._append_requested_sibling(queue, {future: job})
        self.assertIn("root", coordinator._pre_write_done)
        self.assertEqual(len(queue), 2)
        self.assertEqual(root.pending_children, 3)
        for entry in queue:
            self.assertIs(entry.child.solver_input, source.solver_input)
            self.assertEqual(entry.child.batch_id, 7)
            self.assertEqual((entry.child.search_round, entry.child.fork_source), (1, source.node_id))

if __name__ == "__main__":
    unittest.main()
