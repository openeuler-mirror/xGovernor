"""P4 pre-write first-layer fork tests."""
from __future__ import annotations

import unittest
from collections import deque

from xgovernor_mcts.engine.fork_policy import is_write_event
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


class IsWriteEventTests(unittest.TestCase):
    def test_write_tools(self):
        for name in ("edit", "write", "apply_patch", "multi_replace", "notebook_edit"):
            self.assertTrue(is_write_event({"tools": [{"name": name}]}), name)

    def test_read_and_empty(self):
        self.assertFalse(is_write_event({"tools": [{"name": "read"}]}))
        self.assertFalse(is_write_event({"tools": []}))
        self.assertFalse(is_write_event({}))


class RunPolicyTests(unittest.TestCase):
    def test_pre_write_forces_concurrent(self):
        coordinator, _ = make_coord(fork_policy="pre_write", max_concurrent=1)
        coordinator._run_concurrent = lambda: "concurrent"
        coordinator._run_serial = lambda: "serial"
        self.assertEqual(coordinator.run(), "concurrent")

    def test_event_driven_flag(self):
        coordinator, _ = make_coord(fork_policy="pre_write")
        self.assertTrue(coordinator._event_driven)
        fixed, _ = make_coord()
        self.assertFalse(fixed._event_driven)


class ReserveTests(unittest.TestCase):
    def test_root_pre_write_reserves_single_path(self):
        coordinator, root = make_coord(fork_policy="pre_write", branching=3)
        queue = deque()
        self.assertTrue(coordinator._reserve(queue))
        self.assertEqual(len(queue), 1)
        self.assertEqual(root.pending_children, 1)


class AppendRequestedSiblingTests(unittest.TestCase):
    def _setup(self, *, parent=None, source_state=True):
        coordinator, root = make_coord(fork_policy="pre_write", branching=3)
        parent = parent if parent is not None else root
        source = Node("root/c0", parent=parent, depth=1)
        source.solver_input = SolverInput("head-state", "prompt", "solver-step", 0)
        source.solver_running = source_state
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

    def test_read_does_not_trigger(self):
        coordinator, root, source = self._setup()
        root.pending_children = 1
        queue = deque()
        coordinator._progress.put((source, {
            "sequence": 1, "tools": [{"name": "read"}], "new_text": "x"}))
        coordinator._append_requested_sibling(queue, {StubFuture(): _Job(root, source)})
        self.assertEqual(len(queue), 0)
        self.assertNotIn("root", coordinator._pre_write_done)

    def test_deeper_layer_does_not_trigger(self):
        coordinator, root, _ = self._setup()
        deeper = Node("root/c0", parent=root, depth=1)
        source = Node("root/c0/c0", parent=deeper, depth=2)
        source.solver_input = SolverInput("head-state", "prompt", "solver-step", 0)
        source.solver_running = True
        queue = deque()
        coordinator._progress.put((source, {
            "sequence": 1, "tools": [{"name": "edit"}], "new_text": "x"}))
        coordinator._append_requested_sibling(queue, {StubFuture(): _Job(deeper, source)})
        self.assertEqual(len(queue), 0)

    def test_dedup_per_parent(self):
        coordinator, root, source = self._setup()
        root.pending_children = 1
        future = StubFuture()
        job = _Job(root, source)
        queue = deque()
        coordinator._pre_write_done.add("root")
        coordinator._progress.put((source, {
            "sequence": 1, "tools": [{"name": "edit"}], "new_text": "x"}))
        coordinator._append_requested_sibling(queue, {future: job})
        self.assertEqual(len(queue), 0)


if __name__ == "__main__":
    unittest.main()
