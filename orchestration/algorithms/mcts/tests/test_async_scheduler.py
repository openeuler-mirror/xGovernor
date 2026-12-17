"""Exercise the production coordinator with controlled completion order."""
import threading
import unittest
from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import patch

from mock_host import FakeHostCapabilities
from xgovernor_mcts.engine import mcts_coordinator as engine
from xgovernor_mcts.engine.mcts_coordinator import Coordinator, Expansion, ExpansionFailed, Node, iter_tree


def make_coord(step, **options):
    defaults = dict(host=FakeHostCapabilities(), run_context=SimpleNamespace(run_id="test", cancelled=False),
                    branching=2, max_concurrent=3, max_expansions=3)
    return Coordinator(Node("root", state_id="state-root"), step=step, **(defaults | options))


def scored(value=1.0, revision=0):
    return Expansion(value, "checked", oracle_version=revision, passed=value == 1.0)


class VirtualPool:
    """Submit normally, advancing simulated time to the next completion at wait()."""

    def __init__(self, durations, start=0):
        self.durations = durations
        self.now = start
        self.running = {}
        self.starts = {}
        self.peak = 0

    def submit(self, fn, job):
        key = job.child.node_id
        if key in self.starts:
            raise AssertionError(f"duplicate submission: {key}")
        self.starts[key] = self.now
        future = Future()
        self.running[future] = self.now + self.durations[key], fn, job
        self.peak = max(self.peak, len(self.running))
        return future

    def wait(self, futures, **kwargs):
        self.now = min(self.running[f][0] for f in futures)
        for f in futures:
            end, fn, job = self.running[f]
            if end == self.now:
                del self.running[f]
                try:
                    f.set_result(fn(job))
                except BaseException as exc:
                    f.set_exception(exc)
        return {f for f in futures if f.done()}, set(self.running)

    def shutdown(self, **kwargs):
        if self.running:
            raise AssertionError("unsettled futures")

    def run(self, coordinator):
        with patch.object(engine, "ThreadPoolExecutor", return_value=self), patch.object(engine, "wait", self.wait):
            coordinator.run()
        assert all(n.pending_children == 0 for n in iter_tree(coordinator.root))
        assert self.peak <= coordinator.max_concurrent
        return self.now


class PipelineTests(unittest.TestCase):
    def test_a3480122_replay(self):
        # Milliseconds from each parent_choice to each Solver branch release.
        durations = {"root/c0": 1985202, "root/c1": 1678482,
                     "root/c1/c0": 183125, "root/c1/c1": 465901,
                     "root/c0/c0": 470974, "root/c0/c1": 269159}
        scores = dict(zip(durations, (.5, .5, 1, 1, 1, .6)))
        times = {}
        for mode in ("batch", "auto", "async"):
            events = []
            coord = make_coord(lambda p, c, h: scored(scores[c.node_id]),
                               scheduling_policy=mode, early_stop_revision=lambda: 0,
                               observe=lambda name, **data: events.append((name, data)))
            pool = VirtualPool(durations, start=15444)
            times[mode] = pool.run(coord)
            self.assertEqual(set(pool.starts), set(durations))
            self.assertEqual(coord.expansion_count, 3)
            self.assertEqual(coord.root.visits, 6)
            self.assertEqual([d["node_id"] for k, d in events if k == "parent_choice"],
                             ["root", "root/c1", "root/c0"])
            if mode != "batch":
                self.assertEqual(pool.peak, 3)
                self.assertLess(pool.starts["root/c1/c0"], 2000646)
                self.assertEqual(pool.starts["root/c0/c0"], 2000646)
                self.assertIn("shallower_pending", [d.get("reason") for _, d in events])
                for k, d in events:
                    if k == "scheduler":
                        self.assertEqual(d["running"] + d["free_slots"], 3)
        self.assertEqual(times, {"batch": 2937521, "auto": 2471620, "async": 2471620})
        self.assertGreaterEqual(times["batch"] - times["async"], 420000)

    def test_same_depth_uses_uct_then_node_id_for_simultaneous_completions(self):
        # The first three arrivals share a duration. Return their results in
        # order of submission, with higher UCT on the later siblings.
        scores = {"root/c0": .1, "root/c1": .9, "root/c2": .9}
        durations = dict.fromkeys(scores, 1)
        durations.update({f"root/c1/c{i}": 1 for i in range(3)})
        coord = make_coord(lambda p, c, h: scored(scores.get(c.node_id, .5)),
                           branching=3, max_expansions=2)
        pool = VirtualPool(durations)
        pool.run(coord)
        self.assertEqual(set(pool.starts), set(durations))
        self.assertEqual(coord.expansion_count, 2)

    def test_submission_failure_releases_entire_reservation(self):
        coord = make_coord(lambda *args: scored())
        with patch.object(engine.ThreadPoolExecutor, "submit", side_effect=RuntimeError("pool closed")):
            with self.assertRaisesRegex(RuntimeError, "pool closed"):
                coord.run()
        self.assertEqual(coord.root.pending_children, 0)
        self.assertEqual(coord.root.visits, 0)
        self.assertEqual(coord.expansion_count, 1)
        self.assertEqual(coord.host.branches, {"branch-root"})

    def test_failure_releases_protected_budget(self):
        def step(parent, child, host):
            if child.node_id == "root/c0":
                raise ExpansionFailed("rejected")
            return scored()

        durations = {"root/c0": 10, "root/c1": 1, "root/c1/c0": 1, "root/c1/c1": 2,
                     "root/c1/c0/c0": 1, "root/c1/c0/c1": 1}
        coord = make_coord(step)
        pool = VirtualPool(durations)
        pool.run(coord)
        self.assertEqual(pool.starts["root/c1/c0/c0"], 10)
        self.assertEqual(coord.root.visits, 5)
        self.assertTrue(coord.root.children[-1].failed)

    def test_epoch_blocks_reserved_fifo_and_coalesces_new_revision(self):
        epochs, starts = [], []

        def step(parent, child, host):
            starts.append((child.node_id, coord.required_revision, parent.feedback))
            if child.node_id == "root/c0/c0":
                coord.note_revision(1)
            return scored(revision=coord.required_revision)

        def rescore(node, revision):
            epochs.append((node.node_id, revision))
            if revision == 1:
                coord.note_revision(2)
            return 1.0, f"v{revision}", True, revision

        coord = make_coord(step, search_policy="versioned", max_concurrent=2, max_expansions=2)
        coord.set_rescore_fn(rescore)
        coord.note_revision(0)
        pool = VirtualPool({"root/c0": 1, "root/c1": 8, "root/c0/c0": 2, "root/c0/c1": 1})
        pool.run(coord)
        self.assertEqual(pool.starts["root/c0/c1"], 8)
        self.assertEqual(starts[-1], ("root/c0/c1", 2, "v2"))
        self.assertEqual(coord.expansion_count, 2)
        self.assertEqual(coord.root.visits, 4)
        self.assertEqual(coord.root.value, 4)
        self.assertEqual([v for _, v in epochs], [1, 2, 2, 2])
        self.assertEqual({n for n, v in epochs if v == 2}, {"root/c0", "root/c1", "root/c0/c0"})

    def test_author_settles_while_sibling_running_cancel_and_drop_queued_work(self):
        busy = threading.Event()
        busy.set()
        waiting = threading.Event()
        events = []
        discarded = []

        def step(parent, child, host):
            if child.node_id == "root/c1":
                self.assertTrue(waiting.wait(3))
                busy.clear()
            if child.node_id in ("root/c1", "root/c2"):
                self.assertTrue(coord.solver_stop.wait(3))
            return scored()

        def observe(name, **data):
            if name == "scheduler":
                events.append(data)
                if data["action"] == "dispatched" and data["node_id"] == "root/c2":
                    waiting.set()

        coord = make_coord(step, branching=4, max_expansions=1, max_concurrent=2,
                           early_stop_patience=1, early_stop_revision=lambda: None if busy.is_set() else 0,
                           observe=observe, on_discarded=lambda p, c: discarded.append(c.node_id))
        coord.run()
        self.assertEqual(coord.early_stop_nodes, ["root/c0"])
        self.assertEqual(coord.root.pending_children, 0)
        self.assertNotIn("root/c3", [d.get("node_id") for d in events])
        self.assertEqual(events[-1]["action"], "drained")
        self.assertEqual(discarded.count("root/c1"), 1)
        self.assertEqual(coord.host.branches, {"branch-root"})

    def test_incompatible_policies_keep_original_scheduler(self):
        for options in (dict(challenge=True), dict(fork_policy="dynamic"),
                        dict(fork_policy="pre_write"), dict(max_concurrent=1)):
            messages = []
            coord = make_coord(None, scheduling_policy="async",
                               emit=lambda _, d: messages.append(d["summary"]), **options)
            self.assertFalse(coord.pipelined)
            self.assertIn("disabled", messages[0])
