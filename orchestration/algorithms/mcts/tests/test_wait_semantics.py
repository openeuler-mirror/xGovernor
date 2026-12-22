import io
import unittest

from xgovernor_algorithm_common.bridge.server import LifecycleServer
from xgovernor_sdk.stdio_transport import FRAME_BYTES, StdioTransport

from xgovernor_mcts.bridge.lifecycle import RunRegistry


def init_params():
    return {
        "plugin_id": "mcts",
        "supported_api_versions": ["mcts.rpc.v1"],
        "host_version": "fake",
        "available_capabilities": [
            "snapshot",
            "fork",
            "agent_turn",
            "inspect",
            "exec",
            "file_read",
            "file_write",
            "diff",
            "release",
        ],
    }


def start_params(run_id="r1"):
    return {
        "plugin_id": "mcts",
        "run_id": run_id,
        "session_id": "s",
        "turn_id": "t",
        "root_state_id": "state-root",
        "goal": "fix",
        "content": "ctx",
        "granted_capabilities": ["snapshot", "fork", "agent_turn"],
    }


class WaitSemanticsTests(unittest.TestCase):
    def setUp(self):
        self.registry = RunRegistry()
        self.registry.initialize(init_params())
        self.registry.start(start_params())

    def test_start_binds_plugin_and_rejects_algorithm_settings(self):
        from xgovernor_sdk.protocol import ProtocolError
        for extra in ({"plugin_id": "other"}, {"search": {"max_iters": 1, "branching": 1}}):
            with self.assertRaises(ProtocolError):
                self.registry.start(start_params("other") | extra)

    def test_structured_progress_requires_a_public_event_and_complete_candidate(self):
        from xgovernor_sdk.protocol import ProtocolError
        header = {"plugin_id": "mcts", "run_id": "r1", "sequence": 1}
        event = {"type": "selection", "payload": {"candidate_ids": ["one"], "reason": "best"}}
        for fields in ({"event": {"type": "lifecycle", "payload": {}}},
                       {"event": {"type": "score", "payload": {}}},
                       {"event": event, "summary": "ambiguous"},
                       {"event": event, "candidate": {"status": "pending"}}):
            with self.subTest(fields=fields), self.assertRaises(ProtocolError):
                self.registry.emit("plugin.progress", header | fields)
        self.assertEqual(self.registry.runs["r1"].sequence, 0)
        self.registry.emit("plugin.progress", header | {"event": event})
        self.assertEqual(self.registry.runs["r1"].sequence, 1)

    def test_long_report_crosses_stdio_without_splitting_business_events(self):
        stream = io.BytesIO()
        server = LifecycleServer(StdioTransport(writer=stream), registry=self.registry, executor_factory=None)
        summary = "Authorization: Bearer secret-fixture\n" + "详情\n" * 200_000
        server._emit("r1", "plugin.progress", {"summary": summary})
        self.assertTrue(all(len(line) <= FRAME_BYTES for line in stream.getvalue().splitlines(keepends=True)))
        stream.seek(0)
        reader = StdioTransport(reader=stream)
        event = reader.recv()
        self.assertEqual(event["params"]["summary"], summary)
        self.assertIsNone(reader.recv())

    def test_wait_timeout_returns_current_state_without_cancelling(self):
        state = self.registry.wait("r1", after_sequence=10, timeout_ms=50)
        self.assertEqual(state["sequence"], 0)
        self.assertEqual(state["status"], "accepted")
        self.assertEqual(self.registry.runs["r1"].status, "accepted")

if __name__ == "__main__":
    unittest.main()
