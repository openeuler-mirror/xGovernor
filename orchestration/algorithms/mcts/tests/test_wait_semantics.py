import io
import unittest

from xgovernor_mcts.bridge.server import LifecycleServer
from xgovernor_mcts.bridge.stdio_transport import StdioTransport
from xgovernor_sdk.stdio_transport import FRAME_BYTES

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
        "search": {"max_iters": 5, "branching": 3},
        "granted_capabilities": ["snapshot", "fork", "agent_turn"],
    }


class WaitSemanticsTests(unittest.TestCase):
    def setUp(self):
        self.registry = RunRegistry()
        self.registry.initialize(init_params())
        self.registry.start(start_params())

    def test_long_report_crosses_stdio_without_splitting_business_events(self):
        stream = io.BytesIO()
        server = LifecycleServer(StdioTransport(writer=stream), registry=self.registry)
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
