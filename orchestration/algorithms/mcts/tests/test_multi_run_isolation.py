import unittest
from types import SimpleNamespace

from xgovernor_sdk.protocol import notification
from xgovernor_sdk.rpc_transport import MockTransport
from xgovernor_algorithm_common.bridge.server import LifecycleServer


class MultiRunIsolationTests(unittest.TestCase):
    def test_server_routes_job_notification_by_run_id(self):
        class RecordingPeer:
            def __init__(self):
                self.messages = []

            def dispatch(self, message):
                self.messages.append(message)

        from xgovernor_mcts.bridge.lifecycle import RunRegistry
        server = LifecycleServer(MockTransport(), RunRegistry(), executor_factory=None)
        run1 = RecordingPeer()
        run2 = RecordingPeer()
        server.executors = {
            "run-1": SimpleNamespace(host=SimpleNamespace(peer=run1)),
            "run-2": SimpleNamespace(host=SimpleNamespace(peer=run2)),
        }

        message = notification(
            "host.job.started",
            {"run_id": "run-2", "job_id": "job-9", "sequence": 1},
        )
        server._dispatch_notification(message)

        self.assertEqual(run1.messages, [])
        self.assertEqual(run2.messages, [message])


if __name__ == "__main__":
    unittest.main()
