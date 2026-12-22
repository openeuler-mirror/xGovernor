import threading
import time
import unittest

from xgovernor_sdk.rpc_transport import MockTransport, RpcPeer


def init_params():
    return {"plugin_id": "mcts", "supported_api_versions": ["mcts.rpc.v1"], "host_version": "fake", "available_capabilities": ["snapshot", "fork", "agent_turn", "inspect", "exec", "file_read", "file_write", "diff", "release"]}


class P1MockTests(unittest.TestCase):
    def permission_reply(self, handler=None):
        wire = MockTransport()
        peer = RpcPeer(wire)
        peer.permission = handler
        peer.dispatch({"jsonrpc": "2.0", "id": "decision-7", "method": "plugin.permission",
                       "params": {"run_id": "run", "branch_id": "b", "job_id": "j",
                                  "category": "read", "title": "query", "paths": []}})
        reply = wire.take_sent()
        return reply["id"], reply["result"]["decision"]

    def test_permission_reply_uses_request_id(self):
        self.assertEqual(self.permission_reply(lambda p: "allow" if p["category"] == "read" else "reject"),
                         ("decision-7", "allow"))

    def test_permission_without_handler_rejects_request(self):
        self.assertEqual(self.permission_reply(), ("decision-7", "reject"))

    def test_managed_merge_turn_keeps_role_and_policy(self):
        from xgovernor_mcts.bridge.launch_spec import configure_profiles
        from xgovernor_sdk.host_client import RpcHostCapabilities
        wire = MockTransport()
        host = RpcHostCapabilities(wire, plugin_id="mcts", run_id="run", granted={"agent_turn"})
        configure_profiles(host, "generic")
        wire.recv = lambda timeout: {"id": wire.sent[-1]["id"], "result": {"job_id": "j", "status": "accepted"}}
        host.agent_turn("b", "merge", timeout_ms=None, idempotency_key="key", profile="memory-merge")
        params = wire.sent[0]["params"]
        self.assertEqual(params["profile"], "memory-merge")
        self.assertEqual(params["tool_policy"], dict.fromkeys(("read", "write", "exec"), "deny"))

    def test_rpc_peer_concurrent_calls_route_reversed_responses(self):
        transport = MockTransport()
        peer = RpcPeer(transport, external_dispatch=True)
        count = 20
        results = [None] * count

        def worker(index):
            response = peer.call(
                "host.agent_turn",
                {
                    "plugin_id": "mcts",
                    "run_id": "r1",
                    "branch_id": f"b{index}",
                    "input": "go",
                    "idempotency_key": f"i{index}",
                    "timeout_ms": 1000,
                },
                timeout=2,
            )
            results[index] = response["result"]["job_id"]

        threads = [
            threading.Thread(target=worker, args=(index,))
            for index in range(count)
        ]
        for thread in threads:
            thread.start()

        requests = []
        for _ in range(count):
            request = transport.take_sent(2.0)
            self.assertIsNotNone(request)
            requests.append(request)
        # Answer in reverse order to prove each waiting call is matched by id.
        for request in reversed(requests):
            peer.dispatch(
                {
                    "jsonrpc": "2.0",
                    "id": request["id"],
                    "result": {
                        "job_id": f"job-{request['params']['branch_id']}",
                        "status": "accepted",
                    },
                }
            )

        for thread in threads:
            thread.join()
        self.assertEqual(results, [f"job-b{index}" for index in range(count)])

if __name__ == "__main__": unittest.main()

class LifecycleServerMockTests(unittest.TestCase):
    def test_stdio_lifecycle_dispatch(self):
        from xgovernor_algorithm_common.bridge.server import LifecycleServer
        from xgovernor_sdk.protocol import request

        class StubExecutor:
            """Lifecycle-only runner; no benchmark or model work is performed."""
            def __init__(self, params, transport, emit, *, strategy=None):
                import threading
                self.emit = emit
                self.thread = threading.Thread(
                    target=lambda: emit("plugin.started", {"summary": "mock running"}),
                    daemon=True,
                )
                self.host = type("Host", (), {"peer": None})()

            def cancel(self, reason):
                return None

        transport = MockTransport()
        from xgovernor_mcts.bridge.lifecycle import RunRegistry
        server = LifecycleServer(transport, RunRegistry(), executor_factory=StubExecutor)
        caps = init_params()['available_capabilities']
        init = server.handle(request(1, 'plugin.initialize', {**init_params()}))
        self.assertEqual(init['result']['api_version'], 'mcts.rpc.v1')
        start_params = {'plugin_id':'mcts','run_id':'r1','session_id':'s','turn_id':'t','root_state_id':'state-root','goal':'g','content':'','granted_capabilities':caps}
        self.assertIsNone(server.handle(request(2,'plugin.start',start_params)))
        start_reply = None
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            message = transport.take_sent(0.1)
            if message is None:
                continue
            if message.get('id') == 2:
                start_reply = message
                break
        self.assertIsNotNone(start_reply)
        self.assertEqual(start_reply['result']['status'],'accepted')
        self.assertIsNone(server.handle(request(3,'plugin.wait',{'plugin_id':'mcts','run_id':'r1','after_sequence':0,'timeout_ms':0})))
        wait = None
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            message = transport.take_sent(0.1)
            if message is None:
                continue
            if message.get('id') == 3:
                wait = message
                break
        self.assertIsNotNone(wait)
        self.assertIn(wait['result']['status'], {'accepted', 'running'})
        self.assertEqual(server.handle(request(4,'plugin.shutdown',{'plugin_id':'mcts','grace_period_ms':0}))['result']['status'],'stopped')
