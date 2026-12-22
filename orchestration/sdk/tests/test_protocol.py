"""Host rejections and completion cross-references."""
import unittest

from xgovernor_sdk.host_client import RpcHostCapabilities
from xgovernor_sdk.protocol import (
    ProtocolError, RpcErrorCode, error, host_rpc_rejected, validate_completion_result,
)
from xgovernor_sdk.rpc_transport import MockTransport


class ProtocolTests(unittest.TestCase):
    def test_host_rejection_preserves_method_code_and_data(self):
        wire = MockTransport()
        host = RpcHostCapabilities(wire, plugin_id="test", run_id="run", granted={"release"})
        data = {"kind": "rejected", "code": "branch_busy", "message": "in use"}
        wire.recv = lambda timeout: error(wire.sent[-1]["id"], RpcErrorCode.BRANCH_BUSY, "busy", data)
        with self.assertRaises(ProtocolError) as caught:
            host.release("branch", timeout_ms=None, idempotency_key="release")
        rejection = caught.exception
        self.assertTrue(host_rpc_rejected(rejection, "host.release", code=RpcErrorCode.BRANCH_BUSY))
        self.assertEqual(rejection.data, data)
        self.assertFalse(host_rpc_rejected(rejection, "host.fork"))
        self.assertFalse(host_rpc_rejected(ProtocolError(str(rejection)), "host.release"))

    def test_selected_candidate_requires_matching_plan(self):
        candidate = {"candidate_id": "c", "state_id": "s", "score": 1,
                     "evaluation_version": "1", "summary": "", "evidence_refs": []}
        plan = {"kind": "continue_from_state", "state_id": "s", "base_state_id": "root"}
        result = {"status": "completed", "summary": "", "answer": "", "stop_reason": "completed",
                  "selected_candidate_id": "c", "candidates": [candidate], "evidence": [],
                  "limitations": [], "apply_plan": plan}
        validate_completion_result(result)
        for invalid in (None, dict(plan, state_id="wrong")):
            with self.subTest(plan=invalid), self.assertRaises(ProtocolError):
                validate_completion_result(dict(result, apply_plan=invalid))
