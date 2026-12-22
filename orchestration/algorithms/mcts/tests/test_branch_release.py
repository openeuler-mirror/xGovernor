import unittest
from unittest.mock import Mock

from xgovernor_algorithm_common.engine.branch_release import BranchReleaseFailed, release_branch
from xgovernor_algorithm_common.engine.strategy import HostJobFailed
from xgovernor_sdk.protocol import ProtocolError, RpcErrorCode


def failed_job():
    return HostJobFailed({"failure": {"code": "operation_result_unknown", "message": "original error"}})


class BranchReleaseTests(unittest.TestCase):
    def test_confirmed_busy_retries_with_a_fresh_key(self):
        host, clock = Mock(), Mock()
        host.release.side_effect = [
            ProtocolError("busy", method="host.release", code=RpcErrorCode.BRANCH_BUSY), None,
        ]
        with release_branch(host, "b", timeout_ms=None, idempotency_key="release", clock=clock):
            pass
        self.assertEqual([call.kwargs["idempotency_key"] for call in host.release.call_args_list],
                         ["release", "release:after-busy:1"])

    def test_unknown_release_is_not_reissued_and_preserves_original_failure(self):
        host = Mock()
        host.release.side_effect = TimeoutError("release response lost")
        original = failed_job()
        with self.assertRaises(BranchReleaseFailed) as failed:
            with release_branch(host, "branch", timeout_ms=1500, idempotency_key="release"):
                raise original
        self.assertIs(failed.exception.original, original)
        host.release.assert_called_once()
