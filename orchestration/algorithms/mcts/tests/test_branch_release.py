import unittest
from unittest.mock import Mock

from xgovernor_mcts.engine.branch_release import BranchReleaseFailed, release_branch
from xgovernor_mcts.engine.executor import HostJobFailed



def failed_job():
    return HostJobFailed({"failure": {"code": "operation_result_unknown", "message": "original error"}})


class BranchReleaseTests(unittest.TestCase):
    def test_unknown_release_is_not_reissued_and_preserves_original_failure(self):
        host = Mock()
        host.release.side_effect = TimeoutError("release response lost")
        original = failed_job()
        with self.assertRaises(BranchReleaseFailed) as failed:
            with release_branch(host, "branch", timeout_ms=1500, idempotency_key="release"):
                raise original
        self.assertIs(failed.exception.original, original)
        host.release.assert_called_once()
