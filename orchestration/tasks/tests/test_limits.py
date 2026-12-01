import os
import unittest
from unittest.mock import MagicMock, patch

from xgovernor_tasks import limits
from xgovernor_tasks.zsoft import flow


class TaskLimitsTests(unittest.TestCase):
    def test_defaults_and_shared_overrides(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(limits.evaluation_seconds(), 180)
            self.assertEqual(limits.evaluation_seconds(swebench=True), 1800)
            self.assertEqual(limits.transient_retries(), 3)
            self.assertIsNone(limits.operation_ms())
        with patch.dict(os.environ, {
            "XGOVERNOR_EVALUATION_TIMEOUT_SECS": "75",
            "XGOVERNOR_TRANSIENT_RETRIES": "0",
        }):
            self.assertEqual(limits.evaluation_seconds(), 75)
            self.assertEqual(limits.evaluation_seconds(swebench=True), 75)
            self.assertEqual(limits.transient_retries(), 0)

    def test_retry_count_matches_deployment_unsigned_decimal_format(self):
        for raw in ("", "+1", "-0", " 1", "1_0", "１", "4294967296"):
            with self.subTest(raw=raw), patch.dict(os.environ, {"XGOVERNOR_TRANSIENT_RETRIES": raw}):
                with self.assertRaises(ValueError):
                    limits.transient_retries()

    def test_zsoft_preflight_wrapper_leaves_room_for_the_result(self):
        with (
            patch.dict(os.environ, {"XGOVERNOR_EVALUATION_TIMEOUT_SECS": "91"}),
            patch.object(flow, "_preflight_supported", return_value=True),
            patch.object(flow, "BenchmarkBranch") as branch,
        ):
            session = branch.return_value
            session.exec.return_value = MagicMock(stdout=b"ZSOFT_PREFLIGHT_EXIT=124", stderr=b"")
            session.read.return_value = b""
            result = flow.preflight_poc(None, "branch", None, b"", wait_job=None)
        command, = session.exec.call_args.args
        self.assertTrue(command.startswith("XG_EVALUATION_SECONDS=91\n"))
        self.assertEqual(session.exec.call_args.kwargs["timeout_ms"], 151_000)
        self.assertEqual(result[0], 124)
