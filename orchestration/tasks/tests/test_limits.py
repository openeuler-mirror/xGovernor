import os
import unittest
from unittest.mock import patch

from xgovernor_tasks import limits


class TaskLimitsTests(unittest.TestCase):
    def test_defaults_and_shared_overrides(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(limits.evaluation_seconds(), 180)
            self.assertEqual(limits.transient_retries(), 3)
            self.assertIsNone(limits.operation_ms())
        with patch.dict(os.environ, {
            "XGOVERNOR_EVALUATION_TIMEOUT_SECS": "75",
            "XGOVERNOR_TRANSIENT_RETRIES": "0",
        }):
            self.assertEqual(limits.evaluation_seconds(), 75)
            self.assertEqual(limits.transient_retries(), 0)

    def test_retry_count_matches_deployment_unsigned_decimal_format(self):
        for raw in ("", "+1", "-0", " 1", "1_0", "１", "4294967296"):
            with self.subTest(raw=raw), patch.dict(os.environ, {"XGOVERNOR_TRANSIENT_RETRIES": raw}):
                with self.assertRaises(ValueError):
                    limits.transient_retries()
