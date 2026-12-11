import os
import unittest
from unittest.mock import patch

from xgovernor_tasks import limits


class TaskLimitsTests(unittest.TestCase):
    def test_retry_count_matches_deployment_unsigned_decimal_format(self):
        for raw in ("", "+1", "-0", " 1", "1_0", "１", "4294967296"):
            with self.subTest(raw=raw), patch.dict(os.environ, {"XGOVERNOR_TRANSIENT_RETRIES": raw}):
                with self.assertRaises(ValueError):
                    limits.transient_retries()
