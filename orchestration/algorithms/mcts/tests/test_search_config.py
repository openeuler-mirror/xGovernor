"""P1 config passthrough and fork_policy resolution tests."""
from __future__ import annotations

import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch

import jsonschema

from xgovernor_mcts.engine.fork_policy import resolve_fork_policy
from xgovernor_mcts.engine.executor import RunExecutor
from xgovernor_mcts.engine.mcts_coordinator import Coordinator, Node
from xgovernor_sdk.rpc_transport import MockTransport

from test_plugin_safety_gates import _params

SCHEMA_PATH = Path(__file__).resolve().parents[1] / "resources" / "run-config-v1.schema.json"
SCHEMA = json.loads(SCHEMA_PATH.read_text())


def _config(**overrides):
    config = {
        "max_iters": 3,
        "branching": 2,
        "task": {"mode": "generic", "arguments": {}},
    }
    config.update(overrides)
    return config


class SchemaConfigTests(unittest.TestCase):
    def test_new_params_are_accepted(self):
        jsonschema.validate(_config(
            search_policy="versioned",
            fork_policy="pre_write",
            challenge=True,
            challenge_mode="all_pass",
        ), SCHEMA)

    def test_invalid_enum_is_rejected(self):
        with self.assertRaises(jsonschema.ValidationError):
            jsonschema.validate(_config(search_policy="bogus"), SCHEMA)

    def test_defaults_are_declared(self):
        self.assertEqual(SCHEMA["properties"]["search_policy"]["default"], "default")
        self.assertEqual(SCHEMA["properties"]["fork_policy"]["default"], "fixed")
        self.assertEqual(SCHEMA["properties"]["challenge"]["default"], False)
        self.assertEqual(SCHEMA["properties"]["challenge_mode"]["default"], "any_pass")


class ResolveForkPolicyTests(unittest.TestCase):
    def test_managed_field_wins_over_env(self):
        with patch.dict(os.environ, {"XIAOO_MCTS_FORK_AFTER_TOOLS": "1"}, clear=False):
            self.assertEqual(resolve_fork_policy({"fork_policy": "fixed"}), "fixed")

    def test_legacy_env_dynamic(self):
        with patch.dict(os.environ, {"XIAOO_MCTS_FORK_AFTER_TOOLS": "1"}, clear=False):
            self.assertEqual(resolve_fork_policy(None), "dynamic")

    def test_default_fixed(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(resolve_fork_policy(None), "fixed")
            self.assertEqual(resolve_fork_policy({}), "fixed")

    def test_managed_pre_write(self):
        self.assertEqual(resolve_fork_policy({"fork_policy": "pre_write"}), "pre_write")


class RunExecutorConfigTests(unittest.TestCase):
    def _executor(self, *, managed=None, capabilities=None):
        params = _params()
        if capabilities is not None:
            params["granted_capabilities"] = capabilities
        return RunExecutor(params, MockTransport(), lambda *_: None,
                           managed_parameters=managed)

    def test_defaults_when_managed_empty(self):
        ex = self._executor(managed={})
        self.assertEqual(ex.search_policy, "default")
        self.assertEqual(ex.fork_policy, "fixed")
        self.assertFalse(ex.challenge)
        self.assertEqual(ex.challenge_mode, "any_pass")
        self.assertIsNone(ex.should_fork)

    def test_managed_passthrough(self):
        ex = self._executor(managed={
            "search_policy": "versioned",
            "fork_policy": "pre_write",
            "challenge": True,
            "challenge_mode": "all_pass",
        })
        self.assertEqual(ex.search_policy, "versioned")
        self.assertEqual(ex.fork_policy, "pre_write")
        self.assertTrue(ex.challenge)
        self.assertEqual(ex.challenge_mode, "all_pass")
        self.assertIsNone(ex.should_fork)

    def test_dynamic_with_job_progress_builds_callback(self):
        caps = ["snapshot", "fork", "agent_turn", "exec", "file_read", "file_write",
                "release", "job_progress"]
        ex = self._executor(managed={"fork_policy": "dynamic"}, capabilities=caps)
        self.assertEqual(ex.fork_policy, "dynamic")
        self.assertIsNotNone(ex.should_fork)

    def test_dynamic_without_job_progress_degrades_to_fixed(self):
        ex = self._executor(managed={"fork_policy": "dynamic"})
        self.assertEqual(ex.fork_policy, "fixed")
        self.assertIsNone(ex.should_fork)
        self.assertTrue(ex._fork_disabled_reason)

    def test_legacy_env_dynamic(self):
        caps = ["snapshot", "fork", "agent_turn", "exec", "file_read", "file_write",
                "release", "job_progress"]
        with patch.dict(os.environ, {"XIAOO_MCTS_FORK_AFTER_TOOLS": "1"}, clear=False):
            ex = self._executor(managed=None, capabilities=caps)
        self.assertEqual(ex.fork_policy, "dynamic")
        self.assertIsNotNone(ex.should_fork)


class CoordinatorConfigTests(unittest.TestCase):
    def test_stores_new_policy_fields(self):
        root = Node("root", state_id="s")
        coordinator = Coordinator(
            root, host=object(), run_context=object(), step=lambda *a: None,
            max_expansions=1, search_policy="versioned", fork_policy="pre_write",
            challenge=True, challenge_mode="all_pass",
        )
        self.assertEqual(coordinator.search_policy, "versioned")
        self.assertEqual(coordinator.fork_policy, "pre_write")
        self.assertTrue(coordinator.challenge)
        self.assertEqual(coordinator.challenge_mode, "all_pass")


if __name__ == "__main__":
    unittest.main()
