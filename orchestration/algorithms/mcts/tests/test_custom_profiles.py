"""Prompt profiles use per-run templates and retain generic role permissions."""
from pathlib import Path
import hashlib
import json
from unittest.mock import patch
from xgovernor_sdk.rpc_transport import MockTransport
from xgovernor_sdk.host_client import RpcHostCapabilities
from xgovernor_algorithm_common.roles.prompt_profile import ProfileRenderer, load_snapshot, validate_snapshot
from types import SimpleNamespace
import unittest

from xgovernor_mcts.bridge.launch_spec import configure_profiles, load_manifest
from xgovernor_mcts.bridge.managed import DEFAULTS, normalize_parameters
from xgovernor_mcts.engine.executor import BenchmarkStrategy
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.generic.task import GenericTask


class ProfileTests(unittest.TestCase):
    def setUp(self):
        self.task = GenericTask(MODES.get("generic"), task_id="test", goal="goal")
        self.generic = BenchmarkStrategy(self.task)

    def render(self, roles=None, turns=None):
        snapshot = {"name": "test", "templates": roles or {}, "turn_templates": turns or {}}
        validate_snapshot(snapshot)
        return ProfileRenderer(self.task, {"goal": "goal", "content": "{{goal}}"}, snapshot, manifest=load_manifest())

    def test_partial_roles_and_turns(self):
        renderer = self.render({"solver-init": "{{goal}} {{content}}"},
                               {"author-step": "review {{findings}}"})
        self.assertEqual(renderer.init_solver(), "goal {{goal}}\n\n" + self.generic._prompts.init_solver())
        self.assertEqual(renderer.step_author({"memory": "abc"}),
                         renderer.role_prompt("author-step") + "\n\nreview abc")
        self.assertEqual(renderer.init_author(),
                         renderer.role_prompt("author-init") + "\n\n" + self.generic._prompts.init_author())

    def test_dynamic_solver_and_replay(self):
        renderer = self.render({"solver-step": "score={{score}} {{parent_solution}}"},
                               {"solver-step": "{{feedback}} {{query}} {{reflection}}"})
        parent = SimpleNamespace(score=0.5, pytest_output="failure", feedback="",
                                 solution="prior", reflection="r", query="q", parent=object())
        prompt = BenchmarkStrategy(self.task, renderer=renderer)._prompt(parent)
        self.assertEqual(prompt, "score=0.5 prior\n\nfailure q r")
        wire = MockTransport()
        host = RpcHostCapabilities(wire, plugin_id="mcts", run_id="run", granted={"agent_turn"},
                                   profile_prompt=renderer.role_prompt)
        configure_profiles(host, "generic")
        for i in range(2):
            wire.recv = lambda timeout: {"id": wire.sent[-1]["id"], "result": {"job_id": str(i), "status": "accepted"}}
            host.agent_turn("b", prompt, profile="solver-step", timeout_ms=None, idempotency_key=str(i))
            self.assertEqual(wire.sent[-1]["params"]["input"], str(prompt))
        self.assertNotIn("score=0.5 prior", self.generic._prompt(parent))

    def test_turn_only_and_selector_contract(self):
        renderer = self.render(turns={"solver-init": "turn {{repo_path}}"})
        self.assertEqual(renderer.init_solver(), renderer.role_prompt("solver-init") + "\n\nturn " + self.task.prompt_repo)
        other = self.render({"submission-selector": "Rank for {{goal}}"})
        self.assertTrue(other.role_prompt("submission-selector").endswith("SELECTED: candidate_XX"))
        self.assertNotEqual(other.init_solver(), renderer.init_solver())
        a, b = SimpleNamespace(), SimpleNamespace()
        configure_profiles(a, "generic")
        b.profile_prompt = other.role_prompt
        configure_profiles(b, "generic")
        self.assertEqual(a.profile_policies, b.profile_policies)
        self.assertEqual(a.profile_prompt("memory-merge"), b.profile_prompt("memory-merge"))

    def test_invalid_overrides_and_default_parameters(self):
        self.assertEqual(normalize_parameters([DEFAULTS.copy()]), DEFAULTS)
        for text in ("{{unknown}}", "{{score}}", "{{goal", "  "):
            with self.assertRaises(ValueError):
                self.render({"author-init": text})
        for role in ("solver-step", "author-step", "submission-selector"):
            with self.assertRaises(ValueError):
                self.render(turns={role: "missing required field"})

    def test_frozen_content_and_digest(self):
        data = json.dumps({"name": "test", "templates": {"author-init": "original"}}).encode()
        metadata = {"sha256": hashlib.sha256(data).hexdigest()}
        with patch.object(Path, "read_bytes", return_value=data):
            self.assertEqual(load_snapshot(metadata)["templates"]["author-init"], "original")
        with patch.object(Path, "read_bytes", return_value=data + b" "):
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                load_snapshot(metadata)

    def test_author_and_solver_turn_values(self):
        renderer = self.render({"author-step": "review", "author-init": "init"},
                               {"author-init": "{{oracle_path}}", "author-step": "check {{findings}}",
                                "solver-step": "{{feedback}} / {{score}}"})
        self.assertEqual(renderer.step_author({"query":"case"}), "review\n\ncheck case")
        self.assertEqual(renderer.init_author(), "init\n\n" + self.task.prompt_repo + "/" + self.task.spec.oracle_rel_path)
        self.assertEqual(renderer.step_solver({"pytest_output":"err","feedback":"1"}),
                         renderer.role_prompt("solver-step") + "\n\nerr / 1")
