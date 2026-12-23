"""Validate and render the two independent prompt layers for one managed run."""
import hashlib
import json
from pathlib import Path

from xgovernor_algorithm_common.bridge.launch_spec import resolve_profile_source
from xgovernor_algorithm_common.catalog import PROFILE_ROLES
from xgovernor_algorithm_common.roles.task_prompts import prompts_for
from xgovernor_sdk.host_client import RenderedPrompt


def render_template(role, template, values, *, turn=False):
    """Substitute named placeholders once, without executing template code."""
    import re
    allowed = {"goal", "content", "repo_path"}
    if role == "solver-step":
        allowed.update(("score", "feedback", "parent_solution"))
    if turn:
        if role == "solver-step":
            allowed.update(("query", "reflection"))
        if role in ("author-init", "author-step"):
            allowed.add("oracle_path")
        if role == "author-step":
            allowed.add("findings")
    pattern = re.compile(r"\{\{\s*([a-zA-Z_]\w*)\s*\}\}")
    if turn:
        required = {"solver-step": "feedback", "author-step": "findings"}.get(role)
        if required and required not in pattern.findall(template):
            raise ValueError(f"{role}: turn template requires {{{{{required}}}}}")
    rest = pattern.sub("", template)
    if "{{" in rest or "}}" in rest:
        raise ValueError(f"{role}: malformed prompt placeholder")

    def replace(match):
        key = match[1]
        if key not in allowed:
            raise ValueError(f"{role}: unsupported prompt variable {key}")
        return str(values.get(key, ""))

    return pattern.sub(replace, template)


def validate_snapshot(profile):
    name = profile["name"]
    if (not isinstance(name, str) or not 1 <= len(name) <= 128
            or any(c.isspace() or ord(c) < 32 or 127 <= ord(c) < 160 for c in name)):
        raise ValueError("invalid prompt profile name")
    templates = profile["templates"]
    turns = profile.get("turn_templates", {})
    if not templates and not turns:
        raise ValueError("empty prompt profile")
    for layer, turn in ((templates, False), (turns, True)):
        for role, text in layer.items():
            if role not in PROFILE_ROLES or (turn and not PROFILE_ROLES[role]):
                raise ValueError("unsupported prompt role")
            if not text.strip() or "\0" in text:
                raise ValueError(f"{role}: empty or invalid prompt")
            render_template(role, text, {}, turn=turn)


def load_snapshot(metadata):
    data = Path("prompt-profile.json").read_bytes()
    if hashlib.sha256(data).hexdigest() != metadata["sha256"]:
        raise ValueError("prompt profile snapshot digest mismatch")
    profile = json.loads(data)
    validate_snapshot(profile)
    return profile


class ProfileRenderer:
    """Resolve both layers before the strategy captures a replayable turn."""

    def __init__(self, task, params, profile, *, manifest=None):
        self.manifest = manifest
        self.fallback = prompts_for(task)
        self.templates = profile["templates"]
        self.turns = profile.get("turn_templates", {})
        self.values = {"goal": params["goal"], "content": params.get("content", ""),
                       "repo_path": task.prompt_repo,
                       "oracle_path": f"{task.prompt_repo}/{task.spec.oracle_rel_path}"}

    def role_prompt(self, role, values=None):
        if role not in self.templates:
            return resolve_profile_source("generic", role, manifest=self.manifest).read_text()
        text = render_template(role, self.templates[role], values or self.values)
        if role == "submission-selector":
            text += "\n\nChoose one supplied candidate. Reply with exactly one line:\nSELECTED: candidate_XX"
        return text

    def _render(self, role, fallback, prior=None):
        prior = prior or {}
        values = dict(self.values, score=prior.get("feedback", ""),
                      feedback=prior.get("pytest_output") or "", parent_solution=prior.get("solution") or "",
                      query=prior.get("query") or "", reflection=prior.get("reflection") or "",
                      findings=(prior.get("memory") or prior.get("query") or "").strip())
        turn = (render_template(role, self.turns[role], values, turn=True)
                if role in self.turns else fallback())
        return RenderedPrompt(self.role_prompt(role, values) + "\n\n" + turn)

    def init_solver(self):
        return self._render("solver-init", self.fallback.init_solver)

    def step_solver(self, prior=None):
        return self._render("solver-step", lambda: self.fallback.step_solver(prior), prior)

    def init_author(self, *, reference_example_paths=None):
        return self._render("author-init", lambda: self.fallback.init_author(
            reference_example_paths=reference_example_paths))

    def step_author(self, prior, *, node_id=""):
        return self._render("author-step", lambda: self.fallback.step_author(prior, node_id=node_id), prior)
