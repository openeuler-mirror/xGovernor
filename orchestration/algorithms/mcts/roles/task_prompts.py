"""Render Author and Solver requests from task data."""

from __future__ import annotations

from typing import Any

from xgovernor_tasks.common.paths import SANDBOX_PATHS


def prompts_for(task):
    mode = getattr(getattr(task, "spec", None), "id", None)
    if mode in {"generic", "opencode-generic"}:
        return GenericPrompts(task)
    if mode == "deepswe":
        return DeepSWEPrompts(task)
    if mode == "sweverified":
        return SwePrompts(task)
    return task


class GenericPrompts:
    def __init__(self, task):
        self.task = task

    def init_solver(self) -> str:
        goal = self.task.issue_text()
        return "\n\n".join(
            [
                f"Repository: {self.task.prompt_repo}",
                "Task: implement or fix the product code so it satisfies the requirement below.",
                goal,
                "Work inside the repository with the tools available to you. You may run "
                "your own checks, but the final deliverable is the product code under the "
                "repository. Do not modify the Author's verification script.",
            ]
        )

    def step_solver(self, prior: dict[str, Any] | None = None) -> str:
        prior = prior or {}
        feedback = str(prior.get("feedback", ""))
        pytest_output = str(
            prior.get("pytest_output")
            or prior.get("feedback")
            or "(no verification output)"
        )
        goal = self.task.issue_text()
        return "\n\n".join(
            [
                f"Repository: {self.task.prompt_repo}",
                "The latest verification finished with the result below. Analyze it and "
                "continue fixing/implementing the product code.",
                "Verification result:",
                f"score={feedback}",
                pytest_output,
                "Original task:",
                goal,
                "Only change product code needed to satisfy the task; if the verification "
                "itself looks wrong, report that concern to the Author instead of gaming it.",
            ]
        )

    def init_author(self, *, reference_example_paths: list[str] | None = None) -> str:
        goal = self.task.issue_text()
        return "\n\n".join(
            [
                "You are the verification author for a generic code task.",
                f"Repository: {self.task.prompt_repo}",
                "Write the verification entrypoint at "
                f"{self.task.prompt_repo}/{self.task.spec.oracle_rel_path} that checks whether the "
                "product code satisfies the task.",
                "Read the repository as evidence. Create the script's parent directory "
                "if needed and write only the verification script.",
                "Task:",
                goal,
            ]
        )

    def step_author(self, prior: dict[str, Any], *, node_id: str = "") -> str:
        snapshot = (prior.get("memory") or prior.get("query") or "").strip()
        return "\n\n".join(
            [
                f"Revise the verification script at "
                f"{self.task.prompt_repo}/{self.task.spec.oracle_rel_path} once "
                "using these merged solver findings.",
                snapshot or "(no new findings)",
                self.task.issue_text(),
            ]
        )


class DeepSWEPrompts(GenericPrompts):
    def init_solver(self) -> str:
        return self.task.goal

    def step_solver(self, prior=None) -> str:
        prior = prior or {}
        feedback = str(prior.get("feedback", ""))
        pytest_output = str(
            prior.get("pytest_output")
            or prior.get("feedback")
            or "(no verification output)"
        )
        return "\n\n".join(
            [
                self.task.goal,
                "Parent verification result:",
                f"score={feedback}",
                pytest_output,
            ]
        )


def _constraints_block(*lines: str) -> str:
    return "Constraints:\n" + "\n".join(f"- {line}" for line in lines)


class SwePrompts:
    def __init__(self, task):
        self.task = task

    def _workspace_instruction(self) -> str:
        if self.task.historyless_base_state_id is None:
            return ""
        return (
            f"This instance uses {self.task.paths.repository} in place of {SANDBOX_PATHS.repository}. "
            f"Use {self.task.runner} in place of {SANDBOX_PATHS.workspace}/run_in_instance.sh.\n\n"
        )

    def init_solver(self) -> str:
        repository = self.task.paths.repository
        return self._workspace_instruction() + "\n\n".join(
            [
                f"Repository: {repository}",
                "Task: Fix the bug described below so the behavior illustrated in the problem statement is correct.",
                _constraints_block(
                    f"You may modify only product code under {repository}/ that is relevant to this bug.",
                    "You may run the repository's own existing tests to verify your fix "
                    "(always name the project's own test dirs/files explicitly, e.g. `pytest tests/`; "
                    "do not run bare `pytest` from the repo root).",
                    f"Use {self.task.runner} for commands inside the instance container.",
                ),
                self.task.issue_text(),
            ]
        )

    def step_solver(self, prior: dict[str, str] | None = None) -> str:
        if not prior or not prior.get("pytest_output"):
            raise ValueError("step_solver requires parent pytest_output")
        score = prior.get("feedback", "")
        header = f"Test result for {self.task.testcases_path}"
        if score != "":
            header = f"{header} (score={score})"
        repository = self.task.paths.repository
        return self._workspace_instruction() + "\n\n".join(
            [
                f"Repository: {repository}",
                f"The orchestrator ran tests on {self.task.testcases_path}. "
                "Analyze the failure below and fix the product code.",
                f"{header}:\n\n{prior['pytest_output']}",
                f"Task: Analyze the test failure and fix the issue in product code under {repository}/. "
                "If the output instead shows a generated-test or execution-mechanism defect, leave product code and "
                "test infrastructure unchanged and report it to Author as test_bug.",
                _constraints_block(
                    f"Do not modify or run {self.task.testcases_path}. You may READ it to gauge current coverage.",
                    "Base your analysis on the orchestrator test output above; do not re-run "
                    f"{self.task.testcases_path} to confirm.",
                    f"Avoid bare `pytest` from the repo root which would collect {self.task.testcases_path}; "
                    "leave its execution to the orchestrator.",
                    "You may run the repository's own existing tests to verify your fix "
                    "(scope the command to the project's own test dirs/files, e.g. `pytest tests/`).",
                    "Do not install packages or adjust test execution infrastructure to rescue generated tests; "
                    f"use {self.task.runner} only for scoped product/repository checks.",
                ),
            ]
        )

    def init_author(self, *, reference_example_paths: list[str] | None = None) -> str:
        ready = (
            f"Repository is at {self.task.paths.repository} (materialized from the {self.task.display_name} instance). "
            f"Python/pytest/pip run inside the instance container via {self.task.runner}; "
            f"read the repository as evidence, but write only {self.task.testcases_path}."
        )
        parts = [ready]
        parts.append(self.task.issue_text())
        return self._workspace_instruction() + "\n\n".join(parts)

    def step_author(self, prior: dict[str, str], *, node_id: str = "") -> str:
        snapshot = (prior.get("memory") or prior.get("query") or "").strip()
        header = (
            "Merged solver findings from memory — revise testcases.py once using this "
            "snapshot. Raise the bar for gaps; fix/remove broken oracles for test_bug."
        )
        body = snapshot if snapshot else "(memory snapshot empty — no test revision needed)"
        return self._workspace_instruction() + f"{header}\n\n{body}\n\n{self.task.issue_text()}"
