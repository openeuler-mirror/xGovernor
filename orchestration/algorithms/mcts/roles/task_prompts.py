"""Render Author and Solver requests from task data."""

from __future__ import annotations

from typing import Any


def prompts_for(task):
    mode = getattr(getattr(task, "spec", None), "id", None)
    if mode in {"generic", "opencode-generic"}:
        return GenericPrompts(task)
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
