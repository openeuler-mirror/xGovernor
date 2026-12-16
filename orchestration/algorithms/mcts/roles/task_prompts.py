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
        return (
            f"{self.task.issue_text()}\n\n"
            "Work inside the repository with the tools available to you."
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
        return f"Task: “{self.task.issue_text()}”"

    def step_author(self, prior: dict[str, Any], *, node_id: str = "") -> str:
        snapshot = (prior.get("memory") or prior.get("query") or "").strip()
        return (
            f"{snapshot or '(no new findings)'}\n\n"
            "Keep the original verification requirements.\n"
            "Reply with only DONE."
        )
