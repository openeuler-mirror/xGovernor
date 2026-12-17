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
        score = prior.get("feedback")
        results = prior.get("pytest_output")
        if results and score is not None:
            results = f"score={score}\n\n{results}"
        elif not results:
            results = str(score) if score is not None else "(no verification output)"
        return (
            f"{results.rstrip()}\n\n"
            "Fix the product code if necessary.\n"
            "If you identify a checker defect, report it to the Author using <query>.\n\n"
            "Keep the original task requirements."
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
