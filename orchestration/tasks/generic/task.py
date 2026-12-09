"""Generic code-task implementation of the shared task interface."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from xgovernor_tasks.common.mode import MATERIALIZERS, ModeSpec
from xgovernor_tasks.common.paths import SANDBOX_PATHS, TaskPaths
from xgovernor_tasks.common.workspace_paths import ORACLE_DIRECTORY

SANDBOX_WORKSPACE = SANDBOX_PATHS.workspace
SANDBOX_REPO = SANDBOX_PATHS.repository
ORACLE_PATH = f"{ORACLE_DIRECTORY}/verify.sh"
TASK_JSON = f"{SANDBOX_WORKSPACE}/.mcts/task.json"


class GenericTask:
    """A user-provided open-ended code task with no dataset or official judge."""

    prompt_repo = SANDBOX_REPO

    def __init__(
        self,
        spec: ModeSpec,
        *,
        task_id: str,
        goal: str = "",
        task_spec: dict[str, Any] | None = None,
        paths: TaskPaths | None = None,
    ):
        self.spec = spec
        self.paths = paths
        if paths is not None and self.prompt_repo == SANDBOX_REPO:
            self.prompt_repo = paths.repository
        self.task_id = task_id
        self.goal = goal
        self.task_spec = task_spec or {}

    # --- identity --------------------------------------------------------
    @property
    def instance_id(self) -> str:
        return self.task_id

    @property
    def display_name(self) -> str:
        return "Generic Code Task"

    def issue_text(self) -> str:
        return self.goal or self.task_id

    # --- materialize -----------------------------------------------------
    def materialize_script(self) -> str:
        return MATERIALIZERS[self.spec.materialize](self)

    @property
    def oracle_host_path(self) -> Path:
        return (
            Path(os.environ.get("TMPDIR", "/tmp"))
            / "xiaoo-mcts-oracles"
            / self.spec.oracle_host_name
        )

    def task_json(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "goal": self.issue_text(),
        }
