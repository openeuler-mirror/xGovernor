"""Paths in the task's execution environment."""

from dataclasses import dataclass
from posixpath import join


@dataclass(frozen=True)
class TaskPaths:
    workspace: str
    repository: str

    def repo_file(self, relative_path: str) -> str:
        return join(self.repository, relative_path)


SANDBOX_PATHS = TaskPaths("/home/user/workspace", "/home/user/workspace/repo")
WORKTREE_PATHS = TaskPaths(".", ".")


def paths_for(task) -> TaskPaths:
    paths = getattr(task, "paths", None)
    if paths is not None:
        return paths
    if getattr(task, "prompt_repo", None) == ".":
        return WORKTREE_PATHS
    return SANDBOX_PATHS
