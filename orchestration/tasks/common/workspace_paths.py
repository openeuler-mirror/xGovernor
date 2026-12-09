"""Path policy for product workspace artifacts."""

import os
import re
from pathlib import PurePosixPath

ORACLE_DIRECTORY = ".xgovernor"
CACHE_DIRECTORIES = (
    "node_modules", ".venv", "venv", "__pycache__", "target", "dist", "build",
    ".mypy_cache", ".pytest_cache",
)
SKIP_DIRS = (".git", *CACHE_DIRECTORIES)
_SCRATCH_DIRECTORY = re.compile(r"mcts-(?:solver|verify)\.[A-Za-z0-9]{6}")


def exclude_workspace_path(
    path: PurePosixPath, *, directory=False, include_vcs=False,
    exclude_caches=True, exclude_private=True,
) -> bool:
    parts = path.parts
    if not include_vcs and ".git" in parts:
        return True
    if exclude_private and parts[:1] == (ORACLE_DIRECTORY,):
        return True
    directories = parts if directory else parts[:-1]
    return (
        exclude_caches and any(part in CACHE_DIRECTORIES for part in directories)
    ) or (
        exclude_private and any(_SCRATCH_DIRECTORY.fullmatch(part) for part in directories)
    )


def _raise_walk_error(error):
    raise error


def iter_product_paths(*, include_vcs=False):
    for parent, dirs, files in os.walk(".", followlinks=False, onerror=_raise_walk_error):
        root = PurePosixPath(parent)
        dirs[:] = sorted(
            name for name in dirs
            if not exclude_workspace_path(root / name, directory=True, include_vcs=include_vcs)
        )
        yield from (root / name for name in dirs)
        for name in sorted(files):
            path = root / name
            if not exclude_workspace_path(path, include_vcs=include_vcs):
                yield path
