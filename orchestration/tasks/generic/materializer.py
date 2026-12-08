"""Prepare a generic search root from the input workspace."""

from shlex import quote

from xgovernor_tasks.common.mode import MATERIALIZERS, register
from xgovernor_tasks.common.paths import paths_for
from xgovernor_tasks.common.workspace_paths import ORACLE_DIRECTORY


@register(MATERIALIZERS, "generic-clean-root")
def generic_clean_root(task) -> str:
    # The input is a private fork and may contain an oracle from an earlier run.
    directory = paths_for(task).repo_file(ORACLE_DIRECTORY)
    return f"rm -rf -- {quote(directory)}"


@register(MATERIALIZERS, "generic-noop")
def generic_noop(task) -> str:
    return "echo 'generic root state already materialized'"
