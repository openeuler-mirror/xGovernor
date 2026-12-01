"""DeepSWE tasks supplied by the benchmark runner."""

from pathlib import Path

from xgovernor_tasks import limits
from xgovernor_tasks.common.mode import ARTIFACT_READERS, LOADERS, register
from xgovernor_tasks.common.patch_export import filter_workspace_patch
from xgovernor_tasks.generic.task import GenericTask


ORACLE_PATH = "verify.sh"


def product_patch(patch: str) -> str:
    return filter_workspace_patch(patch, oracle=ORACLE_PATH, skip_new_in_cache=False)


@register(LOADERS, "deepswe_task")
class DeepSWETask(GenericTask):
    prompt_repo = "."

    def __init__(self, spec, *, goal: str, oracle_dir: Path, task_id: str, root_state_id: str):
        super().__init__(spec, goal=goal, task_id=task_id)
        self.root_state_id = root_state_id
        self._oracle_dir = oracle_dir

    @property
    def oracle_host_path(self) -> Path:
        return self._oracle_dir / self.spec.oracle_host_name


@register(ARTIFACT_READERS, "deepswe_patch")
def read_patch(candidate_id, task, *, host, branch_id, wait_job=None, **kwargs):
    return "", product_patch(host.diff(branch_id, task.root_state_id, timeout_ms=limits.operation_ms()))
