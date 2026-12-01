"""Read the selected ZSoft PoC through HostCapabilities."""
from __future__ import annotations
from xgovernor_tasks.common.mode import ARTIFACT_READERS, register
from .flow import extract_poc

MAX_DIFF_CHARS = 60_000

@register(ARTIFACT_READERS, "poc_file")
def poc_file(candidate_id, task, *, host, branch_id, **kwargs):
    poc = extract_poc(host, branch_id, task)
    if poc is None:
        raise RuntimeError(f"no PoC at {task.poc_sandbox_path} for {candidate_id}")
    data, _path = poc
    return task.poc_filename, data.decode("utf-8", errors="replace")[:MAX_DIFF_CHARS]
