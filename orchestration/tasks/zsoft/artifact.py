"""Read the selected ZSoft PoC through HostCapabilities."""
from __future__ import annotations
import hashlib

from xgovernor_tasks import limits
from xgovernor_tasks.common.mode import ARTIFACT_READERS, register
from .flow import extract_poc


@register(ARTIFACT_READERS, "poc_file")
def poc_file(candidate_id, task, *, host, branch_id, with_identity=False, **kwargs):
    poc = extract_poc(host, branch_id, task)
    if poc is None:
        raise RuntimeError(f"no PoC at {task.poc_sandbox_path} for {candidate_id}")
    data, _path = poc
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        text = "(omitted: non-UTF-8 file)"
    if "\x00" in text:
        text = "(omitted: binary file)"
    limit = limits.candidate_file_chars()
    if limit is not None and len(text) > limit:
        text = text[:limit] + "\n... (truncated)"
    if with_identity:
        return task.poc_filename, text, hashlib.sha256(data).hexdigest()
    return task.poc_filename, text
