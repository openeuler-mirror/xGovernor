"""Artifact reader for the generic code-task mode.

Generic tasks are open-ended and have no official evaluator, so the final
deliverable is the repository's product files. The sandbox may lack Git metadata,
therefore this reader lists and reads files instead of relying on ``git diff``.
"""

from __future__ import annotations

from xgovernor_tasks import limits
import base64
import hashlib
import inspect
import posixpath
import warnings
from typing import Any

from xgovernor_tasks.common.benchmark_util import completed_exit_code, completed_output, operation_key, wait_completed
from xgovernor_tasks.common.mode import ARTIFACT_FILES_READERS, ARTIFACT_READERS, register
from xgovernor_tasks.common import workspace_paths
from xgovernor_tasks.common.paths import paths_for

# Keep the artifact bounded for all consumers (selector prompt, result.answer,
# artifact.txt). Heavy dependency/cache directories are never part of a code
# deliverable; binary files are skipped; large files are truncated.
_OMIT_PREVIEW = 20
_LIST_FILES = inspect.getsource(workspace_paths) + r"""
import base64
import stat
import sys

files = bytearray()
for path in iter_product_paths():
    if stat.S_ISREG(os.lstat(path).st_mode):
        files.extend(os.fsencode(path) + b"\0")
sys.stdout.buffer.write(base64.b64encode(files))
"""


class FileArtifact(dict[str, str]):
    """File contents with paths omitted after read failures."""

    def __init__(self):
        super().__init__()
        self.omitted: list[str] = []


def _list_files(task, host, branch_id, candidate_id, operation, wait_job):
    repo = paths_for(task).repository
    receipt = host.exec(
        branch_id,
        ["python3", "-I", "-B", "-c", _LIST_FILES],
        cwd=repo,
        timeout_ms=limits.operation_ms(),
        idempotency_key=operation_key(branch_id, operation, candidate_id),
    )
    job = wait_completed(receipt, wait_job)
    status = completed_exit_code(job)
    output = completed_output(job)
    if status != 0:
        raise RuntimeError(f"file enumeration exited with {status}: {output}")
    truncated = job.get("truncated") if isinstance(job, dict) else getattr(job, "truncated", False)
    if truncated:
        raise RuntimeError("file enumeration output was truncated")
    # GNU and macOS base64 can wrap lines or append a final LF.
    paths = base64.b64decode(output.replace("\n", ""), validate=True).decode("utf-8")
    if paths and not paths.endswith("\0"):
        raise RuntimeError("file enumeration returned an incomplete path")
    return [
        posixpath.join(repo, path.removeprefix("./"))
        for path in sorted(set(paths.split("\0")[:-1]))
    ]


@register(ARTIFACT_READERS, "generic_repo")
def generic_repo(
    candidate_id: str,
    task: Any,
    *,
    host: Any,
    branch_id: str,
    wait_job: Any = None,
    with_identity: bool = False,
    **kwargs: Any,
) -> tuple[str, str] | tuple[str, str, str]:
    """Export the repository as a bounded, readable text artifact."""
    if wait_job is None:
        raise RuntimeError("generic_repo requires wait_job for host command receipts")
    paths = _list_files(task, host, branch_id, candidate_id, "artifact:list", wait_job)

    parts: list[str] = []
    omitted: list[str] = []
    unreadable: list[str] = []
    total = 0
    identity = hashlib.sha256()
    for path in paths:
        try:
            data = host.file_read(branch_id, path, timeout_ms=limits.operation_ms())
        except Exception as exc:
            if with_identity:
                raise RuntimeError(f"{path}: {exc}") from exc
            unreadable.append(path)
            continue
        if with_identity:
            name = path.encode()
            for part in (name, data):
                identity.update(len(part).to_bytes(8, "big"))
                identity.update(part)
        byte_limit = limits.candidate_file_bytes()
        if byte_limit is not None and len(data) > byte_limit:
            raise RuntimeError(f"{path}: candidate_file_max_bytes={byte_limit}, actual={len(data)}")
        if b"\x00" in data:
            omitted.append(path)
            continue
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            omitted.append(path)
            continue
        if not text.strip():
            continue

        truncated = False
        file_limit = limits.candidate_file_chars()
        if file_limit is not None and len(text) > file_limit:
            text = text[:file_limit] + "\n... (truncated)"
            truncated = True
        total_limit = limits.candidate_total_chars()
        remaining = None if total_limit is None else total_limit - total
        if remaining is not None and remaining <= 0:
            omitted.append(path)
            continue
        if remaining is not None and len(text) > remaining:
            text = text[:remaining] + "\n... (truncated)"
            truncated = True
        if truncated:
            omitted.append(path)

        parts.append(f"### {path}\n{text.rstrip()}")
        total += len(text) + 8

    status = f"{len(parts)} file(s)"
    if unreadable:
        preview = ", ".join(unreadable[:_OMIT_PREVIEW])
        notice = f"{len(unreadable)} file(s) omitted after read failure: {preview}"
        status += f"; {notice}"
        parts.append(notice)
    if omitted:
        preview = ", ".join(omitted[:_OMIT_PREVIEW])
        status += f"; omitted/truncated: {preview}"
    artifact = "\n\n".join(parts)
    return (status, artifact, identity.hexdigest()) if with_identity else (status, artifact)


@register(ARTIFACT_FILES_READERS, "generic_files")
def generic_files(
    candidate_id: str,
    task: Any,
    *,
    host: Any,
    branch_id: str,
    wait_job: Any = None,
    **kwargs: Any,
) -> FileArtifact:
    """Export the repository as ``{repo-relative path: full content}``.

    Unlike ``generic_repo`` (which produces a bounded prompt/answer string),
    this reader returns the real file contents the host needs to write the
    final deliverable back into the originating session. It reuses the same
    directory exclusions and UTF-8 gate, but does not truncate individual
    files to the prompt-oriented character budget; the host applies its own
    per-file/total byte caps before writing.
    """
    if wait_job is None:
        raise RuntimeError("generic_files requires wait_job for host command receipts")
    paths = _list_files(task, host, branch_id, candidate_id, "artifact-files:list", wait_job)

    workspace = paths_for(task).workspace
    files = FileArtifact()
    for path in paths:
        rel = posixpath.relpath(path, workspace)
        if not rel or rel == "." or rel == ".." or rel.startswith("../"):
            continue
        try:
            data = host.file_read(branch_id, path, timeout_ms=limits.operation_ms())
        except Exception:
            files.omitted.append(rel)
            warnings.warn(f"Omitted {rel}: file read failed", RuntimeWarning, stacklevel=2)
            continue
        file_limit = limits.candidate_file_bytes()
        if b"\x00" in data or (file_limit is not None and len(data) > file_limit):
            files.omitted.append(rel)
            continue
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            files.omitted.append(rel)
            continue
        files[rel] = text
    return files
