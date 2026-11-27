"""Task operations over the execution interface."""

from collections.abc import Callable
from pathlib import Path

from xgovernor_sdk.host_api import HostCapabilities

from .benchmark_util import completed_exit_code, completed_output, login_script
from .paths import paths_for


def describe(task) -> str:
    issue_text = getattr(task, "issue_text", None)
    return str(issue_text() if callable(issue_text) else task)


def prepare(
    task,
    host: HostCapabilities,
    root_state_id: str,
    run_id: str,
    *,
    remaining_ms: Callable[[], int],
    wait_job: Callable,
) -> str:
    """Materialize the task and return a snapshot of its clean root."""
    branch = host.fork(
        root_state_id, timeout_ms=remaining_ms(), idempotency_key=f"{run_id}:task-root:fork",
    )["branch_id"]
    try:
        bootstrap = getattr(task, "bootstrap_prepare", None)
        if bootstrap is not None:
            bootstrap(host, branch)
        root = "/testbed" if getattr(task, "prepared_root", False) else paths_for(task).workspace
        receipt = host.exec(
            branch, login_script(task.materialize_script()), cwd=root,
            timeout_ms=remaining_ms(), idempotency_key=f"{run_id}:materialize",
        )
        job = wait_job(receipt)
        exit_code = completed_exit_code(job)
        if exit_code != 0:
            output = completed_output(job)
            raise RuntimeError(f"task materialization failed (exit {exit_code}): {output[-4000:]}")
        post = getattr(task, "bootstrap_post", None)
        if post is not None:
            post(host, branch, wait_job=wait_job)
        state_id = host.snapshot(
            branch, timeout_ms=remaining_ms(), idempotency_key=f"{run_id}:task-root-clean",
        )["state_id"]
        bind = getattr(task, "bind_prepared_root", None)
        if bind is not None:
            bind(root_state_id, completed_output(job))
        return state_id
    finally:
        host.release(
            branch, timeout_ms=remaining_ms(), idempotency_key=f"{run_id}:task-root:release",
        )


def evaluate(task, host: HostCapabilities, branch_id: str, oracle, *, wait_job, scorer=None):
    if scorer is None:
        scorer = task.spec.scorer_fn()
    return scorer(host, branch_id, task, oracle, wait_job=wait_job)


def artifact_reader(task, *, files=False):
    spec = getattr(task, "spec", None)
    if getattr(spec, "id", None) == "opencode-generic":
        from xgovernor_tasks.generic.artifact import generic_files, generic_repo

        return generic_files if files else generic_repo
    accessor = "artifact_files_fn" if files else "artifact_reader_fn"
    resolve = getattr(spec, accessor, None)
    return resolve() if resolve is not None else None


def export(task, candidate_id: str, *, host: HostCapabilities, branch_id: str, wait_job, files=False):
    reader = artifact_reader(task, files=files)
    if reader is None:
        return {} if files else ("", "")
    return reader(candidate_id, task, host=host, branch_id=branch_id, wait_job=wait_job)


def official_evaluator(task):
    resolve = getattr(getattr(task, "spec", None), "official_fn", None)
    return resolve() if resolve is not None else None


def official_evaluate(
    task, candidate_id: str, output_root: Path, *, host: HostCapabilities, branch_id: str, wait_job,
):
    evaluator = official_evaluator(task)
    if evaluator is None:
        return None
    return evaluator(candidate_id, task, output_root, host=host, branch_id=branch_id, wait_job=wait_job)
