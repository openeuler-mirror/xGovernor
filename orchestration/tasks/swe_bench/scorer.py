"""SWE search reward: generated oracle pytest pass rate in the instance."""
from xgovernor_tasks.common.benchmark_util import (
    operation_key, push_testcases, run_solver_pytest, score_pytest, wait_completed,
)
from xgovernor_tasks.common.mode import SCORERS, register
from xgovernor_tasks.common.paths import paths_for


@register(SCORERS, 'pytest')
def pytest(host, branch_id, task, oracle=None, *, wait_job):
    # The author writes the oracle in the live branch.  A local oracle path is
    # optional for CLI integrations that materialize it outside the plugin.
    paths = paths_for(task)
    oracle_rel_path = task.spec.oracle_rel_path
    if oracle is not None and getattr(oracle, 'is_file', lambda: False)():
        push_testcases(host, branch_id, oracle, repo_path=paths.repo_file(oracle_rel_path))
    if getattr(task, "historyless_base_state_id", None) is not None:
        receipt = host.exec(
            branch_id, [task.runner, "pytest", oracle_rel_path], cwd=paths.repository,
            timeout_ms=600_000, idempotency_key=operation_key(branch_id, "pytest", oracle_rel_path),
        )
        result = wait_completed(receipt, wait_job)
    else:
        result = run_solver_pytest(host, branch_id, wait_job=wait_job, oracle=oracle_rel_path)
    return score_pytest(result)
