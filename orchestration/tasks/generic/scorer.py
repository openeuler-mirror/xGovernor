"""Generic search reward: run the Author-generated verification entrypoint.

The generic checker is a language-neutral shell script in a reserved directory
of the branch repository. The Author decides which test framework or build/run
commands to invoke (pytest, npm test, mvn test, go test,
gcc + binary run, ...) and reports one ``PASS``/``FAIL`` line per check; the
script exits 0 only when every check passes.
"""

from __future__ import annotations

from xgovernor_tasks import limits
import re
from typing import Any, Callable

from xgovernor_tasks.common.benchmark_util import (
    Evaluation,
    completed_exit_code,
    completed_output,
    operation_key,
    push_testcases,
    wait_completed,
)
from xgovernor_tasks.common.mode import SCORERS, register

from xgovernor_tasks.common.paths import paths_for

_PASS_RE = re.compile(r"^\s*(?:[^:\n]*:\s*)?PASS\b", re.MULTILINE | re.IGNORECASE)
_FAIL_RE = re.compile(r"^\s*(?:[^:\n]*:\s*)?FAIL\b", re.MULTILINE | re.IGNORECASE)


def checks(output: str) -> list[dict]:
    return [{"result": verdict, "line": line.strip()} for line in output.splitlines()
            for verdict, pattern in (("pass", _PASS_RE), ("fail", _FAIL_RE)) if pattern.match(line)]


@register(SCORERS, "generic_test")
def generic_test(
    host: Any,
    branch_id: str,
    task: Any,
    oracle: Any = None,
    *,
    wait_job: Callable[[Any], Any],
) -> Evaluation:
    """Run the Author's verification script in the branch."""
    paths = paths_for(task)
    script = task.spec.oracle_rel_path
    push_testcases(host, branch_id, oracle, repo_path=paths.repo_file(script))
    receipt = host.exec(
        branch_id,
        ["env", "-u", "BASH_ENV", "bash", "--noprofile", "--norc", "--", script],
        cwd=paths.repository,
        timeout_ms=limits.evaluation_ms(),
        idempotency_key=operation_key(branch_id, "generic-test", script),
    )
    job = wait_completed(receipt, wait_job)
    output = completed_output(job)
    exit_code = completed_exit_code(job)
    passes = len(_PASS_RE.findall(output))
    fails = len(_FAIL_RE.findall(output))
    # A non-zero exit with no FAIL line means the script aborted before it could
    # mark the failing check (for example `set -e`). Never reward that as full.
    if exit_code != 0 and fails == 0 and passes > 0:
        fails = 1
    if passes or fails:
        score = passes / (passes + fails)
    else:
        # No PASS/FAIL markers at all violates the output contract.
        score = 0.0
    return Evaluation(score, output, exit_code == 0 and passes > 0 and fails == 0)
