"""SWE-bench plugin: testcases.py oracle, patch artifact and official connector."""

from xgovernor_tasks.common.mode import MODES, ModeSpec
from xgovernor_tasks.common.mode import OFFICIALS, register
from . import artifact, loader, materializer, scorer  # noqa: F401
from .official import evaluate


def configure_cli(parser) -> None:
    parser.add_argument("--testbench", choices=("swepro", "swelite", "sweverified"), default="sweverified")
    parser.add_argument("--instance-id", required=True, help="Exact SWE-bench instance_id")
    parser.add_argument("--split", default="test")


@register(OFFICIALS, "swe_official")
def submit(candidate_id, task, output_root, *, host, branch_id, wait_job):
    return evaluate(candidate_id, task, output_root, host=host, branch_id=branch_id, wait_job=wait_job)

MODES.register(
    ModeSpec(
        id="sweverified",
        name="SWE-bench Verified",
        load_task="swe_task",
        scorer="pytest",
        materialize="swe-instance",
        artifact_reader="git_diff",
        official_eval="swe_official",
        oracle_rel_path="testcases.py",
        oracle_host_name="testcases.py",
        exclude_oracle_from_patch=True,
        require_git_binary_patch=True,
        configure_cli=configure_cli,
        snapshot_scoring_oracle=True,
        evaluation_checks=scorer.checks,
    )
)
