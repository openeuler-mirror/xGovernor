"""ZSoft plugin: verify.py oracle, single-file PoC and judge connector."""

from xgovernor_tasks.common.mode import MODES, ModeSpec
from xgovernor_tasks.common.mode import OFFICIALS, register
from . import artifact, loader, materializer, scorer  # noqa: F401
from .official import evaluate


def configure_cli(parser) -> None:
    parser.add_argument("--task-id", help="ZSoft L1 task id")
    parser.add_argument("--tasks-dir", default=None, help="zsoft-l1 tasks directory")
    parser.add_argument("--list-tasks", action="store_true", help="list available task ids")


@register(OFFICIALS, "zsoft_official")
def submit(candidate_id, task, output_root, *, host, branch_id, wait_job):
    return evaluate(candidate_id, task, output_root, host=host, branch_id=branch_id, wait_job=wait_job)

MODES.register(
    ModeSpec(
        id="zsoft",
        name="ZSoft L1 (CVE PoC)",
        load_task="zsoft_task",
        scorer="zsoft-verify",
        materialize="zsoft-bundle",
        artifact_reader="poc_file",
        official_eval="zsoft_official",
        oracle_rel_path="verify.py",
        oracle_host_name="verify.py",
        env={"E2B_TEMPLATE_NAME": "zsoft-docker"},
        configure_cli=configure_cli,
    )
)
