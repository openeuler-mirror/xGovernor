"""SWE-bench implementation of the shared task interface."""

from __future__ import annotations

import json
import os
from pathlib import Path
from xgovernor_tasks.common.mode import MATERIALIZERS, ModeSpec
from xgovernor_tasks.common.paths import SANDBOX_PATHS, TaskPaths

from .materializer import NO_GIT_ROOT, TESTBED

SWEPRO_DATASET = "ScaleAI/SWE-bench_Pro"
SWELITE_DATASET = "princeton-nlp/SWE-bench_Lite"
SWEVERIFIED_DATASET = "SWE-bench/SWE-bench_Verified"
FORBIDDEN_COLUMNS = {"patch", "test_patch"}


def _format_field(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, indent=2)


# ---------------------------------------------------------------------------
# SWE-bench（swepro / swelite / sweverified）
# ---------------------------------------------------------------------------
class SweTask:
    """SWE-bench 风格任务：author 写 testcases.py，solver 改产品代码，pytest 打分。"""

    materialize_cwd = TESTBED

    def __init__(self, spec: ModeSpec, *, testbench: str, row: dict, split: str,
                 official_python: str | None = None):
        self.spec = spec
        self.testbench = testbench
        self.row = row
        self.split = split
        self.official_python = official_python
        self.official_status = None
        self.official_reason = ""
        self.paths = SANDBOX_PATHS
        self.runner = f"{SANDBOX_PATHS.workspace}/run_in_instance.sh"
        self.historyless_base_state_id: str | None = None

    def bind_prepared_root(self, state_id: str, materialization_output: str) -> None:
        for line in materialization_output.splitlines():
            marker, _, runner = line.partition(" ")
            if marker == NO_GIT_ROOT:
                if not runner.startswith("/"):
                    raise RuntimeError("the prepared SWE runner requires an absolute path")
                self.historyless_base_state_id = state_id
                self.paths = TaskPaths(TESTBED, TESTBED)
                self.runner = runner
                break

    # --- identity --------------------------------------------------------
    @property
    def instance_id(self) -> str:
        return str(self.row["instance_id"])

    @property
    def dataset_name(self) -> str:
        return {
            "swepro": SWEPRO_DATASET,
            "swelite": SWELITE_DATASET,
            "sweverified": SWEVERIFIED_DATASET,
        }[self.testbench]

    @property
    def display_name(self) -> str:
        return {
            "swepro": "SWE-bench Pro",
            "swelite": "SWE-bench Lite",
            "sweverified": "SWE-bench Verified",
        }[self.testbench]

    @property
    def testcases_path(self) -> str:
        return self.paths.repo_file(self.spec.oracle_rel_path)

    # --- task text -------------------------------------------------------
    def issue_text(self) -> str:
        if self.testbench in ("swelite", "sweverified"):
            sections = [("PROBLEM_STATEMENT", self.row.get("problem_statement", ""))]
        else:
            sections = [("PROBLEM_STATEMENT", self.row.get("problem_statement", ""))]
            if self.row.get("requirements"):
                sections.append(("REQUIREMENTS", self.row["requirements"]))
            if self.row.get("interface"):
                sections.append(("INTERFACE", self.row["interface"]))
        return "\n\n".join(
            f"[{name}]\n{_format_field(value)}"
            for name, value in sections
            if _format_field(value)
        )

    # --- materialize -----------------------------------------------------
    def materialize_script(self) -> str:
        return MATERIALIZERS[self.spec.materialize](self)

    @property
    def oracle_host_path(self) -> Path:
        return Path(os.environ.get("TMPDIR", "/tmp")) / "xiaoo-mcts-oracles" / self.spec.oracle_host_name
