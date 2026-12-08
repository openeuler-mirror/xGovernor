"""只读的 LLM 提交选择器：在满分/并列最高分节点里挑最终提交物。

确定性回退选“最深叶子”；选择器运行环境从 author 最新版 fork（不继承候选补丁）；
输出为 ``SELECTED: candidate_XX`` 单行，不再要求结构化 JSON。

候选产物类型与评分维度仍由模式注册层决定；``prompt_submission_selector.txt``
里的 ``DIMENSIONS:`` 行声明评分维度（名字:上限，逗号分隔）。
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from xgovernor_mcts import limits
from xgovernor_mcts.bridge.launch_spec import LaunchSpecError, resolve_profile_source
from xgovernor_mcts.engine.branch_release import BranchReleaseFailed, release_branch
from xgovernor_sdk.job_registry import INCOMPLETE_TURN_OUTCOMES
from xgovernor_tasks.common import interface as task_ops
from xgovernor_tasks.common.benchmark_util import operation_key


PROFILE_ID = "submission-selector"
MAX_CANDIDATES = 10

_DIMENSIONS_RE = re.compile(
    r"^\s*DIMENSIONS\s*:\s*(.+?)\s*$", re.MULTILINE | re.IGNORECASE
)
_DEFAULT_DIMENSIONS = [
    ("task_alignment", 35.0),
    ("root_cause", 25.0),
    ("regression_safety", 25.0),
    ("implementation_quality", 15.0),
]


@dataclass(frozen=True)
class Candidate:
    label: str
    node: Any
    artifact_sha256: str
    status: str
    artifact: str


def _iter_tree(node: Any):
    yield node
    for child in node.children:
        yield from _iter_tree(child)


def _node_score(node: Any) -> float:
    return float(node.score)


def _selector_prompt_path(task: Any) -> Path | None:
    """Resolve the registered selector profile."""
    mode = getattr(getattr(task, "spec", None), "id", None)
    if mode == "opencode-generic":
        mode = "generic"
    try:
        path = resolve_profile_source(mode, "submission-selector")
    except LaunchSpecError:
        return None
    return path if path.is_file() else None


def _rubric_text(task: Any = None) -> str:
    """从模式提示词目录读 selector rubric（含 DIMENSIONS: 行）。"""
    path = _selector_prompt_path(task)
    if path is not None:
        return path.read_text(encoding="utf-8")
    return (
        "You are the final submission reviewer. Select the single candidate most "
        "likely to satisfy the task. Every candidate passed the self-tests (admission "
        "gate only); judge the actual artifact, not claims. Extract atomic requirements "
        "from the task, evaluate every candidate against every requirement with concrete "
        "evidence, score independently, and mark eligible=false only for direct evidence "
        "of a fatal flaw.\n"
    )


def _dimensions(task: Any = None) -> list[tuple[str, float]]:
    """解析模式提示词里的 DIMENSIONS: 行；缺省用 SWE 风格维度。"""
    text = _rubric_text(task)
    m = _DIMENSIONS_RE.search(text)
    if not m:
        return _DEFAULT_DIMENSIONS
    dims: list[tuple[str, float]] = []
    for part in m.group(1).split(","):
        part = part.strip()
        if not part:
            continue
        bits = re.split(r"\s*[:：]\s*", part, maxsplit=1)
        if len(bits) != 2 or not bits[1].strip().replace(".", "", 1).isdigit():
            continue
        dims.append((bits[0].strip(), float(bits[1].strip())))
    return dims or _DEFAULT_DIMENSIONS


def _read_artifact(node, task, host, wait_job, *, emit=None, check=None):
    try:
        branch = host.fork(node.state_id, timeout_ms=limits.host_operation_ms(),
                           idempotency_key=f"selector:{node.node_id}:artifact-fork")
    except Exception as exc:
        raise RuntimeError(f"fork: {exc}") from exc
    branch_id = branch["branch_id"]
    with release_branch(
        host, branch_id, timeout_ms=limits.host_operation_ms(),
        idempotency_key=f"selector:{node.node_id}:artifact-release", emit=emit, check=check,
    ):
        material = task_ops.export(
            task, node.node_id, host=host, branch_id=branch_id, wait_job=wait_job,
            with_identity=True,
        )
        if not material[1].strip():
            raise RuntimeError("empty artifact")
        return material


def candidate_rank(node: Any) -> tuple[int, bool, int]:
    return node.depth, not node.children, node.progress_sequence


def candidate_eligible(node: Any, required_revision: int | None = None) -> bool:
    if getattr(node, "failed", False):
        return False
    failures = getattr(node, "retest_failures", {})
    if required_revision is not None:
        if required_revision not in node.evaluations or required_revision in failures:
            return False
    elif failures and (node.oracle_version is None or max(failures) >= node.oracle_version):
        return False
    if not getattr(node, "stop_reason", None):
        return True
    version = node.oracle_version if required_revision is None else required_revision
    evaluation = node.evaluations.get(version)
    return evaluation is not None and evaluation[2] is True


def collect_candidates(
    root: Any, task: Any, *, min_score: float = 1.0, host=None, wait_job=None,
    on_exclusion=None, required_revision: int | None = None, emit=None, check=None,
) -> list[Candidate]:
    report = on_exclusion or (lambda _: None)
    unique: dict[str, Candidate] = {}
    for node in _iter_tree(root):
        if (node is root or not node.state_id or not candidate_eligible(node, required_revision)
                or _node_score(node) < min_score):
            continue
        if len(unique) >= MAX_CANDIDATES:
            report(f"Candidate {node.node_id}: candidate count reached ({MAX_CANDIDATES})")
            continue
        try:
            status, artifact, *identity = _read_artifact(node, task, host, wait_job, emit=emit, check=check)
        except BranchReleaseFailed:
            raise
        except Exception as exc:
            report(f"Candidate {node.node_id} excluded: artifact {exc}")
            continue
        digest = identity[0] if identity else hashlib.sha256(artifact.encode()).hexdigest()
        previous = unique.get(digest)
        if previous is None:
            unique[digest] = Candidate(f"candidate_{len(unique) + 1:02d}", node, digest,
                                       status, artifact)
        elif (_node_score(node), candidate_rank(node)) > (_node_score(previous.node), candidate_rank(previous.node)):
            report(f"Candidate {previous.node.node_id} duplicates {node.node_id}")
            unique[digest] = Candidate(previous.label, node, digest, status, artifact)
        else:
            report(f"Candidate {node.node_id} duplicates {previous.node.node_id}")
    return list(unique.values())


def _build_prompt(task: Any, candidates: list[Candidate]) -> str:
    dims = _dimensions(task)
    dim_desc = "; ".join(f"{name} 0-{maximum:g}" for name, maximum in dims)
    parts = [
        _rubric_text(task).strip(),
        "All candidates carry the tree's top self-test scores — admission gate only; "
        "do not award points for test results or candidate claims. Judge the actual "
        "artifact.",
        f"Score independently (total sums to 100): {dim_desc}.",
        "\n[TASK]\n" + task_ops.describe(task),
    ]
    remaining = limits.selection_material_chars()
    for candidate in candidates:
        artifact = candidate.artifact[:remaining]
        if remaining is not None:
            if len(artifact) < len(candidate.artifact):
                suffix = "\n... (material limit reached)"
                artifact = (artifact[:max(0, remaining - len(suffix))] + suffix)[:remaining]
            remaining -= len(artifact)
        label = "artifact omitted (material limit reached)" if candidate.artifact and not artifact else "artifact"
        parts.append(
            f"\n[{candidate.label}]\n"
            f"node={candidate.node.node_id}\n"
            + (f"stop_reason={candidate.node.stop_reason}\n" if getattr(candidate.node, "stop_reason", None) else "")
            +
            f"status:\n{candidate.status or '(clean except shown artifact)'}\n"
            f"{label}:\n{artifact if candidate.artifact else '(empty artifact)'}"
        )
    parts.append(
        "\nInternally evaluate every candidate using the dimensions above, then "
        "select the single candidate most likely to satisfy the task.\n"
        "Do not output JSON. You may inspect the repository with read-only tools "
        "(read, grep, glob, list). Do not edit, write, or run commands.\n"
        "Your final answer must end with exactly one line:\n"
        "SELECTED: candidate_XX"
    )
    return "\n".join(parts)


_SELECTED_RE = re.compile(r"SELECTED:\s*(candidate_\d+)", re.IGNORECASE)


def _parse_selection(raw: str, labels: set[str], task: Any = None) -> str:
    """Return the single selected candidate label from a plain-text response."""
    del task  # retained for call-site compatibility
    matches = _SELECTED_RE.findall(raw)
    if not matches:
        raise ValueError("selector response has no SELECTED line")
    winner = matches[-1]
    if winner not in labels:
        raise ValueError(f"unknown candidate {winner!r}")
    return winner


def select_node(
    root: Any,
    task: Any,
    fallback: Any,
    *,
    min_score: float | None = None,
    host=None,
    wait_job=None,
    on_event: Callable[[str, dict], None] | None = None,
    on_exclusion: Callable[[str], None] | None = None,
    selector_parent_state_id: str | None = None,
    selector_inherit_history: bool | None = None,
    required_revision: int | None = None,
    check=None,
) -> Any:
    """Choose from verified material, with the passed deterministic fallback."""
    if host is None or wait_job is None:
        return fallback
    gate = 1.0 if min_score is None else min_score
    notes = []
    candidates = collect_candidates(
        root, task, min_score=gate, host=host, wait_job=wait_job, on_exclusion=notes.append,
        required_revision=required_revision, emit=on_event, check=check,
    )
    if on_exclusion:
        for note in notes:
            on_exclusion(note)
    if not candidates:
        raise RuntimeError("No eligible candidate material could be read: " + "; ".join(notes))
    if len(candidates) == 1:
        return candidates[0].node
    if not any(candidate.node is fallback for candidate in candidates):
        fallback = max((candidate.node for candidate in candidates), key=candidate_rank)
    try:
        if on_event:
            on_event("plugin.progress", {
                "summary": (
                    f"submission selector candidates={len(candidates)} "
                    f"min_score={gate} nodes={[c.node.node_id for c in candidates]}"
                ),
            })
        material_limit = limits.selection_material_chars()
        material_size = sum(len(candidate.artifact) for candidate in candidates)
        if on_exclusion and material_limit is not None and material_size > material_limit:
            on_exclusion(f"selection_max_chars={material_limit}, actual={material_size}")
        prompt = _build_prompt(task, candidates)
        labels = {c.label for c in candidates}
        fork_state_id = selector_parent_state_id or getattr(fallback, "state_id", None)
        if not fork_state_id:
            return fallback
        inherit_history = True if selector_inherit_history is None else bool(selector_inherit_history)
        fresh_session = {} if inherit_history else {"inherit_history": False}
        branch = host.fork(
            fork_state_id, timeout_ms=limits.host_operation_ms(),
            idempotency_key=operation_key(fork_state_id, "selector:fork", prompt),
            **fresh_session,
        )
        with release_branch(
            host, branch["branch_id"], timeout_ms=limits.host_operation_ms(),
            idempotency_key=operation_key(branch["branch_id"], "selector:release"),
            emit=on_event, check=check,
        ):
            receipt = host.agent_turn(branch["branch_id"], prompt, profile=PROFILE_ID,
                                      timeout_ms=limits.selection_model_ms(), idempotency_key=operation_key(branch["branch_id"], "selector:turn", prompt))
            completed = wait_job(receipt)
            outcome = completed.get("outcome") if isinstance(completed, dict) else getattr(completed, "outcome", None)
            if outcome in INCOMPLETE_TURN_OUTCOMES:
                if on_exclusion:
                    on_exclusion(f"Selector stopped with {outcome}; fallback={fallback.node_id}")
                return fallback
            raw = completed.get("output", "") if isinstance(completed, dict) else getattr(completed, "output", "")
            try:
                winner = _parse_selection(raw, labels, task=task)
            except ValueError as parse_error:
                repair_prompt = (
                    "Your previous response did not contain a valid final selection.\n"
                    f"Parser error: {parse_error}\n"
                    "Reply with exactly one line:\n"
                    "SELECTED: candidate_XX"
                )
                receipt = host.agent_turn(
                    branch["branch_id"], repair_prompt, profile=PROFILE_ID,
                    timeout_ms=limits.selection_model_ms(),
                    idempotency_key=operation_key(branch["branch_id"], "selector:repair", repair_prompt),
                )
                completed = wait_job(receipt)
                raw = completed.get("output", "") if isinstance(completed, dict) else getattr(completed, "output", "")
                winner = _parse_selection(raw, labels, task=task)
        selected = next(c for c in candidates if c.label == winner).node
        if on_event:
            on_event("plugin.progress", {
                "summary": (
                    f"submission selector selected {selected.node_id} "
                    f"winner={winner} fallback={fallback.node_id}"
                ),
            })
        return selected
    except BranchReleaseFailed:
        raise
    except Exception as exc:
        if on_event:
            on_event("plugin.progress", {
                "summary": (
                    f"submission selector fell back after error: {exc}; "
                    f"fallback={fallback.node_id}"
                ),
            })
        return fallback

