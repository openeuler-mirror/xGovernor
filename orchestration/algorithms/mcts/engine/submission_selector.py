"""可选、只读的 LLM 提交选择器：在满分/并列最高分节点里挑最终提交物。

union 版：候选产物类型（git diff / PoC 文件）和评分维度都由模式注册层决定——
任务层的 export 接口读取候选产物，``prompt_submission_selector.txt``
里的 ``DIMENSIONS:`` 行声明评分维度（名字:上限，逗号分隔），因此新增模式只需
改提示词文件，不必碰本模块。

默认只收集满分节点（score >= 1.0）；``min_score`` 可放低门槛比较并列最高分。
LLM 总是对并列最高分候选做最终挑选；只有候选为空/唯一或调用失败时才回退。
与 MCTS 调度完全解耦。
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from xgovernor_mcts import limits
from xgovernor_mcts.bridge.launch_spec import LaunchSpecError, resolve_profile_source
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


def _read_artifact(node, task, host, wait_job, report=None):
    try:
        branch = host.fork(node.state_id, timeout_ms=limits.host_operation_ms(),
                           idempotency_key=f"selector:{node.node_id}:artifact-fork")
    except Exception as exc:
        raise RuntimeError(f"fork: {exc}") from exc
    branch_id = branch["branch_id"]
    try:
        material = task_ops.export(
            task, node.node_id, host=host, branch_id=branch_id, wait_job=wait_job,
            with_identity=True,
        )
        if not material[1].strip():
            raise RuntimeError("empty artifact")
        return material
    finally:
        try:
            host.release(branch_id, timeout_ms=limits.host_operation_ms(),
                         idempotency_key=f"selector:{node.node_id}:artifact-release")
        except Exception as exc:
            if report:
                report(f"Candidate {node.node_id}: cleanup failed: {exc}")
            else:
                raise


def candidate_eligible(node: Any) -> bool:
    if not getattr(node, "stop_reason", None):
        return True
    evaluation = node.evaluations.get(node.oracle_version)
    return evaluation is not None and evaluation[2] is True


def collect_candidates(
    root: Any, task: Any, *, min_score: float = 1.0, host=None, wait_job=None,
    on_exclusion=None,
) -> list[Candidate]:
    report = on_exclusion or (lambda _: None)
    unique: dict[str, Candidate] = {}
    for node in _iter_tree(root):
        if node is root or not node.state_id or not candidate_eligible(node) or _node_score(node) < min_score:
            continue
        if len(unique) >= MAX_CANDIDATES:
            report(f"Candidate {node.node_id}: candidate count reached ({MAX_CANDIDATES})")
            continue
        try:
            status, artifact, *identity = _read_artifact(node, task, host, wait_job, report)
        except Exception as exc:
            report(f"Candidate {node.node_id} excluded: artifact {exc}")
            continue
        digest = identity[0] if identity else hashlib.sha256(artifact.encode()).hexdigest()
        if digest in unique:
            report(f"Candidate {node.node_id} duplicates {unique[digest].node.node_id}")
        else:
            unique[digest] = Candidate(f"candidate_{len(unique) + 1:02d}", node, digest,
                                       status, artifact)
    return list(unique.values())


def _build_prompt(task: Any, candidates: list[Candidate]) -> str:
    dims = _dimensions(task)
    dim_names = [name for name, _max in dims]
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
    schema_fields = ", ".join(f'"{name}":0' for name in dim_names)
    parts.append(
        "\nReturn JSON only. Evaluate every candidate exactly once. The program will "
        "recompute totals and select by: eligible first, total descending, then "
        + ", ".join(dim_names)
        + ", and finally candidate label ascending. Requirements must be atomic and "
        "each candidate's coverage must address every requirement. "
        "Schema: "
        '{"requirements":[{"id":"R1","text":"..."}],"evaluations":['
        '{"candidate":"candidate_XX","eligible":true,"coverage":['
        '{"requirement":"R1","covered":true,"evidence":"..."}],'
        + schema_fields
        + ',"fatal_flaws":[],"reason":"..."}]}'
    )
    return "\n".join(parts)


def _first_selector_object(text: str) -> dict[str, Any]:
    """Extract the selector JSON object from a model response.

    Selector models frequently emit Markdown fences, reasoning prose, and source
    code snippets before the final JSON object.  A naive ``text.find("{")``
    picks up the first brace in an example, so prefer a fenced block, then the
    known ``{"requirements"`` prefix, then scan every opening brace from the end
    backwards with :func:`json.JSONDecoder.raw_decode`.
    """
    candidates: list[str] = []

    fenced = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.S)
    if fenced:
        candidates.append(fenced.group(1).strip())

    root_pos = text.find('{"requirements"')
    if root_pos >= 0:
        candidates.append(text[root_pos:].strip())

    for match in reversed(list(re.finditer(r"\{", text))):
        candidates.append(text[match.start():].strip())

    errors: list[str] = []
    decoder = json.JSONDecoder()
    for candidate in candidates:
        try:
            data, _ = decoder.raw_decode(candidate)
        except Exception as exc:
            errors.append(str(exc))
            continue
        if isinstance(data, dict) and isinstance(data.get("evaluations"), list):
            return data
        errors.append("decoded value is not a selector object")
    detail = errors[0] if errors else "no JSON object found"
    raise ValueError(f"selector JSON extraction failed: {detail}")

def _parse_winner(raw: str, labels: set[str], task: Any = None) -> str:
    data = _first_selector_object(raw.strip())
    evaluations = data.get("evaluations")
    if not isinstance(evaluations, list):
        raise ValueError("selector response has no evaluations list")

    limits = dict(_dimensions(task))
    scored: list[tuple[bool, float, tuple[float, ...], str]] = []
    seen: set[str] = set()
    for item in evaluations:
        if not isinstance(item, dict):
            raise ValueError("selector evaluation is not an object")
        label = str(item.get("candidate") or "")
        if label not in labels or label in seen:
            raise ValueError(f"invalid or duplicate candidate {label!r}")
        seen.add(label)
        values: list[float] = []
        for name, maximum in limits.items():
            value = item.get(name)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"{label} has invalid {name}")
            value = float(value)
            if not 0.0 <= value <= maximum:
                raise ValueError(f"{label} {name} is outside 0..{maximum:g}")
            values.append(value)
        eligible = item.get("eligible")
        if not isinstance(eligible, bool):
            raise ValueError(f"{label} has invalid eligible flag")
        total = sum(values)
        scored.append((eligible, total, tuple(values), label))
    if seen != labels:
        raise ValueError(f"selector omitted candidates: {sorted(labels - seen)}")

    pool = [row for row in scored if row[0]] or scored
    # 并列时按维度顺序（提示词里的声明顺序）降序，最后 label 升序。
    pool.sort(key=lambda row: (-row[1],) + tuple(-v for v in row[2]) + (row[3],))
    return pool[0][3]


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
    allow_model: bool = True,
) -> Any:
    """Choose from verified material, with a stable fallback if review cannot run."""
    if host is None or wait_job is None:
        return fallback
    gate = 1.0 if min_score is None else min_score
    notes = []
    candidates = collect_candidates(
        root, task, min_score=gate, host=host, wait_job=wait_job, on_exclusion=notes.append,
    )
    if on_exclusion:
        for note in notes:
            on_exclusion(note)
    if not candidates:
        raise RuntimeError("No eligible candidate material could be read: " + "; ".join(notes))
    fallback = min((candidate.node for candidate in candidates), key=lambda node: node.node_id)
    if not allow_model or len(candidates) == 1:
        return fallback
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
        if not getattr(fallback, "state_id", None):
            return fallback
        state = {"state_id": fallback.state_id}
        branch = host.fork(state["state_id"], timeout_ms=limits.host_operation_ms(), idempotency_key=operation_key(state["state_id"], "selector:fork", prompt))
        try:
            receipt = host.agent_turn(branch["branch_id"], prompt, profile=PROFILE_ID,
                                      timeout_ms=limits.selection_model_ms(), idempotency_key=operation_key(branch["branch_id"], "selector:turn", prompt))
            completed = wait_job(receipt)
            outcome = completed.get("outcome") if isinstance(completed, dict) else getattr(completed, "outcome", None)
            if outcome in INCOMPLETE_TURN_OUTCOMES:
                if on_exclusion:
                    on_exclusion(f"Selector stopped with {outcome}; fallback={fallback.node_id}")
                return fallback
            raw = completed.get("output", "") if isinstance(completed, dict) else getattr(completed, "output", "")
            winner = _parse_winner(raw, {c.label for c in candidates}, task=task)
        finally:
            try:
                host.release(branch["branch_id"], timeout_ms=limits.host_operation_ms(), idempotency_key=operation_key(branch["branch_id"], "selector:release"))
            except Exception:
                pass
        selected = next(c for c in candidates if c.label == winner).node
        if on_event:
            on_event("plugin.progress", {
                "summary": (
                    f"submission selector selected {selected.node_id} "
                    f"winner={winner} fallback={fallback.node_id}"
                ),
            })
        return selected
    except Exception as exc:
        if on_event:
            on_event("plugin.progress", {
                "summary": (
                    f"submission selector fell back after error: {exc}; "
                    f"fallback={fallback.node_id}"
                ),
            })
        return fallback
