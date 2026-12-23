"""Review candidate Git diffs in the Author session and select one submission."""

from __future__ import annotations

import hashlib
import re
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Callable

from xgovernor_sdk.job_registry import INCOMPLETE_TURN_OUTCOMES
from xgovernor_tasks.common import interface as task_ops
from xgovernor_tasks.common.benchmark_util import operation_key
from xgovernor_tasks.common.patch_export import task_patch

from .. import limits
from .branch_release import BranchReleaseFailed, release_branch
from .candidate import Candidate


PROFILE_ID = "submission-selector"


@dataclass(frozen=True)
class ReviewMaterial:
    label: str
    node: Candidate
    artifact: str


def _node_score(node: Candidate) -> float:
    return float(node.score)


def _read_artifact(node, task, host, base_state_id, *, emit=None, check=None) -> str:
    """Compare the cumulative product changes against the clean search root."""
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
        patch = host.diff(branch_id, base_state_id, timeout_ms=limits.host_operation_ms())
        return task_patch(task.spec, patch)


def candidate_rank(node: Candidate) -> tuple[int, bool, int]:
    return node.depth, node.is_leaf, node.progress_sequence


def candidate_eligible(node: Candidate, required_revision: int | None = None) -> bool:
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
    nodes: list[Candidate], task: Any, *, base_state_id: str, max_candidates: int | None = None,
    min_score: float = 1.0, host=None,
    on_exclusion=None, required_revision: int | None = None, emit=None, check=None, decisions=None,
) -> list[ReviewMaterial]:
    report = on_exclusion or (lambda _: None)
    unique: dict[str, ReviewMaterial] = {}
    for node in nodes:
        if (not node.state_id or not candidate_eligible(node, required_revision)
                or _node_score(node) < min_score):
            continue
        try:
            artifact = _read_artifact(node, task, host, base_state_id, emit=emit, check=check)
        except BranchReleaseFailed:
            raise
        except Exception as exc:
            if decisions is not None:
                decisions[node.node_id]["reason"] = "unreadable"
            report(f"Candidate {node.node_id} excluded: artifact {exc}")
            continue
        digest = hashlib.sha256(artifact.encode()).hexdigest()
        if decisions is not None:
            binary = any(line.startswith("Binary files ") for line in artifact.splitlines())
            decisions[node.node_id].update(group=digest, material_chars=len(artifact),
                                           material_issue="empty" if not artifact else "binary_summary" if binary else None)
        previous = unique.get(digest)
        if previous is None:
            unique[digest] = ReviewMaterial(f"candidate_{len(unique) + 1:02d}", node, artifact)
        elif (_node_score(node), candidate_rank(node)) > (_node_score(previous.node), candidate_rank(previous.node)):
            report(f"Candidate {previous.node.node_id} duplicates {node.node_id}")
            unique[digest] = ReviewMaterial(previous.label, node, artifact)
        else:
            report(f"Candidate {node.node_id} duplicates {previous.node.node_id}")
    candidates = list(unique.values())
    if max_candidates is not None:
        for candidate in candidates[max_candidates:]:
            report(f"Candidate {candidate.node.node_id}: candidate count reached ({max_candidates})")
    admitted = candidates[:max_candidates]
    if decisions is not None:
        included = {item.node.node_id for item in admitted}
        for node in nodes:
            row = decisions[node.node_id]
            if row.get("group"):
                rep = unique[row["group"]]
                row["representative"] = rep.node.node_id
                if rep.node is not node:
                    row["reason"] = "duplicate"
                elif node.node_id not in included:
                    row["reason"] = "count_limit"
                else:
                    row.update(label=rep.label, reason=None)
    return admitted


def _build_prompt(task: Any, candidates: list[ReviewMaterial], decisions=None) -> str:
    # The host prepends the submission-selector profile exactly once.
    parts = ["[TASK]\n" + task_ops.describe(task)]
    remaining = limits.selection_material_chars()
    for candidate in candidates:
        artifact = candidate.artifact[:remaining]
        if remaining is not None:
            if len(artifact) < len(candidate.artifact):
                suffix = "\n... (material limit reached)"
                artifact = (artifact[:max(0, remaining - len(suffix))] + suffix)[:remaining]
            remaining -= len(artifact)
        if decisions is not None:
            truncated = len(candidate.artifact) > len(artifact)
            decisions[candidate.node.node_id].update(
                submitted_chars=len(artifact), truncated=truncated,
                truncation_reason="material_limit" if truncated else None)
        if not artifact:
            artifact = "(diff omitted: material limit reached)" if candidate.artifact else "(no product changes)"
        parts.append(f"[{candidate.label}]\n{artifact}")
    return "\n\n".join(parts)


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


@contextmanager
def _review_branch(host, branch_id, state_id, prompt, inherit_history, on_event, check):
    if branch_id is not None:
        # The caller owns this session, including its final release.
        yield branch_id
        return
    branch = host.fork(
        state_id, timeout_ms=limits.host_operation_ms(),
        idempotency_key=operation_key(state_id, "selector:fork", prompt),
        **({"inherit_history": False} if inherit_history is False else {}),
    )
    branch_id = branch["branch_id"]
    with release_branch(
        host, branch_id, timeout_ms=limits.host_operation_ms(),
        idempotency_key=operation_key(branch_id, "selector:release"),
        emit=on_event, check=check,
    ):
        yield branch_id


def select_node(
    nodes: list[Candidate],
    task: Any,
    fallback: Candidate,
    *,
    base_state_id: str,
    max_candidates: int | None = None,
    min_score: float | None = None,
    host=None,
    wait_job=None,
    on_event: Callable[[str, dict], None] | None = None,
    on_exclusion: Callable[[str], None] | None = None,
    selector_parent_state_id: str | None = None,
    selector_inherit_history: bool | None = None,
    selector_branch_id: str | None = None,
    required_revision: int | None = None,
    check=None, decisions=None, review=None, observe=None,
) -> Candidate:
    """Choose from verified material, with the passed deterministic fallback."""
    if host is None or wait_job is None:
        return fallback
    if review is None:
        review = {}
    gate = 1.0 if min_score is None else min_score
    notes = []
    candidates = collect_candidates(
        nodes, task, base_state_id=base_state_id, max_candidates=max_candidates,
        min_score=gate, host=host, on_exclusion=notes.append,
        required_revision=required_revision, emit=on_event, check=check, decisions=decisions,
    )
    if on_exclusion:
        for note in notes:
            on_exclusion(note)
    review.update(shortlisted=len(candidates), method="single" if len(candidates) == 1 else "fallback")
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
        lengths = {c.node.node_id: {} for c in candidates}
        prompt = _build_prompt(task, candidates, lengths)
        labels = {c.label for c in candidates}
        fork_state_id = selector_parent_state_id or getattr(fallback, "state_id", None)
        if selector_branch_id is None and not fork_state_id:
            return fallback
        with _review_branch(host, selector_branch_id, fork_state_id, prompt,
                            selector_inherit_history, on_event, check) as branch_id:
            receipt = host.agent_turn(branch_id, prompt, profile=PROFILE_ID,
                                      timeout_ms=limits.selection_model_ms(), idempotency_key=operation_key(branch_id, "selector:turn", prompt))
            if decisions is not None:
                for node_id, fields in lengths.items():
                    decisions[node_id].update(fields)
            if observe:
                observe("turn_binding", node_id="selector", job_id=receipt["job_id"], attempt=0)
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
                    "Choose one of the previous candidates using the required format."
                )
                receipt = host.agent_turn(
                    branch_id, repair_prompt, profile=PROFILE_ID,
                    timeout_ms=limits.selection_model_ms(),
                    idempotency_key=operation_key(branch_id, "selector:repair", repair_prompt),
                )
                review["repair"] = True
                if observe:
                    observe("turn_binding", node_id="selector", job_id=receipt["job_id"], attempt=1)
                completed = wait_job(receipt)
                raw = completed.get("output", "") if isinstance(completed, dict) else getattr(completed, "output", "")
                winner = _parse_selection(raw, labels, task=task)
        review["method"] = "selector"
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

