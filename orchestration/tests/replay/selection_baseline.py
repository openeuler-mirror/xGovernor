#!/usr/bin/env python3
"""Convert archived candidate shortlists and replay deterministic final selection."""

import argparse
import hashlib
import json
import math
from pathlib import Path
from types import SimpleNamespace

from clean import require, verify_strings


def from_progress(path):
    raw = path.read_bytes()
    events = [json.loads(line) for line in raw.splitlines()]
    finished = [event for event in events if event["type"] == "run_finished"]
    selections = [event for event in events if event["type"] == "submission_selected"]
    require(len(finished) == len(selections) == 1, "expected one selection and terminal result")
    chosen, end = selections[0], finished[0]
    require(chosen["run"] == end["run"] and chosen["seq"] < end["seq"]
            and chosen["checkpoint"] and chosen["checkpoint"] == end["checkpoint"]
            and end["status"] == "completed" and end["resolved"] is True
            and end["patch"] and end["selected"] == chosen["selected"],
            "terminal verdict does not confirm the selected candidate")

    selection = chosen["selector"]
    scores = chosen["retest"]["final_scores"]
    shortlist = selection["candidates"]
    require(shortlist and len(set(shortlist)) == len(shortlist), "invalid archived shortlist")
    if selection.get("method") == "single_patch":
        require(shortlist == [end["selected"]], "inconsistent single-patch selector")
        mode = "single"
    else:
        require(chosen["reason"] == "selector_tiebreak_fallback"
                and selection["llm_called"] is True
                and selection["final_fallback"] == end["selected"]
                and selection["tied"] == shortlist
                and not selection["not_reviewed"],
                "the archived decisions require model judgments")
        mode = "fallback"

    # Preserve lexicographic tie-break order and artifact equality with aliases.
    names = {old: f"candidate-{i:02}" for i, old in enumerate(sorted(shortlist), 1)}
    artifact_names = {}
    candidates = []
    for old in shortlist:
        score = scores[old]
        require(type(score) in (float, int) and math.isfinite(score), "non-finite candidate score")
        require(old in chosen["retest"]["selection_retested"], "missing final candidate evaluation")
        original = selection["artifact_sha256"][old] if mode == "fallback" else "single"
        artifact = artifact_names.setdefault(original, f"artifact-{len(artifact_names) + 1:02}")
        candidates.append({"id": names[old], "score": score, "artifact": artifact})
    return {"mode": mode, "source_sha256": hashlib.sha256(raw).hexdigest(),
            "candidates": candidates, "expected": names[end["selected"]]}


def replay(case):
    from xgovernor_mcts.engine.submission_selector import select_node

    candidates = [SimpleNamespace(node_id=row["id"], score=row["score"], state_id=row["id"],
                                  children=[]) for row in case["candidates"]]
    root = SimpleNamespace(children=candidates, state_id=None)
    artifacts = {row["id"]: row["artifact"] for row in case["candidates"]}
    reads = []
    selector_attempts = []

    def read_artifact(candidate, task, *, host, branch_id, wait_job):
        require(branch_id == candidate, "exported the wrong candidate")
        reads.append(candidate)
        return "modified", artifacts[candidate]

    def selection_unavailable(*args, **kwargs):
        selector_attempts.append(1)
        raise RuntimeError("archived selector failure")

    task = SimpleNamespace(spec=SimpleNamespace(artifact_reader_fn=lambda: read_artifact))
    host = SimpleNamespace(fork=lambda state_id, **_: {"branch_id": state_id},
                           release=lambda *args, **kwargs: None, agent_turn=selection_unavailable)
    fallback = min(candidates, key=lambda node: (-node.score, node.node_id))
    selected = select_node(root, task, fallback, min_score=fallback.score,
                           host=host, wait_job=lambda receipt: receipt)
    expected_reads = [node.node_id for node in candidates if node.score == fallback.score]
    require(reads == expected_reads, "selection did not consider the archived candidates")
    require(len(selector_attempts) == (1 if case["mode"] == "fallback" else 0),
            "selection did not exercise the recorded path")
    require(selected.node_id == case["expected"],
            f"{case['mode']}: expected {case['expected']}, selected {selected.node_id}")
    print(f"{case['mode']}: selected {selected.node_id} from {len(candidates)} archived candidates")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-progress", nargs="+", type=Path)
    parser.add_argument("--baseline", type=Path,
                        default=Path(__file__).with_name("data") / "selection-baseline.json")
    args = parser.parse_args()
    if args.from_progress:
        cases = [from_progress(path) for path in args.from_progress]
        verify_strings(cases)
        print(json.dumps(cases, indent=2))
    else:
        cases = json.loads(args.baseline.read_text())
        verify_strings(cases)
        for case in cases:
            replay(case)


if __name__ == "__main__":
    main()
