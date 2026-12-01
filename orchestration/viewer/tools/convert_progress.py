#!/usr/bin/env python3
"""Convert one supervisor progress JSONL log into a replay viewer record."""

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path


FORMAT = "urn:xgovernor:run-record:1"
VERSION = 1
INFRASTRUCTURE = {"lock_acquired", "lock_wait_started", "round_wait", "infra_wait",
                  "infra_recovered", "start_retry"}
NODE_EVENTS = {"node_started", "node_finished", "node_retry"}
ENVELOPE = {"v", "seq", "ts", "run", "type"}
PARAMETERS = ("expansions", "branching", "selector", "isolation", "evaluate_all", "fault_injection")


def read_events(raw):
    events = []
    run_id = None
    sequence = 0
    for line_number, line in enumerate(raw.splitlines(), 1):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except ValueError as error:
            raise ValueError(f"line {line_number}: invalid JSON ({error})") from error
        if (not isinstance(event, dict) or event.get("v") != 1
                or any(not isinstance(event.get(key), str) or not event[key]
                       for key in ("run", "type", "ts"))
                or type(event.get("seq")) is not int or event["seq"] <= sequence):
            raise ValueError(f"line {line_number}: invalid progress event or sequence")
        if run_id is not None and event["run"] != run_id:
            raise ValueError(f"line {line_number}: more than one run")
        run_id, sequence = event["run"], event["seq"]
        events.append(event)
    return events


def score_payload(event):
    metrics = event.get("metrics")
    if metrics is None:
        metrics = {"score": event.get("score")}
    metrics = {key: value for key, value in metrics.items()
               if type(value) in (int, float) and math.isfinite(value)}
    if not metrics:
        return None
    version = event.get("evaluation_version", event.get("oracle_version"))
    return {"node_id": event["node"], "metrics": metrics,
            "evaluation_version": str(version) if version is not None else "unknown"}


def extension(namespace, name, data):
    schema = "urn:xgovernor:mcts:events:1" if namespace == "mcts" else "urn:xgovernor:demo:progress:1"
    return {"namespace": namespace, "version": "1", "schema": schema, "name": name, "data": data}


def replay_events(rows, final_selection):
    events = []
    discarded = Counter()
    parents = {}
    final_selection_emitted = False

    def append(row, kind, payload):
        sequence = len(events) + 1
        events.append({"run_id": row["run"], "sequence": sequence,
                       "source": {"source": "demo-progress", "source_sequence": sequence},
                       "timestamp": row["ts"], "type": kind, "payload": payload})

    for row in rows:
        kind = row["type"]
        if kind in INFRASTRUCTURE:
            discarded[kind] += 1
        elif kind in {"run_started", "run_finished"}:
            status = "running" if kind == "run_started" else row.get("status")
            if kind == "run_finished" and final_selection and not final_selection_emitted:
                append(row, "selection", final_selection)
            append(row, "lifecycle", {"status": status, "summary": row.get("summary"),
                                      "cleanup": row.get("cleanup")})
        elif kind in NODE_EVENTS:
            node = row["node"]
            if "parents" in row:
                parents[node] = row["parents"]
            elif "parent" in row:
                parents[node] = [row["parent"]] if row["parent"] is not None else []
            status = {"node_started": "running", "node_retry": "retrying"}.get(kind, row.get("status"))
            append(row, "node", {"node_id": node, "parents": parents.get(node, []),
                                 "role": row.get("role"), "status": status})
            if kind == "node_finished":
                score = score_payload(row)
                if score is not None:
                    append(row, "score", score)
                if status == "failed":
                    append(row, "extension", extension("mcts", "turn_failed", {
                        "node_id": node, "reason": row.get("error") or row.get("error_code"),
                    }))
        elif kind == "score":
            score = score_payload(row)
            if score is not None:
                append(row, "score", score)
        elif kind == "submission_selected":
            selection = {"candidate_ids": [row["selected"]], "reason": row.get("reason")}
            append(row, "selection", selection)
            final_selection_emitted = selection == final_selection
        elif kind == "oracle_revised":
            append(row, "extension", extension("mcts", "oracle", {
                "node_id": row["node"], "revision": row.get("version"),
            }))
        else:
            append(row, "extension", extension("demo", kind,
                                               {k: v for k, v in row.items() if k not in ENVELOPE}))
    return events, discarded


def request_from(start, terminal):
    instance = start.get("instance") or terminal.get("instance")
    return {
        "start_key": None, "goal": start.get("text"), "content": None,
        "code_source": {"kind": "task", "task": "swe_bench", "reference": instance} if instance else None,
        "config": {
            "budget": None, "network_policy": None, "backend": None, "requirements": None,
            "algorithm": {"namespace": "mcts", "version": None, "schema": None,
                          "parameters": {key: start[key] for key in PARAMETERS if key in start}},
        },
        "approval": None, "source_session": None,
    }


def selected_result(terminal, submission, rows):
    selected = terminal.get("selected", submission.get("selected"))
    submission = submission if submission.get("selected") == selected else {}
    result = None
    if terminal or selected:
        result = {
            "selected_candidate_id": selected, "summary": terminal.get("summary"),
            "answer": None, "stop_reason": terminal.get("stop_reason"),
            "artifacts": None, "continuation": None, "limitations": None,
        }
    if not selected:
        return result, None, None
    resolved = terminal.get("resolved")
    if type(resolved) is not bool:
        resolved = submission.get("resolved")
    if type(resolved) is not bool:
        resolved = next((row["resolved"] for row in reversed(rows)
                         if row["type"] == "node_finished" and row.get("role") == "evaluation"
                         and row.get("status") == "succeeded" and row.get("node") == selected
                         and type(row.get("resolved")) is bool), None)
    evidence = []
    if type(resolved) is bool:
        evidence.append({"evidence_id": f"official:{selected}", "kind": "official_report",
                         "content": "status=passed;" if resolved else "status=failed;"})
    selection = {"candidate_ids": [selected], "selected_candidate_id": selected,
                 "reason": terminal.get("reason") or submission.get("reason"), "evidence": evidence}
    patch = terminal.get("patch")
    if patch is None:
        patch = submission.get("patch")
    return result, selection, patch


def convert_progress(path):
    raw = path.read_bytes()
    rows = read_events(raw)
    starts = [row for row in rows if row["type"] == "run_started"]
    finishes = [row for row in rows if row["type"] == "run_finished"]
    if len(starts) != 1 or len(finishes) > 1:
        raise ValueError("expected one run_started and at most one run_finished")
    start = starts[0]
    terminal = finishes[0] if finishes else {}
    if terminal and terminal["seq"] < start["seq"]:
        raise ValueError("run_finished precedes run_started")
    submission = next((row for row in reversed(rows) if row["type"] == "submission_selected"), {})
    result, selection, patch = selected_result(terminal, submission, rows)
    final_selection = (
        {key: selection[key] for key in ("candidate_ids", "reason")} if selection else None
    )
    events, discarded = replay_events(rows, final_selection)
    failure = None
    if terminal.get("error") or terminal.get("error_code"):
        failure = {"code": terminal.get("error_code"), "message": terminal.get("error")}

    return {
        "format": FORMAT,
        "exported_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "run": {"run_id": start["run"], "status": terminal.get("status") if terminal else "running",
                "summary": terminal.get("summary"), "backend": None, "source_session": None,
                "cleanup": terminal.get("cleanup")},
        "request": request_from(start, terminal), "usage": None, "result": result,
        "failure": failure, "events": events, "selection": selection, "patch": patch,
        "cleanup": None, "omitted": [],
        "conversion": {
            "source_file": path.name, "source_sha256": hashlib.sha256(raw).hexdigest(),
            "converter_version": VERSION, "discarded_events": dict(sorted(discarded.items())),
            "has_run_finished": bool(terminal),
            "unmapped_fields": [
                "Per-round UCT choices (`selection`) are kept as `demo` extensions; only the "
                "submitted candidate is a common selection.",
                "Output sequences are new; source seq determines order.",
                "Common events carry node and candidate IDs. Conversation links, checkpoint "
                "identities, oracle bodies, test output, rankings and retests stay in the source log.",
                "Budget, usage, backend and cleanup receipt are unknown without explicit records.",
            ],
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="supervisor progress JSONL file")
    parser.add_argument("--output", type=Path, required=True, help="new JSON record file")
    args = parser.parse_args()
    try:
        record = convert_progress(args.source)
        output = json.dumps(record, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
        fd = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(output)
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        parser.exit(1, f"{args.source}: {error}\n")


if __name__ == "__main__":
    main()
