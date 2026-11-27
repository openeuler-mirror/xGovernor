#!/usr/bin/env python3
"""Project private execution recordings into checked test fixtures."""

import argparse
import base64
import hashlib
import io
import json
import os
from pathlib import Path
import re
import tarfile

SCHEMA = "urn:xgovernor:execution-recording:1"
METHODS = set("""capabilities prepare_root renew_run_lease reclaim_run export_workspace snapshot fork agent_turn
cancel_job inspect exec file_read file_write diff release wait_job reconcile""".split())
LIFECYCLE_KEYS = re.compile(r"^manager-(lease|root|selected|export|reclaim)-[0-9]+$")
PRIVATE = re.compile(
    r"(?i)[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}|"
    r"(?:/root/|/home/(?!user/workspace/repo(?:/|\b))|/tmp/|/mnt\d*/|/data/|/var/|/opt/)|"
    r"https?://|\bbearer\s+|-----BEGIN |\b(?:sk|e2b)[_-][a-z0-9]{10,}|"
    r"xgovernor-checkpoint-[0-9a-f]+"
)
FINAL_STATUS = {
    "normal": "completed", "budget": "completed", "no_candidate": "completed",
    "turn_failure": "failed", "cancelled": "cancelled",
}
DELIVERIES = {"normal", "budget"}
ORDER = {
    "normal": "fork agent_turn wait_job file_write file_read diff export_workspace",
    "budget": "fork agent_turn wait_job file_write file_read diff export_workspace",
    "no_candidate": "",
    "turn_failure": "fork agent_turn wait_job",
    "cancelled": "fork",
}
ID_FIELDS = {
    "state_id": "state", "parent_state_id": "state", "base_state_id": "state",
    "branch_id": "branch", "job_id": "job",
}
SECRETS = [os.environ[name] for name in ("E2B_API_KEY", "MODEL_API_KEY", "MODEL_RELAY_KEY", "SAMPLE_RELAY_KEY")
           if os.environ.get(name)]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def verify_strings(value, path=""):
    if isinstance(value, dict):
        for key, child in value.items():
            require(key.lower() not in {
                "authorization", "headers", "password", "api_key", "apikey",
                "credential_ref", "token", "access_token", "secret",
            }, f"credential-shaped field at {path}/{key}")
            verify_strings(key, path)
            verify_strings(child, f"{path}/{key}")
    elif isinstance(value, list):
        for index, child in enumerate(value):
            verify_strings(child, f"{path}/{index}")
    elif isinstance(value, str):
        require(not PRIVATE.search(value) and not any(secret in value for secret in SECRETS),
                f"private value at {path}")


def inspect_artifact(blob):
    require(len(blob) <= 16384, "unexpected sample archive size")
    with tarfile.open(fileobj=io.BytesIO(blob), mode="r:") as archive:
        entries = archive.getmembers()
        require(len(entries) == 1 and entries[0].name == "answer.txt"
                and entries[0].isfile() and entries[0].size == 3,
                "sample export must contain only the synthetic answer")
        content = archive.extractfile(entries[0]).read()
        require(content == b"42\n", "unexpected sample answer")
    return content


def canonical_archive(content):
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w", format=tarfile.USTAR_FORMAT) as out:
        entry = tarfile.TarInfo("answer.txt")
        entry.size = len(content)
        out.addfile(entry, io.BytesIO(content))
    # One header, one data block and the two end-of-archive blocks suffice.
    return archive.getvalue()[:4 * tarfile.BLOCKSIZE]


def clean(payload, export, scenario):
    require(payload[0]["name"] == "opened" and payload[-1]["name"] == "sealed",
            "recording is not sealed")
    require(payload[-1]["data"]["status"] == FINAL_STATUS[scenario], "unexpected run terminal")
    require(all(event["name"] == "call" for event in payload[1:-1]), "unexpected raw event")
    calls = sorted((event["data"] for event in payload[1:-1]), key=lambda x: x["order"])
    require([row["order"] for row in calls] == list(range(1, len(calls) + 1)),
            "call order has gaps or duplicates")
    aliases = {}

    def project(value, key="", parent=None):
        if key == "run_id":
            return "run"
        if key == "run_directory":
            return "$RUN_DIRECTORY"
        if key == "expires_at":
            return "2099-01-01T00:00:00Z"
        if key in ("configuration_fingerprint", "confirmation"):
            return "0" * 64
        if key == "idempotency_key":
            match = LIFECYCLE_KEYS.fullmatch(value)
            return f"manager-{match[1]}" if match else value
        kind = ID_FIELDS.get(key)
        if key == "id" and isinstance(parent, dict):
            kind = parent.get("kind")
        if key == "reference" and isinstance(parent, dict) and parent.get("kind") in ("snapshot", "branch"):
            kind = {"snapshot": "state", "branch": "branch"}[parent["kind"]]
        if isinstance(value, str) and kind in ("state", "snapshot", "branch", "job"):
            normalized = "state" if kind == "snapshot" else kind
            return aliases.setdefault(value, f"{normalized}-{len(aliases) + 1}")
        if isinstance(value, dict):
            return {k: project(v, k, value) for k, v in value.items()}
        if isinstance(value, list):
            return [project(item) for item in value]
        return value

    capabilities = payload[0]["data"]["capabilities"]
    rows = []
    lease = None
    for raw in calls:
        method = raw["method"]
        response = raw["response"]
        require(method in METHODS, "unknown execution method")
        if method == "capabilities":
            require(raw["request"] == {} and response == {"Ok": capabilities},
                    "backend capabilities changed during recording")
            continue
        if method == "wait_job" and response.get("Ok", {}).get("status") in ("running", "accepted"):
            continue
        if method == "wait_job" and response == {"abandoned": True}:
            continue
        require(response != {"abandoned": True}, "sample has unresolved non-poll call")
        request = project(raw["request"])
        if method in ("diff", "export_workspace"):
            require(type(request["timeout_ms"]) is int and request["timeout_ms"] > 0,
                    "invalid delivery timeout")
            request["timeout_ms"] = 1
        if method == "renew_run_lease":
            if lease is not None:
                require(request == lease and "Ok" in response, "lease renewal changed or failed")
                continue
            lease = request
        result = project(response)
        if method == "wait_job" and result.get("Ok", {}).get("status") == "completed":
            # Keep only the synthetic reply understood by the sample algorithm.
            require(result["Ok"]["output"].strip() == "READY", "unexpected sample reply")
            result["Ok"]["output"] = "READY"
        rows.append({"order": raw["order"], "method": method, "request": request,
                     "response": result, "elapsed_us": raw["elapsed_us"], "usage": raw["usage"]})

    tape = {"schema": SCHEMA, "capabilities": capabilities,
            "status": FINAL_STATUS[scenario], "calls": rows}
    if scenario != "normal":
        tape["scenario"] = scenario
    if scenario in DELIVERIES:
        require(export is not None, "workspace archive is required")
        blob = canonical_archive(inspect_artifact(export))
        exports = [row for row in rows if row["method"] == "export_workspace"]
        require(len(exports) == 1, "expected one workspace export")
        observed = exports[0]["response"]["Ok"]
        require(observed == {"size_bytes": len(export), "file_count": 1,
                             "sha256": hashlib.sha256(export).hexdigest()},
                "raw workspace export does not match the recorded receipt")
        observed.update(size_bytes=len(blob), sha256=hashlib.sha256(blob).hexdigest())
        tape["workspace_tar_base64"] = base64.b64encode(blob).decode()
    else:
        require(export is None, "scenario does not export a workspace")
    return tape


def check(tape):
    require(tape["schema"] == SCHEMA, "unsupported tape schema")
    verify_strings(tape)
    scenario = tape.get("scenario", "normal")
    require(tape["status"] == FINAL_STATUS[scenario], "unexpected fixture terminal")
    expected = ["renew_run_lease", "prepare_root", *ORDER[scenario].split(), "reclaim_run"]
    require([row["method"] for row in tape["calls"]] == expected, "unexpected fixture call sequence")
    blob = None
    if scenario in DELIVERIES:
        blob = base64.b64decode(tape["workspace_tar_base64"], validate=True)
        require(blob == canonical_archive(inspect_artifact(blob)), "noncanonical fixture archive")
    else:
        require("workspace_tar_base64" not in tape, "unexpected fixture archive")
    jobs = set()
    previous = 0
    for row in tape["calls"]:
        require(row["order"] > previous and row["method"] in METHODS - {"capabilities"}, "invalid ordered call")
        previous = row["order"]
        method, request, response = row["method"], row["request"], row["response"]
        require(set(response) <= {"Ok", "Err"} and len(response) == 1, "invalid response")
        if method in ("agent_turn", "exec") and "Ok" in response:
            jobs.add(response["Ok"]["job_id"])
        if method == "wait_job":
            require(request["job_id"] in jobs, "waiting on an unissued job")
            job = response["Ok"]
            require(row["usage"] == job["usage"], "recorded usage differs from the job terminal")
            if scenario == "turn_failure":
                require(job["status"] == "failed" and job["failure"]["code"] == "opencode_turn_failed",
                        "expected a failed Agent job")
            else:
                require(job["status"] == "completed" and job["output"] == "READY",
                        "unexpected Agent result payload")
                if scenario == "budget":
                    require(job["usage"]["total_tokens"] >= 1, "budget was not reached")
        if method == "file_read":
            require(request["path"] == "answer.txt"
                    and base64.b64decode(response["Ok"]["content_base64"], validate=True) == b"42\n",
                    "unapproved read payload")
        elif method == "file_write":
            require(request["path"] == "answer.txt"
                    and base64.b64decode(request["content_base64"], validate=True) == b"42\n"
                    and response["Ok"]["written_bytes"] == 3,
                    "unapproved write payload")
        elif method == "prepare_root":
            require("content_base64" not in json.dumps(request), "opaque input payload")
        if method == "prepare_root":
            workspace = request["root"]["workspace"]
            require(workspace["confirmation"] == "0" * 64
                    and workspace["manifest"]["target"]["configuration_fingerprint"] == "0" * 64
                    and [item["path"] for item in workspace["manifest"]["files"]] == ["answer.txt"],
                    "unexpected sample workspace contents or target")
        if method == "reclaim_run":
            require(response["Ok"]["status"] == "complete" and response["Ok"]["remaining"] == [],
                    "reclamation is incomplete")
        if method == "export_workspace":
            require(response["Ok"]["sha256"] == hashlib.sha256(blob).hexdigest()
                    and response["Ok"]["size_bytes"] == len(blob),
                    "export receipt does not match fixture archive")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", type=Path)
    parser.add_argument("--recording", type=Path)
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--scenario", choices=FINAL_STATUS, default="normal")
    parser.add_argument("--output", type=Path)
    options = parser.parse_args()
    if options.check:
        check(json.loads(options.check.read_bytes()))
        return
    if not (options.recording and options.output):
        parser.error("supply --check or --recording and --output")
    require(options.recording.stat().st_size <= 16 * 1024 * 1024, "raw tape too large")
    events = [json.loads(line) for line in options.recording.read_text().splitlines()]
    require(len(events) >= 3, "raw tape too short")
    for sequence, event in enumerate(events, 1):
        require(event["sequence"] == sequence and event["type"] == "extension"
                and event["payload"]["schema"] == SCHEMA, "invalid event in raw tape")
    archive = options.archive.read_bytes() if options.archive else None
    tape = clean([event["payload"] for event in events], archive, options.scenario)
    check(tape)
    with options.output.open("x") as output:
        json.dump(tape, output, ensure_ascii=False, indent=2)
        output.write("\n")


if __name__ == "__main__":
    main()
