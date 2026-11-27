"""Exercise the filesystem and network of a fork of the run-owned root."""

import json
import sys
import time
from pathlib import Path


def receive():
    return json.loads(sys.stdin.readline())


def send(**message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)


def call(method, key, **params):
    send(
        id=key,
        method=method,
        params={**context, "timeout_ms": 90000, "idempotency_key": key, **params},
    )
    result = receive()
    assert result["id"] == key, result
    if "error" in result:
        send(method="plugin.failed", params={
            **context, "sequence": 1,
            "failure": {"code": "probe_rpc_failed", "message": result["error"]["message"]},
        })
        sys.exit(1)
    return result["result"]


initialize = receive()
assert initialize["method"] == "plugin.initialize"
send(
    id=initialize["id"],
    result={
        "api_version": initialize["params"]["supported_api_versions"][0],
        "plugin_version": "1",
        "required_host_capabilities": ["fork", "exec"],
        "optional_host_capabilities": [],
    },
)
start = receive()
assert start["method"] == "plugin.start"
params = start["params"]
context = {key: params[key] for key in ("plugin_id", "run_id")}
send(id=start["id"], result={"run_id": context["run_id"], "status": "accepted"})
deadline = time.monotonic() + 90
while not Path("source-pin-released").exists():
    assert time.monotonic() < deadline, "source checkpoint pin was not safely released"
    time.sleep(0.1)
branch = call("host.fork", "fork", parent_state_id=params["root_state_id"], inherit_history=True)
probe = Path(__file__).with_name("hosted_network.py").read_text() + '''
import pathlib, sys
marker = pathlib.Path("handoff.txt")
assert marker.read_text() == sys.argv[1], "workspace was not restored"
print(network_probe(sys.argv[2]))
marker.write_text("changed in the run")
'''
source_id, marker, workspace, address = params["content"].split("\n")
assert params["session_id"] == source_id
job = call(
    "host.exec",
    "probe",
    branch_id=branch["branch_id"],
    argv=["python3", "-c", probe, marker, address],
    cwd=workspace,
)
while True:
    message = receive()
    if message.get("params", {}).get("job_id") != job["job_id"]:
        continue
    if message["method"] == "host.job.started":
        continue
    assert message["method"] == "host.job.completed", message
    summary = message["params"]["output"].strip()
    if message["params"]["exit_code"] != 0:
        send(method="plugin.failed", params={
            **context, "sequence": 1,
            "failure": {"code": "probe_failed", "message": summary},
        })
        sys.exit(1)
    break
send(method="plugin.completed", params={**context, "sequence": 1, "result": {"summary": summary}})
