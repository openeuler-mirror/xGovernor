"""Drive the execution cases through the worker's RPC."""
import base64
import json
import sys


def receive():
    return json.loads(sys.stdin.readline())


def send(**message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)


def reply(call, **result):
    send(id=call["id"], result=result)


def call_host(method, **parameters):
    send(id=method, method=method, params={**context, **parameters})
    response = receive()
    assert response["id"] == method
    return response


def request(method, **parameters):
    response = call_host(method, **parameters)
    if "error" in response:
        raise RuntimeError(f"{method}: {response['error']}")
    return response["result"]


def notify(method, **parameters):
    send(method=method, params={**identity, "sequence": 1, **parameters})


def agent_terminal(job):
    while True:
        message = receive()
        if message["method"] in ("host.job.completed", "host.job.failed"):
            assert message["params"]["job_id"] == job
            return message


def run_case(case):
    assert case in {"normal", "no_candidate", "cancelled", "turn_failure", "budget"}
    if case == "normal":
        assert "max_tokens" not in run["budget"] and "max_time_ms" not in run["budget"]
    if case == "no_candidate":
        notify("plugin.completed", result={"summary": "No candidate", "stop_reason": case})
        return

    branch = request("host.fork", parent_state_id=run["root_state_id"],
                     idempotency_key="solution-fork", offline=True)["branch_id"]
    if case == "cancelled":
        notify("plugin.progress", summary="Waiting for cancellation")
        cancellation = receive()
        assert cancellation["method"] == "plugin.cancel"
        assert cancellation["params"]["reason"] == "user_cancelled"
        reply(cancellation, run_id=run["run_id"], status="cancelled")
        send(method="plugin.cancelled", params={**identity, "sequence": 2})
        return

    job = request("host.agent_turn", branch_id=branch, input=run["goal"],
                  idempotency_key="solution-turn")["job_id"]
    terminal = agent_terminal(job)
    if case == "turn_failure":
        assert terminal["method"] == "host.job.failed"
        assert terminal["params"]["failure"]["code"] == "opencode_turn_failed"
        notify("plugin.failed", failure={"code": "opencode_turn_failed",
                                        "message": "Agent turn failed"})
        return

    assert terminal["method"] == "host.job.completed"
    assert terminal["params"]["output"].strip() == "READY"
    if case == "budget":
        usage = terminal["params"]["usage"]
        assert usage["total_tokens"] >= run["budget"]["max_tokens"] == 1
        denied = call_host("host.agent_turn", branch_id=branch, input=run["goal"],
                           idempotency_key="extra-turn")
        assert denied["error"]["code"] == -32010

    written = request("host.file_write", branch_id=branch, path="answer.txt", timeout_ms=30_000,
                      idempotency_key="solution-write", content_base64="NDIK")
    assert written["written_bytes"] == 3
    result = request("host.file_read", branch_id=branch, path="answer.txt", timeout_ms=30_000)
    assert base64.b64decode(result["content_base64"]) == b"42\n"
    notify("plugin.completed", result={
        "summary": "Workspace updated",
        "stop_reason": "budget_exhausted" if case == "budget" else "completed",
        "selected_candidate_id": "solution", "branch_id": branch,
    })


initialize = receive()
reply(initialize, api_version="mcts.rpc.v1", plugin_version="1",
      required_host_capabilities=["fork", "agent_turn", "file_read", "file_write"],
      optional_host_capabilities=[])
start = receive()
run = start["params"]
identity = {"plugin_id": run["plugin_id"], "run_id": run["run_id"]}
context = {**identity, "timeout_ms": 180_000}
reply(start, run_id=run["run_id"], status="accepted")
run_case(run["content"])
shutdown = receive()
reply(shutdown, plugin_id=run["plugin_id"], status="stopped")
