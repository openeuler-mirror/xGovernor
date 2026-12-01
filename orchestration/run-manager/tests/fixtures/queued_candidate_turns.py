"""Drive overlapping candidate requests through the worker transport."""
import json


def receive():
    return json.loads(input())


def send(**message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)


initialize = receive()
send(id=initialize["id"], result={
    "api_version": "mcts.rpc.v1.1", "plugin_version": "1",
    "required_host_capabilities": ["fork", "agent_turn"], "optional_host_capabilities": [],
})
start = receive()
params = start["params"]
identity = {key: params[key] for key in ("run_id", "plugin_id")}
send(id=start["id"], result={"run_id": params["run_id"], "status": "accepted"})


def fork(key):
    send(id=key, method="host.fork", params={
        **identity, "parent_state_id": params["root_state_id"], "idempotency_key": key,
    })


branches = [f"candidate-{index}" for index in range(params["budget"]["branching"])]
for branch in branches:
    fork(branch)
    assert receive()["result"]["branch_id"] == branch

for branch in branches:
    send(id=branch, method="host.agent_turn", params={
        **identity, "branch_id": branch, "input": "repair the product", "idempotency_key": branch,
    })

fork("barrier")
receipts = []
settled = 0
while settled < len(branches):
    message = receive()
    if message.get("method") == "host.job.completed":
        settled += 1
    elif "id" in message and message["id"] != "barrier":
        assert "error" not in message, message
        receipts.append(message["id"])
assert receipts == branches, receipts
send(method="plugin.completed", params={**identity, "sequence": 1, "result": {
    "status": "completed", "summary": "all candidates settled", "stop_reason": "completed",
}})
