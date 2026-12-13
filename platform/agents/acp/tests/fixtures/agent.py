import json
import sys


def send(**message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)


def update(session, text):
    send(method="session/update", params={"sessionId": session, "update": {
        "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text},
    }})


scenario = sys.argv[1]
session = "fixture"
pending = None
for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    if method == "initialize":
        result = {"protocolVersion": 1}
    elif method == "session/new":
        result = {"sessionId": session}
    elif method == "_fixture":
        update("other-session", "interleaved")
        result = {}
    elif method == "session/prompt":
        assert request["params"]["sessionId"] == session
        if scenario == "stream":
            for callback_id in ["first", 2]:
                send(id=callback_id, method="fs/read_text_file",
                     params={"sessionId": session if callback_id == "first" else "other-session",
                             "path": f"/{callback_id}"})
            second = json.loads(sys.stdin.readline())
            assert second["id"] == 2 and second["result"]["content"] == "/2"
        if scenario == "cancel":
            send(id="permission", method="session/request_permission", params={
                "sessionId": session, "toolCall": {"toolCallId": "tool"}, "options": [],
            })
            send(method="$/cancel_request", params={"requestId": "permission"})
            withdrawn = json.loads(sys.stdin.readline())
            assert withdrawn["id"] == "permission" and withdrawn["error"]["code"] == -32800
        update(session, "hello")
        if scenario == "stream":
            first = json.loads(sys.stdin.readline())
            assert first["id"] == "first" and first["result"]["content"] == "/first"
        update(session, " world")
        if scenario == "cancel":
            pending = request["id"]
            continue
        result = {"stopReason": "end_turn"}
    elif method == "session/cancel":
        assert request["params"]["sessionId"] == "fixture" and pending is not None
        send(id=pending, result={"stopReason": "cancelled"})
        pending = None
        scenario = "resume"
        continue
    else:
        raise AssertionError(method)
    send(id=request["id"], result=result)
