import json
import subprocess
import sys


def send(**message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)


def update(session, text):
    send(method="session/update", params={"sessionId": session, "update": {
        "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text},
    }})


def tool(call, status):
    send(method="session/update", params={"sessionId": session, "update": {
        "sessionUpdate": "tool_call", "toolCallId": str(call), "title": "read", "status": status,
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
        if scenario == "exit_during_prompt":
            update(session, "partial")
            sys.exit(1)
        if scenario == "ignore_cancel":
            child = subprocess.Popen(["sleep", "60"])
            tool(0, "in_progress")
            continue
        if scenario == "burst":
            for i in range(128):
                tool(i, "completed")
            for line, marker in [(1, "read_lines=1"), (2, "tool_output_bytes=5")]:
                send(id=line, method="fs/read_text_file",
                     params={"sessionId": session, "path": "/input", "line": line, "limit": 10})
                content = json.loads(sys.stdin.readline())["result"]["content"]
                assert marker in content and "hidden" not in content
                assert content.startswith("first\n" if line == 1 else "你\n")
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
        if scenario == "ignore_cancel":
            tool(0, "completed")
            continue
        assert request["params"]["sessionId"] == "fixture" and pending is not None
        send(id=pending, result={"stopReason": "cancelled"})
        pending = None
        scenario = "resume"
        continue
    else:
        raise AssertionError(method)
    send(id=request["id"], result=result)
    if method == "session/new" and scenario == "exit":
        sys.exit(1)
