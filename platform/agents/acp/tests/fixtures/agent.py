import json
import subprocess
import sys


def send(**message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)


def callback(method, **params):
    send(id="callback", method=method, params={"sessionId": session, **params})
    response = json.loads(sys.stdin.readline())
    assert response["id"] == "callback"
    return response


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
        if scenario == "full_reads":
            for path in ["/lines", "/bytes"]:
                assert "error" in callback("fs/read_text_file", path=path)
            assert callback("fs/read_text_file", path="/exact")["result"]["content"] == "你\r\n"
        if scenario == "cleanup":
            terminal = callback("terminal/create", command="run")["result"]
            tool(0, "in_progress")
            pending = request["id"]
            continue
        if scenario == "lost_terminal":
            send(id="create", method="terminal/create", params={"sessionId": session, "command": "disconnect"})
            frames = [json.loads(sys.stdin.readline()) for _ in range(2)]
            assert any(frame.get("method") == "session/cancel" for frame in frames)
            terminal = next(frame["result"] for frame in frames if frame.get("id") == "create")
            assert "error" in callback("terminal/kill", **terminal)
            assert "error" in callback("terminal/release", **terminal)
            tool(0, "completed")
            send(id=request["id"], result={"stopReason": "cancelled"})
            continue
        if scenario in ("withdraw_write", "lost_write"):
            send(id="write", method="fs/write_text_file",
                 params={"sessionId": session, "path": "/out", "content": "data"})
            assert "result" in callback("fs/read_text_file", path="/started")
            send(method="$/cancel_request", params={"requestId": "write"})
            if scenario == "lost_write":
                sys.exit(1)
            update(session, "finish")
            receipt = json.loads(sys.stdin.readline())
            assert receipt["id"] == "write" and "result" in receipt
        if scenario == "burst":
            for i in range(128):
                tool(i, "completed")
            for page, marker in [({"limit": 10}, "read_lines=1"), ({"line": 2}, "tool_output_bytes=5")]:
                content = callback("fs/read_text_file", path="/input", **page)["result"]["content"]
                assert marker in content and "hidden" not in content
                assert content.startswith("你\n" if "line" in page else "first\n")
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
        if scenario == "cleanup":
            assert "error" in callback("fs/read_text_file", path="/exact")
            assert "error" in callback("fs/write_text_file", path="/out", content="data")
            assert "error" in callback("terminal/create", command="new")
            assert "error" in callback("terminal/kill", sessionId="other", **terminal)
            assert "error" in callback("terminal/release", terminalId="unknown")
            assert "result" in callback("terminal/kill", **terminal)
            assert callback("terminal/wait_for_exit", **terminal)["result"]["exitCode"] == 137
            output = callback("terminal/output", **terminal)["result"]
            assert output["output"] == "partial" and output["truncated"]
            assert "result" in callback("terminal/release", **terminal)
            assert "error" in callback("terminal/output", **terminal)
            tool(0, "completed")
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
