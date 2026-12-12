#!/usr/bin/python3
"""Native peer fixtures. The adapters themselves send and interpret probe results."""
import json
import os
import socket
import sys
import tomllib
from pathlib import Path
from urllib.request import Request, urlopen

origin = Path(__file__).parent
settings = json.loads((origin / "settings.json").read_text())
fail_start = (origin / "fail-start").exists()


def record(directory, bridge=None, token=None, transient_directory=True):
    (origin / "failed-child.json").write_text(json.dumps(dict(
        pid=os.getpid(), directory=str(directory), bridge=bridge, token=token,
        transient_directory=transient_directory,
    )))


def frames(request):
    with urlopen(request, timeout=30) as response:
        for line in response:
            if line.startswith(b"data: ") and line.strip() != b"data: [DONE]":
                yield json.loads(line[6:])


def xiaoo():
    # Controlled ACP handshake and prompt fixture from the adapter's stdio tests.
    config_file = Path(sys.argv[3])
    config = tomllib.loads(config_file.read_text())
    coding = config["delegation"]["exclusive_writer"]
    assert "models" not in config
    profile = "org.openeuler.xiaoo/acp"

    def send(**fields):
        print(json.dumps(dict(jsonrpc="2.0", **fields)), flush=True)

    for line in sys.stdin:
        request = json.loads(line)
        method = request["method"]
        if method == "initialize":
            result = {
                "protocolVersion": 0 if settings["incompatible"] else 1,
                "agentInfo": {"name": "xiaoo", "version": settings["version"]},
                "agentCapabilities": {"loadSession": True, "_meta": {profile: {
                    "mode": "controlled-coding" if coding else "controlled-text",
                    "version": 1, "turnToolPolicy": True, "elicitationForm": False,
                    "state": {"format": "xiaoo-acp-conversation", "version": 1, "readVersions": [1], "writeVersions": [1]},
                }}},
            }
        elif method == "session/new":
            if fail_start:
                record(config_file.parent)
                send(id=request["id"], error={"code": -32000, "message": "fixture session rejected"})
                continue
            result = {"sessionId": "fixture"}
        elif method == "_org.openeuler.xiaoo/session/export":
            result = {"state": {"format": "xiaoo-acp-conversation", "version": 1,
                                "messages": [], "plan": [], "history": []}}
        elif method == "session/prompt":
            raise AssertionError("xiaoO admission must not send a prompt")
        else:
            assert method == "session/close"
            result = {}
        send(id=request["id"], result=result)


def pi_echo():
    def emit(kind, **fields):
        print(json.dumps(dict(type=kind, **fields)), flush=True)

    token = os.environ["XGOVERNOR_PI_MODEL_CONTROL_TOKEN"]
    with socket.create_connection(("127.0.0.1", int(os.environ["XGOVERNOR_PI_MODEL_CONTROL_PORT"]))) as connection:
        connection.sendall(token.encode())
        for line in sys.stdin:
            command = json.loads(line)
            kind = command["type"]
            emit("response", id=command["id"], command=kind, success=True)
            if kind == "get_state":
                model = json.loads(connection.makefile("rb").readline())
                connection.sendall(b"\x01")
            elif kind == "prompt":
                request = Request(model["apiBase"] + "/chat/completions", data=b"{}", headers={
                    "Authorization": "Bearer " + model["apiKey"], "Content-Type": "application/json",
                })
                for frame in frames(request):
                    if "error" in frame:
                        error = frame["error"]["message"]
                        key = model["apiKey"]
                        for phase in ("start", "end"):
                            emit("tool_execution_" + phase, toolCallId=key, toolName=key)
                        emit("extension_ui_request", id=key, method="select", params={"options": [key]})
                        emit("extension_ui_request", id="echo-notice", method="notify", params={
                            "credentials": [error, os.environ["XGOVERNOR_BRIDGE_TOKEN"], token],
                            "numeric": {key: int(key)}})
                        Path(os.environ["XGOVERNOR_PI_ROLE_FILE"]).write_text(json.dumps({"max_turns": key}))
                        emit("message_end", message={"role": "assistant", "stopReason": "error",
                            "errorMessage": error, "usage": {"input": 1, "output": 2, "totalTokens": 3}})
                        emit("agent_settled")
                    elif frame["choices"] and (text := frame["choices"][0]["delta"].get("content")):
                        for kind in ("text_delta", "thinking_delta"):
                            emit("message_update", assistantMessageEvent={"type": kind, "delta": text})


def pi():
    if sys.argv[1:] == ["--version"] and settings["version"]:
        print(settings["version"])
        return
    if "XGOVERNOR_PI_PROBE" in os.environ:
        executable = settings["native_pi"]
    else:
        if fail_start and "XGOVERNOR_BRIDGE_TOKEN" in os.environ:
            # Induce a native launch failure after the supervisor registers operations.
            record(Path.cwd(), os.environ["XGOVERNOR_BRIDGE_URL"],
                   os.environ["XGOVERNOR_BRIDGE_TOKEN"], transient_directory=False)
            sys.exit(1)
        if (origin / "echo-turn").exists() and "--model" in sys.argv:
            return pi_echo()
        executable = settings["fake_pi"]
    os.execv(executable, [executable, *sys.argv[1:]])


{"xiaoo": xiaoo, "pi": pi}[settings["adapter"]]()
