#!/usr/bin/python3
"""Native peer fixtures. The adapters themselves send and interpret probe results."""
import json
import os
import queue
import socket
import sys
import tomllib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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
    model = config["default_model"]
    profile = "org.openeuler.xiaoo/acp"

    def send(**fields):
        print(json.dumps(dict(jsonrpc="2.0", **fields)), flush=True)

    for line in sys.stdin:
        request = json.loads(line)
        method = request["method"]
        if method == "initialize":
            result = {
                "protocolVersion": 1,
                "_meta": {"org.openeuler.xiaoo/build": {"commit": settings["commit"]}},
                "agentInfo": {"name": "xiaoo", "version": settings["version"]},
                "agentCapabilities": {"loadSession": True, "_meta": {profile: {
                    "mode": "controlled-coding" if coding else "controlled-text",
                    "version": 1, "turnToolPolicy": True, "elicitationForm": False,
                    "state": {"format": "xiaoo-acp-conversation", "version": 1, "readVersions": [1]},
                }}},
            }
        elif method == "session/new":
            if fail_start and model != "probe":
                record(config_file.parent)
                send(id=request["id"], error={"code": -32000, "message": "fixture session rejected"})
                continue
            result = {"sessionId": "fixture"}
        elif method == "session/prompt":
            assert not coding
            endpoint = config["models"][model]["api_base"].rstrip("/")
            upstream = Request(endpoint + "/chat/completions", data=b"{}", headers={
                "Authorization": "Bearer " + os.environ["XGOVERNOR_ACP_MODEL_KEY"],
                "Content-Type": "application/json",
            })
            try:
                stop = None
                for frame in frames(upstream):
                    if "error" in frame:
                        send(id=request["id"], error=frame["error"])
                        break
                    choice = frame["choices"][0]
                    if text := choice["delta"].get("content"):
                        send(method="session/update", params={"sessionId": "fixture", "update": {
                            "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text}}})
                    if reason := choice.get("finish_reason"):
                        stop = {"stop": "end_turn", "length": "max_tokens"}[reason]
                else:
                    assert stop is not None
                    send(id=request["id"], result={"stopReason": stop})
            except OSError:
                send(id=request["id"], error={"code": -32000, "message": "prompt failed"})
            continue
        else:
            assert method == "session/close"
            result = {}
        send(id=request["id"], result=result)


def opencode():
    if sys.argv[1:] == ["--version"]:
        print("opencode v" + settings["version"])
        return
    config = json.loads(os.environ["OPENCODE_CONFIG_CONTENT"])
    probe = config["agents"]["build"].get("steps") == 1
    bridge = os.environ["XG_OPERATION_URL"]
    tmp = Path(os.environ["TMPDIR"])
    if fail_start and not probe:
        record(tmp.parent, bridge)
    Path(os.environ["XDG_DATA_HOME"], "opencode").mkdir()

    events = queue.Queue()

    class Handler(BaseHTTPRequestHandler):
        def send_json(self, body, status=200):
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def do_GET(self):
            if not self.headers.get("Authorization"):
                return self.send_json({}, 401)
            if self.path == "/api/info":
                return self.send_json({
                    "version": settings["version"], "urls": [url],
                    "capabilities": {"persistentPty": True}, "paths": {"tmp": str(tmp)},
                })
            if self.path == "/api/plugin":
                return self.send_json({"data": [
                    {"id": plugin, "state": {"status": "active"}}
                    for plugin in config["plugins"] if not plugin.startswith("-")
                ]})
            if self.path == "/api/event":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                while True:
                    kind, data = events.get(timeout=15)
                    self.wfile.write(b"data: " + json.dumps({"type": kind, "data": {
                        "sessionID": "fixture", **data}}).encode() + b"\n\n")
                    self.wfile.flush()
                    if kind == "session.execution.failed":
                        return
            assert self.path == "/api/agent/build"
            self.send_json({"data": config["agents"]["build"]})

        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            if self.path == "/api/session":
                return self.send_json({"data": {} if fail_start and not probe else {"id": "fixture"}})
            assert self.path == "/api/session/fixture/prompt"
            # Exercise the real host HTTP/SSE bridge. Its verdict does not need a prompt reply.
            request = Request(bridge + "/model/chat/completions",
                              data=b'{"stream":true,"messages":[{"role":"user","content":"OK"}]}',
                              headers={"Content-Type": "application/json",
                                       "Authorization": "Bearer " + os.environ["XG_OPERATION_TOKEN"]})
            try:
                for frame in frames(request):
                    if not probe:
                        if "error" in frame:
                            key = frame["error"]["message"].split()[-1]
                            for phase in ("input.started", "success"):
                                events.put(("session.tool." + phase, {"id": key, "name": key}))
                            events.put(("session.execution.failed", {"error": frame["error"]}))
                        elif frame["choices"] and (text := frame["choices"][0]["delta"].get("content")):
                            events.put(("session.text.delta", {"delta": text}))
            except OSError:
                if not probe:
                    raise
            self.send_json({"data": {}})

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    url = f"http://127.0.0.1:{server.server_port}"
    ready = Request(bridge + "/ready", data=b'{"tools":["shell","read","write","edit","glob","grep"]}',
                    headers={"Authorization": "Bearer " + os.environ["XG_OPERATION_TOKEN"],
                             "Content-Type": "application/json"})
    with urlopen(ready, timeout=5):
        pass
    print("server listening on " + url, flush=True)
    server.serve_forever()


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


{"opencode": opencode, "xiaoo": xiaoo, "pi": pi}[settings["adapter"]]()
