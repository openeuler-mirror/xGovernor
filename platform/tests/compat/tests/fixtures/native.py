#!/usr/bin/python3
"""Local ACP peer and OpenCode setup commands for the solver adapters."""
import json
import sys
from pathlib import Path

if sys.argv[1:] == ["--version"]:
    print("opencode v2.4.0")
    sys.exit()
if sys.argv[1:2] == ["api"]:
    print(json.dumps([{"path": __file__, "info": {
        "model": {"providerID": "fixture"},
        "providers": {"fixture": {"settings": {"apiKey": "fixture-key"}}},
    }}]))
    sys.exit()
if sys.argv[1:3] == ["auth", "export"]:
    print("[]")
    sys.exit()
if sys.argv[1:3] == ["auth", "import"]:
    assert json.load(sys.stdin)[0]["value"]["key"] == "fixture-key"
    sys.exit()

if sys.argv[1:2] == ["acp"]:
    assert Path(sys.argv[3]).is_file()

for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    reply = {"jsonrpc": "2.0", "id": request["id"]}
    if method == "initialize":
        reply["result"] = {"protocolVersion": 1, "agentCapabilities": {"_meta": {
            "org.openeuler.xiaoo/acp": {
                "mode": "controlled-coding",
                "state": {"format": "xiaoo-acp-conversation", "readVersions": [1], "writeVersions": [1]},
            },
        }}}
    elif method == "session/new":
        if Path(__file__).with_name("fail-start").exists():
            reply["error"] = {"code": -32603, "message": "session unavailable"}
        else:
            reply["result"] = {"sessionId": "fixture"}
    elif method == "_org.openeuler.xiaoo/session/export":
        reply["result"] = {"state": {"format": "xiaoo-acp-conversation", "version": 1,
                                     "messages": [], "plan": [], "history": []}}
    elif method == "session/prompt":
        status = int(request["params"]["prompt"][0]["text"])
        if sys.argv[1:2] == ["acp"]:
            data = {"modelError": {"httpStatus": status, "requestId": "req-42"}}
        else:
            header = "X-Request-ID" if status == 502 else "Request-Id"
            data = {"name": "APIError", "data": {
                "statusCode": status, "responseBody": "private",
                "responseHeaders": {header: "req-42", "authorization": "private"},
            }}
        reply["error"] = {"code": -32000, "message": "fixture-key", "data": data}
    else:
        raise AssertionError(method)
    print(json.dumps(reply), flush=True)
