#!/usr/bin/env python3
"""ACP solver that rejects the first solved branch's state export."""
import json
from pathlib import Path
import sys


reject = False
for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    reply = {"jsonrpc": "2.0", "id": request["id"]}
    if method == "initialize":
        reply["result"] = {"protocolVersion": 1}
    elif method in ("session/new", "_org.openeuler.xiaoo/session/import"):
        product = Path(request["params"]["cwd"]) / "answer.txt"
        reply["result"] = {"sessionId": "solver"}
    elif method == "session/prompt":
        first_turn = Path(__file__).with_name("first-turn")
        reject = not first_turn.exists()
        first_turn.touch()
        product.write_text("unverified\n" if product.exists() else "verified\n")
        reply["result"] = {"stopReason": "end_turn"}
    elif method == "_org.openeuler.xiaoo/session/export":
        if reject:
            reply["error"] = {"code": -32000, "message": "state export denied"}
        else:
            reply["result"] = {"state": {}}
    else:
        raise AssertionError(method)
    print(json.dumps(reply), flush=True)
