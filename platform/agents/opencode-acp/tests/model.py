import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BRIDGE = [
    ("read", {"path": "alpha.txt"}, "source marker"),
    ("write", {"path": "created.txt", "content": "created"}, "./created.txt"),
    ("edit", {"path": "created.txt", "oldString": "created", "newString": "edited"}, "./created.txt"),
    ("glob", {"pattern": "*.txt"}, "created.txt"),
    ("grep", {"pattern": "edited"}, "./created.txt:1:edited"),
    ("shell", {"command": "printf bridge-shell"}, "bridge-shell"),
]


class Model(BaseHTTPRequestHandler):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        messages = request["messages"]
        user = max(i for i, message in enumerate(messages) if message["role"] == "user")
        prompt = messages[user]["content"]
        if not isinstance(prompt, str):
            prompt = " ".join(part.get("text", "") for part in prompt)
        results = [json.dumps(m["content"]) for m in messages[user:] if m["role"] == "tool"]
        history = json.dumps(messages[:user])
        tools = [t["function"]["name"] for t in request.get("tools", [])]
        steps = []
        parallel = False
        required = tools == ["shell", "read", "write", "edit", "glob", "grep"]
        if prompt == "bridge":
            steps = BRIDGE
        elif prompt in ("parallel edits", "conflict"):
            parallel = True
            edits = [("one\ntwo", "ONE\nTWO"), ("three", "THREE\nextra"), ("four", "FOUR")]
            if prompt == "conflict":
                edits = [("FOUR", "first"), ("FOUR", "second")]
            steps = [
                ("edit", {"path": "alpha.txt", "oldString": old, "newString": new}, None)
                for old, new in edits
            ]
            if results:
                expected = 1 if prompt == "conflict" else 3
                required &= sum("./alpha.txt" in result for result in results) == expected
        elif prompt == "limited":
            steps = [
                ("read", {"path": ".", "limit": 5}, "alpha.txt"),
                ("glob", {"pattern": "*.txt"}, "alpha.txt"),
                ("grep", {"pattern": "match", "path": "alpha.txt"}, "match-one"),
            ]
            required &= all("truncated" in result and "beta.txt" not in result
                            and "match-two" not in result for result in results)
        elif prompt == "failed wait":
            steps = [("shell", {"command": "true"}, None)]
        elif prompt == "write only":
            steps = [
                BRIDGE[1],
                ("write", {"path": "alpha.txt", "content": "replaced"}, "./alpha.txt"),
            ]
        elif prompt == "reject write":
            steps = [
                BRIDGE[0],
                ("write", {"path": "alpha.txt", "content": "denied"}, None),
            ]
            required &= len(results) < len(steps)
        elif prompt.startswith("branch "):
            name = prompt.split()[-1]
            sibling = "branch B" if name == "A" else "branch A"
            required &= "source marker" in history and sibling not in history
            steps = [
                ("write", {"path": "alpha.txt", "content": name}, "./alpha.txt"),
                ("read", {"path": "alpha.txt"}, name),
            ]
        elif prompt == "remote":
            steps = [BRIDGE[0]]

        if prompt in ("reject write", "branch A", "branch B", "remote") and not results:
            system = [m for m in messages if m["role"] == "system"]
            text = json.dumps(system)
            prefix = (system, request.get("tools"))
            if not hasattr(self.server, "prefix"):
                self.server.prefix = prefix
            required = (
                required and self.server.prefix == prefix and sys.argv[1] not in text
                and "TMPDIR" in text
            )
        for output, (_, _, marker) in zip(results, steps):
            required = required and (marker is None or marker in output)
        attempt = len(results)
        finish = "stop"
        if required and attempt < len(steps) and steps[attempt][0] in tools:
            batch = steps[attempt:] if parallel else [steps[attempt]]
            delta = {"tool_calls": [{
                "index": index, "id": f"call_{user}_{attempt}_{index}", "type": "function",
                "function": {"name": name, "arguments": json.dumps(arguments)},
            } for index, (name, arguments, _) in enumerate(batch)]}
            finish = "tool_calls"
        else:
            delta = {"content": "fixture-ok" if required and attempt == len(steps) else "fixture-failed"}
        chunk = {
            "id": "fixture", "object": "chat.completion.chunk", "created": 1,
            "model": "fixture-model",
            "choices": [{"index": 0, "delta": {"role": "assistant", **delta}, "finish_reason": finish}],
            "usage": {"prompt_tokens": 12, "completion_tokens": 3, "total_tokens": 15},
        }
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.wfile.write(f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n".encode())

    def log_message(self, format, *args):
        pass


with ThreadingHTTPServer(("127.0.0.1", 0), Model) as server:
    print(server.server_port, flush=True)
    server.serve_forever()
