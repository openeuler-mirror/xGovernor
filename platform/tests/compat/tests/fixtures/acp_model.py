import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Model(BaseHTTPRequestHandler):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        messages = request["messages"]
        user = max(index for index, message in enumerate(messages) if message["role"] == "user")
        prompt = messages[user]["content"]
        if not isinstance(prompt, str):
            prompt = " ".join(item.get("text", "") for item in prompt)
        results = [message["content"] for message in messages[user:] if message["role"] == "tool"]
        tools = {item["function"]["name"] for item in request.get("tools", [])}
        path_key = "file_path" if "file_read" in tools else "path"
        path = {path_key: "alpha.txt"}
        steps = [
            ("file_read" if "file_read" in tools else "read", path, "source marker"),
            ("file_write" if "file_write" in tools else "write", {**path, "content": "written"}, None),
            ("bash" if "bash" in tools else "shell", {"command": "cat alpha.txt > shell.txt"}, None),
        ]
        valid = True
        if hasattr(self.server, "models"):
            self.server.models.append((prompt, request["model"]))
            command = "mkdir -p .xgovernor && echo 'echo PASS' > .xgovernor/verify.sh && echo changed > alpha.txt"
            steps = [(steps[-1][0], {"command": command}, None)]
        if prompt in {"read", "write", "exec"}:
            steps = [steps[{"read": 0, "write": 1, "exec": 2}[prompt]]]
        elif prompt == "probe":
            steps = steps[:2]
        elif prompt.startswith("branch "):
            name = prompt.split()[-1]
            history = json.dumps(messages[:user])
            valid = "source marker" in history
            tool, args, _ = steps[1]
            steps = [(tool, {**args, "content": name}, None)]
        valid = valid and all(marker is None or marker in json.dumps(value)
                    for (_, _, marker), value in zip(steps, results))
        content = "operations completed" if valid and len(results) == len(steps) else "operation failed"
        message = {"role": "assistant", "content": content}
        finish = "stop"
        if tools and valid and len(results) < len(steps):
            name, args, _ = steps[len(results)]
            message["content"] = None
            message["tool_calls"] = [{"index": 0, "type": "function",
                "id": f"call_{user}_{len(results)}",
                "function": {"name": name, "arguments": json.dumps(args)}}]
            finish = "tool_calls"
        streaming = request.get("stream", False)
        choice = {"index": 0, "finish_reason": finish, "delta" if streaming else "message": message}
        usage = {"prompt_tokens": 12, "completion_tokens": 3, "total_tokens": 15}
        response = json.dumps({"id": "fixture", "object": "chat.completion.chunk" if streaming else
                               "chat.completion", "created": 1, "model": "fixture-model",
                               "choices": [choice], "usage": usage})
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream" if streaming else "application/json")
        self.end_headers()
        self.wfile.write((f"data: {response}\n\ndata: [DONE]\n\n" if streaming else response).encode())

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    with ThreadingHTTPServer(("127.0.0.1", 0), Model) as server:
        print(server.server_port, flush=True)
        server.serve_forever()
