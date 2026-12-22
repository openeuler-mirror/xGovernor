"""Run both installed adapters against a local model endpoint."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time
from acp_model import Model, ThreadingHTTPServer


def verify(agent, selection):
    with tempfile.TemporaryDirectory() as directory, ThreadingHTTPServer(("127.0.0.1", 0), Model) as server:
        server.models = []
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_port}/v1"
        home = Path(directory)
        repo = home / "repo"
        subprocess.run(["git", "init", "-q", repo], check=True)
        subprocess.run(["git", "-c", "user.name=Fixture", "-c", "user.email=test@example.org",
                        "commit", "--allow-empty", "-qm", "init"], cwd=repo, check=True)
        def provider(model):
            return {"name": model, "package": "aisdk:@ai-sdk/openai-compatible",
                    "settings": {"apiKey": "fixture", "baseURL": base},
                    "models": {model: {"name": model, "limit": {"context": 100000, "output": 10000},
                        "capabilities": {"tools": True, "input": ["text"], "output": ["text"]}}}}
        (home / "opencode.json").write_text(json.dumps({"update": "disable", "model": "first/base",
            "providers": {"first": provider("base"), "second": provider("alternate")}}))
        (home / "user.toml").write_text(
            f'[llm]\nprovider="openai-compatible"\nmodel="user-model"\ncontext_window=100000\n'
            f'api_base="{base}/chat/completions"\napi_key_env="FIXTURE_KEY"\n')
        env = dict(os.environ, HOME=directory, OPENCODE_CONFIG=str(home / "opencode.json"),
                   XIAOO_CONFIG=str(home / "user.toml"), FIXTURE_KEY="fixture")
        algorithms = Path(__file__).resolve().parents[5] / "orchestration/algorithms"
        (home / "config.json").write_text(json.dumps({"runs_dir": "runs", "agent": agent,
            "algorithms_dir": str(algorithms),
            "backends": [{"kind": "worktree", "driver": "own", "worktree": {"isolation": "none"}}],
            "python_executable": env["XGOVERNOR_TEST_PYTHON"],
            "algorithm_parameters": {"mcts": {"max_iters": 1, "branching": 1, "max_concurrent": 1,
                "roles": {"solver-init": {"model": selection}}}}}))
        output = subprocess.check_output(["xg-go", "--config", home / "config.json", "run", "Change alpha.txt",
                                          "--repo", repo, "--json"], cwd=repo, env=env)
        run = home / "runs" / json.loads(output)["run_id"]
        for _ in range(240):
            if (run / "cleanup.json").exists():
                break
            time.sleep(0.5)
        server.shutdown()
        assert (run / "cleanup.json").exists(), agent
        if agent == "opencode":
            for role, expected in (("author_init", "base"), ("solver_init", "alternate"), ("solver_step", "base")):
                template = (algorithms / f"mcts/roles/tasks/generic/prompt_{role}.txt").read_text().strip()
                models = {model for prompt, model in server.models if template in prompt}
                assert models == {expected}, (role, models)
        else:
            events = (json.loads(line)["payload"] for line in (run / "events.jsonl").read_text().splitlines())
            failures = [e["data"]["reason"] for e in events if e.get("name") == "turn_failed"]
            assert any("invalid_role_model" in reason and "solver-init" in reason for reason in failures), failures


verify("opencode", "second/alternate")
verify("xiaoo", "missing-model")
