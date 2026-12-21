"""Exercise stdio and terminal entry lifetimes against detached worktree workers."""

import json
import os
from pathlib import Path
import pty
import select
import subprocess
import sys
import tempfile
import time


ALGORITHM = """
import json
from pathlib import Path

def send(**message):
    print(json.dumps(dict(jsonrpc="2.0", **message)), flush=True)

init = json.loads(input())
send(id=init["id"], result=dict(api_version="mcts.rpc.v1", plugin_version="1",
    required_host_capabilities=[], optional_host_capabilities=[]))
start = json.loads(input())
params = start["params"]
run = params["run_id"]
send(id=start["id"], result=dict(run_id=run, status="accepted"))
Path("algorithm-ready").touch()
json.loads(input())
send(method="plugin.cancelled", params=dict(run_id=run, plugin_id=params["plugin_id"], sequence=1))
"""


def until(check):
    deadline = time.monotonic() + 20
    while not (value := check()):
        assert time.monotonic() < deadline, f"timed out waiting for {check}"
        time.sleep(0.05)
    return value


def rpc(process, name, arguments):
    request = dict(jsonrpc="2.0", id=1, method="tools/call",
                   params=dict(name=name, arguments=arguments))
    process.stdin.write(json.dumps(request).encode() + b"\n")
    process.stdin.flush()
    assert select.select([process.stdout], [], [], 20)[0], "MCP response timed out"
    response = json.loads(process.stdout.readline())
    assert response["result"]["isError"] is False, response
    return response["result"]["structuredContent"]["result"]["run_id"]


def state(runs, run, status):
    path = runs / run / "state.json"
    value = json.loads(path.read_text()) if path.exists() else {}
    if value.get("status") in {"failed", "interrupted"} and value["status"] != status:
        stderr = path.with_name("algorithm.stderr")
        raise AssertionError((value, stderr.read_text() if stderr.exists() else ""))
    return value if value.get("status") == status else None


def exercise(root, cli, installer, native_fixture):
    runs, repository = root / "runs", root / "repository"
    config = root / ".config/xg-go/config.json"
    config.parent.mkdir(parents=True)
    config.write_text(json.dumps(dict(runs_dir=str(runs), algorithms_dir=str(root / "algorithms"),
                                     backends=[dict(kind="worktree", driver="own",
                                                    worktree=dict(isolation="none"))])))
    algorithm = root / "algorithms/fixture/__main__.py"
    algorithm.parent.mkdir(parents=True)
    algorithm.write_text(ALGORITHM)
    (root / "xg-go").symlink_to(cli)
    _, body = Path(native_fixture).read_bytes().split(b"\n", 1)
    for agent, version in (("opencode", "2.3.0"), ("xiaoo", "5.0.0-fixture")):
        directory = root / f"{agent}-bin"
        directory.mkdir()
        executable = directory / agent
        executable.write_bytes(b"#!" + os.fsencode(sys.executable) + b"\n" + body)
        executable.chmod(0o700)
        (directory / "settings.json").write_text(json.dumps(
            dict(adapter=agent, version=version, incompatible=False)
        ))
    path = os.pathsep.join(map(str, (root, root / "opencode-bin", root / "xiaoo-bin", os.environ["PATH"])))
    env = dict(os.environ, HOME=str(root), XDG_CONFIG_HOME=str(root / ".config"),
               XGOVERNOR_DATA_DIR=str(root / ".xgovernor"), PATH=path)
    env.pop("XG_GO_MCP_URL", None)
    subprocess.run(["git", "init", "-q", repository], check=True, env=env)
    (repository / "fixture.txt").write_text("worktree fixture\n")
    subprocess.run(["git", "-C", repository, "add", "fixture.txt"], check=True, env=env)
    subprocess.run(["git", "-C", repository, "-c", "user.name=Fixture", "-c",
                    "user.email=fixture@example.invalid", "commit", "-qm", "fixture"],
                   check=True, env=env)
    xiaoo = root / "xiaoo-config"
    subprocess.run([sys.executable, "-B", installer, "--config", config, "--config-dir", xiaoo],
                   check=True, env=env)
    entry = json.loads((xiaoo / "mcp.json").read_text())["mcpServers"]["xg-go"]
    assert entry["transport"] == "stdio", entry
    goal = f"--repo {repository} -a fixture --param max_iters=1 --param branching=2"

    def start(process, text):
        return rpc(process, "xg_go_command", {"command": f"{goal} -- {text}"})

    def mcp(command):
        return subprocess.Popen(command, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    master, terminal = pty.openpty()
    try:
        started = subprocess.run([cli, "run", "--detach", "--agent", "xiaoo",
                                  "--repo", repository, "-a", "fixture",
                                  "--param", "max_iters=1", "--param", "branching=2",
                                  "--", "wait"], env=env, stdout=terminal, stderr=subprocess.PIPE,
                                 timeout=20, check=True)
        assert b"worktree.isolation" in started.stderr and b"host files" in started.stderr
        assert select.select([master], [], [], 5)[0], "missing CLI receipt"
        line = os.read(master, 1024).decode().strip()
        assert line.startswith("Run ") and line.endswith(" accepted"), line
        run = line.split()[1]
        until((runs / run / "algorithm-ready").exists)
        subprocess.run([cli, "cancel", run], env=env, check=True)
        until(lambda: state(runs, run, "cancelled"))
    finally:
        os.close(terminal)
        os.close(master)

    with mcp([entry["command"], *entry["args"]]) as connection:
        run = start(connection, "wait")
        until((runs / run / "algorithm-ready").exists)
        connection.stdin.close()
        assert connection.wait(timeout=20) == 0
        assert until(lambda: state(runs, run, "cancelled"))["cleanup"] == "complete"


with tempfile.TemporaryDirectory() as directory:
    exercise(Path(directory), *sys.argv[1:])
