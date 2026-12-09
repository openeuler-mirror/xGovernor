"""Select an Agent, register its plugin, and check its model."""

import argparse
import fcntl
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import tomllib
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path

# The bundle installs this entry alongside the plugin installers.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from install_support import STATE, read

AGENTS = {"opencode": "OpenCode", "xiaoo": "xiaoO"}
COMMANDS = {"opencode": [], "xiaoo": ["--cli"]}
INSTALL_HELP = (
    "https://atomgit.com/openeuler/xGovernor/blob/dev/docs/install.md#准备入口-agent"
)


def registered_agents():
    home = Path.home()
    config_home = Path(os.environ.get("XDG_CONFIG_HOME", home / ".config"))
    roots = {"opencode": config_home / "opencode", "xiaoo": home / ".config/xiaoo"}
    for agent, directory in roots.items():
        path = directory / STATE
        if path.exists() and (data := read(path)) is not None:
            state = json.loads(data)
            if state.get("platform") == agent and state.get("objects"):
                yield agent


def detect_agents():
    detected = {}
    for agent, name in AGENTS.items():
        if executable := shutil.which(agent):
            command = [str(Path(executable).absolute()), *COMMANDS[agent]]
            try:
                location = (
                    tempfile.TemporaryDirectory(prefix="xg-opencode-version-")
                    if agent == "opencode"
                    else nullcontext()
                )
                with location as directory:
                    env = None
                    if directory is not None:
                        env = dict(
                            os.environ,
                            HOME=directory,
                            XDG_CONFIG_HOME=str(Path(directory, "config")),
                            XDG_DATA_HOME=str(Path(directory, "data")),
                            XDG_CACHE_HOME=str(Path(directory, "cache")),
                            XDG_STATE_HOME=str(Path(directory, "state")),
                            TMPDIR=directory,
                        )
                    result = subprocess.run(
                        [*command, "--version"],
                        cwd=directory,
                        env=env,
                        stdin=subprocess.DEVNULL,
                        capture_output=True,
                        text=True,
                        errors="replace",
                        timeout=5,
                        check=True,
                    )
                version = re.search(
                    r"\bv?(\d+\.\d+\.\d+(?:[-+][\w.-]+)?)\b", result.stdout
                )
            except (OSError, subprocess.SubprocessError):
                version = None
            detected[agent] = (command, f"{name} {version[1]}" if version else name)
    return detected


def choose_agent(agents, default):
    try:
        with open("/dev/tty", encoding="utf-8") as tty:
            print("\nFound agents: " + ", ".join(name for _, name in agents.values()))
            hint = f"Enter for {default}" if default else "Enter to skip"
            print(
                f"Which agent will you use with xg-go? [{'/'.join(agents)}, {hint}]: ",
                end="",
                flush=True,
            )
            choice = tty.readline().strip().lower() or default
    except OSError:
        return default
    if choice and choice not in agents:
        print("  Selected agent is not installed. Run: xg-go setup")
        return None
    return choice


def register_plugin(config, agent, log, *, uninstall=False):
    label = f"{'Removing' if uninstall else 'Registering'} {AGENTS[agent]} plugin"
    command = [
        str(Path(__file__).resolve().parents[1] / "bin/xg-go"),
        "--config",
        str(config),
        "install",
        "--target",
        agent,
    ]
    if uninstall:
        command.append("--uninstall")
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    if log:
        with log.open("a") as output:
            result = subprocess.run(
                command,
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=output,
                env=env,
                check=False,
            )
            if not uninstall and result.returncode == 0:
                print(f"Registered agent plugin: {agent}", file=output)
    else:
        result = subprocess.run(command, stdin=subprocess.DEVNULL, env=env, check=False)
    print(f"  {label} ... {'failed' if result.returncode else 'done'}", flush=True)
    return result.returncode == 0


def run_probe(command, directory, env, timeout):
    with subprocess.Popen(
        command,
        cwd=directory,
        env=env,
        start_new_session=True,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        errors="replace",
    ) as process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except (KeyboardInterrupt, subprocess.TimeoutExpired):
            # The Agent may have started a private server.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            raise
    return process.returncode, stdout, stderr


def reason(error, stderr):
    # Agent diagnostics can include headers, endpoints, or request bodies.
    # Extract the error category without echoing those values.
    diagnostic = f"{error} {stderr}".lower()
    status = re.search(
        r"(?:http\s+|status(?:code)?['\"]?\s*[:=]\s*)([45]\d\d)\b", diagnostic
    )
    if status:
        code = status[1]
        if code in ("401", "403"):
            return f"model service rejected authentication (HTTP {code})"
        return f"model service returned HTTP {code}"
    for markers, summary in (
        (
            ("provider.auth", "autherror", "api key", "credential", "unauthorized"),
            "model service rejected authentication",
        ),
        (
            (
                "provider.no-route",
                "modelnotfound",
                "model not found",
                "unknown model",
                "no model",
                "model is not configured",
            ),
            "model is unavailable",
        ),
        (
            ("econnrefused", "enotfound", "unable to connect", "failed to connect"),
            "could not reach the model service",
        ),
        (("timeout", "timed out"), "model service timed out"),
    ):
        if any(marker in diagnostic for marker in markers):
            return summary
    return "the agent reported a model error"


def model_name(agent, command, directory, env, session_id):
    if agent == "xiaoo":
        path = Path(
            os.environ.get("XIAOO_CONFIG") or Path.home() / ".config/xiaoo/config.toml"
        )
        return tomllib.loads(path.read_text()).get("llm", {}).get("model", "")
    if session_id:
        endpoint = f"/api/experimental/session/{session_id}/export"
        status, output, _ = run_probe(
            [*command, "api", "GET", endpoint], directory, env, 10
        )
        if not status:
            messages = json.loads(output).get("data", {}).get("messages", [])
            for message in reversed(messages):
                if message.get("type") == "assistant" and (
                    model := (message.get("model") or {}).get("id")
                ):
                    return model
    status, output, _ = run_probe(
        [*command, "api", "GET", "/api/config"], directory, env, 10
    )
    if status:
        return ""
    for source in reversed(json.loads(output)):
        if model := source.get("info", {}).get("model"):
            return model.get("model", "")
    return ""


@contextmanager
def opencode_account_lock(env):
    data_home = Path(env.get("XDG_DATA_HOME", ""))
    if not data_home.is_absolute():
        data_home = Path.home() / ".local/share"
    if not data_home.is_absolute():
        raise OSError("Cannot locate user data directory")
    directory = data_home / "xg-go" / "opencode"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    # The native OpenCode adapter takes the same exclusive flock.
    descriptor = os.open(directory / "auth.lock", os.O_WRONLY | os.O_CREAT, 0o600)
    with os.fdopen(descriptor, "wb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def agent_reply(agent, command):
    prompt = "Reply with exactly OK. Do not use tools."
    env = os.environ.copy()
    if agent == "opencode":
        command = [*command, "--standalone", "--log-level", "none"]
        probe = [*command, "run", "--archived", "--format", "json", prompt]
        env.update(
            OPENCODE_PERMISSION='{"*":"deny"}',
            OPENCODE_DISABLE_AUTOUPDATE="true",
            OPENCODE_CONFIG_PROJECT_DISABLE="1",
        )
        try:
            override = json.loads(env.get("OPENCODE_CONFIG_CONTENT", "{}"))
        except ValueError:
            override = None
        if isinstance(override, dict):
            override["permissions"] = [
                {"action": "*", "resource": "*", "effect": "deny"}
            ]
            env["OPENCODE_CONFIG_CONTENT"] = json.dumps(override)
    else:
        probe = [*command, "run", "--no-tools", "--format", "json", "--prompt", prompt]
        env["RUST_LOG"] = "off"
    with (
        tempfile.TemporaryDirectory(prefix="xg-agent-check-") as directory,
        ExitStack() as locks,
    ):
        if agent == "opencode":
            try:
                locks.enter_context(opencode_account_lock(env))
            except (OSError, RuntimeError):
                return False, "could not lock OpenCode configuration and credentials"
        try:
            status, output, stderr = run_probe(probe, directory, env, 45)
        except subprocess.TimeoutExpired:
            return False, "the agent did not respond in time"
        except OSError:
            return False, "the agent could not start"
        reply = []
        session_id = None
        for line in output.splitlines():
            try:
                event = json.loads(line)
            except ValueError:
                continue
            if not isinstance(event, dict):
                continue
            kind = event.get("type")
            if kind == "error":
                error = event.get("error") or event.get("data")
                return False, reason(error if isinstance(error, dict) else {}, stderr)
            if kind == "text" and agent == "opencode":
                part = event.get("part")
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    reply.append(part["text"])
                    session_id = event.get("sessionID") or part.get("sessionID")
            if kind == "response" and agent == "xiaoo":
                data = event.get("data")
                if isinstance(data, dict) and isinstance(data.get("raw_reply"), str):
                    reply.append(data["raw_reply"])
        if status:
            return False, reason({}, stderr)
        if "".join(reply).strip().rstrip(".").upper() != "OK":
            if stderr.strip():
                return False, reason({}, stderr)
            return False, "the agent did not reply OK"
        try:
            model = model_name(agent, command, directory, env, session_id)
        except (
            OSError,
            ValueError,
            TypeError,
            AttributeError,
            subprocess.SubprocessError,
        ):
            model = ""
    return True, re.sub(r"[^\x20-\x7e]", "", str(model or ""))[
        :120
    ] or "model name unavailable"


def setup(config, version, requested, log):
    registered = list(registered_agents())
    agents = detect_agents()
    default = next((agent for agent in registered if agent in agents), None)
    if requested == "skip":
        selected = None
    elif requested:
        selected = requested if requested in agents else None
        if selected is None and agents:
            print(f"  {AGENTS[requested]} is not installed. Run: xg-go setup")
    elif version and registered:
        selected = default
    else:
        selected = choose_agent(agents, default) if agents else None
    if selected:
        command, name = agents[selected]
        if not register_plugin(config, selected, log):
            return 1
        if not version or requested:
            for agent in registered:
                if agent != selected and not register_plugin(
                    config, agent, log, uninstall=True
                ):
                    return 1
        print(f"  Checking {AGENTS[selected]} model ... ", end="", flush=True)
        ok, detail = agent_reply(selected, command)
        print(f"ok ({detail})" if ok else f"failed: {detail}")

    print()
    if version:
        heading = f"xg-go {version}"
        if not agents:
            print(f"{heading} is installed, but no supported agent was found.")
        else:
            print(f"{heading} is {'ready' if selected and ok else 'installed'}.")
    else:
        print("Setup complete.")
    if selected:
        state = f"model {detail}" if ok else "model not working"
        print(f"  Agent   {name} ({state})")
        if ok:
            print(
                f'  Try     in {AGENTS[selected]}: /xg-go <task>     or: xg-go run "<task>"'
            )
        else:
            print("  To check again, run: xg-go setup")
    elif default:
        print(f"  Agent   {agents[default][1]}")
    elif version and registered and agents:
        print(f"  Agent   {AGENTS[registered[0]]} (not detected)")
    elif agents:
        print("  Agent not set up yet. Run: xg-go setup")
    if not agents:
        print("  xg-go works through OpenCode or xiaoO. Install one of them, then run:")
        print("    xg-go setup")
        print(f"  How to install them: {INSTALL_HELP}")
    if version and registered:
        print("  To change it, run: xg-go setup")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--install-version")
    parser.add_argument("--agent", choices=[*AGENTS, "skip"])
    parser.add_argument("--log", type=Path)
    parser.add_argument("--check-registration", action="store_true")
    args = parser.parse_args()
    try:
        if args.check_registration:
            return 0 if next(registered_agents(), None) else 1
        return setup(args.config, args.install_version, args.agent, args.log)
    except KeyboardInterrupt:
        parser.exit(2, "\nSetup cancelled. Run: xg-go setup\n")
    except (OSError, ValueError, AttributeError) as error:
        print(f"Could not set up the Agent: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
