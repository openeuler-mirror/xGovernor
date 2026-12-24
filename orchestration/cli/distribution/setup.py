"""Register Agent plugins and optionally set the default solver."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import runpy
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import tomllib
from contextlib import ExitStack, contextmanager
from pathlib import Path

# The bundle installs this entry alongside the plugin installers.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from install_support import (
    PluginRollbackError, _replace, account_lock_path, clean_temporaries, directory_fd,
    entry_path, host_root, install_plugin, json_bytes, lock_marker, plugin_changes, read,
)

XG_GO = Path(__file__).resolve().parents[1] / "bin/xg-go"
AGENTS = {"opencode": "OpenCode", "xiaoo": "xiaoO"}
COMMANDS = {"opencode": [], "xiaoo": ["--cli"]}
INSTALL_HELP = (
    "https://atomgit.com/openeuler/xGovernor/blob/dev/docs/install.md#准备入口-agent"
)


def colored(text, color, stream):
    return f"\033[{color}m{text}\033[0m" if stream.isatty() else text


def report_group(level, messages, color, stream):
    if messages:
        print(f"\n{colored(level + ':', color, stream)}", file=stream)
        for message in messages:
            print(f"    {message}", file=stream)


def choose_agent(agents, warn):
    try:
        with open("/dev/tty", encoding="utf-8") as tty:
            print("Found agents: " + ", ".join(AGENTS[agent] for agent in agents))
            print(
                f"Which agent should xg-go use by default? [{'/'.join(agents)}, Enter to skip]",
                flush=True,
            )
            choice = tty.readline().strip().lower() or None
    except OSError:
        return None
    if choice and choice not in agents:
        warn("Selected agent is not installed. Run: xg-go setup")
        return None
    return choice


class RegistrationError(ValueError):
    pass


def register_plugins(config, rollback):
    result = subprocess.run(
        [XG_GO, "--config", config, "algorithms"],
        stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace",
    )
    if result.returncode:
        raise RegistrationError(result.stderr.strip() or "Could not list installed algorithms")
    algorithms = tuple(json.loads(result.stdout))
    for target, name in AGENTS.items():
        label = f"Registering {name} plugin"
        try:
            install_plugin(target, config=config, algorithms=algorithms, rollback=rollback)
        except (OSError, ValueError) as error:
            print(f"  {label} ... failed", file=sys.stderr, flush=True)
            raise RegistrationError(f"Could not register the {name} plugin: {error}") from error
        print(f"  {label} ... done", flush=True)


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
            os.environ.get("XIAOO_CONFIG") or host_root("xiaoo") / "config.toml"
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
    path = account_lock_path(env)
    flags = os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    for _ in range(3):
        created_directory = None
        with directory_fd(path.parent.parent, create=True) as parent:
            try:
                os.mkdir(path.parent.name, 0o700, dir_fd=parent)
                created_directory = os.stat(path.parent.name, dir_fd=parent, follow_symlinks=False)
            except FileExistsError:
                pass
        with directory_fd(path.parent, create=True) as parent:
            try:
                fd = os.open(path.name, flags | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=parent)
                created = True
            except FileExistsError:
                try:
                    fd = os.open(path.name, flags, dir_fd=parent)
                except FileNotFoundError:
                    continue
                created = False
            with os.fdopen(fd, "wb") as lock:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode):
                    raise OSError(f"Expected regular account lock: {path}")
                fcntl.flock(fd, fcntl.LOCK_EX)
                # A concurrent uninstall can unlink the file while we wait.
                try:
                    if not os.path.samestat(info, os.stat(path.name, dir_fd=parent, follow_symlinks=False)):
                        continue
                except FileNotFoundError:
                    continue
                if created:
                    lock.write(lock_marker(XG_GO.parents[1], info, created_directory))
                    lock.flush()
                yield
                return
    raise OSError(f"Account lock changed repeatedly: {path}")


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
            status, output, stderr = run_probe(probe, directory, env, 30)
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


def setup(config, requested, upgrade, warnings, rollback):
    config = entry_path(config)
    rollback.locks.acquire(config.parent, uninstall=False)
    clean_temporaries(config.parent)
    warn = warnings.append
    agents = {key: path for key in AGENTS if (path := shutil.which(key))}
    selected = None
    if requested != "skip":
        register_plugins(config, rollback)
        if requested:
            if requested in agents:
                selected = requested
            else:
                warn(f"{AGENTS[requested]} is not installed. Run: xg-go setup")
        elif not upgrade and agents:
            selected = choose_agent(agents, warn)

    if selected:
        original = read(config)
        if original is None:
            raise FileNotFoundError(str(config))
        settings = json.loads(original)
        settings["agent"] = selected
        data = json_bytes(settings)
        if isinstance(rollback, RegistrationLog):
            rollback.record_config(data)
        _replace(config, data, expected=original, durable=True)
        command = [str(Path(agents[selected]).absolute()), *COMMANDS[selected]]
        print(f"  Checking {AGENTS[selected]} default model connectivity ... ", end="", flush=True)
        try:
            ok, detail = agent_reply(selected, command)
        except subprocess.TimeoutExpired as error:
            print("timed out", flush=True)
            warn(
                f"{AGENTS[selected]} did not answer within {error.timeout} s. "
                "Check the default model service."
            )
            return 0
        except KeyboardInterrupt:
            print("failed", flush=True)
            raise
        print(f"ok ({detail})" if ok else "failed", flush=True)
        if ok:
            print("This result does not verify role-specific credentials.", flush=True)
        else:
            warn(f"{AGENTS[selected]} default model: {detail}. Check the provider settings.")
    if not agents:
        text = "No supported agent found. Install OpenCode or xiaoO, then run: xg-go setup"
        if requested is None:
            warn(text)
        else:
            print(text)
        print(f"Agent installation guide: {INSTALL_HELP}")

    return 0


def log_messages(path, warnings, errors):
    if path:
        with path.open("a") as log:
            for level, messages in (("warning", warnings), ("error", errors)):
                for message in dict.fromkeys(messages):
                    print(f"Setup {level}: {message}", file=log)


class RegistrationLog:
    """Keep the same undo records available to the installer after setup exits."""

    def __init__(self, stack):
        installer = runpy.run_path(str(XG_GO.parents[1] / "uninstall.py"))
        self.path = installer["journal_paths"]()[0] / "plugins.json"
        self.missing_dirs = installer["missing_dirs"]
        self.stack = stack
        self.locks = stack.locks
        self.records = []

    def record_config(self, data):
        (self.path.parent / "config.sha256").write_text(hashlib.sha256(data).hexdigest())

    def callback(self, undo, changed, state, journal):
        self.stack.callback(undo, changed, state, journal)
        root = undo.__self__.state_path.parent
        modes = {str(path): path.stat().st_mode & 0o7777 for path in changed if path.exists()}
        directories = self.missing_dirs([root, *(path.parent for path in changed)])
        self.records.append((str(root), journal.decode(), state.decode(), modes, list(map(str, directories))))
        _replace(self.path, json_bytes(self.records), expected=read(self.path), durable=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--install-version")
    parser.add_argument("--agent", choices=[*AGENTS, "skip"])
    parser.add_argument("--log", type=Path)
    parser.add_argument("--upgrade", action="store_true")
    args = parser.parse_args()
    for sig in (signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, signal.SIG_IGN if args.install_version else signal.default_int_handler)
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    warnings = []
    errors = []
    try:
        # The release launcher passes the locked HOME descriptor to this process.
        with plugin_changes(home_locked=bool(args.install_version)) as rollback:
            if args.install_version and args.agent != "skip":
                rollback = RegistrationLog(rollback)
            status = setup(args.config, args.agent, args.upgrade, warnings, rollback)
    except PluginRollbackError as error:
        errors.append(str(error))
        status = 3 if args.install_version else 2
    except RegistrationError as error:
        errors.append(str(error))
        status = 1
    except KeyboardInterrupt:
        errors.append("Setup cancelled. Run: xg-go setup")
        status = 2
    except (OSError, ValueError, AttributeError) as error:
        errors.append(str(error))
        status = 2
    if not status:
        try:
            result = subprocess.run([XG_GO, "--config", args.config, "check"],
                                    stdin=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, errors="replace")
            warnings.extend(line.removeprefix("Warning: ") for line in result.stderr.splitlines())
            if result.returncode and not result.stderr:
                warnings.append("Environment check failed. Run xg-go check.")
        except KeyboardInterrupt:
            if args.install_version:
                raise
            warnings.append("Environment check incomplete. Run xg-go check.")
        except OSError:
            warnings.append("Environment check incomplete. Run xg-go check.")
    warnings = list(dict.fromkeys(warnings))
    try:
        log_messages(args.log, warnings, errors)
    except OSError as error:
        print(error, file=sys.stderr)
    if not args.install_version:
        stream = sys.stderr if status else sys.stdout
        report_group("warning", warnings, 33, stream)
        report_group("error", errors, 31, stream)
        if status:
            summary, color = "Setup failed.", 31
        elif warnings:
            suffix = "s" if len(warnings) != 1 else ""
            summary, color = f"Setup complete with {len(warnings)} warning{suffix}.", 33
        else:
            summary, color = "Setup complete.", 32
        print(f"\n{colored(summary, color, stream)}", file=stream)
    return status


if __name__ == "__main__":
    sys.exit(main())
