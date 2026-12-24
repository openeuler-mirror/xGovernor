#!/usr/bin/env python3
"""Install the xiaoO xg-go MCP entry and Skill alongside user configuration."""

import json
from pathlib import Path
import sys
import tomllib

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from install_support import (  # noqa: E402,F401
    APPENDED_COMMAND, Installation, STATE, clean_temporaries, command_file, home_dir, json_bytes, launch_args,
    launch_command, read, render_commands, render_skill, run_cli, serialized,
)

SKILL = HERE.parents[1] / "skills/xg-go/SKILL.md"


def _config(data: bytes | None) -> dict:
    value = json.loads(data) if data is not None else {}
    if not isinstance(value, dict) or not isinstance(value.setdefault("mcpServers", {}), dict):
        raise ValueError("mcpServers must be an object")
    return value


def _entry_bytes(entry) -> bytes:
    return json.dumps(entry, sort_keys=True, separators=(",", ":")).encode("utf-8")


@serialized("xiaoo")
def install(root: Path, *, config: Path | None = None,
            uninstall=False, algorithms: tuple[str, ...] = (),
            rollback=None, executable: Path | None = None) -> None:
    registration = root / "mcp.json"
    if executable is not None:
        data = read(registration)
        try:
            entry = _config(data)["mcpServers"].get("xg-go")
        except ValueError:
            return
        if not isinstance(entry, dict) or entry.get("command") != str(executable):
            return
    skill = home_dir() / ".xiaoo/skills/xg-go/SKILL.md"
    commands = skill.parents[2] / "commands"
    clean_temporaries(commands)
    installation = Installation(root, "xiaoo", (registration, skill), uninstall=uninstall, rollback=rollback,
                                dynamic=lambda p: command_file(commands, p))
    if not installation.active:
        return
    current = installation.read(registration)
    value = _config(current)
    servers = value["mcpServers"]
    installed = _entry_bytes(servers["xg-go"]) if "xg-go" in servers else None
    installation.check(registration, installed)
    installation.check(skill, installation.read(skill))
    original = installation.original_registration if installation.state is not None else current

    if uninstall:
        if executable is not None and servers.get("xg-go", {}).get("command") != str(executable):
            return
        if installed is not None:
            del servers["xg-go"]
            current = original if value == _config(original) else json_bytes(value)
        installation.apply({registration: current, skill: None}, {})
        return

    toml = read(root / "config.toml")
    if toml is not None:
        entries = tomllib.loads(toml.decode("utf-8")).get("mcp", {}).get("servers", [])
        if any(server.get("name") == "xg-go" for server in entries):
            raise ValueError("Registration stopped. Kept the existing xg-go MCP server in config.toml.")
    entry = json.loads((HERE / "mcp.json").read_text())["mcpServers"]["xg-go"]
    entry["command"] = launch_command()
    entry["args"] = [*launch_args(config), "--agent", "xiaoo"]
    servers["xg-go"] = entry
    data = render_skill(SKILL, algorithms)
    prompts = {commands / f"{name}.md": prompt.encode() for name, prompt in
               render_commands(algorithms, APPENDED_COMMAND).items()}
    installation.apply(
        {registration: json_bytes(value), skill: data, **prompts},
        {registration: _entry_bytes(entry), skill: data, **prompts},
        original_registration=original,
    )


if __name__ == "__main__":
    run_cli(install, __doc__)
