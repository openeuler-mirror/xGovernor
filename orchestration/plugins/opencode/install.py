#!/usr/bin/env python3
"""Install the OpenCode xg-go plugin, command, and Skill alongside user configuration."""

import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from install_support import Installation, STATE, command_file, launch_args, launch_command, read, render_commands, render_skill, run_cli  # noqa: E402,F401

COMMAND = "commands/xg-go.md"
REMOTE = "xg-go-remote.py"
PANEL = "plugins/xg-go-view/tui.tsx"
REPLAY = "plugins/xg-go-view/replay.mjs"
FILES = {
    "plugins/xg-go.js": HERE / "xg-go.js",
    "skills/xg-go/SKILL.md": HERE.parents[1] / "skills/xg-go/SKILL.md",
    PANEL: HERE / "tui.tsx",
    COMMAND: HERE / COMMAND,
    REMOTE: HERE.parent / "remote.py",
    REPLAY: HERE.parents[1] / "viewer/static/replay.js",
}


def _bound_to(plugin, executable):
    binding = f"const command = [{json.dumps(str(executable))},".encode()
    return any(line.startswith(binding) for line in (plugin or b"").splitlines())


def install(config_dir: Path | None = None, *, config: Path | None = None,
            uninstall=False, algorithms: tuple[str, ...] = (),
            rollback=None, executable: Path | None = None) -> None:
    default = Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config")) / "opencode"
    root = (config_dir or default).expanduser().absolute()
    plugin = root / "plugins/xg-go.js"
    if executable is not None and not _bound_to(read(plugin), executable):
        return
    sources = {root / name: source for name, source in FILES.items()}
    installation = Installation(root, "opencode", sources, uninstall=uninstall, rollback=rollback,
                                dynamic=lambda path: command_file(root / "commands", path))
    if not installation.active:
        return
    targets = installation.owned_paths if uninstall else sources
    for path in targets:
        installation.check(path, installation.read(path))
    if uninstall:
        if executable is not None and not _bound_to(installation.originals[plugin], executable):
            return
        installation.apply(dict.fromkeys(targets), {})
        return

    contents = {path: source.read_bytes() for path, source in sources.items()}
    # The viewer ships a browser/CommonJS module. OpenCode's TUI loader imports ESM.
    contents[root / REPLAY] = (b"export default (() => {\nconst module = { exports: {} };\n"
                               + contents[root / REPLAY] + b"\nreturn module.exports;\n})();\n")
    cli = [launch_command(), *launch_args(config)[:-1]]
    contents[root / PANEL] = contents[root / PANEL].replace(
        b'const cli = ["xg-go"]', f"const cli = {json.dumps(cli)}".encode(), 1,
    )
    skill = root / "skills/xg-go/SKILL.md"
    contents[skill] = render_skill(sources[skill], algorithms)
    command = json.dumps([launch_command(), *launch_args(config), "--agent", "opencode"])
    contents[plugin] = contents[plugin].replace(
        b'const command = ["xg-go", "mcp", "--agent", "opencode"];', f"const command = {command};".encode("utf-8"), 1,
    )
    contents[plugin] = contents[plugin].replace(
        b'const python = "python3";', f"const python = {json.dumps(sys.executable)};".encode(), 1,
    )
    contents.update({root / f"commands/{name}.md": prompt.encode()
                     for name, prompt in render_commands(algorithms, include_generic=False).items()})
    installation.apply(contents, contents)


if __name__ == "__main__":
    run_cli(install, __doc__)
