#!/usr/bin/env python3
"""Install the dsh xg-go MCP patch and Skill alongside user configuration."""

import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from install_support import APPENDED_COMMAND, Installation, STATE, launch_args, launch_command, read, render_commands, render_skill, run_cli  # noqa: E402,F401

from remote import TOKEN_ENV, remote_connection  # noqa: E402

SKILL = HERE.parents[1] / "skills/xg-go/SKILL.md"
BEGIN = "# BEGIN xg-go\n"
END = "# END xg-go\n"


def _split(patch: str) -> tuple[str, bytes | None]:
    if BEGIN not in patch and END not in patch:
        if any(key in patch for key in ("mcp-xg-go", "serverName: xg-go", '"serverName": "xg-go"')):
            raise ValueError("Preserving existing xg-go entry")
        return patch, None
    before, separator, rest = patch.partition(BEGIN)
    block, end, after = rest.partition(END)
    if not separator or not end or patch.count(BEGIN) != 1 or patch.count(END) != 1:
        raise ValueError("Preserving modified xg-go patch markers")
    return before + after, (BEGIN + block + END).encode("utf-8")


def _appendable(patch: str) -> str:
    lines = patch.splitlines(keepends=True)
    content = [line.strip() for line in lines if line.strip() and not line.lstrip().startswith("#")]
    if content == ["[]"]:
        patch = "".join(line for line in lines if line.strip() != "[]")
    elif content and not content[0].startswith("-"):
        raise ValueError("Use a YAML list in cordis.patch.yml. Start each entry with a dash and a space ('- ').")
    return patch if not patch or patch.endswith("\n") else patch + "\n"


def install(config_dir: Path | None = None, *, config: Path | None = None,
            uninstall=False, algorithms: tuple[str, ...] = (),
            rollback=None, executable: Path | None = None) -> None:
    remote = None if uninstall else remote_connection()
    default = Path(os.environ.get("DSH_HOME", Path.home() / ".dsh"))
    root = (config_dir or default).expanduser().absolute()
    registration = root / "cordis.patch.yml"
    if executable is not None:
        binding = f"        command: {json.dumps(str(executable))}".encode()
        block = (read(registration) or b"").partition(BEGIN.encode())[2].partition(END.encode())[0]
        if binding not in block.splitlines():
            return
    skill = root / "skills/xg-go/SKILL.md"
    module = root / "xg-go-commands.mjs"
    installation = Installation(root, "dsh", (registration, skill), uninstall=uninstall, rollback=rollback,
                                dynamic=lambda path: path == module)
    if not installation.active:
        return
    current = installation.read(registration)
    base, installed = _split(current.decode("utf-8") if current is not None else "")
    installation.check(registration, installed)
    installation.check(skill, installation.read(skill))
    original = installation.original_registration if installation.state is not None else current

    if uninstall:
        if executable is not None and (not installed or binding not in installed.splitlines()):
            return
        if installed is not None:
            original_base = _appendable(original.decode("utf-8") if original is not None else "")
            current = original if base == original_base else base.encode("utf-8")
        installation.apply({registration: current, skill: None}, {})
        return

    template = (HERE / "cordis.patch.yml").read_text()
    if remote is None:
        arguments = json.dumps(launch_args(config), ensure_ascii=False)
        template = template.replace("args: [mcp]", f"args: {arguments}", 1)
        template = template.replace("command: xg-go\n", f"command: {json.dumps(launch_command())}\n", 1)
    else:
        local = "        transport: stdio\n        command: xg-go\n        args: [mcp]\n"
        binding = [f"          {key}: {json.dumps(value)}\n" for key, value in remote["headers"].items()]
        template = template.replace(local, (
            f"        transport: streamable-http\n        url: {json.dumps(remote['url'])}\n"
            f"        headers:\n          Authorization: !!js '`Bearer ${{process.env.{TOKEN_ENV}}}`'\n"
            + "".join(binding)
        ), 1)
    supported = (name for name in algorithms if not name[:1].isdigit())
    if "xg-go-commands" in base:
        raise ValueError("Preserving existing xg-go-commands entry")
    template += f"    - id: xg-go-commands\n      name: {json.dumps(str(module))}\n"
    prompts = {name: prompt.split("---", 2)[2].strip()
               for name, prompt in render_commands(supported, APPENDED_COMMAND).items()}
    code = (HERE / "commands.mjs").read_text()
    commands = {module: (code + "const prompts = " + json.dumps(prompts) + ";\n").encode()}
    block = BEGIN + template + END
    data = render_skill(SKILL, algorithms)
    installation.apply(
        {registration: (_appendable(base) + block).encode("utf-8"), skill: data, **commands},
        {registration: block.encode("utf-8"), skill: data, **commands},
        original_registration=original,
    )


if __name__ == "__main__":
    run_cli(install, __doc__)
