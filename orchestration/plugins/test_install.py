"""The plugin installers share one ownership and deployment binding policy."""

import base64
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import install_support
from dsh.install import install as install_dsh
from opencode.install import COMMAND, PANEL, REMOTE, REPLAY, FILES as OPENCODE_FILES
from opencode.install import install as install_opencode
from xiaoo.install import install as install_xiaoo

PLUGINS = Path(__file__).resolve().parent


class LaunchCommandTest(unittest.TestCase):
    def test_bundled_xg_go_is_registered_by_absolute_path(self):
        with tempfile.TemporaryDirectory() as directory:
            prefix = Path(directory)
            (prefix / "plugins").mkdir()
            module = prefix / "plugins/install_support.py"
            module.write_bytes(Path(install_support.__file__).read_bytes())
            probe = [sys.executable, "-c", "import install_support; print(install_support.launch_command())"]
            run = lambda: subprocess.run(probe, cwd=module.parent, capture_output=True, text=True, check=True).stdout.strip()
            self.assertEqual(run(), "xg-go")
            (prefix / "bin").mkdir()
            (prefix / "bin/xg-go").write_text("#!/bin/sh\n")
            (prefix / "bin/xg-go").chmod(0o755)
            self.assertEqual(run(), str((prefix / "bin/xg-go").resolve()))


class PluginOwnershipTest(unittest.TestCase):
    def test_remote_configuration_uses_environment_credentials_and_ownership(self):
        for name, install, relative in (
            ("xiaoo", install_xiaoo, "mcp.json"),
            ("dsh", install_dsh, "cordis.patch.yml"),
        ):
            with self.subTest(platform=name), tempfile.TemporaryDirectory() as temporary:
                home = Path(temporary)
                root = home / name
                registration = root / relative
                with patch.dict(os.environ, {"HOME": str(home)}, clear=True):
                    install(root)
                    os.environ.update(XG_GO_MCP_URL="https://example.test/api/v1/mcp",
                                      XGOVERNOR_BEARER_TOKEN="synthetic-credential")
                    install(root)
                    self.assertNotIn("X-XGovernor-Client-Id", registration.read_text())
                    endpoint = "https://example.test/api/v1/sessions/runtime-1/mcp"
                    os.environ["XG_GO_MCP_URL"] = endpoint
                    with self.assertRaisesRegex(ValueError, "XG_GO_CLIENT_ID"):
                        install(root)
                    os.environ["XG_GO_CLIENT_ID"] = "lease-holder"
                    install(root)
                    data = registration.read_text()
                    self.assertNotIn("synthetic-credential", data)
                    if name == "xiaoo":
                        self.assertEqual(json.loads(data)["mcpServers"]["xg-go"], {
                            "transport": "streamable_http", "url": endpoint,
                            "bearer_token_env": "XGOVERNOR_BEARER_TOKEN",
                            "headers": {"X-XGovernor-Client-Id": "lease-holder"},
                        })
                    else:
                        self.assertIn("transport: streamable-http", data)
                        self.assertIn(json.dumps(endpoint), data)
                        self.assertIn("X-XGovernor-Client-Id: \"lease-holder\"", data)
                        self.assertIn("process.env.XGOVERNOR_BEARER_TOKEN", data)
                    os.environ["XG_GO_MCP_URL"] = "http://example.test/api/v1/mcp"
                    with self.assertRaisesRegex(ValueError, "secure xGovernor MCP endpoint"):
                        install(root)
                    self.assertEqual(registration.read_text(), data)
                    install(root, uninstall=True)
                    self.assertFalse(registration.exists())

    def test_generic_command_is_owned_and_survives_algorithm_changes(self):
        for platform, install, relative in (
            ("opencode", install_opencode, "config/commands/xg-go.md"),
            ("xiaoo", install_xiaoo, ".xiaoo/commands/xg-go.md"),
            ("dsh", install_dsh, "config/xg-go-commands.mjs"),
        ):
            with self.subTest(platform=platform), tempfile.TemporaryDirectory() as directory:
                home = Path(directory)
                root = home / "config"
                command = home / relative
                command.parent.mkdir(parents=True)
                with patch.dict(os.environ, {"HOME": directory}, clear=True):
                    command.write_text("User command")
                    with self.assertRaisesRegex(ValueError, "Preserving"):
                        install(root)
                    self.assertEqual(command.read_text(), "User command")
                    self.assertFalse((root / install_support.STATE).exists())
                    command.unlink()

                    def prompt(name):
                        if platform == "dsh":
                            data = command.read_text().split("const prompts = ", 1)[1].rstrip(";\n")
                            return json.loads(data).get(name)
                        path = command.with_name(f"{name}.md")
                        return path.read_text() if path.exists() else None

                    install(root)
                    generic = prompt("xg-go")
                    self.assertIn("`xg_go_command`", generic)
                    self.assertNotIn("--algorithm", generic)
                    install(root, algorithms=("mcts", "xg-go"))
                    skill_root = home / ".xiaoo" if platform == "xiaoo" else root
                    skill = (skill_root / "skills/xg-go/SKILL.md").read_text()
                    _, description, body = skill.split("---", 2)
                    for text in (description, body):
                        self.assertIn("a goal that clearly needs no code changes", text)
                        self.assertIn("explain in one line why search is unnecessary and answer directly", text)
                        self.assertIn("only if the user explicitly asks again in a later turn", text)
                    self.assertEqual(prompt("xg-go"), generic)
                    mcts = prompt("mcts")
                    self.assertIn('Pass "mcts" as the algorithm by prepending "--algorithm mcts"', mcts)
                    self.assertIn("algorithm_parameters.preset", body)
                    for installed_prompt in (generic, mcts):
                        self.assertIn("ask the user to choose Low", installed_prompt)
                        self.assertIn("--preset LEVEL", installed_prompt)
                        self.assertIn("Custom (use the active xg-go configuration)", installed_prompt)
                        self.assertIn("Search is unnecessary for this request because it needs no code changes.",
                                      installed_prompt)
                        self.assertIn("Do not call any xg-go tool on that turn", installed_prompt)
                        self.assertIn("If the user explicitly asks again in a later turn", installed_prompt)
                    install(root)
                    self.assertEqual(prompt("xg-go"), generic)
                    self.assertIsNone(prompt("mcts"))
                    install(root, uninstall=True)
                    self.assertFalse(command.exists())

    def test_install_recovers_at_write_boundaries(self):
        platforms = (
            (install_opencode, "plugins/xg-go.js", None, False),
            (install_opencode, "plugins/xg-go.js", None, True),
            (install_xiaoo, "mcp.json", b'{"mcpServers":{"other":{"command":"other"}}}', False),
            (install_dsh, "cordis.patch.yml", b"# Keep the comment\n- id: other", False),
        )
        replace = install_support._replace
        legacy_files = {name: source for name, source in OPENCODE_FILES.items() if name not in (COMMAND, PANEL, REMOTE, REPLAY)}
        for install, filename, original, upgrade in platforms:
            with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, HOME=directory):
                home = Path(directory)
                root = home / "platform"
                root.mkdir()
                registration = root / filename
                if original is not None:
                    registration.write_bytes(original)
                skill_root = home / ".xiaoo" if install is install_xiaoo else root
                skill = skill_root / "skills/xg-go/SKILL.md"
                state = root / install_support.STATE
                user_file = root / "user-settings"
                user_file.write_bytes(b"keep user settings")
                files = (registration, skill)
                if install is install_opencode:
                    files += (root / PANEL, root / COMMAND, root / REMOTE, root / REPLAY)
                elif install is install_xiaoo:
                    files += (home / ".xiaoo/commands/xg-go.md",)
                else:
                    files += (root / "xg-go-commands.mjs",)
                targets = (state, *files, user_file)
                owned = {str(path) for path in files}

                def snapshot():
                    return tuple(install_support.read(path) for path in targets)

                def prepare_upgrade():
                    if upgrade:
                        with patch.dict(OPENCODE_FILES, legacy_files, clear=True):
                            install(root)

                before = snapshot()
                prepare_upgrade()
                before_files = {path: install_support.read(path) for path in files}
                install(root)
                self.assertEqual(set(json.loads(state.read_bytes())["objects"]), owned)
                installed = snapshot()
                install(root, uninstall=True)
                self.assertEqual(snapshot(), before)

                # The legacy fixtures already have the current plugin and Skill bytes.
                writes = (state, root / PANEL, root / COMMAND, root / REMOTE, root / REPLAY, state) if upgrade else (state, *files, state)
                for boundary in range(1, len(writes)):
                    for uninstall in (False, True):
                        with self.subTest(
                            platform=filename, upgrade=upgrade, boundary=boundary, uninstall=uninstall,
                        ):
                            prepare_upgrade()
                            interruption = OSError if boundary == 2 else KeyboardInterrupt

                            def interrupt(path, data, **kwargs):
                                index = replacing.call_count - 1
                                self.assertEqual(path, writes[index])
                                if index == boundary:
                                    raise interruption("interrupted install")
                                replace(path, data, **kwargs)

                            with patch.object(install_support, "_replace", side_effect=interrupt) as replacing:
                                with self.assertRaises(interruption):
                                    install(root)
                            pending = json.loads(state.read_bytes())["pending"]
                            self.assertEqual(set(pending), owned)
                            for path, expected in before_files.items():
                                encoded = pending[str(path)]["before"]
                                saved = base64.b64decode(encoded) if encoded is not None else None
                                self.assertEqual(saved, expected)
                            install(root, uninstall=uninstall)
                            self.assertEqual(snapshot(), before if uninstall else installed)
                            if not uninstall:
                                install(root, uninstall=True)
                                self.assertEqual(snapshot(), before)

    def test_ownership_and_binding_are_consistent_across_platforms(self):
        for platform in ("opencode", "xiaoo", "dsh"):
            with self.subTest(platform=platform), tempfile.TemporaryDirectory() as directory:
                home = Path(directory)
                root = home / "platform"
                config = home / 'deployment with spaces' / "配置.json"
                config.parent.mkdir()
                config.write_text("{}")
                filename = {"opencode": "plugins/xg-go.js", "xiaoo": "mcp.json",
                            "dsh": "cordis.patch.yml"}[platform]
                registration = root / filename
                skill_root = home / ".xiaoo" if platform == "xiaoo" else root
                skill = skill_root / "skills/xg-go/SKILL.md"
                state = root / ".xg-go-install.json"

                def install(location=root, *, uninstall=False):
                    command = [sys.executable, str(PLUGINS / platform / "install.py"),
                               "--config-dir", str(location), "--config", str(config.relative_to(home))]
                    if uninstall:
                        command.append("--uninstall")
                    return subprocess.run(command, env={**os.environ, "HOME": str(home)},
                                          cwd=home, capture_output=True, text=True)

                def remove_registered_object():
                    if platform == "xiaoo":
                        registration.write_text('{"mcpServers": {}}\n')
                    elif platform == "dsh":
                        registration.write_text("# Unrelated settings\n")
                    else:
                        registration.unlink()

                self.assertEqual(install().returncode, 0)
                installed = registration.read_text()
                guidance = skill.read_text()
                self.assertIn("Stopping follow only detaches observation.", guidance)
                self.assertIn("Agent that started a run through local stdio exits and closes its MCP connection, "
                              "xg-go cancels that run.", guidance)
                self.assertIn("Runs started from a terminal or a remote entry continue in the background "
                              "after the caller exits.", guidance)
                if platform == "xiaoo":
                    arguments = json.loads(installed)["mcpServers"]["xg-go"]["args"]
                elif platform == "dsh":
                    arguments = json.loads(re.search(r"args: (\[.*\])", installed)[1])
                else:
                    arguments = json.loads(re.search(r"const command = (\[.*\]);", installed)[1])[1:]
                expected = ["--config", str(config), "mcp"]
                if platform in ("opencode", "xiaoo"):
                    expected.extend(("--agent", platform))
                self.assertEqual(arguments, expected)

                config = config.with_name("upgraded.json")
                config.write_text("{}")
                self.assertEqual(install().returncode, 0)
                self.assertIn("upgraded.json", registration.read_text())

                remove_registered_object()
                self.assertEqual(install().returncode, 0)
                self.assertIn("--config", registration.read_text())
                remove_registered_object()
                self.assertEqual(install(uninstall=True).returncode, 0)
                self.assertFalse(state.exists())
                self.assertFalse(skill.exists())

                self.assertEqual(install().returncode, 0)
                if platform == "xiaoo":
                    value = json.loads(registration.read_text())
                    value["mcpServers"]["xg-go"]["command"] = "user-command"
                    registration.write_text(json.dumps(value))
                else:
                    registration.write_text(registration.read_text().replace("xg-go", "other", 1))
                before = {p: p.read_bytes() for p in (registration, skill, state)}
                alias = home / "linked-config"
                alias.symlink_to(root, target_is_directory=True)
                for uninstall in (False, True):
                    result = install(uninstall=uninstall)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("Preserving", result.stderr)
                    linked = install(alias, uninstall=uninstall)
                    self.assertNotEqual(linked.returncode, 0)
                    self.assertIn("Refusing symlink", linked.stderr)
                    self.assertEqual({p: p.read_bytes() for p in before}, before)
