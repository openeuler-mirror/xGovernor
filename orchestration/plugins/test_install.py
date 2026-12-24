"""The plugin installers share one ownership and deployment binding policy."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import install_support
from xiaoo.install import install as install_xiaoo


class PluginOwnershipTest(unittest.TestCase):
    def test_relative_config_under_linked_home_preserves_leaf_symlink(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory).resolve()
            alias = home / "alias"
            alias.symlink_to(home)
            work = home / "work"
            work.mkdir()
            script = Path(__file__).resolve().parent / "xiaoo/install.py"
            args = [sys.executable, "-B", script, "--config-dir", "../alias/host"]
            env = dict(os.environ, HOME=str(alias))
            subprocess.run(args, cwd=work, env=env, check=True, timeout=10)
            config = home / "host/mcp.json"
            saved = config.read_bytes()
            config.rename(home / "other")
            config.symlink_to(home / "other")
            result = subprocess.run([*args, "--uninstall"], cwd=work, env=env, capture_output=True, timeout=10)
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue(config.is_symlink())
            self.assertEqual((home / "other").read_bytes(), saved)

    def test_relocking_home_by_another_path_does_not_block(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory).resolve()
            program = """
from pathlib import Path
from install_support import plugin_changes
with plugin_changes() as rollback:
    rollback.locks.acquire(Path("/" + str(Path.home())), uninstall=False)
"""
            subprocess.run([sys.executable, "-B", "-c", program], cwd=Path(__file__).parent,
                           env=dict(os.environ, HOME=str(home)), check=True, timeout=5)

    def test_conflict_before_manifest_publication_does_not_start_undo(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, HOME=directory):
            root = Path(directory).resolve()
            manifest = root / install_support.STATE
            replace = install_support._replace

            def save(path, data, **options):
                if path == manifest:
                    manifest.write_bytes(b"user edit")
                replace(path, data, **options)

            with patch.object(install_support, "_replace", side_effect=save):
                with self.assertRaises(install_support.FileConflict), install_support.plugin_changes() as rollback:
                    install_xiaoo(root, rollback=rollback)
            self.assertEqual(manifest.read_bytes(), b"user edit")

    def test_simultaneous_installers_publish_one_complete_registration(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, HOME=directory):
            root = Path(directory) / "host"
            script = Path(__file__).parent / "opencode/install.py"
            # Hold the first installer at its first publication while the second starts.
            program = """
import os, runpy, sys
replace = os.replace
def pause(*args, **kwargs):
    os.replace = replace
    print("ready", flush=True)
    sys.stdin.readline()
    replace(*args, **kwargs)
os.replace = pause
sys.argv.pop(0)
runpy.run_path(sys.argv[0], run_name="__main__")
"""
            args = [script, "--config-dir", root, "--algorithm"]
            with subprocess.Popen([sys.executable, "-B", "-c", program, *args, "bon"],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE) as first:
                self.assertEqual(first.stdout.readline(), b"ready\n")
                other = root.parent / "other-home"
                other.mkdir()
                with subprocess.Popen([sys.executable, "-B", *args, "mcts"],
                                      env=dict(os.environ, HOME=str(other))) as second:
                    try:
                        with self.assertRaises(subprocess.TimeoutExpired):
                            second.wait(timeout=0.5)
                    finally:
                        first.communicate(b"continue\n", timeout=10)
                    self.assertEqual(first.returncode, 0)
                    self.assertEqual(second.wait(timeout=10), 0)
            self.assertFalse((root / "commands/bon.md").exists())
            self.assertTrue((root / "commands/mcts.md").is_file())
            install_support.install_plugin("opencode", config_dir=root, uninstall=True)
            self.assertFalse(any(root.rglob("*.md")))

    def test_save_during_staging_survives_conflict_and_retry(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, HOME=directory):
            root = Path(directory)
            config = root / "mcp.json"
            config.write_text("{}")
            edited = b'{"new":true}'
            sync = os.fsync

            def save(fd):
                if any(root.glob(".xg-go-*.tmp")) and (root / install_support.STATE).exists():
                    config.write_bytes(edited)
                sync(fd)

            with patch.object(os, "fsync", side_effect=save), self.assertRaises(ValueError):
                with install_support.plugin_changes() as rollback:
                    install_xiaoo(root, rollback=rollback)
            self.assertEqual(config.read_bytes(), edited)
            self.assertFalse((root / install_support.STATE).exists())
            self.assertFalse((root / ".xiaoo/skills/xg-go").exists())
            install_xiaoo(root)
            self.assertTrue(json.loads(config.read_bytes())["new"])

    def test_restart_cleans_only_abandoned_installer_files(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, HOME=directory):
            root = Path(directory)
            script = Path(__file__).parent / "xiaoo/install.py"
            program = """
import os, runpy, sys
os.replace = lambda *a, **kw: os._exit(42)
runpy.run_path(sys.argv[1])["install"]()
"""
            result = subprocess.run([sys.executable, "-B", "-c", program, script])
            self.assertEqual(result.returncode, 42)
            host = root / ".config/xiaoo"
            abandoned, = host.iterdir()
            user = host / ".xg-go-notes"
            user.write_text("keep")
            link = host / (".xg-go-install-" + "f" * 32 + ".tmp")
            link.symlink_to(user)
            install_xiaoo()
            self.assertFalse(abandoned.exists())
            self.assertTrue(link.is_symlink())
            self.assertEqual(user.read_text(), "keep")

    def test_package_uninstall_preserves_other_deployments_and_rolls_back_on_conflict(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
            os.environ, {"HOME": directory}, clear=True,
        ):
            home = Path(directory)
            prefix = home / "package"
            with patch.object(install_support, "launch_command", return_value=str(prefix / "bin/xg-go")):
                for target in ("opencode", "xiaoo"):
                    install_support.install_plugin(target)
            plugin = home / ".config/opencode/plugins/xg-go.js"
            saved = plugin.read_bytes()
            skill = home / ".xiaoo/skills/xg-go/SKILL.md"
            skill.write_text("user changes")
            install_support.uninstall_plugins(home / "other")
            self.assertEqual(plugin.read_bytes(), saved)
            self.assertEqual(skill.read_bytes(), b"user changes")

            with self.assertRaises(ValueError):
                install_support.uninstall_plugins(prefix)
            self.assertEqual(plugin.read_bytes(), saved)
            self.assertEqual(skill.read_text(), "user changes")

    def test_package_uninstall_leaves_foreign_pending_registration_untouched(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"HOME": directory}, clear=True):
            home = Path(directory)
            journal = home / ".dsh" / install_support.STATE
            replace = install_support._replace

            def interrupt(path, data, **options):
                if path == journal and journal.exists():
                    raise OSError("interrupted")
                replace(path, data, **options)

            with (
                patch.object(install_support, "launch_command", return_value=str(home / "package/bin/xg-go")),
                patch.object(install_support, "_replace", side_effect=interrupt),
                self.assertRaises(OSError),
            ):
                install_support.install_plugin("dsh")
            before = {p: p.read_bytes() for p in home.rglob("*") if p.is_file()}
            self.assertIn(journal, before)
            install_support.uninstall_plugins(home / "other")
            self.assertEqual({p: p.read_bytes() for p in home.rglob("*") if p.is_file()}, before)

    def test_install_recovers_at_write_boundaries(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
            os.environ, {"HOME": directory}, clear=True,
        ):
            home = Path(directory)
            root = home / "config"
            root.mkdir()
            registration = root / "mcp.json"
            journal = root / install_support.STATE
            skill = home / ".xiaoo/skills/xg-go/SKILL.md"
            command = home / ".xiaoo/commands/xg-go.md"
            original = b'{"mcpServers":{"other":{"command":"other"}}}'
            registration.write_bytes(original)
            replace = install_support._replace

            def interrupt(path, data, **options):
                if path == journal and skill.is_file():
                    raise OSError("interrupted before publishing the manifest")
                return replace(path, data, **options)

            with patch.object(install_support, "_replace", side_effect=interrupt):
                with self.assertRaises(OSError):
                    install_xiaoo(root)
            self.assertNotEqual(registration.read_bytes(), original)
            self.assertTrue(journal.is_file())
            self.assertTrue(skill.is_file())
            self.assertTrue(command.is_file())

            install_xiaoo(root, uninstall=True)
            self.assertEqual(registration.read_bytes(), original)
            for path in (journal, skill, command):
                self.assertFalse(path.exists(), path)

    def test_ownership_and_binding_are_consistent_across_platforms(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
            os.environ, {"HOME": directory}, clear=True,
        ):
            home = Path(directory)
            root = home / "config"
            config = home / "deployment.json"
            config.write_text("{}")
            install_xiaoo(root, config=config)
            registration = root / "mcp.json"
            data = json.loads(registration.read_bytes())
            plugin = data["mcpServers"]["xg-go"]
            self.assertEqual(plugin["args"][:2], ["--config", str(config)])
            plugin["command"] = "user-command"
            registration.write_text(json.dumps(data))
            saved = registration.read_bytes()
            for uninstall in (False, True):
                with self.assertRaises(ValueError):
                    install_xiaoo(root, config=config.with_name("replacement.json"), uninstall=uninstall)
                self.assertEqual(registration.read_bytes(), saved)
            self.assertEqual(config.read_text(), "{}")
