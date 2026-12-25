"""Tests for the native bundle installer."""
import fcntl
import json
import os
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
import warnings
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

import build
import install


class InstallTest(unittest.TestCase):
    def release_fixture(self, root):
        root = root.resolve()
        bundle = root / "xg-go"
        release = root / "release"
        home = root / "home"
        release.mkdir()
        home.mkdir()
        systemctl = root / "systemctl"
        systemctl.write_text("#!/bin/sh\nexit 1\n")
        systemctl.chmod(0o755)
        for directory in install.PACKAGE_DIRS:
            (bundle / directory).mkdir(parents=True)
        completion = bundle / "share/bash-completion/xg-go"
        completion.parent.mkdir()
        completion.touch()
        binary = bundle / "bin/xg-go"
        binary.write_text("""#!/bin/sh
if [ "$3" = algorithms ]; then
    echo '[]'
    exit 0
fi
plugins=$(dirname "$0")/../plugins
case "$3" in
    install)
        target=$5 config=$2
        shift 5
        exec python3 "$plugins/$target/install.py" --config "$config" "$@"
        ;;
    setup) exec python3 -IB "$plugins/setup.py" "$2" ;;
esac
""")
        binary.chmod(0o755)
        shutil.copy2(Path(install.__file__).resolve().parents[1] / "examples/config.json",
                     bundle / "examples/config.json")
        shutil.copy2(install.__file__, bundle / "install.py")
        distribution = Path(install.__file__).parent
        for name in ("setup.py", "preflight.py"):
            shutil.copy2(distribution / name, bundle / "plugins")
        orchestration = Path(install.__file__).resolve().parents[2]
        build.stage_algorithms(orchestration.parent, bundle / "share/xgovernor")
        for agent in ("opencode", "xiaoo", "dsh"):
            shutil.copytree(
                orchestration / "plugins" / agent, bundle / "plugins" / agent,
                ignore=shutil.ignore_patterns("__pycache__"),
            )
        shutil.copy2(orchestration / "plugins/install_support.py", bundle / "plugins")
        shutil.copytree(orchestration / "skills/xg-go", bundle / "skills/xg-go")
        replay = Path("viewer/static/replay.js")
        (bundle / replay).parent.mkdir(parents=True)
        shutil.copy2(orchestration / replay, bundle / replay)
        agents = root / "agents"
        agents.mkdir()
        (agents / "opencode").write_text("""#!/bin/sh
case " $* " in
    *" --version "*) echo "opencode v2.3.0" ;;
    *" /api/config "*) echo '[{"info":{"model":{"model":"fixture"}}}]' ;;
    *) echo '{"type":"text","part":{"text":"OK"}}' ;;
esac
""")
        (agents / "xiaoo").write_text("#!/bin/sh\necho 'xiaoo 0.2.0'\n")
        for executable in agents.iterdir():
            executable.chmod(0o755)
        # The launcher must use the same Python version as the fixture bundle.
        (agents / "python3").symlink_to(sys.executable)
        with ZipFile(
            bundle / "wheelhouse/fixture-1-py3-none-any.whl", "w"
        ) as wheel:
            wheel.writestr(
                "fixture-1.dist-info/METADATA",
                "Metadata-Version: 2.1\nName: fixture\nVersion: 1\n",
            )
            wheel.writestr(
                "fixture-1.dist-info/WHEEL",
                "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
            )
            wheel.writestr("fixture-1.dist-info/RECORD", "")

        launcher = release / "install.sh"
        launcher.write_text(build.render_launcher(distribution, "0.1.0"))
        config = home / ".config/xg-go/config.json"
        env = dict(
            os.environ,
            HOME=str(home),
            DSH_HOME=str(home / ".dsh"),
            XDG_DATA_HOME=str(home / ".local/share"),
            XDG_CONFIG_HOME=str(home / ".config"),
            TMPDIR=str(root),
            PATH=f"{home / '.local/bin'}:{root}:{agents}:/usr/bin:/bin",
            PYTHONDONTWRITEBYTECODE="1",
        )

        command = ["sh", str(launcher), "--from", str(release), "--no-plugin"]

        def publish(commit):
            archive = release / f"{bundle.name}-0.1.0-{sys.platform}-{os.uname().machine}.tar.gz"
            (bundle / install.DISTRIBUTION).write_text(json.dumps({
                "name": bundle.name, "version": "0.1.0", "commit": commit,
                "platform": sys.platform, "machine": os.uname().machine,
                "python": list(sys.version_info[:2]), "files": install.inventory(bundle),
            }))
            archive.unlink(missing_ok=True)
            with warnings.catch_warnings():
                warnings.simplefilter("error", FutureWarning)
                build.archive_package(bundle, archive)

        manifest = home / ".local/share/xg-go" / install.DEPLOYMENT
        return publish, command, env, config, manifest

    def test_preflight_checks_each_installed_validator_and_templates(self):
        import preflight
        from xgovernor_bon import managed
        with patch.object(managed, "load_validator", side_effect=ValueError("broken schema")):
            errors = list(preflight.algorithm_errors(["bon", "mcts"]))
        self.assertEqual(len(errors), 1)
        self.assertIn("bon", errors[0])
        with patch("xgovernor_algorithm_common.bridge.launch_spec.resolve_profile_source",
                   side_effect=FileNotFoundError()):
            self.assertEqual(len(list(preflight.algorithm_errors(["bon", "mcts"]))), 2)

    def test_preflight_reports_missing_dependencies_without_writing(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            publish, command, env, _, _ = self.release_fixture(root)
            publish("a" * 40)
            tools = root / "tools"
            tools.mkdir()
            for name in "sh uname cat sed awk tail rm readlink cp".split():
                (tools / name).symlink_to(shutil.which(name))
            mktemp = tools / "mktemp"
            mktemp.write_text('#!/bin/sh\n: > "$TMPDIR/mktemp-called"\nexit 1\n')
            mktemp.chmod(0o755)
            env["PATH"] = str(tools)
            # Simulate a stripped Python even when the installer uses isolated mode.
            missing = "import sys; sys.modules.update(_sqlite3=None, venv=None, ensurepip=None, zlib=None)"
            python = tools / "python3"
            python.write_text(f"""#!/bin/sh
exec {shlex.quote(sys.executable)} -IBS -c "{missing}
$3"
""")
            python.chmod(0o755)
            before = set(root.rglob("*"))
            result = subprocess.run([*command[:2], "--base-url", "https://example.invalid"],
                                    env=env, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            for name in ("curl", "grep", "sqlite3", "venv", "ensurepip", "zlib", sys.executable):
                self.assertIn(name, result.stderr)
            self.assertEqual(set(root.rglob("*")), before)

    def test_preflight_rejects_ensurepip_without_pip_wheel(self):
        with tempfile.TemporaryDirectory() as directory:
            package = Path(directory) / "ensurepip"
            package.mkdir()
            probe = Path(install.__file__).with_name("preflight.py")
            code = ("import sys, runpy; sys.path.insert(0, sys.argv[1]); "
                    "runpy.run_path(sys.argv[2], run_name='__main__')")
            for packages in ("", "def _get_packages(): return {}"):
                with self.subTest(packages=packages):
                    (package / "__init__.py").write_text("def version(): return '23.0'\n" + packages)
                    result = subprocess.run([sys.executable, "-IBS", "-c", code, directory, probe],
                                            capture_output=True, text=True)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("ensurepip", result.stderr)

    def test_direct_install_reports_missing_modules_before_imports(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            publish, _, env, _, _ = self.release_fixture(root)
            publish("a" * 40)
            code = ("import sys, runpy; sys.modules.update(fcntl=None, sqlite3=None); "
                    "runpy.run_path(sys.argv[1], run_name='__main__')")
            before = set(root.rglob("*"))
            result = subprocess.run([sys.executable, "-I", "-c", code, root / "xg-go/install.py"],
                                    env=env, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            for name in ("fcntl", "sqlite3", sys.executable):
                self.assertIn(name, result.stderr)
            self.assertEqual(set(root.rglob("*")), before)

    def test_offline_install_without_curl(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            publish, command, env, _, manifest = self.release_fixture(root)
            publish("a" * 40)
            tools = root / "agents"
            for name in "sh uname mktemp cat sed awk grep tail rm readlink cp dirname".split():
                (tools / name).symlink_to(shutil.which(name))
            env["PATH"] = str(tools)
            subprocess.run(command, check=True, env=env, capture_output=True)
            self.assertTrue(manifest.is_file())

    def test_installed_command_runs(self):
        with tempfile.TemporaryDirectory() as directory:
            publish, command, env, config, _ = self.release_fixture(Path(directory))
            publish("a" * 40)
            subprocess.run(command, check=True, env=env, capture_output=True)
            settings = json.loads(config.read_bytes())
            entries = Path(settings["algorithms_dir"])
            self.assertEqual({p.parent.name for p in entries.glob("*/__main__.py")}, {"bon", "mcts"})
            mcts = settings["algorithm_parameters"]["mcts"]
            self.assertIs(mcts["early_stop"], True)
            self.assertEqual(mcts["early_stop_patience"], 3)
            subprocess.run(["xg-go", "--config", str(config), "algorithms"],
                           check=True, env=env, capture_output=True)

    def test_post_install_check_warns_without_rolling_back_plugins(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            publish, command, env, config, manifest = self.release_fixture(root)
            binary = root / "xg-go/bin/xg-go"
            binary.write_text(binary.read_text() + 'if [ "$3" = check ]; then echo missing-dependency >&2; exit 1; fi\n')
            publish("a" * 40)
            result = subprocess.run([*command[:-1], "--agent", "opencode"], env=env,
                                    check=True, capture_output=True, text=True)
            self.assertEqual(result.stdout.count("missing-dependency"), 1)
            self.assertTrue(manifest.exists() and (config.parents[1] / "opencode/plugins/xg-go.js").exists())

    def test_setup_saves_the_selected_agent(self):
        with tempfile.TemporaryDirectory() as directory:
            publish, command, env, config, manifest = self.release_fixture(Path(directory))
            publish("a" * 40)
            subprocess.run(command, check=True, env=env, capture_output=True)
            setup = [str(manifest.parent / "bin/xg-go"), "--config", str(config), "setup"]
            tty = (["script", "-q", "/dev/null", *setup] if sys.platform == "darwin"
                   else ["script", "-qe", "-c", shlex.join(setup), "/dev/null"])
            # macOS script sends EOF ahead of the input if stdin closes immediately.
            reader, writer = os.pipe()
            with os.fdopen(reader, "rb") as source, os.fdopen(writer, "wb") as answer:
                answer.write(b"xiaoo\n")
                answer.flush()
                subprocess.run(tty, stdin=source, check=True, env=env, capture_output=True, timeout=60)
            settings = json.loads(config.read_bytes())
            self.assertEqual(settings["agent"], "xiaoo")
            self.assertIs(settings["algorithm_parameters"]["mcts"]["early_stop"], True)

    def test_setup_rolls_back_new_plugin_on_registration_conflict(self):
        with tempfile.TemporaryDirectory() as directory:
            publish, command, env, config, manifest = self.release_fixture(Path(directory))
            publish("a" * 40)
            subprocess.run(command, check=True, env=env, capture_output=True)
            root = Path(env["XDG_CONFIG_HOME"])
            servers = root / "xiaoo/mcp.json"
            servers.parent.mkdir()
            original = b'{"mcpServers":{"xg-go":{"command":"user"}}}'
            servers.write_bytes(original)

            result = subprocess.run(["xg-go", "--config", config, "setup"], env=env, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue(manifest.is_file())
            self.assertEqual(servers.read_bytes(), original)
            for entry in ("plugins/xg-go.js", "commands/xg-go.md", ".xg-go-install.json"):
                self.assertFalse((root / "opencode" / entry).exists())

    def test_failed_fresh_install_restores_existing_plugin(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            publish, command, env, config, manifest = self.release_fixture(root)
            publish("a" * 40)
            subprocess.run([sys.executable, root / "xg-go/plugins/opencode/install.py",
                            "--config", root / "other.json"], check=True, env=env)
            plugins = Path(env["XDG_CONFIG_HOME"])
            plugin = plugins / "opencode/plugins/xg-go.js"
            before = plugin.read_bytes()
            conflict = plugins / "xiaoo/mcp.json"
            conflict.parent.mkdir()
            conflict.write_text('{"mcpServers":{"xg-go":{}}}')

            result = subprocess.run(command[:-1], env=env, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(manifest.exists())
            self.assertFalse(config.exists())
            self.assertEqual(plugin.read_bytes(), before)

    def test_interrupted_plugin_rollback_keeps_new_package(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            publish, command, env, config, manifest = self.release_fixture(root)
            plugins = root / "xg-go/plugins"
            setup = plugins / "setup.py"
            setup.rename(plugins / "register.py")
            setup.write_text("""import runpy
from pathlib import Path
try:
    runpy.run_path(str(Path(__file__).with_name("register.py")), run_name="__main__")
except SystemExit as exit_status:
    (Path.home() / "setup-status").write_text(str(exit_status.code))
    raise
""")
            (plugins / "xiaoo/install.py").write_text("""import install_support
def interrupt(*args, **kwargs):
    raise KeyboardInterrupt
def install(**options):
    install_support._replace = interrupt
    raise ValueError("registration failed")
""")
            publish("a" * 40)
            result = subprocess.run(command[:-1], env=env, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual((Path(env["HOME"]) / "setup-status").read_text(), "3")
            self.assertTrue((manifest.parent / "bin/xg-go").is_file())
            self.assertTrue(config.is_file())

    def test_package_uninstall_removes_its_plugins_and_restores_user_entries(self):
        with tempfile.TemporaryDirectory() as directory:
            publish, command, env, config, manifest = self.release_fixture(Path(directory))
            publish("a" * 40)
            servers = Path(env["XDG_CONFIG_HOME"]) / "xiaoo/mcp.json"
            servers.parent.mkdir(parents=True)
            original = b'{"mcpServers":{"other":{"command":"other"}}}'
            servers.write_bytes(original)
            subprocess.run([*command[:-1], "--agent", "opencode"], check=True, env=env, capture_output=True)
            subprocess.run(["xg-go", "--config", config, "install", "--target", "dsh"],
                           check=True, env=env, capture_output=True)
            plugin = servers.parents[1] / "opencode/plugins/xg-go.js"
            patch_file = Path(env["DSH_HOME"]) / "cordis.patch.yml"
            private_dirs = (plugin.parent / "xg-go-view", plugin.parents[1] / "skills/xg-go",
                            Path(env["HOME"]) / ".xiaoo/skills/xg-go")
            self.assertTrue(all(path.is_dir() for path in private_dirs))
            other = patch_file.parent / "skills/xg-go/notes"
            other.write_text("keep")
            self.assertTrue(plugin.exists() and patch_file.exists())
            self.assertIn("xg-go", json.loads(servers.read_bytes())["mcpServers"])

            lock = manifest.parent / "opencode/auth.lock"
            self.assertTrue(lock.is_file())
            db = Path(env["HOME"]) / ".xgovernor/xgovernor.db"
            db.parent.mkdir()
            db.write_text("runs")
            result = subprocess.run([sys.executable, manifest.parent / "uninstall.py", "--uninstall"],
                                    check=True, env=env, capture_output=True, text=True)
            self.assertFalse(lock.parent.exists())
            self.assertEqual(db.read_text(), "runs")
            for path in (db, servers.parent, plugin.parent):
                self.assertIn(str(path), result.stdout)
            self.assertEqual(servers.read_bytes(), original)
            self.assertEqual(other.read_text(), "keep")
            for path in (plugin, patch_file, manifest, *private_dirs):
                self.assertFalse(path.exists(), path)

    def test_uninstall_reports_legacy_items_and_busy_account_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            publish, command, env, _, manifest = self.release_fixture(root)
            env.update(XDG_CONFIG_HOME=str(root / "config"), XDG_DATA_HOME=str(root / "data"),
                       XGOVERNOR_DATA_DIR=str(root / "ledger"))
            home = Path(env["HOME"])
            opencode = root / "config/opencode"
            existing = (opencode / "plugins/xg-go-view", opencode / "skills/xg-go",
                        home / ".xiaoo/skills/xg-go")
            for path in existing:
                path.mkdir(parents=True)
            log = home / ".xgovernor/xiaoo-acp.log"
            db = root / "ledger/xgovernor.db"
            for path in (log, db):
                path.parent.mkdir()
                path.write_text("keep")
            publish("a")
            subprocess.run([*command[:-1], "--agent", "opencode"], check=True, env=env, capture_output=True)
            lock = root / "data/xg-go/opencode/auth.lock"
            with lock.open() as held:
                fcntl.flock(held, fcntl.LOCK_EX)
                result = subprocess.run([sys.executable, manifest.parent / "uninstall.py", "--uninstall"],
                                        check=True, env=env, capture_output=True, text=True, timeout=30)
                self.assertTrue(os.path.samestat(os.fstat(held.fileno()), lock.stat()))
            for path in (*existing, log, db, lock):
                self.assertIn(str(path), result.stdout)
                self.assertTrue(path.exists())
            self.assertTrue(all(not any(path.iterdir()) for path in existing))
            self.assertEqual(log.read_text(), "keep")
            self.assertEqual(db.read_text(), "keep")

    def test_relative_xdg_roots_fall_back_and_unowned_lock_is_kept(self):
        import setup
        with tempfile.TemporaryDirectory() as directory, patch.dict(
            os.environ, HOME=directory, XDG_CONFIG_HOME="relative", XDG_DATA_HOME="relative",
        ):
            home = Path(directory)
            self.assertEqual(install.config_home(), home.resolve() / ".config")
            override = home.resolve() / "other"
            self.assertEqual(install.account_lock_path({"HOME": str(override)}),
                             override / ".local/share/xg-go/opencode/auth.lock")
            lock = home.resolve() / ".local/share/xg-go/opencode/auth.lock"
            lock.parent.mkdir(parents=True)
            lock.touch()
            with setup.opencode_account_lock(os.environ):
                with lock.open() as other, self.assertRaises(BlockingIOError):
                    fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
            retained = {}
            install.clean_account_lock(setup.XG_GO.parents[1], retained)
            self.assertEqual(lock.read_bytes(), b"")
            self.assertIn(lock, retained)

    def test_removal_stays_in_verified_parent_during_symlink_swap(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            parent = root / "installed"
            foreign = root / "foreign"
            for folder in (parent, foreign):
                folder.mkdir()
                (folder / "item").write_text(folder.name)
            path = parent / "item"
            unlink = os.unlink

            def swap(*args, **kwargs):
                parent.rename(root / "moved")
                parent.symlink_to(foreign)
                unlink(*args, **kwargs)

            with patch.object(os, "unlink", side_effect=swap):
                install.remove_file(path, path.stat())
            self.assertEqual((foreign / "item").read_text(), "foreign")
            self.assertFalse((root / "moved/item").exists())
            with self.assertRaises((OSError, ValueError)):
                install.remove_file(path, path.stat())

    def test_upgrade_preserves_configuration_and_permissions(self):
        with tempfile.TemporaryDirectory() as directory:
            publish, command, env, config, manifest = self.release_fixture(Path(directory))
            publish("a" * 40)
            subprocess.run(command, check=True, env=env, capture_output=True)
            settings = json.loads(config.read_bytes())
            settings["algorithm"] = "bon"
            settings["export_max_bytes"] = 42
            settings["algorithm_parameters"]["mcts"]["early_stop"] = False
            config.write_text(json.dumps(settings))
            config.chmod(0o640)
            original = config.read_bytes()

            publish("b" * 40)
            subprocess.run(command, check=True, env=env, capture_output=True)
            self.assertEqual(config.read_bytes(), original)
            self.assertEqual(stat.S_IMODE(config.stat().st_mode), 0o640)
            self.assertEqual(json.loads(manifest.read_bytes())["commit"], "b" * 40)

    def test_failed_upgrade_preserves_the_previous_installation(self):
        with tempfile.TemporaryDirectory() as directory:
            publish, command, env, config, manifest = self.release_fixture(Path(directory))
            publish("a" * 40)
            subprocess.run(command, check=True, env=env, capture_output=True)
            settings = json.loads(config.read_bytes())
            settings["swebench_python"] = None
            config.write_text(json.dumps(settings))
            original_config, original_manifest = config.read_bytes(), manifest.read_bytes()
            executable = manifest.parent / "bin/xg-go-native"
            original_program = executable.read_bytes()

            bundle = Path(directory) / "xg-go"
            (bundle / "bin/xg-go").write_text("""#!/bin/sh
if [ "$3" = algorithms ] && grep -q swebench_python "$2"; then
    echo "$2 is not valid for this version: unknown field swebench_python" >&2
    exit 1
fi
""")
            publish("b" * 40)
            direct = [sys.executable, str(bundle / "install.py"), "--upgrade"]
            for upgrade in (direct, command):
                with self.subTest(upgrade=upgrade):
                    failed = subprocess.run(upgrade, env=env, capture_output=True)
                    self.assertNotEqual(failed.returncode, 0)
                    self.assertEqual(config.read_bytes(), original_config)
                    self.assertEqual(manifest.read_bytes(), original_manifest)
                    self.assertEqual(executable.read_bytes(), original_program)
            subprocess.run(["xg-go"], check=True, env=env, capture_output=True)

    def upgrade_fixture(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name).resolve()
        publish, command, env, config, manifest = self.release_fixture(root)
        bundle = root / "xg-go"
        (bundle / "share/obsolete").write_text("original")
        publish("a")
        subprocess.run(command, check=True, env=env, capture_output=True)
        config.chmod(0o640)
        (config.parent / "credentials/workspace-approval.key").write_bytes(b"saved key")
        (manifest.parent / "runs/history").write_text("completed")
        (bundle / "share/obsolete").unlink()
        (bundle / "share/bash-completion/xg-go").write_text("new")
        with (bundle / "bin/xg-go").open("a") as program:
            program.write("exit 42\n")
        return root, publish, command, env, config, manifest

    def snapshot(self, env):
        return {path: install.file_state(path) for path in Path(env["HOME"]).rglob("*")
                if path.is_symlink() or path.is_file()}

    def check_restored(self, before, env):
        self.assertEqual(self.snapshot(env), before)
        self.assertFalse(list(Path(env["HOME"]).glob(".xg-install-*")))
        subprocess.run(["xg-go"], check=True, env=env, capture_output=True)

    def test_manifest_publication_failure_restores_previous_payload(self):
        root, publish, command, env, _, _ = self.upgrade_fixture()
        before = self.snapshot(env)
        with (root / "xg-go/install.py").open("a") as script:
            script.write("""
replace = os.replace
def fail_publish(src, dst):
    if Path(dst) == Path.home() / ".local/share/xg-go" / DEPLOYMENT:
        (Path(os.environ["TMPDIR"]) / "observed").write_bytes(
            (Path(dst).parent / "bin/xg-go-native").read_bytes())
        raise OSError("manifest write failed")
    replace(src, dst)
os.replace = fail_publish
""")
        publish("b")
        result = subprocess.run(command, env=env, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((root / "observed").read_bytes(), (root / "xg-go/bin/xg-go").read_bytes())
        self.check_restored(before, env)

    def test_second_plugin_failure_restores_previous_installation(self):
        root, publish, command, env, config, _ = self.upgrade_fixture()
        conflict = config.parents[1] / "xiaoo/mcp.json"
        conflict.parent.mkdir()
        conflict.write_text('{"mcpServers":{"xg-go":{}}}')
        before = self.snapshot(env)
        publish("b")
        result = subprocess.run(command[:-1], env=env, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"mcp.json", result.stderr)
        self.check_restored(before, env)

    def test_removed_registration_does_not_break_package_rollback(self):
        root, publish, command, env, config, _ = self.upgrade_fixture()
        registration = config.parents[1] / "xiaoo/mcp.json"
        registration.parent.mkdir()
        before = self.snapshot(env)
        registration.write_text("{}")
        with (root / "xg-go/plugins/install_support.py").open("a") as script:
            script.write("""
replace = _replace
def _replace(path, data, **options):
    if path.name == "mcp.json":
        path.unlink()
    replace(path, data, **options)
""")
        publish("b")
        result = subprocess.run(command[:-1], env=env, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(registration.exists())
        self.check_restored(before, env)

    def test_setup_conflict_preserves_user_save_through_package_rollback(self):
        root, publish, command, env, config, manifest = self.upgrade_fixture()
        before = manifest.read_bytes()
        with (root / "xg-go/plugins/install_support.py").open("a") as script:
            script.write("""
replace = _replace
def _replace(path, data, **options):
    if path.name == "config.json":
        path.write_text('{"user": true}')
    replace(path, data, **options)
""")
        publish("b")
        result = subprocess.run([*command[:-1], "--agent", "xiaoo"], env=env, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(os.fsencode(config), result.stderr)
        self.assertEqual(json.loads(config.read_bytes()), {"user": True})
        self.assertEqual(manifest.read_bytes(), before)

    def test_configuration_write_failure_restores_plugins_and_settings(self):
        root, publish, command, env, _, _ = self.upgrade_fixture()
        before = self.snapshot(env)
        with (root / "xg-go/plugins/install_support.py").open("a") as script:
            script.write("""
replace = _replace
def _replace(path, data, **options):
    replace(path, data, **options)
    if path.name == "config.json":
        (Path(os.environ["TMPDIR"]) / "written").write_bytes(data)
        raise OSError("configuration sync failed")
""")
        publish("b")
        result = subprocess.run([*command[:-1], "--agent", "xiaoo"], env=env, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(json.loads((root / "written").read_bytes())["agent"], "xiaoo")
        self.check_restored(before, env)

    def test_killed_upgrade_recovers_before_next_direct_install(self):
        root, publish, command, env, config, manifest = self.upgrade_fixture()
        before = self.snapshot(env)
        with (root / "xg-go/plugins/install_support.py").open("a") as script:
            script.write("""
replace = _replace
def _replace(path, data, **options):
    replace(path, data, **options)
    if path.name == "config.json":
        os.kill(os.getppid(), 9)
        os._exit(1)
""")
        publish("b")
        result = subprocess.run([*command[:-1], "--agent", "xiaoo"], env=env, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(json.loads(manifest.read_bytes())["commit"], "b")
        self.assertTrue((config.parents[1] / "opencode/plugins/xg-go.js").exists())
        direct = [sys.executable, root / "xg-go/install.py"]
        result = subprocess.run(direct, env=env, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.check_restored(before, env)

    def test_download_interrupted_while_disabling_viewer_restores_active_service(self):
        root, publish, command, env, config, manifest = self.upgrade_fixture()
        unit = config.parents[1] / "systemd/user" / install.VIEWER_UNIT
        link = unit.parent / "default.target.wants" / unit.name
        with (patch.dict(os.environ, env), patch.object(install, "viewer_address"),
              patch.object(install.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, ""))):
            install.viewer_service(manifest.parent, config)
        link.parent.mkdir()
        link.parent.chmod(0o750)
        link.symlink_to(unit)
        (root / "systemctl").write_text("""#!/bin/sh
case "$2" in
    disable)
        rm "$HOME/.config/systemd/user/default.target.wants/$4"
        rmdir "$HOME/.config/systemd/user/default.target.wants"
        touch "$TMPDIR/stopped"
        python3 -c 'import os, signal; os.killpg(os.getpgrp(), signal.SIGINT)' ;;
    start)
        kill -TERM "$PPID"
        mv "$TMPDIR/stopped" "$TMPDIR/restarted" ;;
    is-active) test ! -e "$TMPDIR/stopped" ;;
    is-enabled) test -L "$HOME/.config/systemd/user/default.target.wants/$3" ;;
esac
""")
        curl = root / "curl"
        curl.write_text("""#!/bin/sh
while [ "$1" != -o ]; do shift; done
cp "$TMPDIR/release/${2##*/}" "$2"
""")
        curl.chmod(0o755)
        before = self.snapshot(env)
        publish("b")
        result = subprocess.run([*command[:2], "--base-url", "https://example.invalid", "--no-viewer",
                                 "--no-plugin"], env=env, capture_output=True, start_new_session=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue((root / "restarted").exists(), result.stderr)
        self.assertEqual(stat.S_IMODE(link.parent.stat().st_mode), 0o750)
        self.check_restored(before, env)

    def test_direct_upgrade_stops_on_backup_failure(self):
        root, publish, _, env, _, manifest = self.upgrade_fixture()
        before = self.snapshot(env)
        publish("b")
        native = manifest.parent / "bin/xg-go-native"
        program = """
import runpy, shutil, sys
from pathlib import Path
original = shutil.copy2
target = Path(sys.argv.pop(1))
def copy(src, dst, **kwargs):
    if src == target:
        raise OSError(str(target))
    return original(src, dst, **kwargs)
shutil.copy2 = copy
sys.argv.pop(0)
runpy.run_path(sys.argv[0], run_name="__main__")
"""
        result = subprocess.run([sys.executable, "-IB", "-c", program, native, root / "xg-go/install.py",
                                 "--upgrade"], env=env, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(os.fsencode(native), result.stderr)
        self.check_restored(before, env)

    def test_viewer_recovery_failure_keeps_private_backup_for_retry(self):
        root, publish, _, env, _, _ = self.upgrade_fixture()
        ctl = root / "systemctl"
        ctl.write_text("""#!/bin/sh
case "$2" in
    show-environment) exit 0 ;;
    is-active|is-enabled) test -f "$TMPDIR/$2" ;;
    enable) touch "$TMPDIR/is-active" "$TMPDIR/is-enabled"; exit 1 ;;
    stop) rm "$TMPDIR/is-active" ;;
    disable) rm "$TMPDIR/is-enabled" ;;
    daemon-reload) test -f "$TMPDIR/ready" ;;
esac
""")
        before = self.snapshot(env)
        publish("b")
        direct = [sys.executable, root / "xg-go/install.py"]
        failed = subprocess.run([*direct, "--upgrade"], env=env, capture_output=True, text=True)
        self.assertNotEqual(failed.returncode, 0)
        backup, = Path(env["HOME"]).glob(".xg-install-*")
        self.assertIn(str(backup), failed.stderr)
        self.assertIn("daemon-reload", failed.stderr)
        self.assertEqual(stat.S_IMODE(backup.stat().st_mode), 0o700)
        (root / "ready").touch()
        subprocess.run(direct, env=env, capture_output=True)
        self.assertFalse((root / "is-active").exists() or (root / "is-enabled").exists())
        self.check_restored(before, env)

    def test_viewer_service_lifecycle_and_missing_user_manager(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            unit = root / "systemd/user/xg-go-viewer.service"
            with (
                patch.dict(os.environ, XDG_CONFIG_HOME=str(root)),
                patch.object(install.shutil, "which", return_value="/usr/bin/systemctl"),
                patch.object(install.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, "")),
                patch.object(install, "viewer_address"),
            ):
                install.viewer_service(root, root / "config.json")
                self.assertTrue(unit.is_file())
                install.viewer_service(root, root / "config.json", remove=True)
                self.assertFalse(unit.exists())

    def test_custom_deployment_uninstalls_using_manifest_without_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            publish, command, env, config, manifest = self.release_fixture(root)
            user_file = root / "home/.local/bin/xg-go"
            user_file.parent.mkdir(parents=True)
            user_file.write_text("user command")
            publish("a" * 40)
            subprocess.run(command, check=True, env=env, capture_output=True)
            deployment = json.loads(manifest.read_bytes())
            credentials = [Path(ref.removeprefix("file:")) for ref in deployment["credential_refs"]]
            self.assertTrue(credentials)
            for path in credentials:
                path.write_text("credentials")
            native = manifest.parent / "bin/xg-go-native"
            self.assertTrue(native.is_file())
            subprocess.run([sys.executable, str(manifest.parent / "uninstall.py"), "--uninstall"],
                           check=True, env=env, capture_output=True)
            for path in (config, native, manifest, *credentials):
                self.assertFalse(path.exists(), path)
            self.assertEqual(user_file.read_text(), "user command")

    def test_xg_go_requires_integration_files_in_deployment_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            prefix = Path(directory)
            manifest = prefix / install.DEPLOYMENT
            deployment = {
                "name": "xg-go",
                "owner_uid": os.geteuid(),
                "paths": {"prefix": str(prefix)},
                "files": [],
                "created_dirs": [],
            }
            manifest.write_text(json.dumps(deployment))
            original = manifest.read_bytes()
            program = prefix / "xg-go"
            program.write_bytes(b"installed program")
            with self.assertRaises(ValueError):
                install.uninstall(prefix)
            self.assertEqual(manifest.read_bytes(), original)
            self.assertEqual(program.read_bytes(), b"installed program")


if __name__ == '__main__':
    unittest.main()
