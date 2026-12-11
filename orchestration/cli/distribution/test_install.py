"""Tests for the native bundle installer."""
import contextlib
import errno
import fcntl
import hashlib
import io
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

import install


class InstallTest(unittest.TestCase):
    def test_one_command_install_upgrades_and_preserves_configuration(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            bundle = root / "xg-go"
            release = root / "release"
            home = root / "home"
            release.mkdir()
            home.mkdir()
            systemctl = root / "systemctl"
            systemctl.write_text("#!/bin/sh\nexit 1\n")
            systemctl.chmod(0o755)
            for directory in install.PACKAGE_DIRS["xg-go"]:
                (bundle / directory).mkdir(parents=True)
            completion = bundle / "share/bash-completion/xg-go"
            completion.parent.mkdir()
            completion.touch()
            binary = bundle / "bin/xg-go"
            binary.write_text("""#!/bin/sh
if [ "$3" = algorithms ]; then
    exec python3 -B - "$2" <<'PYTHON'
from pathlib import Path
import json
import sys

config = Path(sys.argv[1])
if "swebench_python" in json.loads(config.read_bytes()):
    sys.exit(f"{config} is not valid for this version: unknown field `swebench_python`")
print("[]")
PYTHON
fi
printf '%s\\n' "$@" > "$HOME/plugin-args"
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
            (bundle / "examples/config.json").write_text(
                '{"backends": []}'
            )
            shutil.copy2(install.__file__, bundle / "install.py")
            shutil.copy2(Path(install.__file__).with_name("setup.py"), bundle / "plugins")
            orchestration = Path(install.__file__).resolve().parents[2]
            for agent in ("opencode", "xiaoo"):
                shutil.copytree(
                    orchestration / "plugins" / agent, bundle / "plugins" / agent,
                    ignore=shutil.ignore_patterns("__pycache__"),
                )
            for name in ("install_support.py", "remote.py"):
                shutil.copy2(orchestration / "plugins" / name, bundle / "plugins")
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
            launcher.write_text(
                Path(install.__file__)
                .with_name("install.sh")
                .read_text()
                .replace("@XG_VERSION@", "0.1.0")
            )
            archive = release / f"xg-go-0.1.0-{sys.platform}-{os.uname().machine}.tar.gz"
            config = home / ".config/xg-go/config.json"
            env = dict(
                os.environ,
                HOME=str(home),
                XDG_DATA_HOME=str(home / ".local/share"),
                XDG_CONFIG_HOME=str(home / ".config"),
                TMPDIR=str(root),
                PATH=f"{home / '.local/bin'}:{root}:{agents}:/usr/bin:/bin",
                PYTHONDONTWRITEBYTECODE="1",
            )
            command = ["sh", str(launcher), "--from", str(release), "--no-plugin"]
            opencode_state = home / ".config/opencode/.xg-go-install.json"
            xiaoo_state = home / ".config/xiaoo/.xg-go-install.json"
            failed = subprocess.run(command, env=env, capture_output=True, text=True)
            self.assertEqual(failed.returncode, 1)
            progress, rollback, log, blank, heading, detail, gap, conclusion = failed.stderr.splitlines()
            self.assertEqual(progress, "  Verifying xg-go package ... failed")
            self.assertEqual(rollback, "Nothing was installed.")
            self.assertTrue(log.startswith("Log: "))
            self.assertTrue(Path(log.removeprefix("Log: ")).is_file())
            self.assertEqual((blank, heading, gap, conclusion), ("", "error:", "", "Installation failed."))
            self.assertEqual(detail, f"    could not obtain {archive.name}")
            self.assertNotIn("\x1b", failed.stdout + failed.stderr)
            old_commit, new_commit = "a" * 40, "b" * 40
            for commit in (old_commit, new_commit):
                distribution = {
                    "name": "xg-go",
                    "version": "0.1.0",
                    "commit": commit,
                    "platform": sys.platform,
                    "machine": os.uname().machine,
                    "python": list(sys.version_info[:2]),
                    "files": install.inventory(bundle),
                }

                def write_archive(info):
                    (bundle / install.DISTRIBUTION).write_text(json.dumps(info))
                    with tarfile.open(archive, "w:gz") as package:
                        package.add(bundle, arcname=bundle.name)
                    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
                    archive.with_suffix(".gz.sha256").write_text(f"{digest}  {archive.name}\n")

                if commit == old_commit:
                    write_archive({key: value for key, value in distribution.items() if key != "platform"})
                    for entry in (command, [sys.executable, str(bundle / "install.py")]):
                        with self.subTest(entry=entry[0]):
                            rejected = subprocess.run(entry, env=env, capture_output=True, text=True)
                            self.assertNotEqual(rejected.returncode, 0)
                            self.assertIn("Unsupported release manifest (platform)", rejected.stderr)
                            self.assertFalse(config.exists())

                write_archive(distribution)
                if commit == old_commit:
                    result = subprocess.run(
                        command, check=True, env=env, capture_output=True, text=True
                    )
                    self.assertEqual(result.stdout.splitlines()[-1], "Installed xg-go 0.1.0.")
                    self.assertEqual(result.stderr, "")
                    self.assertNotIn("\x1b", result.stdout)
                    self.assertFalse(opencode_state.exists())
                    self.assertFalse(xiaoo_state.exists())
                    settings = json.loads(config.read_bytes())
                    self.assertNotIn("agent", settings)
                    settings["export_max_bytes"] = 42
                    settings["agent"] = "opencode"
                    settings["limits"] = {"command_timeout_s": 30}
                    expected_configuration = settings
                    custom_config = json.dumps(settings)
                    config.write_text(custom_config)
                    config.chmod(0o640)
                else:
                    output = self.run_in_terminal(command[:-1], env)

            self.assertTrue(output.splitlines()[0].startswith("Upgrading xg-go 0.1.0"))
            self.assertIn("Start the viewer with: xg-go view", output.splitlines())
            self.assertEqual(
                output.splitlines()[-1], "Upgraded xg-go 0.1.0 (aaaaaaa) -> 0.1.0 (bbbbbbb)."
            )
            self.assertNotIn(old_commit, output)
            self.assertNotIn(new_commit, output)
            self.assertNotIn("Checking", output)
            self.assertTrue(opencode_state.is_file())
            self.assertTrue(xiaoo_state.is_file())
            self.assertEqual(config.read_text(), custom_config)
            self.assertEqual(stat.S_IMODE(config.stat().st_mode), 0o640)
            manifest = home / ".local/share/xg-go" / install.DEPLOYMENT
            self.assertEqual(json.loads(manifest.read_bytes())["commit"], new_commit)

            repeated = subprocess.run(
                command, check=False, env=env, capture_output=True, text=True
            )
            self.assertEqual(repeated.returncode, 0, repeated.stdout + repeated.stderr)
            self.assertEqual(config.read_text(), custom_config)

            with self.subTest(scenario="different release versions"):
                deployment = json.loads(manifest.read_bytes())
                manifest.write_text(json.dumps({**deployment, "version": "0.0.9", "commit": old_commit}))
                upgraded = subprocess.run(
                    command, check=True, env=env, capture_output=True, text=True
                )
                self.assertEqual(upgraded.stdout.splitlines()[-1], "Upgraded xg-go 0.0.9 -> 0.1.0.")

            with self.subTest(scenario="same release with missing payload"):
                native = manifest.parent / "bin/xg-go-native"
                native.unlink()
                repaired = subprocess.run(
                    command, check=False, env=env, capture_output=True, text=True
                )
                self.assertEqual(repaired.returncode, 0, repaired.stdout + repaired.stderr)
                self.assertTrue(native.is_file())
                self.assertEqual(config.read_text(), custom_config)

            with self.subTest(scenario="deployment with custom configuration"):
                custom_home = root / "custom-home"
                custom_home.mkdir()
                custom = custom_home / "custom-config.json"
                custom_env = dict(
                    env,
                    HOME=str(custom_home),
                    XDG_DATA_HOME=str(custom_home / ".local/share"),
                    XDG_CONFIG_HOME=str(custom_home / ".config"),
                    PATH=f'{custom_home / ".local/bin"}:{root}:{agents}:/usr/bin:/bin',
                )
                subprocess.run(
                    [sys.executable, str(bundle / "install.py"), "--config", str(custom)],
                    check=True, env=custom_env, capture_output=True,
                )
                saved_config = json.loads(custom.read_bytes())
                (custom_home / ".local/share/xg-go/bin/xg-go-native").unlink()
                rerun = subprocess.run(
                    [*command[:-1], "--agent", "xiaoo"],
                    check=False, env=custom_env, capture_output=True, text=True,
                )
                self.assertEqual(rerun.returncode, 0, rerun.stdout + rerun.stderr)
                self.assertIn(f"Configuration: {custom}", rerun.stdout)
                self.assertIn(
                    f"Start the viewer with: xg-go --config {shlex.quote(str(custom))} view",
                    rerun.stdout.splitlines(),
                )
                self.assertIn(
                    "    xiaoO model check failed: the agent did not reply OK. Run: xg-go setup",
                    rerun.stdout.splitlines(),
                )
                self.assertEqual(
                    rerun.stdout.splitlines()[-1],
                    "Upgraded xg-go 0.1.0 (bbbbbbb) -> 0.1.0 (bbbbbbb) with 1 warning.",
                )
                self.assertIn("  Checking xiaoO model ... failed", rerun.stdout.splitlines())
                self.assertEqual(rerun.stderr, "")
                self.assertNotIn("\x1b", rerun.stdout)
                self.assertNotIn("Which agent", rerun.stdout)
                self.assertEqual((custom_home / "plugin-args").read_text().splitlines(),
                                 ["--config", str(custom), "install", "--target", "xiaoo"])
                self.assertTrue((custom_home / ".config/opencode/.xg-go-install.json").is_file())
                self.assertTrue((custom_home / ".config/xiaoo/.xg-go-install.json").is_file())
                self.assertEqual(json.loads(custom.read_bytes()), {**saved_config, "agent": "xiaoo"})

            interactive = command[:-1]
            with self.subTest(scenario="setup registers both plugins when skipping the default"):
                setup_cmd = [str(manifest.parent / "bin/xg-go"), "--config", str(config), "setup"]
                output = self.run_in_terminal(setup_cmd, env, "\n")
                self.assertIn("Enter to skip", output)
                self.assertIn("Registering OpenCode plugin", output)
                self.assertIn("Registering xiaoO plugin", output)
                self.assertNotIn("Checking", output)
                self.assertEqual(output.splitlines()[-1], "Setup complete.")
                self.assertTrue(opencode_state.is_file())
                self.assertTrue(xiaoo_state.is_file())
                self.assertEqual(config.read_text(), custom_config)
                output = self.run_in_terminal(setup_cmd, env, "xiaoo\n", color=33)
                self.assertEqual(output.splitlines()[-1], "Setup complete with 1 warning.")
                self.assertIn("Checking xiaoO model", output)
                self.assertNotIn("Checking OpenCode", output)
                self.assertTrue(opencode_state.is_file())
                self.assertEqual(json.loads(config.read_bytes()), {**expected_configuration, "agent": "xiaoo"})
            with self.subTest(scenario="no agents"):
                empty_home = root / "empty-home"
                empty_home.mkdir()
                unix_bin = root / "unix-bin"
                unix_bin.mkdir()
                for tool in (
                    "awk", "cat", "cp", "dirname", "mktemp", "python3", "rm", "sed",
                    "readlink", "sh", "sha256sum", "tail", "uname",
                ):
                    (unix_bin / tool).symlink_to(shutil.which(tool))
                output = self.run_in_terminal(
                    interactive,
                    dict(
                        env,
                        HOME=str(empty_home),
                        XDG_CONFIG_HOME=str(empty_home / ".config"),
                        XDG_DATA_HOME=str(empty_home / ".local/share"),
                        PATH=f'{empty_home / ".local/bin"}:{unix_bin}',
                    ),
                    color=33,
                )
                self.assertIn(
                    "    No supported agent found. Install OpenCode or xiaoO, then run: xg-go setup",
                    output.splitlines(),
                )
                self.assertEqual(output.splitlines()[-1], "Installed xg-go 0.1.0 with 1 warning.")
                self.assertTrue((empty_home / ".config/opencode/.xg-go-install.json").is_file())
                self.assertTrue((empty_home / ".config/xiaoo/.xg-go-install.json").is_file())
                self.assertNotIn("agent", json.loads((empty_home / ".config/xg-go/config.json").read_bytes()))
                self.assertNotIn("Checking", output)

            with self.subTest(scenario="plugin failure after a package warning"):
                failure_home = root / "failure-home"
                invalid_plugin = failure_home / ".config/xiaoo/mcp.json"
                invalid_plugin.parent.mkdir(parents=True)
                invalid_plugin.write_text('{"mcpServers":false}')
                completion = failure_home / ".local/share/bash-completion/completions/xg-go"
                completion.parent.mkdir(parents=True)
                completion.touch()
                result = subprocess.run(
                    interactive,
                    env=dict(
                        env, HOME=str(failure_home),
                        XDG_CONFIG_HOME=str(failure_home / ".config"),
                        XDG_DATA_HOME=str(failure_home / ".local/share"),
                        PATH=f"{failure_home / '.local/bin'}:{env['PATH']}",
                    ),
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 1)
                self.assertIn("Rolled back; nothing was installed.", result.stderr)
                self.assertLess(result.stderr.index("\nwarning:\n"), result.stderr.index("\nerror:\n"))
                self.assertEqual(result.stderr.count("mcpServers must be an object"), 1)
                self.assertTrue(result.stderr.endswith("\n\nInstallation failed.\n"))
                self.assertNotIn("\x1b", result.stdout + result.stderr)

            with self.subTest(scenario="attempted upgrade with the installed uninstaller"):
                uninstaller = manifest.parent / "uninstall.py"
                rejected = subprocess.run(
                    [sys.executable, str(uninstaller), "--upgrade"],
                    check=False, env=env, capture_output=True, text=True,
                )
                self.assertNotEqual(rejected.returncode, 0)
                self.assertIn("python3 install.py --upgrade from the extracted new bundle",
                              rejected.stderr)

            with self.subTest(scenario="upgrade with an incompatible configuration"):
                legacy = json.loads(config.read_bytes())
                legacy["swebench_python"] = None
                original_config = json.dumps(legacy).encode()
                config.write_bytes(original_config)
                deployment = json.loads(manifest.read_bytes())
                original_manifest = json.dumps({**deployment, "commit": old_commit}).encode()
                manifest.write_bytes(original_manifest)
                native = manifest.parent / "bin/xg-go-native"
                original_inode = native.stat().st_ino

                failed = subprocess.run(command, env=env, capture_output=True, text=True)
                self.assertNotEqual(failed.returncode, 0)
                self.assertIn("The previous installation is unchanged.", failed.stderr)
                self.assertEqual(failed.stderr.splitlines()[-8:], [
                    "error:",
                    f"    {config} is not valid for this version: unknown field `swebench_python`",
                    "    Remove the field, or reinstall to reset the configuration:",
                    f"      python3 {manifest.parent / 'uninstall.py'} --uninstall",
                    "      then run the install command again",
                    "    Reinstalling resets saved settings and credentials. Run xg-go setup afterwards.",
                    "",
                    "Upgrade failed.",
                ])
                self.assertEqual(config.read_bytes(), original_config)
                self.assertEqual(manifest.read_bytes(), original_manifest)
                self.assertEqual(native.stat().st_ino, original_inode)

    def test_opencode_model_probe_waits_for_adapter_lock(self):
        plugins = Path(__file__).resolve().parents[2] / "plugins"
        with patch.object(sys, "path", [*sys.path, str(plugins)]):
            import setup

        flock = fcntl.flock
        waiting = threading.Event()

        def wait_for_adapter(lock, flags):
            with self.assertRaises(BlockingIOError):
                flock(lock, flags | fcntl.LOCK_NB)
            waiting.set()
            flock(lock, flags)

        with tempfile.TemporaryDirectory() as temp:
            data = Path(temp) / "custom-data"
            lock_path = data / "xg-go/opencode/auth.lock"
            lock_path.parent.mkdir(parents=True)
            event = {"type": "text", "sessionID": "session", "part": {"text": "OK"}}
            config = [{"info": {"model": {"model": "fixture"}}}]
            replies = iter([(0, json.dumps(event), ""), (1, "", ""), (0, json.dumps(config), "")])

            def probe(*_):
                with lock_path.open("rb") as contender:
                    with self.assertRaises(BlockingIOError):
                        flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return next(replies)

            with (
                lock_path.open("wb") as adapter,
                ThreadPoolExecutor(max_workers=1) as workers,
                patch.dict(
                    os.environ, HOME=str(Path(temp) / "other-home"), XDG_DATA_HOME=str(data)
                ),
                patch.object(setup.fcntl, "flock", side_effect=wait_for_adapter),
                patch.object(setup, "run_probe", side_effect=probe) as run_probe,
            ):
                flock(adapter, fcntl.LOCK_EX)
                try:
                    result = workers.submit(setup.agent_reply, "opencode", ["opencode"])
                    self.assertTrue(
                        waiting.wait(5), "setup did not wait for the adapter lock"
                    )
                    run_probe.assert_not_called()
                finally:
                    flock(adapter, fcntl.LOCK_UN)
                self.assertEqual(result.result(5), (True, "fixture"))
                self.assertEqual(run_probe.call_count, 3)

    def test_viewer_service_lifecycle_and_missing_user_manager(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            prefix = root / "xg-go % build"
            config = root / "$profile.json"
            unit = root / "config/systemd/user/xg-go-viewer.service"
            invocation = "1234" * 8
            calls = []

            def run(args, **kwargs):
                calls.append(args)
                if args[0] == "journalctl":
                    self.assertEqual(args[-1], f"_SYSTEMD_INVOCATION_ID={invocation}")
                    return subprocess.CompletedProcess(args, 0, "http://127.0.0.1:38766/\n")
                if "--property=InvocationID" in args:
                    return subprocess.CompletedProcess(args, 0, invocation + "\n")
                return subprocess.CompletedProcess(args, 0, "")

            with (
                patch.dict(os.environ, XDG_CONFIG_HOME=str(root / "config")),
                patch.object(install.shutil, "which", return_value="/usr/bin/systemctl"),
                patch.object(install.subprocess, "run", side_effect=run),
            ):
                self.assertEqual(install.viewer_service(prefix, config), "Replay viewer: http://127.0.0.1:38766/")
                self.assertIn(f'"{root}/xg-go %% build/bin/xg-go" "--config" "{root}/$$profile.json" "view"',
                              unit.read_text())
                self.assertIn(["systemctl", "--user", "enable", "--now", unit.name], calls)
                install.viewer_service(prefix, config, remove=True)
                self.assertIn(["systemctl", "--user", "disable", "--now", unit.name], calls)
                self.assertFalse(unit.exists())

            with (
                patch.dict(os.environ, XDG_CONFIG_HOME=str(root / "config")),
                patch.object(install.shutil, "which", return_value="/usr/bin/systemctl"),
                patch.object(install.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)) as run,
            ):
                message = install.viewer_service(prefix, config)
                self.assertEqual(
                    message, f"Start the viewer with: xg-go --config {shlex.quote(str(config))} view",
                )
                run.assert_called_once_with(["systemctl", "--user", "show-environment"],
                                            capture_output=True, text=True)
                self.assertFalse(unit.exists())

    def run_in_terminal(self, command, env, reply=None, color=32):
        # script provides a controlling terminal even when the test runner has none.
        result = subprocess.run(
            [shutil.which("script"), "-qe", "-c", shlex.join(command), "/dev/null"],
            input=reply or "", check=False, env=env, capture_output=True,
            text=True, timeout=60,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual("Which agent" in result.stdout, reply is not None, result.stdout)
        self.assertTrue(result.stdout.splitlines()[-1].startswith(f"\x1b[{color}m"))
        return re.sub(r"\x1b\[[0-9;]*m", "", result.stdout)

    def test_command_link_selects_path_or_falls_back(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(os, 'access', return_value=True):
            home = Path(temp)
            local_bin = home / '.local/bin'
            for path, uid, expected in [
                (f'{home / "bin"}:{local_bin}:/usr/bin', 0, (local_bin / 'xg-go', True)),
                ('/usr/local/bin:/usr/bin', 0, (Path('/usr/local/bin/xg-go'), True)),
                ('/usr/bin', 1000, (local_bin / 'xg-go', False)),
            ]:
                with self.subTest(path=path, uid=uid), patch.dict(os.environ, HOME=temp, PATH=path):
                    with patch.object(os, 'geteuid', return_value=uid):
                        self.assertEqual(install.command_link(), expected)

    def test_custom_deployment_uninstalls_using_manifest_without_credentials(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            bundle = root / 'bundle'
            bundle.mkdir()
            for name in install.PACKAGE_DIRS["xg-go"]:
                (bundle / name).mkdir()
            bootstrap = bundle / 'share/xgovernor/docker-bootstrap'
            bootstrap.mkdir(parents=True)
            (bootstrap / 'bootstrap.py').write_text('# distribution initializer')
            (bootstrap / 'helper.py').write_text('# distribution helper')
            (bootstrap / 'command_tree.py').write_text('# distribution command supervisor')
            replay = Path('viewer/static/replay.js')
            (bundle / replay).parent.mkdir(parents=True)
            (bundle / replay).write_text('module.exports = {}')
            (bundle / 'bin/xg-go').touch()
            script = bundle / 'share/bash-completion/xg-go'
            script.parent.mkdir()
            script.write_text('# xg-go Bash completion')
            link = root / '.local/bin/xg-go'
            completion = root / 'xdg/bash-completion/completions/xg-go'
            shutil.copy2(install.__file__, bundle / 'install.py')
            (bundle / 'examples/config.json').write_text(json.dumps({
                'backends': [{
                    'kind': 'e2b', 'driver': 'own',
                    'e2b': {
                        'api_url': 'https://api.example.invalid', 'domain': 'example.invalid',
                        'envd_scheme': 'https', 'credential_ref': 'file:e2b.key',
                        'timeout_secs': 60,
                    },
                }],
            }))

            (bundle / 'distribution.json').write_text(json.dumps({
                'name': 'xg-go', 'version': '0.1.0', 'commit': 'test-commit',
                'python': list(sys.version_info[:2]), 'platform': sys.platform, 'machine': os.uname().machine,
                'files': install.inventory(bundle),
            }))
            keys = []
            for index in range(2):
                prefix = root / f'install{index}'
                config = root / f'config{index}' / 'config.json'
                with (
                    patch.dict(os.environ, HOME=str(root), XDG_DATA_HOME=str(root / 'xdg'),
                               PATH=f'{link.parent}:{os.environ["PATH"]}'),
                    patch.object(install, '__file__', str(bundle / 'install.py')),
                    patch.object(sys, 'argv', ['install.py', '--prefix', str(prefix), '--config', str(config)]),
                    patch.object(install.subprocess, 'run'),
                    patch.object(install, 'relocate_venv'),
                    patch.object(install.shutil, 'which', return_value='/usr/bin/opencode'),
                    contextlib.redirect_stdout(io.StringIO()) as output,
                ):
                    install.main()
                if index == 0:
                    self.assertEqual(link.readlink(), prefix / 'bin/xg-go')
                    self.assertEqual(completion.read_text(), script.read_text())
                else:
                    for path in (link, completion):
                        self.assertIn(f'Skipping existing file: {path}', output.getvalue())
                        self.assertEqual(path.read_text(), 'user file')
                self.assertEqual((prefix / replay).read_bytes(), (bundle / replay).read_bytes())
                installed = prefix / 'share/xgovernor/docker-bootstrap'
                for helper in bootstrap.iterdir():
                    self.assertEqual((installed / helper.name).read_bytes(), helper.read_bytes())
                settings = json.loads(config.read_text())
                key = Path(settings['workspace_approval_key_ref'].removeprefix('file:'))
                self.assertEqual(key.parent, config.parent / 'credentials')
                self.assertEqual(stat.S_IMODE(key.parent.stat().st_mode), 0o700)
                self.assertEqual(stat.S_IMODE(key.stat().st_mode), 0o600)
                self.assertEqual(key.stat().st_uid, os.geteuid())
                keys.append(key.read_bytes())
                e2b_key = key.parent / 'e2b.key'
                self.assertEqual(e2b_key.read_bytes(), b'')
                e2b_key.write_text('private-test-value')
                manifest = prefix / install.DEPLOYMENT
                encoded = manifest.read_text()
                deployment = json.loads(encoded)
                self.assertEqual(deployment['owner_uid'], os.geteuid())
                self.assertEqual(deployment['paths']['config'], str(config))
                self.assertIn(f'file:{e2b_key}', deployment['credential_refs'])
                self.assertNotIn('private-test-value', encoded)
                self.assertNotIn(keys[-1].hex(), encoded)
                subprocess.run([sys.executable, str(prefix / 'uninstall.py'), '--uninstall'], check=True,
                               env=dict(os.environ, HOME=str(root)))
                self.assertFalse(prefix.exists())
                self.assertFalse(config.parent.exists())
                for path in (link, completion):
                    if index == 0:
                        self.assertFalse(os.path.lexists(path))
                        path.parent.mkdir(parents=True, exist_ok=True)
                        path.write_text('user file')
                    else:
                        self.assertEqual(path.read_text(), 'user file')
            self.assertTrue(all(len(key) == 32 for key in keys))
            self.assertNotEqual(*keys)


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
            with self.assertRaisesRegex(ValueError, r"Unsupported deployment manifest \(integration_files\)"):
                install.read_deployment(prefix)

            deployment["integration_files"] = {}
            manifest.write_text(json.dumps(deployment))
            self.assertEqual(install.read_deployment(prefix), deployment)

    def test_replay_checks_write_and_remove_states_before_mutating(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            journal, retired = root / 'journal', root / 'journal.done'
            install.create_journal(journal)
            target, obsolete = root / 'config', root / 'obsolete'
            manifest = root / install.DEPLOYMENT
            staged = journal / 'config'
            staged.write_text('planned')
            obsolete.write_text('old')
            (journal / install.DEPLOYMENT).write_text('manifest')
            plan = {
                'mkdir': [], 'write': {str(target): staged.name}, 'remove': [str(obsolete)],
                'prune': [], 'deployment': str(manifest), 'temporary': '.write',
                'states': {
                    str(target): [None, install.file_state(staged)],
                    str(obsolete): [install.file_state(obsolete), None],
                    str(manifest): [None, install.file_state(journal / install.DEPLOYMENT)],
                },
            }
            install.write_json(journal / install.PLAN, plan)
            for path in (target, obsolete):
                path.write_text('other deployment')
                with self.assertRaisesRegex(ValueError, str(path)):
                    install.recover(journal, retired)
                self.assertEqual(path.read_text(), 'other deployment')
                self.assertFalse(manifest.exists())
                if path == target:
                    target.unlink()
                else:
                    self.assertFalse(target.exists())
                    obsolete.write_text('old')
            install.apply_plan(journal, plan)
            self.assertTrue(install.recover(journal, retired))
            self.assertEqual(target.read_text(), 'planned')
            self.assertFalse(obsolete.exists())

    def test_recovery_preserves_unmarked_directories(self):
        with tempfile.TemporaryDirectory() as temp:
            journal = Path(temp) / 'journal'
            retired = journal.with_suffix('.done')
            for path in (journal, retired):
                path.mkdir()
                sentinel = path / 'user-file'
                sentinel.write_text('user data')
                with self.assertRaisesRegex(ValueError, str(path)):
                    install.recover(journal, retired)
                self.assertEqual(sentinel.read_text(), 'user data')
                (path / install.JOURNAL_MARK).write_bytes(install.JOURNAL_VERSION)
                install.recover(journal, retired)
                self.assertFalse(path.exists())

    def test_config_directory_collision_does_not_start_installation(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            bundle = root / 'bundle'
            bundle.mkdir()
            config = root / 'settings/credentials'
            (bundle / install.DISTRIBUTION).write_text(json.dumps({
                'name': 'xg-go', 'python': list(sys.version_info[:2]),
                'platform': sys.platform, 'machine': os.uname().machine, 'files': {},
            }))
            with (
                patch.dict(os.environ, {'HOME': str(root)}),
                patch.object(install, '__file__', str(bundle / 'install.py')),
                patch.object(sys, 'argv', ['install.py', '--config', str(config)]),
                contextlib.redirect_stderr(io.StringIO()) as errors,
                self.assertRaises(SystemExit) as error,
            ):
                install.main()
            self.assertEqual(error.exception.code, 1)
            self.assertIn(str(config), errors.getvalue())
            self.assertEqual(list(root.iterdir()), [bundle])

    def test_ordinary_reinstall_preserves_data_left_by_uninstall(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, prefix = root / 'source', root / 'prefix'
            journal, retired = root / 'journal', root / 'journal.done'
            for directory in install.PACKAGE_DIRS['xg-server']:
                (source / directory).mkdir(parents=True)
            for entry in ('bin/xg-server', 'install.py', install.DISTRIBUTION):
                (source / entry).touch()
            distribution = {'name': 'xg-server', 'version': '0.1.0', 'commit': 'test'}
            with patch.object(os, 'setxattr', create=True, side_effect=OSError(errno.ENOTSUP, 'unsupported')):
                install.install(source, prefix, None, distribution, False, journal, retired, -1)
            user = prefix / 'share/user-file'
            user.write_text('user data')
            install.uninstall(prefix)
            install.install(source, prefix, None, distribution, False, journal, retired, -1)
            self.assertEqual(user.read_text(), 'user data')
            self.assertTrue((prefix / 'bin/xg-server').is_file())


if __name__ == '__main__':
    unittest.main()
