#!/usr/bin/env python3
"""Install, upgrade or remove a native xGovernor bundle."""
import sys

if __name__ == "__main__":
    sys.dont_write_bytecode = True

import os

DISTRIBUTION = "distribution.json"


def check_direct_install():
    import runpy

    directory = os.path.dirname(os.path.realpath(__file__))
    with open(os.path.join(directory, DISTRIBUTION), "rb") as manifest:
        bundle = json.load(manifest)
    if bundle["name"] == "xg-go":
        probe = "plugins/preflight.py"
        path = os.path.join(directory, probe)
        with open(path, "rb") as stream:
            if hashlib.sha256(stream.read()).hexdigest() != bundle["files"][probe]["sha256"]:
                sys.exit("error: preflight.py does not match the distribution manifest")
        runpy.run_path(path, run_name="__main__")


# The shell launcher checks before unpacking. Direct installs need the same
# checks before importing optional modules such as fcntl.
try:
    import hashlib
    import json

    if __name__ == "__main__" and os.path.basename(__file__) != "uninstall.py" and not (
        {"--uninstall", "--help", "-h"} & set(sys.argv[1:])
    ):
        check_direct_install()
except ImportError as error:
    sys.exit(f"error: {sys.executable} needs {error.name} for installation. Use a complete Python build.")
except (KeyError, TypeError, ValueError, OSError) as error:
    sys.exit(f"error: {error}")

import argparse
import errno
import fcntl
from pathlib import Path
import re
import runpy
import secrets
import shlex
import shutil
import signal
import stat
import subprocess
import tempfile
import time


DEPLOYMENT = "deployment.json"
PACKAGE_DIRS = {
    "xg-go": ("bin", "examples", "plugins", "share", "skills", "viewer", "wheelhouse"),
    "xg-server": ("bin", "share"),
}
PLAN = "plan.json"
JOURNAL_MARK = ".xgovernor-install"
JOURNAL_VERSION = b"1"
VIEWER_UNIT = "xg-go-viewer.service"
DEFAULT_CONFIG = Path(".config/xg-go/config.json")


def inventory(root):
    files = {}
    for path in sorted(root.rglob("*")):
        name = path.relative_to(root).as_posix()
        if name == DISTRIBUTION:
            continue
        if path.is_symlink():
            if not path.resolve(strict=True).is_relative_to(root):
                raise ValueError(f"Bundle link points outside the package: {name}")
            files[name] = {"link": os.readlink(path)}
        elif path.is_dir():
            files[name] = {"directory": True}
        elif path.is_file():
            with path.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            files[name] = {"sha256": digest, "executable": bool(path.stat().st_mode & 0o111)}
        else:
            raise ValueError(f"Unsupported bundle file: {name}")
    return files


def missing_dirs(paths):
    missing = set()
    for path in paths:
        for directory in (path, *path.parents):
            owned_path(directory, stat.S_ISDIR, check_owner=False)
            if directory.exists():
                break
            missing.add(directory)
    return sorted(missing, key=lambda path: (len(path.parts), path))


def remove_empty(path):
    try:
        path.rmdir()
    except FileNotFoundError:
        pass
    except OSError as error:
        if error.errno != errno.ENOTEMPTY:
            raise


def owned_path(path, kind, *, check_owner=True):
    if not path.is_absolute() or path != path.resolve():
        raise ValueError(f"Expected a canonical deployment path: {path}")
    try:
        metadata = path.lstat()
    except FileNotFoundError:
        return
    if (check_owner and metadata.st_uid != os.geteuid()) or not kind(metadata.st_mode):
        raise ValueError(f"Unexpected owner or file type: {path}")


def payload_path(prefix, entry):
    relative = Path(entry)
    if relative.is_absolute() or not relative.parts or ".." in relative.parts:
        raise ValueError(f"Invalid deployment entry: {entry}")
    return prefix / relative


def read_deployment(prefix):
    manifest = prefix / DEPLOYMENT
    owned_path(prefix, stat.S_ISDIR)
    owned_path(manifest, stat.S_ISREG)
    deployment = json.loads(manifest.read_bytes())
    paths = deployment["paths"]
    if deployment["owner_uid"] != os.geteuid() or Path(paths["prefix"]) != prefix:
        raise ValueError("Deployment manifest does not belong to this installation")
    required = ("files", "created_dirs")
    if deployment["name"] == "xg-go":
        required += ("integration_files",)
    for field in required:
        if field not in deployment or (field == "integration_files" and not isinstance(deployment[field], dict)):
            raise ValueError(
                f"Unsupported deployment manifest ({field}); use the original release or install into a new prefix."
            )
    return deployment


def command_link():
    path = os.environ.get("PATH", "").split(os.pathsep)
    local_bin = Path.home() / ".local/bin"
    for directory in (local_bin, Path.home() / "bin"):
        if str(directory) in path:
            return directory / "xg-go", True
    system_bin = Path("/usr/local/bin")
    if os.geteuid() == 0 and os.access(system_bin, os.W_OK):
        return system_bin / "xg-go", True
    return local_bin / "xg-go", False


def owned_integration_files(deployment):
    owned = set()
    for entry, state in deployment["integration_files"].items():
        try:
            if file_state(Path(entry)) == state:
                owned.add(entry)
        except ValueError:
            pass
    return owned


def stage_integration(staged, prefix, owned):
    data = Path(os.environ.get("XDG_DATA_HOME") or Path.home() / ".local/share")
    completion = data.resolve() / "bash-completion/completions/xg-go"
    link, _ = command_link()
    target = prefix / "bin/xg-go"
    writes = {}
    for path, source in ((completion, staged / "share/bash-completion/xg-go"),
                         (link, staged.parent / "command-link")):
        if path == target:
            continue
        if os.path.lexists(path) and str(path) not in owned:
            print(f"warning: Skipping existing file: {path}")
            continue
        if path == link:
            source.symlink_to(target)
        writes[str(path)] = str(source.relative_to(staged.parent))
    return writes


def external_files(deployment):
    paths = deployment["paths"]
    if deployment["name"] == "xg-server":
        return []
    prefix = Path(paths["prefix"])
    config = Path(paths["config"])
    credentials = Path(paths["credentials"])
    if credentials != config.parent / "credentials" or Path(paths["runs"]) != prefix / "runs":
        raise ValueError("Invalid xg-go deployment paths")
    files = [config]
    for reference in deployment["credential_refs"]:
        scheme, _, value = reference.partition(":")
        path = Path(value)
        if scheme != "file" or path.parent != credentials:
            raise ValueError("Invalid xg-go deployment credential reference")
        files.append(path)
    for path in files:
        owned_path(path, stat.S_ISREG)
    return files


def validate_file(path):
    owned_path(path.parent, stat.S_ISDIR, check_owner=False)
    if os.path.lexists(path):
        metadata = path.lstat()
        if metadata.st_uid != os.geteuid() or not (stat.S_ISREG(metadata.st_mode) or stat.S_ISLNK(metadata.st_mode)):
            raise ValueError(f"Unexpected deployment file: {path}")


def deployment_dirs(prefix, deployment):
    paths = deployment["paths"]
    allowed = {prefix, *prefix.parents}
    if deployment["name"] == "xg-go":
        config = Path(paths["config"])
        allowed.update((*config.parents, Path(paths["credentials"])))
        allowed.update(parent for entry in deployment["integration_files"] for parent in Path(entry).parents)
    directories = [Path(path) for path in deployment["created_dirs"]]
    for path in directories:
        if path in (Path("/"), Path.home()) or (path not in allowed and not path.is_relative_to(prefix)):
            raise ValueError(f"Invalid deployment directory: {path}")
        owned_path(path, stat.S_ISDIR)
    return directories


def viewer_address(unit):
    if not shutil.which("journalctl"):
        return "warning: Install journalctl to find the viewer address."
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        show = subprocess.run(
            ["systemctl", "--user", "show", "--property=InvocationID", "--value", unit],
            capture_output=True, text=True,
        )
        invocation = show.stdout.strip()
        if show.returncode == 0 and re.fullmatch(r"[0-9a-f]{32}", invocation) and invocation.strip("0"):
            journal = subprocess.run(
                ["journalctl", "--quiet", "--no-pager", "--output=cat", f"_SYSTEMD_INVOCATION_ID={invocation}"],
                capture_output=True, text=True,
            )
            if journal.returncode == 0 and (address := re.search(
                r"^http://127\.0\.0\.1:[0-9]+/$", journal.stdout, re.MULTILINE,
            )):
                return f"Replay viewer: {address[0]}"
        time.sleep(0.2)
    return f"Find the replay viewer address with journalctl --user-unit {unit}."


def viewer_flag(option):
    result = subprocess.run(["systemctl", "--user", option, VIEWER_UNIT], capture_output=True, text=True)
    if result.returncode not in (0, 1, 3, 4) or (
        result.returncode and subprocess.run(["systemctl", "--user", "show-environment"],
                                             capture_output=True).returncode
    ):
        raise ValueError(f"Cannot determine {VIEWER_UNIT} state ({option}): {result.stderr.strip()}")
    return result.returncode == 0


def viewer_service(prefix, config, *, remove=False, snapshot=None):
    args = [str(prefix / "bin/xg-go"), "--config", str(config), "view"]
    manual_args = ["xg-go"]
    if Path(config) != Path.home() / DEFAULT_CONFIG:
        manual_args.extend(("--config", str(config)))
    manual_args.append("view")
    manual = f"Start the viewer with: {shlex.join(manual_args)}"
    command = " ".join(json.dumps(arg.replace("%", "%%"), ensure_ascii=False)
                       for arg in (args[0], "--config", args[2].replace("$", "$$"), "view"))
    content = ("[Unit]\nDescription=xGovernor replay viewer\n"
               f"[Service]\nType=simple\nExecStart={command}\nStandardOutput=journal\n"
               "[Install]\nWantedBy=default.target\n")
    config_home = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config").absolute()
    unit = config_home / "systemd/user" / VIEWER_UNIT
    owned = not unit.is_symlink() and unit.is_file() and unit.read_text() == content
    if remove and not owned:
        return None
    ctl = ["systemctl", "--user"]

    def query(*options):
        return subprocess.run([*ctl, *options], capture_output=True, text=True)

    available = shutil.which("systemctl") and query("show-environment").returncode == 0
    link = unit.parent / "default.target.wants" / unit.name
    if not remove:
        if not available:
            return manual
        fragment = query("show", "--property=FragmentPath", "--value", unit.name).stdout.strip()
        if (os.path.lexists(unit) and not owned) or (fragment and Path(fragment) != unit):
            return f"warning: A different viewer service is already registered. {manual}"
    owned_path(unit, stat.S_ISREG)
    if snapshot is not None:
        snapshot["viewer"] = {
            "unit": str(unit), "link": str(link), "manager": bool(available),
            "enabled": bool(available and viewer_flag("is-enabled")),
            "active": bool(available and viewer_flag("is-active")),
        }
        return
    if remove:
        if available:
            subprocess.run([*ctl, "disable", "--now", unit.name], check=True, stdout=sys.stderr)
        if link.is_symlink() and link.resolve() == unit:
            link.unlink()
        unit.unlink()
        if available:
            subprocess.run([*ctl, "daemon-reload"], check=True, stdout=sys.stderr)
        return None
    if not owned:
        unit.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=unit.parent) as staged:
            staged.write(content.encode())
            staged.flush()
            os.link(staged.name, unit)
    subprocess.run([*ctl, "enable", "--now", unit.name], check=True, stdout=sys.stderr)
    return viewer_address(unit.name)


def uninstall(prefix):
    deployment = read_deployment(prefix)
    directories = deployment_dirs(prefix, deployment)
    files = [payload_path(prefix, entry) for entry in deployment["files"] if entry != DEPLOYMENT]
    files += external_files(deployment)
    if deployment["name"] == "xg-go":
        files += list(map(Path, owned_integration_files(deployment)))
    for path in files:
        validate_file(path)
    if deployment["name"] == "xg-go":
        sys.dont_write_bytecode = True
        sys.path.insert(0, str(Path(__file__).resolve().parent / "plugins"))
        from install_support import uninstall_plugins

        uninstall_plugins(prefix)
        viewer_service(prefix, deployment["paths"]["config"], remove=True)
    for path in files:
        path.unlink(missing_ok=True)
    (prefix / DEPLOYMENT).unlink()
    for directory in sorted(directories, key=lambda path: len(path.parts), reverse=True):
        remove_empty(directory)
    print(f"Uninstalled {deployment['name']} from {prefix}")


def install_payload(source, prefix, destination, name, lock):
    for directory in PACKAGE_DIRS[name]:
        shutil.copytree(source / directory, prefix / directory, symlinks=True)
    shutil.copy2(source / DISTRIBUTION, prefix / DISTRIBUTION)
    shutil.copy2(source / "install.py", prefix / "uninstall.py")
    if name == "xg-server":
        return

    subprocess.run([sys.executable, "-m", "venv", str(prefix / "python")], check=True, pass_fds=(lock,))
    python = prefix / "python/bin/python3"
    wheels = sorted((prefix / "wheelhouse").glob("*.whl"))
    pip = [str(python), "-m", "pip", "--isolated", "--disable-pip-version-check"]
    env = dict(os.environ, PIP_CONFIG_FILE=os.devnull)
    subprocess.run([*pip, "install", "--no-index", "--no-deps", *map(str, wheels)], env=env, check=True, pass_fds=(lock,))
    subprocess.run([*pip, "check"], env=env, check=True, pass_fds=(lock,))
    relocate_venv(prefix / "python", destination / "python")
    algorithm = prefix / "algorithms/mcts"
    algorithm.mkdir(parents=True, exist_ok=True)
    (algorithm / "__main__.py").write_text("from xgovernor_mcts.bridge.managed import main\nmain()\n")
    launcher = prefix / "bin/xg-go"
    launcher.rename(prefix / "bin/xg-go-native")
    launcher.write_text(
        '#!/bin/sh\nlauncher=$(readlink -f -- "$0") || exit 1\nbin=${launcher%/*}\n'
        'export PATH="$bin/../python/bin:$PATH"\nexec "$bin/xg-go-native" "$@"\n'
    )
    launcher.chmod(0o755)


def relocate_venv(staged, destination):
    old = os.fsencode(staged)
    new = os.fsencode(destination)
    interpreter = shlex.quote(str(destination / "bin/python3")).encode()
    trampoline = b"#!/bin/sh\n'''exec' " + interpreter + b" \"$0\" \"$@\"\n' '''\n"
    for path in [staged / "pyvenv.cfg", *(staged / "bin").iterdir()]:
        if path.is_symlink() or not path.is_file():
            continue
        contents = path.read_bytes()
        if contents.startswith(b"#!" + old + b"/"):
            contents = trampoline + contents.split(b"\n", 1)[1]
        elif contents.startswith(b"#!/bin/sh\n'''exec' ") and old in contents.splitlines()[1]:
            contents = trampoline + contents.split(b"\n", 3)[3]
        else:
            contents = contents.replace(old, new)
        path.write_bytes(contents)


def configure_go(source, prefix, config, journal):
    credentials = config.parent / "credentials"
    if os.path.lexists(config) or os.path.lexists(credentials):
        raise ValueError("Configuration and credentials directory must be new paths")
    runs = prefix / "runs"
    configuration = json.loads((source / "examples/config.json").read_bytes())
    configuration.update(runs_dir=str(runs), algorithms_dir=str(prefix / "algorithms"),
                         python_executable=str(prefix / "python/bin/python3"), package_directory=str(prefix))
    approval_key = credentials / "workspace-approval.key"
    configuration["workspace_approval_key_ref"] = f"file:{approval_key}"
    settings = (backend["e2b"] for backend in configuration["backends"] if "e2b" in backend)
    keys = {approval_key: secrets.token_bytes(32)}
    for item in settings:
        path = credentials / Path(item["credential_ref"].removeprefix("file:")).name
        if path in keys:
            raise ValueError(f"Duplicate credential filename: {path.name}")
        keys[path] = b""
        item["credential_ref"] = f"file:{path}"

    files = {}
    for index, (path, contents) in enumerate([*keys.items(), (config, json.dumps(configuration, indent=2).encode() + b"\n")]):
        staged = journal / f"external-{index}"
        with os.fdopen(os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
            stream.write(contents)
        files[str(path)] = staged.name
    paths = dict(config=str(config), credentials=str(credentials), runs=str(runs))
    return paths, [f"file:{path}" for path in keys], files


def write_json(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2) + "\n")
    temporary.chmod(0o600)
    temporary.replace(path)


def journal_paths():
    # One command may cover both bundles. Recovery uses the same scope as the home lock.
    journal = Path.home() / ".xg-install-transaction"
    return journal, journal.with_suffix(".done")


def create_journal(journal):
    staging = Path(tempfile.mkdtemp(prefix=journal.name + ".", dir=journal.parent))
    try:
        (staging / JOURNAL_MARK).write_bytes(JOURNAL_VERSION)
        if os.path.lexists(journal):
            raise FileExistsError(f"Installation recovery path already exists: {journal}")
        staging.rename(journal)
    finally:
        (staging / JOURNAL_MARK).unlink(missing_ok=True)
        remove_empty(staging)


def check_journal(path):
    owned_path(path, stat.S_ISDIR)
    marker = path / JOURNAL_MARK
    if path.exists() and (marker.is_symlink() or not marker.is_file() or marker.read_bytes() != JOURNAL_VERSION):
        raise ValueError(f"Unmarked installation recovery directory: {path}")


def file_state(path):
    validate_file(path)
    if path.is_symlink():
        return {"link": os.readlink(path)}
    if not path.exists():
        return None
    with path.open("rb") as stream:
        return {"sha256": hashlib.file_digest(stream, "sha256").hexdigest(),
                "mode": stat.S_IMODE(os.fstat(stream.fileno()).st_mode)}


def check_file_state(path, expected):
    if file_state(path) not in expected:
        raise ValueError(f"Installation target changed since planning: {path}")


def check_targets(files, directories):
    required = {parent for path in (*files, *directories) for parent in path.parents}
    overlap = files & (directories | required)
    if overlap:
        raise ValueError(f"Installation target is both a file and a directory: {min(overlap)}")


def retire(journal, retired):
    check_journal(journal)
    if os.path.lexists(retired):
        raise FileExistsError(f"Installation retirement path already exists: {retired}")
    journal.rename(retired)
    # The rename commits the operation. Retry cleanup at the next invocation.
    try:
        clean_retired(retired)
    except (OSError, KeyboardInterrupt):
        print(f"warning: Could not remove {retired}.", file=sys.stderr)


def clean_retired(retired):
    for path in (entry for entry in retired.iterdir() if entry.name != JOURNAL_MARK):
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path)
        else:
            path.unlink()
    with tempfile.TemporaryDirectory(dir=retired.parent) as scratch:
        retired.rename(Path(scratch) / "retired")


def apply_plan(journal, plan):
    states = plan["states"]
    for destination, expected in states.items():
        check_file_state(Path(destination), expected)
    for directory in plan["mkdir"]:
        path = Path(directory)
        owned_path(path, stat.S_ISDIR)
        path.mkdir(mode=0o700, exist_ok=True)
    for destination, name in plan["write"].items():
        path = Path(destination)
        staged = journal / name
        if file_state(staged) != states[destination][1]:
            raise ValueError(f"Staged installation file changed: {staged}")
        check_file_state(path, states[destination])
        replace_file(staged, path, plan["temporary"])
    for entry in plan["remove"]:
        path = Path(entry)
        check_file_state(path, states[entry])
        path.unlink(missing_ok=True)
    for directory in plan["prune"]:
        remove_empty(Path(directory))
    # Publish the deployment manifest only after all payload operations have finished.
    destination = Path(plan["deployment"])
    if file_state(journal / DEPLOYMENT) != states[str(destination)][1]:
        raise ValueError(f"Staged installation file changed: {journal / DEPLOYMENT}")
    check_file_state(destination, states[str(destination)])
    replace_file(journal / DEPLOYMENT, destination, plan["temporary"])


def replace_file(staged, path, temporary_name):
    temporary = path.parent / temporary_name
    temporary.unlink(missing_ok=True)
    if staged.is_symlink():
        temporary.symlink_to(os.readlink(staged))
    else:
        os.close(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
        shutil.copy2(staged, temporary)
    temporary.replace(path)


def backup(journal, plans, undo):
    paths = undo["files"]
    viewer = undo.get("viewer")
    if viewer:
        paths.update(dict.fromkeys((viewer["unit"], viewer["link"])))
        wants = Path(viewer["link"]).parent
        undo["mkdir"].extend(map(str, missing_dirs([wants])))
        if wants.exists():
            undo["pruned"][str(wants)] = stat.S_IMODE(wants.stat().st_mode)
    for plan in plans.values():
        paths.update(dict.fromkeys(plan["states"]))
        undo["mkdir"].extend(plan["mkdir"])
        for directory in reversed(plan["prune"]):
            if Path(directory).exists():
                undo["pruned"][directory] = stat.S_IMODE(Path(directory).stat().st_mode)
    for index, entry in enumerate(paths):
        path = Path(entry)
        if path.is_relative_to(journal) or path.is_relative_to(journal.with_suffix(".done")):
            raise ValueError(f"Installation target overlaps the recovery directory: {path}")
        state = file_state(path)
        if state is not None:
            copy = journal / str(index)
            shutil.copy2(path, copy, follow_symlinks=False)
            check_file_state(copy, [state])
            paths[entry] = [copy.name, state]
    write_json(journal / PLAN, undo)


def restore_plugins(journal, undo):
    records = journal / "plugins.json"
    if not records.exists():
        return
    # Reuse the plugin installer's pending manifest even after setup has exited.
    helper = journal / "install_support.py"
    owned_path(helper, stat.S_ISREG)
    check_file_state(helper, [undo["plugin_helper"]])
    support = runpy.run_path(str(helper))
    for root, pending, final, modes, directories in reversed(json.loads(records.read_bytes())):
        state = json.loads(pending)
        manifest = Path(root) / support["STATE"]
        previous = state.get("previous_manifest")
        current = support["read"](manifest)
        if current not in (previous.encode() if previous is not None else None, pending.encode(), final.encode()):
            raise ValueError(f"Plugin manifest changed: {manifest}")
        # Construction handles a partially published registration. A finished
        # registration uses the same pending record saved before publication.
        plugin = support["Installation"](Path(root), state["platform"], (), uninstall=False,
                                         dynamic=lambda path: str(path) in state["objects"])
        if current == final.encode():
            plugin.state, plugin.owned_paths = plugin._manifest(pending.encode())
            plugin._restore_pending()
        for path, mode in modes.items():
            Path(path).chmod(mode)
        for path in reversed(directories):
            remove_empty(Path(path))
    records.unlink()


def restore(journal, undo):
    restore_plugins(journal, undo)
    viewer = undo.get("viewer")
    manager = viewer and viewer["manager"] and (journal / "viewer").exists()
    ctl = ["systemctl", "--user"]
    if manager and not viewer["active"] and viewer_flag("is-active"):
        subprocess.run([*ctl, "stop", VIEWER_UNIT], check=True)
    for directory, mode in undo["pruned"].items():
        path = Path(directory)
        if not path.exists():
            path.mkdir(mode=mode)
            path.chmod(mode)
    for entry, saved in undo["files"].items():
        path = Path(entry)
        current = file_state(path)
        (path.parent / undo["temporary"]).unlink(missing_ok=True)
        if saved is None:
            path.unlink(missing_ok=True)
        elif current != saved[1]:
            staged = journal / saved[0]
            if file_state(staged) != saved[1]:
                raise ValueError(f"Damaged backup for {entry}")
            replace_file(staged, path, undo["temporary"])
    for directory in sorted(set(undo["mkdir"]), key=lambda p: len(Path(p).parts), reverse=True):
        remove_empty(Path(directory))
    if manager:
        subprocess.run([*ctl, "daemon-reload"], check=True)
        if viewer_flag("is-enabled") != viewer["enabled"]:
            subprocess.run([*ctl, "enable" if viewer["enabled"] else "disable", VIEWER_UNIT], check=True)
        if viewer["active"]:
            subprocess.run([*ctl, "start", VIEWER_UNIT], check=True)


def recover(journal, retired, *, aborting=False):
    # Defer cancellation during startup recovery. On failure we are already exiting.
    previous = signal.pthread_sigmask(signal.SIG_BLOCK, (signal.SIGHUP, signal.SIGINT, signal.SIGTERM))
    try:
        return recover_locked(journal, retired)
    finally:
        try:
            signal.pthread_sigmask(signal.SIG_SETMASK, previous)
        except KeyboardInterrupt:
            if not aborting:
                raise


def recover_locked(journal, retired):
    for path in (journal, retired):
        check_journal(path)
    if retired.exists():
        clean_retired(retired)
    if journal.exists():
        try:
            owned_path(journal / PLAN, stat.S_ISREG)
            restored = (journal / PLAN).is_file()
            if restored:
                restore(journal, json.loads((journal / PLAN).read_bytes()))
            retire(journal, retired)
            return restored
        except BaseException as error:
            raise ValueError(f"Rollback incomplete. Backup: {journal}. Could not restore: {error}") from error


def check_configuration(source, prefix, config):
    result = subprocess.run(
        [source / "bin/xg-go", "--config", config, "algorithms"],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
    )
    if result.returncode:
        detail = result.stderr.strip() or f"Could not check xg-go configuration: {config}"
        if detail.startswith(f"{config} is not valid for this version: "):
            uninstall = shlex.join(["python3", str(prefix / "uninstall.py"), "--uninstall"])
            detail += (
                "\nRemove the field, or reinstall to reset the configuration:"
                f"\n  {uninstall}\n  then run the install command again"
                "\nReinstalling resets saved settings and credentials. Run xg-go setup afterwards."
            )
        raise ValueError(detail)


def stage(source, prefix, config, distribution, deployment, journal, lock):
    name = distribution["name"]
    upgrade = deployment is not None
    if upgrade:
        old_dirs = deployment_dirs(prefix, deployment)
        old_files = set(deployment["files"])
    else:
        if os.path.lexists(prefix / DEPLOYMENT):
            raise ValueError(f"Unowned deployment manifest: {prefix / DEPLOYMENT}")
        deployment = {"name": name, "owner_uid": os.geteuid(),
                      "paths": {"prefix": str(prefix)}, "credential_refs": []}
        old_dirs = []
        old_files = set()

    owned = owned_integration_files(deployment) if upgrade and name == "xg-go" else set()
    journal.mkdir()
    staged = journal / "payload"
    staged.mkdir()
    install_payload(source, staged, prefix, name, lock)
    external = {}
    directories = {prefix}
    if name == "xg-go" and not upgrade:
        paths, references, external = configure_go(source, prefix, config, journal)
        deployment["paths"].update(paths)
        deployment["credential_refs"] = references
        directories.update((prefix / "runs", config.parent, Path(paths["credentials"])))

    writes = {}
    for path in sorted(staged.rglob("*")):
        relative = path.relative_to(staged)
        destination = prefix / relative
        if path.is_dir() and not path.is_symlink():
            directories.add(destination)
        else:
            validate_file(destination)
            if os.path.lexists(destination) and relative.as_posix() not in old_files:
                raise ValueError(f"Bundle file would replace an unowned file: {destination}")
            writes[str(destination)] = str(path.relative_to(journal))

    if name == "xg-go":
        integration = stage_integration(staged, prefix, owned)
        deployment["integration_files"] = {
            path: file_state(journal / source) for path, source in integration.items()
        }
        external.update(integration)
        directories.update(Path(path).parent for path in integration)

    destination = prefix / DEPLOYMENT
    sources = {**writes, **external, str(destination): DEPLOYMENT}
    check_targets({Path(path) for path in sources}, directories)
    append_dirs = missing_dirs(directories)
    created = set(old_dirs) | set(append_dirs)
    keep = {ancestor for path in directories for ancestor in (path, *path.parents)}
    keep.add(prefix / "runs")
    if name == "xg-go":
        external_dirs = (Path(deployment["paths"]["credentials"]), *Path(deployment["paths"]["config"]).parents)
        keep.update(external_dirs)
    prune = sorted(created - keep, key=lambda path: (len(path.parts), path), reverse=True)
    files = [Path(path).relative_to(prefix).as_posix() for path in writes]
    files.append(DEPLOYMENT)
    deployment.update(version=distribution["version"], commit=distribution["commit"], files=files,
                      created_dirs=[str(path) for path in sorted(created & keep)])
    obsolete = [payload_path(prefix, entry) for entry in sorted(old_files - set(files))]
    obsolete.extend(Path(path) for path in sorted(owned - external.keys()))
    check_targets(set(obsolete) | {Path(path) for path in sources}, directories | set(prune))
    write_json(journal / DEPLOYMENT, deployment)
    states = {path: [file_state(Path(path)), file_state(journal / staged_file)]
              for path, staged_file in sources.items()}
    states.update({str(path): [file_state(path), None] for path in obsolete})
    return {
        "states": states,
        "mkdir": list(map(str, append_dirs)),
        "write": {**writes, **external},
        "remove": list(map(str, obsolete)),
        "prune": list(map(str, prune)),
        "deployment": str(destination),
    }


def configuration_path(config, prefix):
    config = config.expanduser().absolute()
    owned_path(config, stat.S_ISREG)
    check_targets({config}, {prefix, config.parent / "credentials"})
    if config.is_relative_to(prefix) or prefix.is_relative_to(
        config.parent / "credentials"
    ):
        raise ValueError(
            "Configuration and credentials must be outside the installation prefix"
        )
    return config


class PluginRecoveryError(ValueError):
    pass


def run_setup(prefix, config, version, existing, release, lock, journal):
    log, agent, _ = release
    command = [prefix / "python/bin/python3", "-IB", prefix / "plugins/setup.py", config,
               "--install-version", version, "--log", log]
    if existing:
        command.append("--upgrade")
    if agent != "default":
        command.extend(["--agent", agent])
    with subprocess.Popen(command, pass_fds=(lock,), stdout=3) as process:
        try:
            status = process.wait()
        except KeyboardInterrupt:
            process.terminate()
            process.wait()
            raise
    if status:
        errors = [line.removeprefix("Setup error: ") for line in Path(log).read_text(errors="replace").splitlines()
                  if line.startswith("Setup error: ")]
        detail = errors[-1] if errors else "Could not set up the agent"
        if status == 3:
            raise PluginRecoveryError(
                f"{detail}. Rollback incomplete. Backup: {journal}. "
                "Resolve the plugin error before restoring the viewer, configuration and packages."
            )
        raise ValueError(detail)


def main(*, release=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", type=Path)
    parser.add_argument("--config", type=Path, help="xg-go configuration path")
    parser.add_argument("--no-viewer", action="store_true", help="disable the xg-go replay viewer user service")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--upgrade", action="store_true", help="replace the package and keep deployment state")
    action.add_argument("--uninstall", action="store_true")
    args = parser.parse_args()
    if sys.version_info < (3, 11):
        parser.error("Python 3.11+ is required")
    source = Path(__file__).resolve().parent
    upgrade_existing = release is not None
    journal, retired = journal_paths()
    plans = {}

    def prepare(source):
        bundled = Path(__file__).name != "uninstall.py"
        if not bundled and not args.uninstall:
            command = shlex.join(["python3", str(source / "uninstall.py"), "--uninstall"])
            parser.error(
                f"To uninstall, run {command}. To upgrade, run "
                "python3 install.py --upgrade from the extracted new bundle."
            )
        if args.uninstall and args.config is not None:
            parser.error("--uninstall reads paths from the deployment manifest")
        distribution = json.loads((source / DISTRIBUTION).read_bytes()) if bundled and not args.uninstall else None
        name = distribution["name"] if distribution else None
        if args.uninstall and bundled and args.prefix is None:
            name = json.loads((source / DISTRIBUTION).read_bytes())["name"]
        default = Path.home() / ".local/share" / name if name is not None else source
        prefix = (args.prefix or default).expanduser().absolute()
        config = args.config
        owned_path(prefix, stat.S_ISDIR)
        if args.uninstall:
            uninstall(prefix)
        else:
            if name not in PACKAGE_DIRS:
                parser.error("Unsupported bundle")
            if source.is_relative_to(prefix) or prefix.is_relative_to(source) or prefix == Path.home():
                parser.error("Installation prefix must be a dedicated directory separate from the bundle")
            if "platform" not in distribution:
                parser.error("Unsupported release manifest (platform); use a bundle from the current release.")
            if distribution["machine"] != os.uname().machine or distribution["platform"] != sys.platform:
                parser.error("Bundle OS or architecture does not match this host")
            if name == "xg-go" and distribution["python"] != list(sys.version_info[:2]):
                parser.error("Bundle requires the same Python major/minor version used to build its wheels")
            if distribution["files"] != inventory(source):
                parser.error("Bundle contents do not match the distribution manifest")
            if name == "xg-server" and config is not None:
                parser.error("--config is only supported by xg-go")
            if config is not None:
                config = configuration_path(config, prefix)
            upgrade = args.upgrade
            deployment = (
                read_deployment(prefix)
                if upgrade or (prefix / DEPLOYMENT).is_file()
                else None
            )
            if deployment is not None:
                if deployment["name"] != name:
                    raise ValueError(f"Expected a {name} installation")
                if upgrade or upgrade_existing:
                    if config is not None and str(config) != deployment["paths"]["config"]:
                        raise ValueError("Use the existing configuration path for upgrades")
                    external_files(deployment)
                    config = deployment["paths"].get("config")
                    if name == "xg-go":
                        check_configuration(source, prefix, config)
                different_commit = deployment["commit"] != distribution["commit"]
                missing_files = any(
                    not os.path.lexists(payload_path(prefix, path))
                    for path in deployment["files"]
                )
                if upgrade_existing:
                    upgrade = different_commit or missing_files
                    if name == "xg-go":
                        old, new = deployment["version"], distribution["version"]
                        if old == new:
                            old = f"{old} ({str(deployment['commit'])[:7]})"
                            new = f"{new} ({str(distribution['commit'])[:7]})"
                        print(f"xg-go upgrade versions: {old} -> {new}", flush=True)
            if name == "xg-go" and config is None and not upgrade:
                config = configuration_path(
                    Path.home() / DEFAULT_CONFIG, prefix
                )
            if deployment is not None and not upgrade:
                command = shlex.join(
                    [
                        "python3",
                        str(source / "install.py"),
                        "--upgrade",
                        "--prefix",
                        str(prefix),
                    ]
                )
                if (deployment["commit"], deployment["paths"].get("config")) != (
                    distribution["commit"],
                    str(config) if config is not None else None,
                ):
                    raise ValueError(f"A different deployment exists; run {command}")
                if missing_files:
                    raise ValueError(
                        f"The deployment has missing files; run {command} to reinstall"
                    )
                config = deployment["paths"].get("config")
            else:
                plans[name] = stage(source, prefix, config, distribution, deployment, journal / name, descriptor)
            return name, prefix, config, distribution, deployment is not None

    # The release launcher forwards terminal interrupts as SIGTERM.
    for sig in (signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, signal.SIG_IGN if release is not None else signal.default_int_handler)
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    descriptor = os.open(Path.home(), os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        recover(journal, retired)
        if args.uninstall:
            prepare(source)
            return
        create_journal(journal)
        try:
            packages = [prepare(source)]
            if release and release[2]:
                packages.append(prepare(source.parent / "xg-server"))
            name, prefix, config, distribution, existing = packages[0]
            undo = {"files": {}, "mkdir": [], "pruned": {}, "temporary": f".xg-install-{secrets.token_hex(16)}"}
            viewer = None
            if name == "xg-go":
                undo["files"][str(config)] = None
                viewer = viewer_service(prefix, config, remove=args.no_viewer, snapshot=undo)
                if release:
                    helper = Path(shutil.copy2(source / "plugins/install_support.py", journal))
                    undo["plugin_helper"] = file_state(helper)
            backup(journal, plans, undo)
            for package, plan in plans.items():
                plan["temporary"] = undo["temporary"]
                apply_plan(journal / package, plan)
            if release and not existing:
                check_configuration(source, prefix, config)
            if "viewer" in undo:
                (journal / "viewer").touch()
                viewer = viewer_service(prefix, config, remove=args.no_viewer)
            if release:
                run_setup(prefix, config, distribution["version"], existing, release, descriptor, journal)
            retire(journal, retired)
        except PluginRecoveryError:
            raise
        except BaseException:
            if recover(journal, retired, aborting=True):
                print("Installation changes rolled back.", file=sys.stderr)
            elif release:
                print("No installation changes.", file=sys.stderr)
            raise
    except KeyboardInterrupt:
        parser.exit(1, "error: Installer interrupted.\n")
    except (KeyError, TypeError, ValueError, OSError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"error: {error}\n")
    finally:
        os.close(descriptor)
    for package in packages:
        report(*package, upgrade_existing, viewer if package[0] == "xg-go" else None)


def report(name, prefix, config, distribution, existing, upgrade_existing, viewer):
    if not upgrade_existing or name == "xg-server":
        if upgrade_existing and existing:
            print(f"Upgraded {name} {distribution['version']} in {prefix}")
        else:
            print(f"Installed {name} {distribution['version']} into {prefix}")
    if config is not None:
        print(f"Configuration: {config}")
    if name == "xg-go":
        link, on_path = command_link()
        if not on_path:
            print(f"To use xg-go, add {link.parent} to PATH.")
    else:
        print('Add to your shell: export PATH=' + shlex.quote(str(prefix / "bin")) + ':"$PATH"')
    if viewer:
        print(viewer)
    if name == "xg-go" and not upgrade_existing:
        try:
            subprocess.run([prefix / "bin/xg-go", "--config", config, "check"], check=True)
        except (OSError, subprocess.CalledProcessError, KeyboardInterrupt):
            print("warning: Installation complete. Review the environment with xg-go check.", file=sys.stderr)


if __name__ == "__main__":
    main()
