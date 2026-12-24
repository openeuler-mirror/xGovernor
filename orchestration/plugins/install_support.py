"""Ownership and file replacement for local xg-go plugin registrations."""

import argparse
import base64
from contextlib import ExitStack, contextmanager
import errno
import fcntl
from functools import wraps
import hashlib
import json
import os
import re
import runpy
from pathlib import Path
import secrets
import stat

STATE = ".xg-go-install.json"
PLUGIN_TARGETS = ("opencode", "xiaoo", "dsh")
APPENDED_COMMAND = "Command text is appended at the end of this message."


def json_bytes(value) -> bytes:
    return (json.dumps(value, indent=2) + "\n").encode("utf-8")


def launch_command() -> str:
    """Return the bundled xg-go path so agent daemons with an older PATH can start it."""
    bundled = Path(__file__).resolve().parent.parent / "bin" / "xg-go"
    return str(bundled) if bundled.is_file() and os.access(bundled, os.X_OK) else "xg-go"


def home_dir(env=os.environ):
    home = Path(env.get("HOME", ""))
    return (home if home.is_absolute() else Path.home()).resolve()


def entry_path(path):
    """Resolve static ancestors at the entry boundary, leaving the leaf for O_NOFOLLOW."""
    path = path.expanduser().absolute()
    return path.resolve() if path.name == ".." else path.parent.resolve() / path.name


def launch_args(config: Path | None) -> list[str]:
    path = config if config is not None else home_dir() / ".config/xg-go/config.json"
    path = entry_path(path)
    if path.is_symlink():
        raise ValueError(f"Refusing symlink: {path}")
    return ["--config", str(path), "mcp"]


def _xdg_root(env, name, fallback):
    root = Path(env.get(name, ""))
    return (root if root.is_absolute() else home_dir(env) / fallback).resolve()


def config_home(env=os.environ):
    return _xdg_root(env, "XDG_CONFIG_HOME", ".config")


def data_home(env=os.environ):
    return _xdg_root(env, "XDG_DATA_HOME", ".local/share")


def account_lock_path(env=os.environ):
    return data_home(env) / "xg-go/opencode/auth.lock"


def host_root(target):
    if target == "opencode":
        return config_home() / "opencode"
    if target == "xiaoo":
        return entry_path(home_dir() / ".config/xiaoo")
    if target == "dsh":
        return entry_path(Path(os.environ.get("DSH_HOME", home_dir() / ".dsh")))
    raise ValueError(f"Unknown plugin: {target}")


def lock_marker(prefix, info, directory=None):
    return json_bytes({"xg-go": str(prefix), "lock": [info.st_dev, info.st_ino],
                       "created_directory": [directory.st_dev, directory.st_ino] if directory else None})


@contextmanager
def directory_fd(path, *, create=False, durable=False):
    """Walk from the filesystem root without following any directory links."""
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError(f"Expected an absolute path without '..': {path}")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(path.anchor, flags)
    try:
        for part in path.parts[1:]:
            try:
                child = os.open(part, flags, dir_fd=fd)
            except FileNotFoundError:
                if not create:
                    raise
                try:
                    os.mkdir(part, dir_fd=fd)
                    if durable:
                        os.fsync(fd)
                except FileExistsError:
                    pass
                child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def remove_empty(path, expected=None):
    try:
        with directory_fd(path.parent) as parent:
            info = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                    or expected is not None and not os.path.samestat(info, expected)):
                raise ValueError(f"Directory changed: {path}")
            os.rmdir(path.name, dir_fd=parent)
    except OSError as error:
        if error.errno not in (errno.ENOENT, errno.ENOTEMPTY, errno.EEXIST):
            raise


def _read_at(parent, path):
    try:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError(f"Expected regular file: {path}")
        return stream.read()


def read(path: Path) -> bytes | None:
    try:
        with directory_fd(path.parent) as parent:
            return _read_at(parent, path)
    except FileNotFoundError:
        return None


def clean_temporaries(directory):
    # Only the random staging names reserved by _replace, never the manifest.
    try:
        with directory_fd(directory) as parent:
            for name in os.listdir(parent):
                if re.fullmatch(r"\.xg-go-install-[0-9a-f]{32}\.tmp", name):
                    info = os.stat(name, dir_fd=parent, follow_symlinks=False)
                    if stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and info.st_nlink == 1:
                        os.unlink(name, dir_fd=parent)
    except FileNotFoundError:
        pass


class FileConflict(ValueError):
    pass


def _replace(path: Path, data: bytes | None, *, expected, durable=False) -> None:
    with directory_fd(path.parent, create=data is not None, durable=durable) as parent:
        temporary = None
        try:
            if data is not None:
                name = f".xg-go-install-{secrets.token_hex(16)}.tmp"
                fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=parent)
                temporary = name
                with os.fdopen(fd, "wb") as stream:
                    if expected is not None:
                        try:
                            mode = os.stat(path.name, dir_fd=parent, follow_symlinks=False).st_mode
                        except FileNotFoundError as error:
                            raise FileConflict(f"File removed concurrently: {path}") from error
                        os.fchmod(fd, stat.S_IMODE(mode))
                    stream.write(data)
                    if durable:
                        stream.flush()
                        os.fsync(fd)
            if _read_at(parent, path) != expected:
                raise FileConflict(f"Concurrent edit, preserving {path}. Retry after reviewing the changes.")
            if data is None:
                os.unlink(path.name, dir_fd=parent)
            else:
                os.replace(temporary, path.name, src_dir_fd=parent, dst_dir_fd=parent)
                temporary = None
            if durable:
                os.fsync(parent)
        finally:
            if temporary is not None:
                os.unlink(temporary, dir_fd=parent)


@contextmanager
def home_lock():
    # xiaoO command and skill paths are shared even across --config-dir roots.
    with directory_fd(home_dir()) as fd:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield fd


class HostLocks(ExitStack):
    def __init__(self):
        super().__init__()
        home = home_dir().stat()
        self.roots = {(home.st_dev, home.st_ino)}

    def acquire(self, root, uninstall):
        try:
            fd = self.enter_context(directory_fd(root, create=not uninstall, durable=True))
        except FileNotFoundError:
            return False
        info = os.fstat(fd)
        identity = (info.st_dev, info.st_ino)
        if identity not in self.roots:
            fcntl.flock(fd, fcntl.LOCK_EX)
            self.roots.add(identity)
        return True


def serialized(target):
    def decorate(install):
        @wraps(install)
        def locked(config_dir=None, **kwargs):
            root = entry_path(config_dir) if config_dir is not None else host_root(target)
            with HostLocks() as local:
                rollback = kwargs.get("rollback")
                if rollback is None:
                    local.enter_context(home_lock())
                # Custom roots can be shared by installers with different HOME values.
                locks = rollback.locks if rollback is not None else local
                if locks.acquire(root, kwargs.get("uninstall", False)):
                    return install(root, **kwargs)
        return locked
    return decorate


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class PluginRollbackError(ValueError):
    pass


@contextmanager
def plugin_changes(*, home_locked=False):
    """Keep undo actions until the whole operation has succeeded."""
    with HostLocks() as locks:
        if not home_locked:
            locks.enter_context(home_lock())
        rollback = ExitStack()
        rollback.locks = locks
        try:
            yield rollback
        except BaseException as failure:
            try:
                rollback.close()
            except BaseException as error:
                raise PluginRollbackError(f"{failure}. Plugin rollback failed: {error}") from error
            raise


def install_plugin(target, **options):
    if target not in PLUGIN_TARGETS:
        raise ValueError(f"Unknown plugin: {target}")
    path = Path(__file__).resolve().parent / target / "install.py"
    runpy.run_path(str(path))["install"](**options)


def uninstall_plugins(prefix, *, home_locked=False):
    with plugin_changes(home_locked=home_locked) as rollback:
        for target in PLUGIN_TARGETS:
            install_plugin(target, uninstall=True, executable=prefix / "bin/xg-go", rollback=rollback)


class Installation:
    def __init__(self, root: Path, platform: str, paths, *, uninstall: bool, rollback=None, dynamic=lambda _: False):
        self.rollback = rollback
        self.dynamic = dynamic
        self.uninstall = uninstall
        self.platform = platform
        self.state_path = root / STATE
        self.paths = tuple(paths)
        for directory in {root, *(path.parent for path in self.paths)}:
            clean_temporaries(directory)
        self.original_state = read(self.state_path)
        self.originals = {}
        self.new_directories = {}
        self.state, self.owned_paths = self._manifest(self.original_state)
        if self.state is not None and "pending" in self.state:
            self.original_state = self._restore_pending()
            self.state, self.owned_paths = self._manifest(self.original_state)

    def _manifest(self, data):
        if data is None:
            return None, self.paths
        try:
            state = json.loads(data)
        except (UnicodeError, ValueError):
            state = None
        if (isinstance(state, dict) and state.get("platform") == self.platform
                and isinstance(state.get("objects"), dict)
                and isinstance(state.get("created_dirs", []), list)
                and all(isinstance(path, str) for path in state.get("created_dirs", []))
                and all(isinstance(digest, str) for digest in state["objects"].values())):
            paths = tuple(Path(path) for path in state["objects"])
            if (state["objects"].keys() == {str(path) for path in paths}
                    and set(self.paths) <= set(paths)
                    and all(path in self.paths or self.dynamic(path) for path in paths)):
                return state, paths
        raise ValueError(
            f"Unsupported plugin manifest ({STATE} objects); use the original release or start with a new integration."
        )

    def _restore_pending(self) -> bytes | None:
        pending = self.state["pending"]
        if not isinstance(pending, dict) or pending.keys() != self.state["objects"].keys():
            raise ValueError("Unrecognized pending xg-go installation")
        previous = self.state.get("previous_manifest")
        if previous is not None:
            if not isinstance(previous, str):
                raise ValueError("Unrecognized previous xg-go installation manifest")
            previous = previous.encode("utf-8")
            manifest, paths = self._manifest(previous)
            if "pending" in manifest or not set(paths) <= set(self.owned_paths):
                raise ValueError("Unrecognized previous xg-go installation manifest")
        entries = {}
        for path in self.owned_paths:
            entry = pending[str(path)]
            if (not isinstance(entry, dict) or set(entry) != {"before", "after"}
                    or not isinstance(entry["after"], str)
                    or (entry["before"] is not None and not isinstance(entry["before"], str))):
                raise ValueError("Unrecognized pending xg-go installation")
            encoded = entry["before"]
            before = base64.b64decode(encoded, validate=True) if encoded is not None else None
            entries[path] = before, entry["after"]
        self._restore(entries, previous, self.original_state)
        return previous

    def _restore(self, entries, previous, manifest):
        restore = {}
        for path, (before, after) in entries.items():
            current = read(path)
            if current != before:
                if ("" if current is None else _digest(current)) != after:
                    raise ValueError(f"Preserving changed file during xg-go recovery: {path}")
                restore[path] = before, current

        # Keep the pending manifest until every target is restored. A later
        # invocation accepts files that have already been rolled back.
        for path, (before, current) in reversed(restore.items()):
            _replace(path, before, expected=current, durable=True)
        if manifest != previous:
            _replace(self.state_path, previous, expected=manifest, durable=True)

    def _undo(self, entries, state, journal):
        current = read(self.state_path)
        if current not in (state, self.original_state) and (journal is None or current != journal):
            raise ValueError(f"Preserving changed plugin manifest: {self.state_path}")
        self._restore(entries, self.original_state, current)
        for directory, info in self.new_directories.items():
            remove_empty(directory, info)

    @property
    def active(self) -> bool:
        return self.state is not None or not self.uninstall

    @property
    def original_registration(self) -> bytes | None:
        value = self.state.get("original_registration") if self.state is not None else None
        if value is not None and not isinstance(value, str):
            raise ValueError("Unrecognized xg-go installation manifest")
        return value.encode("utf-8") if value is not None else None

    def read(self, path: Path) -> bytes | None:
        data = read(path)
        self.originals[path] = data
        return data

    def check(self, path: Path, current: bytes | None) -> None:
        if current is None:
            return
        expected = self.state["objects"].get(str(path)) if self.state is not None else None
        if _digest(current) != expected:
            raise ValueError(f"Plugin file check failed. The existing or modified file at {path} was left unchanged.")

    def apply(self, changes, objects, *, original_registration: bytes | None = None) -> None:
        # Only remove dedicated plugin directories created by this installation.
        # Derive candidates from the installer's targets, never from manifest paths.
        dedicated = {path.parent for path in self.paths
                     if path.parent.parts[-2:] in {("skills", "xg-go"), ("plugins", "xg-go-view")}}
        created = {directory for directory in dedicated
                   if str(directory) in (self.state or {}).get("created_dirs", [])}
        existing = {path: path.lstat() for path in dedicated if path.exists()}
        state = None
        if not self.uninstall:
            created.update(dedicated - existing.keys())
            manifest = {
                "platform": self.platform,
                "created_dirs": sorted(map(str, created)),
                "objects": {str(path): _digest(data) for path, data in objects.items()},
                "original_registration": (
                    original_registration.decode("utf-8") if original_registration is not None else None
                ),
            }
            state = json_bytes(manifest)
        changes = {**dict.fromkeys(self.owned_paths), **changes, self.state_path: state}
        for path in changes.keys() - self.originals.keys() - {self.state_path}:
            self.check(path, self.read(path))
        originals = {**self.originals, self.state_path: self.original_state}
        for path in changes:
            if read(path) != originals[path]:
                raise ValueError(f"Preserving concurrently changed file: {path}")

        if changes == originals:
            return
        entries = {
            path: (originals[path], "" if data is None else _digest(data))
            for path, data in changes.items() if path != self.state_path
        }
        journal = None
        if state is not None:
            pending = {}
            for path, (before, after) in entries.items():
                pending[str(path)] = {
                    "before": base64.b64encode(before).decode("ascii") if before is not None else None,
                    "after": after,
                }
            journal = {"platform": self.platform, "objects": {p: e["after"] for p, e in pending.items()}, "pending": pending}
            if self.original_state is not None:
                journal["previous_manifest"] = self.original_state.decode("utf-8")
            journal = json_bytes(journal)
        changed = {path: entry for path, entry in entries.items() if changes[path] != originals[path]}
        if journal is not None:
            _replace(self.state_path, journal, expected=self.original_state, durable=True)
        if self.rollback is not None:
            self.rollback.callback(self._undo, changed, state, journal)

        published = {}
        try:
            if not self.uninstall:
                for directory in dedicated - existing.keys():
                    with directory_fd(directory.parent, create=True, durable=True) as parent:
                        os.mkdir(directory.name, dir_fd=parent)
                        self.new_directories[directory] = os.stat(directory.name, dir_fd=parent, follow_symlinks=False)
                        os.fsync(parent)
            for path, data in changes.items():
                expected = journal if path == self.state_path and journal is not None else originals[path]
                if data != expected:
                    _replace(path, data, expected=expected, durable=journal is not None)
                    if path in entries:
                        published[path] = entries[path]
            if self.uninstall:
                for directory in created & existing.keys():
                    remove_empty(directory, existing[directory])
        except FileConflict:
            # A user edit to an unpublished file must survive rollback too.
            changed.clear()
            changed.update(published)
            if self.rollback is None:
                self._undo(changed, state, journal)
            raise
        except OSError:
            if self.rollback is None and self.uninstall:
                self._undo(entries, state, journal)
            raise


def algorithm_command(name: str) -> bool:
    return name != "xg-go" and re.fullmatch(r"[a-z0-9][a-z0-9-]*", name) is not None


def command_file(directory: Path, path: Path) -> bool:
    name = path.stem
    return path.parent == directory and path.suffix == ".md" and (name == "xg-go" or algorithm_command(name))


def algorithm_catalog():
    root = Path(__file__).resolve().parents[1]
    path = root / "share/xgovernor/catalog.json"
    if not path.exists():
        path = root / "algorithms/common/resources/catalog.json"
    return json.loads(path.read_bytes())["algorithms"]


def render_commands(algorithms, command="Command: $ARGUMENTS", *, include_generic=True):
    template = (Path(__file__).parent / "opencode/commands/xg-go.md").read_text(encoding="utf-8")
    prompts = {"xg-go": template.replace("Command: $ARGUMENTS", command)} if include_generic else {}
    catalog = algorithm_catalog()
    for name in algorithms:
        if not algorithm_command(name):
            continue
        choice = f'For new runs prepend "--algorithm {name}" to the command text.'
        if spec := catalog.get(name):
            choice += " " + ", ".join(f"{key}={str(spec[key]).lower()}"
                                     for key in ("preset", "prompt_profile", "auto_follow"))
        prompts[name] = template.replace("Command: $ARGUMENTS", f"{choice}\n\n{command}")
    return prompts


def render_skill(source: Path, algorithms: tuple[str, ...]) -> bytes:
    keywords = ["explore alternative solutions", "多方案搜索"]
    catalog = algorithm_catalog()
    for name in algorithms:
        keywords.extend(catalog.get(name, {}).get("triggers", ()))
    return (source.read_text(encoding="utf-8")
            .replace("@ALGORITHMS@", ", ".join(algorithms) or "none")
            .replace("@TRIGGERS@", ", ".join(keywords))
            .encode("utf-8"))


def run_cli(install, description: str) -> None:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--config-dir", type=Path)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--algorithm", action="append", default=[])
    parser.add_argument("--uninstall", action="store_true")
    args = parser.parse_args()
    try:
        with plugin_changes() as rollback:
            install(args.config_dir, config=args.config, uninstall=args.uninstall,
                    algorithms=tuple(args.algorithm), rollback=rollback)
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")
