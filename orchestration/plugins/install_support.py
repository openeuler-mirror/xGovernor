"""Ownership and file replacement for local xg-go plugin registrations."""

import argparse
import base64
from contextlib import ExitStack, contextmanager
import errno
import hashlib
import json
import os
import re
import runpy
from pathlib import Path
import stat
import tempfile

STATE = ".xg-go-install.json"
PLUGIN_TARGETS = ("opencode", "xiaoo", "dsh")
APPENDED_COMMAND = "Command text is appended at the end of this message."


def json_bytes(value) -> bytes:
    return (json.dumps(value, indent=2) + "\n").encode("utf-8")


def launch_command() -> str:
    """Return the bundled xg-go path so agent daemons with an older PATH can start it."""
    bundled = Path(__file__).resolve().parent.parent / "bin" / "xg-go"
    return str(bundled) if bundled.is_file() and os.access(bundled, os.X_OK) else "xg-go"


def launch_args(config: Path | None) -> list[str]:
    path = config if config is not None else Path.home() / ".config/xg-go/config.json"
    return ["--config", str(path.expanduser().resolve()), "mcp"]


def read(path: Path) -> bytes | None:
    for part in (path, *path.parents):
        if part.is_symlink():
            raise ValueError(f"Refusing symlink: {part}")
    try:
        kind = path.stat().st_mode
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(kind):
        raise ValueError(f"Expected regular file: {path}")
    return path.read_bytes()


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _make_durable_directory(path: Path) -> None:
    if not path.is_dir():
        _make_durable_directory(path.parent)
        path.mkdir(exist_ok=True)
        _sync_directory(path.parent)


def _replace(path: Path, data: bytes | None, *, durable: bool = False) -> None:
    if data is None:
        path.unlink(missing_ok=True)
        if durable:
            _sync_directory(path.parent)
        return
    if durable:
        _make_durable_directory(path.parent)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
    mode = path.stat().st_mode if path.exists() else None
    fd, temporary = tempfile.mkstemp(prefix=".xg-go-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            if mode is not None:
                os.fchmod(stream.fileno(), stat.S_IMODE(mode))
            stream.write(data)
            if durable:
                stream.flush()
                os.fsync(stream.fileno())
        os.replace(temporary, path)
        if durable:
            _sync_directory(path.parent)
    finally:
        Path(temporary).unlink(missing_ok=True)


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class PluginRollbackError(ValueError):
    pass


@contextmanager
def plugin_changes():
    """Keep undo actions until the whole operation has succeeded."""
    rollback = ExitStack()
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


def uninstall_plugins(prefix):
    with plugin_changes() as rollback:
        for target in PLUGIN_TARGETS:
            install_plugin(target, uninstall=True, executable=prefix / "bin/xg-go", rollback=rollback)


class Installation:
    def __init__(self, root: Path, platform: str, paths, *, uninstall: bool, rollback=None, dynamic=lambda _: False):
        self.rollback = rollback
        self.dynamic = dynamic
        self.uninstall = uninstall
        self.platform = platform
        self.state_path = root / STATE
        self.original_state = read(self.state_path)
        self.originals = {}
        self.paths = tuple(paths)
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
        self._restore(entries, previous)
        return previous

    def _restore(self, entries, previous):
        restore = {}
        for path, (before, after) in entries.items():
            current = read(path)
            if current != before:
                if ("" if current is None else _digest(current)) != after:
                    raise ValueError(f"Preserving changed file during xg-go recovery: {path}")
                restore[path] = before

        # Keep the pending manifest until every target is restored. A later
        # invocation accepts files that have already been rolled back.
        for path, before in reversed(restore.items()):
            _replace(path, before, durable=True)
        if read(self.state_path) != previous:
            _replace(self.state_path, previous, durable=True)

    def _undo(self, entries, state, journal):
        current = read(self.state_path)
        if current not in (state, self.original_state) and (journal is None or current != journal):
            raise ValueError(f"Preserving changed plugin manifest: {self.state_path}")
        self._restore(entries, self.original_state)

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
        state = None
        if not self.uninstall:
            created.update(directory for directory in dedicated if not directory.exists())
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
        if self.rollback is not None:
            changed = {path: entry for path, entry in entries.items() if changes[path] != originals[path]}
            self.rollback.callback(self._undo, changed, state, journal)
        if journal is not None:
            _replace(self.state_path, journal, durable=True)

        try:
            for path, data in changes.items():
                if data != originals[path] or (journal is not None and path == self.state_path):
                    _replace(path, data, durable=journal is not None)
            if self.uninstall:
                for directory in created:
                    try:
                        directory.rmdir()
                    except OSError as error:
                        if error.errno not in (errno.ENOENT, errno.ENOTEMPTY, errno.EEXIST):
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
