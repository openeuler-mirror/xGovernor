"""Read run directories as run records (urn:xgovernor:run-record:1)."""

import json
import os
import re
import stat
from datetime import datetime, timezone
from pathlib import Path

FORMAT = "urn:xgovernor:run-record:1"
PATCH_LIMIT = 8 * 1024 * 1024
TERMINAL = {"completed", "cancelled", "failed", "interrupted"}
_RUN_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


class NotFound(Exception):
    pass


def _read(path):
    """Bytes of a regular file inside the run directory; symlinks count as missing."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except (FileNotFoundError, OSError):
        return None
    with os.fdopen(descriptor, "rb") as handle:
        if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
            return None
        return handle.read()


def _size(path):
    try:
        status = os.lstat(path)
    except FileNotFoundError:
        return None
    return status.st_size if stat.S_ISREG(status.st_mode) else None


def _json(path):
    raw = _read(path)
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return None


def _events(path, after):
    raw = _read(path)
    if raw is None:
        return []
    events = []
    for line in raw.splitlines():
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except ValueError:
            # Projections are replaced atomically; a torn line is only possible
            # for files copied by other means, and is read again next time.
            break
        if isinstance(event, dict) and int(event.get("sequence", 0)) > after:
            events.append(event)
    return events


def run_directory(runs_dir, run_id):
    """Resolve a run ID to a direct, non-symlinked child of the runs directory."""
    if not isinstance(run_id, str) or not _RUN_ID.match(run_id):
        raise NotFound(run_id)
    path = Path(runs_dir) / run_id
    try:
        status = path.lstat()
    except FileNotFoundError:
        raise NotFound(run_id) from None
    if not stat.S_ISDIR(status.st_mode) or _size(path / "state.json") is None:
        raise NotFound(run_id)
    return path


def _task(request):
    source = (request or {}).get("code_source") or {}
    kind = source.get("kind")
    if kind == "task":
        return f"{source.get('task')}: {source.get('reference')}"
    if kind == "local_repository":
        return Path(str(source.get("path", ""))).name or "local_repository"
    if kind:
        return kind
    return None


def list_runs(runs_dir):
    runs = []
    try:
        entries = list(os.scandir(runs_dir))
    except FileNotFoundError:
        return runs
    for entry in entries:
        if not _RUN_ID.match(entry.name) or not entry.is_dir(follow_symlinks=False):
            continue
        state = _json(Path(entry.path) / "state.json")
        if not isinstance(state, dict):
            continue
        request = _json(Path(entry.path) / "config.json")
        modified = max(
            os.lstat(Path(entry.path) / name).st_mtime
            for name in ("state.json", "events.jsonl")
            if _size(Path(entry.path) / name) is not None
        )
        runs.append({
            "run_id": entry.name,
            "status": state.get("status"),
            "summary": state.get("summary"),
            "backend": state.get("backend"),
            "goal": (request or {}).get("goal"),
            "task": _task(request),
            "updated_at": datetime.fromtimestamp(modified, timezone.utc).isoformat(),
        })
    runs.sort(key=lambda run: run["updated_at"], reverse=True)
    return runs


def read_record(runs_dir, run_id, after=0):
    """Return the run record; with ``after`` only events with a larger sequence."""
    directory = run_directory(runs_dir, run_id)
    omitted = []
    patch = None
    size = _size(directory / "selected.patch")
    if size is not None and size > PATCH_LIMIT:
        omitted.append({"artifact_id": "selected.patch", "bytes": size, "reason": "size_limit"})
    elif size is not None:
        raw = _read(directory / "selected.patch")
        patch = None if raw is None else raw.decode("utf-8", "replace")
    archive = _size(directory / "workspace.tar")
    if archive is not None:
        omitted.append({"artifact_id": "workspace.tar", "bytes": archive, "reason": "binary"})
    return {
        "format": FORMAT,
        "exported_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "run": _json(directory / "state.json"),
        "request": _json(directory / "config.json"),
        "usage": _json(directory / "usage.json"),
        "result": _json(directory / "result.json"),
        "failure": _json(directory / "failure.json"),
        "events": _events(directory / "events.jsonl", after),
        "selection": _json(directory / "selection.json"),
        "patch": patch,
        "cleanup": _json(directory / "cleanup.json"),
        "omitted": omitted,
    }
