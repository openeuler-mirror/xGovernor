"""Read run directories as run records (urn:xgovernor:run-record:1)."""

import json
import os
import re
import stat
from datetime import datetime, timezone
from pathlib import Path

FORMAT = "urn:xgovernor:run-record:1"
TERMINAL = {"completed", "cancelled", "failed", "interrupted"}
_RUN_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


class NotFound(Exception):
    pass


class UnsupportedRecord(ValueError):
    pass


def _read(path, limit=-1):
    """Bytes of a regular file inside the run directory; symlinks count as missing."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except (FileNotFoundError, OSError):
        return None
    with os.fdopen(descriptor, "rb") as handle:
        if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
            return None
        return handle.read(limit)


def _size(path):
    try:
        status = os.lstat(path)
    except FileNotFoundError:
        return None
    return status.st_size if stat.S_ISREG(status.st_mode) else None


def _json(path, *, strict=False):
    raw = _read(path)
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        if strict:
            raise UnsupportedRecord(path.parent.name) from None
        return None


def _events(path, after, last, offset):
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return [], 0
    with os.fdopen(descriptor, "rb") as handle:
        status = os.fstat(handle.fileno())
        if not stat.S_ISREG(status.st_mode):
            return [], 0
        if 0 < offset <= status.st_size:
            handle.seek(offset)
            first = handle.readline()
            try:
                aligned = not first or json.loads(first).get("sequence") == after + 1
            except (ValueError, AttributeError):
                aligned = False
            handle.seek(offset if aligned else 0)
        events = []
        while True:
            position = handle.tell()
            line = handle.readline()
            if not line.endswith(b"\n"):
                return events, position
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except ValueError:
                return events, position
            sequence = event.get("sequence", 0) if isinstance(event, dict) else 0
            if isinstance(last, int) and sequence > last:
                return events, position
            if sequence > after:
                events.append(event)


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
        if not isinstance(state, dict) or "patch_view" not in state:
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


def read_record(runs_dir, run_id, after=0, offset=0, include_patch=True):
    """Return the run record; with ``after`` only events with a larger sequence."""
    directory = run_directory(runs_dir, run_id)
    omitted = []
    patch = None
    state = _json(directory / "state.json")
    projection = (state.pop("record", None) or {}) if isinstance(state, dict) else {}
    patch_view = state.pop("patch_view", None) if isinstance(state, dict) else None
    if not isinstance(patch_view, dict):
        raise UnsupportedRecord(run_id)
    status, size = patch_view.get("status"), patch_view.get("bytes")
    if status == "delivered" and include_patch:
        try:
            if isinstance(size, int) and 0 <= size:
                raw = _read(directory / "selected.patch", size + 1)
                if raw is not None and len(raw) == size:
                    patch = raw.decode("utf-8-sig")
        except (OSError, UnicodeDecodeError):
            pass
        if patch is None:
            status = "damaged"
            patch_view = {"status": status}
    if status == "omitted":
        omitted.append({"artifact_id": "selected.patch", "bytes": size, "reason": "size_limit"})
    elif status == "damaged":
        omitted.append({"artifact_id": "selected.patch", "bytes": 0, "reason": "damaged"})
    archive = _size(directory / "workspace.tar")
    if archive is not None:
        omitted.append({"artifact_id": "workspace.tar", "bytes": archive, "reason": "binary"})
    def projected(field, name):
        return projection[field] if field in projection else _json(directory / name)

    events, event_offset = _events(directory / "events.jsonl", after, projection.get("last_sequence"), offset)
    return {
        "format": FORMAT,
        "exported_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "run": state,
        "request": _json(directory / "config.json", strict=True),
        "usage": projected("usage", "usage.json"),
        "result": projected("result", "result.json"),
        "failure": projected("failure", "failure.json"),
        "events": events,
        "event_offset": event_offset,
        "selection": _json(directory / "selection.json"),
        "patch": patch,
        "patch_view": patch_view,
        "cleanup": _json(directory / "cleanup.json"),
        "omitted": omitted,
    }
