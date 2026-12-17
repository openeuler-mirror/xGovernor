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
    except OSError:
        return None
    if not stat.S_ISREG(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        return None
    with os.fdopen(descriptor, "rb") as handle:
        return handle.read(limit)


def _size(path):
    try:
        status = os.lstat(path)
    except FileNotFoundError:
        return None
    return status.st_size if stat.S_ISREG(status.st_mode) else None


def _invalid_constant(value):
    raise ValueError(value)


def _json(path, *, strict=False):
    try:
        raw = _read(path)
        if raw is None:
            return None
        return json.loads(raw.decode("utf-8"), parse_constant=_invalid_constant)
    except (OSError, ValueError):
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
                event = json.loads(line.decode("utf-8"), parse_constant=_invalid_constant)
            except ValueError:
                return events, position
            sequence = event.get("sequence", 0) if isinstance(event, dict) else 0
            if type(sequence) is not int or (isinstance(last, int) and sequence > last):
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
    if not isinstance(source, dict):
        return None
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
        if not isinstance(request, dict):
            request = {}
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
            "goal": request.get("goal"),
            "task": _task(request),
            "updated_at": datetime.fromtimestamp(modified, timezone.utc).isoformat(),
        })
    runs.sort(key=lambda run: run["updated_at"], reverse=True)
    return runs


def read_record(runs_dir, run_id, after=0, offset=0, include_patch=True):
    """Return the run record; with ``after`` only events with a larger sequence."""
    directory = run_directory(runs_dir, run_id)
    request = _json(directory / "config.json", strict=True)
    if not isinstance(request, dict):
        raise UnsupportedRecord(run_id)
    omitted = []
    patch = None
    state = _json(directory / "state.json")
    if not isinstance(state, dict):
        raise UnsupportedRecord(run_id)
    projection = state.pop("record", {})
    patch_view = state.pop("patch_view", None)
    if not isinstance(projection, dict) or not isinstance(patch_view, dict):
        raise UnsupportedRecord(run_id)
    status, size = patch_view.get("status"), patch_view.get("bytes")
    if status not in ("unregistered", "damaged", "omitted", "delivered"):
        raise UnsupportedRecord(run_id)
    if status in ("delivered", "omitted") and (type(size) is not int or size < 0):
        raise UnsupportedRecord(run_id)
    if status == "delivered":
        path = directory / "selected.patch"
        try:
            valid = _size(path) == size
            if valid and include_patch:
                raw = _read(path, size + 1)
                if raw is not None and len(raw) == size:
                    patch = raw.decode("utf-8-sig")
                valid = patch is not None
        except (OSError, UnicodeDecodeError):
            valid = False
        if not valid:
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

    result = projected("result", "result.json")
    selection = _json(directory / "selection.json", strict=True)
    artifacts = result.get("artifacts") if isinstance(result, dict) else None
    if isinstance(selection, dict) and isinstance(artifacts, list) and any(
        isinstance(item, dict) and item.get("artifact_id") == "selection.json" for item in artifacts
    ):
        if not result.get("answer") and isinstance(selection.get("answer"), str):
            result["answer"] = selection["answer"]
        limits = selection.get("limitations")
        if not result.get("limitations") and isinstance(limits, list) and all(isinstance(x, str) for x in limits):
            result["limitations"] = limits

    events, event_offset = _events(directory / "events.jsonl", after, projection.get("last_sequence"), offset)
    return {
        "format": FORMAT,
        "exported_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "run": state,
        "request": request,
        "usage": projected("usage", "usage.json"),
        "result": result,
        "failure": projected("failure", "failure.json"),
        "events": events,
        "event_offset": event_offset,
        "selection": selection,
        "patch": patch,
        "patch_view": patch_view,
        "cleanup": _json(directory / "cleanup.json", strict=True),
        "omitted": omitted,
    }
