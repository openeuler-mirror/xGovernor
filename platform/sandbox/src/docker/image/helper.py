#!/usr/bin/env python3
"""Private stdin/JSON protocol. Runs exclusively inside the tool container."""
import base64
import glob
import json
import os
import stat
import sys
import tempfile

from pathlib import Path
import shutil

sys.path.insert(0, str(Path(__file__).resolve().parent))
from command_tree import adopt_descendants, run_command

PROTOCOL = 4


def search_result(q, entries):
    requested = q.get('limit')
    configured = q.get('limits', {}).get('search_entries')
    if requested is not None and (not isinstance(requested, int) or requested < 0):
        raise ValueError('invalid search limit')
    limits = [(count, name) for count, name in (
        (configured, 'XGOVERNOR_DOCKER_SEARCH_ENTRIES'), (requested, 'limit'),
    ) if count is not None]
    if not limits:
        return dict(entries=list(entries), truncated=False)
    count, name = min(limits, key=lambda item: item[0])
    kept = []
    actual = 0
    for entry in entries:
        if actual < count:
            kept.append(entry)
        actual += 1
    truncated = actual > count
    return dict(entries=kept, truncated=truncated,
                message=f'Docker search truncated: {name}={count}, actual={actual}' if truncated else None)


def b64(data):
    return base64.b64encode(data).decode('ascii')


def execute(q):
    config = q.get('limits', {})
    timeout = q.get('timeout_ms', config.get('timeout_ms'))
    maximum = config.get('max_timeout_ms')
    if timeout is None:
        timeout = maximum
    if timeout is not None and (timeout < 1 or (maximum is not None and timeout > maximum)):
        raise ValueError('timeout_ms is outside the configured bounds')
    if q.get('shell'):
        if q.get('args'):
            raise ValueError('shell mode does not accept args')
        argv = [q['shell'], '-c', q['command']]
    else:
        argv = [q['command'], *q.get('args', [])]
    env = os.environ.copy()
    env.update(q.get('env') or {})
    adopt_descendants()
    chunks = {"stdout": bytearray(), "stderr": bytearray()}
    capacity = config.get("output_bytes")
    size = 0

    def output(name, data):
        nonlocal size
        if capacity is None:
            chunks[name].extend(data)
        elif size < capacity:
            chunks[name].extend(data[:capacity - size])
        size += len(data)

    cleanup_error = None
    try:
        code, timed_out = run_command(
            argv, q.get("cwd") or None, env, timeout, q["termination_grace_ms"],
            lambda: False, output, sys.stdin,
        )
    except Exception as error:
        code, timed_out = None, False
        cleanup_error = f"Docker command cleanup unconfirmed ({type(error).__name__})"
    truncated = capacity is not None and size > capacity
    if truncated:
        chunks["stderr"].extend(
            f"\n[command output truncated: XGOVERNOR_DOCKER_OUTPUT_BYTES={capacity}, actual={size} bytes]\n".encode()
        )
    return dict(stdout=b64(chunks["stdout"]), stderr=b64(chunks["stderr"]),
                exit_code=code, timed_out=timed_out, cleanup_error=cleanup_error, truncated=truncated)


def handle(q):
    if q.get('protocol', PROTOCOL) != PROTOCOL:
        raise ValueError('incompatible helper protocol')
    op = q['op']
    if op == 'hello':
        return dict(protocol=PROTOCOL, uid=os.getuid(), exec_stdin=True)
    path = q.get('path', '')
    if op == 'exec':
        return execute(q)
    if op == 'resolve':
        return os.path.normpath(os.path.join(q['base'], os.path.expanduser(path)))
    if op == 'stat':
        try:
            s = os.lstat(path)
        except FileNotFoundError:
            return dict(exists=False)
        kind = ('symlink' if stat.S_ISLNK(s.st_mode) else 'directory' if stat.S_ISDIR(s.st_mode)
                else 'file' if stat.S_ISREG(s.st_mode) else 'other')
        return dict(exists=True, kind=kind, size=s.st_size)
    if op == 'read':
        cap = q.get("limits", {}).get("file_bytes")
        with open(path, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            if cap is not None and size > cap:
                raise ValueError(f"XGOVERNOR_DOCKER_TOOL_FILE_BYTES={cap}, actual={size} bytes")
            data = f.read() if cap is None else f.read(cap + 1)
        if cap is not None and len(data) > cap:
            raise ValueError(f"XGOVERNOR_DOCKER_TOOL_FILE_BYTES={cap}, actual at least {len(data)} bytes")
        return b64(data)
    if op == "write":
        data = base64.b64decode(q["content"], validate=True)
        cap = q.get("limits", {}).get("file_bytes")
        if cap is not None and len(data) > cap:
            raise ValueError(f"XGOVERNOR_DOCKER_TOOL_FILE_BYTES={cap}, actual={len(data)} bytes")
        exists = os.path.lexists(path)
        if q['mode'] == 'atomic':
            name = None
            try:
                with tempfile.NamedTemporaryFile(dir=os.path.dirname(path), delete=False) as f:
                    name = f.name
                    f.write(data)
                    f.flush()
                    os.fsync(f.fileno())
                if exists:
                    os.chmod(name, stat.S_IMODE(os.stat(path).st_mode))
                os.replace(name, path)
            finally:
                if name and os.path.exists(name):
                    os.unlink(name)
        else:
            with open(path, 'xb' if q['mode'] == 'create' else 'wb') as f:
                f.write(data)
        return dict(created=not exists)
    if op == 'mkdir':
        os.makedirs(path, exist_ok=True)
        return None
    if op == 'temp':
        opts = dict(dir=q.get('parent') or '/tmp', prefix=q.get('prefix') or 'xg-', suffix=q.get('suffix') or '')
        if q['kind'] == 'directory':
            return tempfile.mkdtemp(**opts)
        fd, name = tempfile.mkstemp(**opts)
        os.close(fd)
        return name
    if op == 'glob':
        pattern = os.path.join(q['base'], q['pattern'])
        return search_result(q, glob.iglob(pattern, recursive=True, include_hidden=True))
    if op == 'grep':
        argv = ['rg', '--no-heading', '--color', 'never', '--hidden']
        argv += {'files': ['-l'], 'count': ['-c'], 'content': ['-n']}[q['mode']]
        if q.get('include'):
            argv += ['--glob', q['include']]
        argv += ['--', q['query'], q['base']]
        result = execute(dict(command=argv[0], args=argv[1:], limits=q.get('limits', {}),
                              termination_grace_ms=q['termination_grace_ms']))
        if result["cleanup_error"]:
            return result
        if result['timed_out'] or result['exit_code'] not in (0, 1):
            raise ValueError('grep failed: ' + base64.b64decode(result['stderr']).decode(errors='replace'))
        if result["truncated"]:
            return dict(entries=[], truncated=True,
                        message=base64.b64decode(result["stderr"]).decode(errors="replace").strip())
        return search_result(q, base64.b64decode(result['stdout']).decode(errors='replace').splitlines())
    raise ValueError('unsupported operation: ' + op)


def main():
    try:
        request = json.loads(sys.stdin.buffer.readline())
        if request.get("op") == "export":
            try:
                if request.get("protocol") != PROTOCOL:
                    raise ValueError("incompatible helper protocol")
                with open(request["path"], "rb") as source:
                    shutil.copyfileobj(source, sys.stdout.buffer)
            except Exception as error:
                print(type(error).__name__, file=sys.stderr)
                sys.exit(1)
            return
        result = dict(ok=True, value=handle(request))
    except Exception as e:
        code = {FileNotFoundError: 'not_found', PermissionError: 'permission_denied',
                FileExistsError: 'already_exists', NotADirectoryError: 'not_directory',
                IsADirectoryError: 'not_file'}.get(type(e), 'failed')
        result = dict(ok=False, code=code, message=str(e))
    print(json.dumps(result))


if __name__ == '__main__':
    main()
