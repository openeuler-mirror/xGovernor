"""Resolve ACP workspace objects using directory descriptors inside the branch."""

import errno
import os
import secrets
import stat
import sys
import time

DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
DENIED = 125
WRITE_FAILED = 126


def components(path):
    if any(part in ("", ".", "..") for part in path):
        raise ValueError("invalid path component")
    return path


def open_dir(fd, parts, create=False):
    current = os.dup(fd)
    try:
        for part in components(parts):
            if create:
                try:
                    os.mkdir(part, dir_fd=current)
                except FileExistsError:
                    pass
            child = os.open(part, DIR, dir_fd=current)
            os.close(current)
            current = child
        return current
    except BaseException:
        os.close(current)
        raise


def file_stat(directory, name):
    result = os.stat(name, dir_fd=directory, follow_symlinks=False)
    if stat.S_ISLNK(result.st_mode):
        raise ValueError("symbolic links are outside this workspace operation")
    return result


def read_text(directory, name, limit):
    fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
    with os.fdopen(fd, "rb") as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("expected regular file")
        data = source.read() if limit is None else source.read(limit + 1)
    if limit is not None and len(data) > limit:
        raise ValueError("file exceeds limit")
    data.decode("utf-8")
    sys.stdout.buffer.write(f"{len(data)}\n".encode("ascii"))
    sys.stdout.buffer.write(data)


def write_text(directory, name, content, limit):
    data = content.encode("utf-8")
    if limit is not None and len(data) > limit:
        raise ValueError("file exceeds limit")
    mode = 0o600
    try:
        info = file_stat(directory, name)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("expected a regular file")
        mode = stat.S_IMODE(info.st_mode) & 0o777
    except FileNotFoundError:
        pass
    temp = ".xiaoo-" + secrets.token_hex(16)
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode, dir_fd=directory)
    try:
        with os.fdopen(fd, "wb") as target:
            os.fchmod(target.fileno(), mode)
            target.write(data)
        os.replace(temp, name, src_dir_fd=directory, dst_dir_fd=directory)
    finally:
        try:
            os.unlink(temp, dir_fd=directory)
        except FileNotFoundError:
            pass


def print_stat(info):
    seconds, nanos = divmod(info.st_mtime_ns, 1_000_000_000)
    stamp = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(seconds))
    print(f"{info.st_mode:x} {info.st_size} {seconds} {stamp}.{nanos:09d} +0000")


def main():
    root, action, relative, file_limit, *args = sys.argv[1:]
    file_limit = int(file_limit) if file_limit else None
    parts = components(relative.split("/")) if relative else []
    system = os.open("/", DIR)
    try:
        workspace = open_dir(system, root.strip("/").split("/") if root != "/" else [])
    finally:
        os.close(system)
    try:
        if action in {"exec", "mkdir"}:
            directory = open_dir(workspace, parts, create=action == "mkdir")
            try:
                if action == "exec":
                    os.fchdir(directory)
                    os.execvp(args[0], args)
            finally:
                os.close(directory)
            return
        if not parts:
            if action == "stat":
                print_stat(os.fstat(workspace))
                return
            raise ValueError("expected file path")
        directory = open_dir(workspace, parts[:-1])
        name = parts[-1]
        try:
            if action == "read":
                read_text(directory, name, file_limit)
            elif action == "write":
                write_text(directory, name, "".join(args), file_limit)
            elif action == "stat":
                print_stat(file_stat(directory, name))
            else:
                raise ValueError("unknown path operation")
        finally:
            os.close(directory)
    finally:
        os.close(workspace)


if __name__ == "__main__":
    try:
        main()
    except FileNotFoundError:
        sys.exit(44 if sys.argv[2] == "stat" else DENIED)
    except (ValueError, UnicodeError):
        sys.exit(DENIED)
    except OSError as error:
        policy_denial = error.errno in (errno.ELOOP, errno.ENOTDIR, errno.EISDIR, errno.EACCES, errno.EPERM)
        sys.exit(DENIED if policy_denial or sys.argv[2] not in {"write", "mkdir"} else WRITE_FAILED)
