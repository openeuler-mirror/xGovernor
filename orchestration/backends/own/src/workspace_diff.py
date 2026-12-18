import base64
import hashlib
import io
import json
import os
import stat
import sys


def file_at(directory, name, mode):
    if stat.S_ISLNK(mode):
        target = os.readlink(os.fsencode(name), dir_fd=directory)
        blob = b"blob %d\0" % len(target) + target
        return io.BytesIO(target), {"Symlink": hashlib.sha1(blob, usedforsecurity=False).hexdigest()}
    if not stat.S_ISREG(mode):
        raise ValueError("diff requires regular files or symlinks")
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    mode = os.fstat(fd).st_mode
    if not stat.S_ISREG(mode):
        os.close(fd)
        raise ValueError("diff requires regular files or symlinks")
    return os.fdopen(fd, "rb"), "Executable" if mode & 0o111 else "Regular"


def walk(directory, parent):
    for name in os.listdir(directory):
        if name == ".git":
            continue
        path = os.path.join(parent, name)
        mode = os.lstat(name, dir_fd=directory).st_mode
        if stat.S_ISDIR(mode):
            child = os.open(name, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            try:
                yield from walk(child, path)
            finally:
                os.close(child)
        else:
            yield path, directory, name, mode


def manifest(maximum):
    result = {}
    root = os.open(".", os.O_DIRECTORY)
    try:
        for path, directory, name, mode in walk(root, ""):
            if maximum is not None and len(result) >= maximum:
                sys.exit(42)
            path.encode("utf-8")
            digest = hashlib.sha256()
            size = 0
            file, kind = file_at(directory, name, mode)
            with file:
                for chunk in iter(lambda: file.read(65536), b""):
                    digest.update(chunk)
                    size += len(chunk)
            result[path] = {"sha256": digest.hexdigest(), "size": size, "kind": kind}
    finally:
        os.close(root)
    return result


def read_file(path, maximum):
    *parents, name = path.split("/")
    directory = os.open(".", os.O_DIRECTORY)
    try:
        for part in parents:
            child = os.open(part, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            os.close(directory)
            directory = child
        file, kind = file_at(directory, name, os.lstat(name, dir_fd=directory).st_mode)
        with file:
            return kind, file.read(maximum + 1)
    finally:
        os.close(directory)


def read_changed(paths, remaining):
    result = {}
    for path in paths:
        if any(part in ("", ".", "..") for part in path.split("/")):
            raise ValueError("diff requires workspace-relative paths")
        kind, data = read_file(path, remaining)
        remaining -= len(data)
        if remaining < 0:
            raise ValueError("diff changed files exceed transfer limit")
        result[path] = kind, base64.b64encode(data).decode("ascii")
    return result


if sys.argv[1] == "manifest":
    print(json.dumps(manifest(int(sys.argv[2]) if sys.argv[2] else None)))
else:
    print(json.dumps(read_changed(sys.argv[3:], int(sys.argv[2]))))
