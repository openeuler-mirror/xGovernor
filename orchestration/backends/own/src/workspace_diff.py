import base64
import hashlib
import json
import os
import stat
import sys


def file_at(directory, name):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise ValueError("diff requires regular files")
    return os.fdopen(fd, "rb")


def scan_error(error):
    raise error


def manifest(maximum):
    result = {}
    for parent, dirs, files, directory in os.fwalk(".", onerror=scan_error):
        dirs[:] = [name for name in dirs if name != ".git"]
        for name in files:
            if name == ".git":
                continue
            if maximum is not None and len(result) >= maximum:
                sys.exit(42)
            path = os.path.relpath(os.path.join(parent, name))
            path.encode("utf-8")
            digest = hashlib.sha256()
            size = 0
            with file_at(directory, name) as file:
                executable = bool(os.fstat(file.fileno()).st_mode & 0o111)
                for chunk in iter(lambda: file.read(65536), b""):
                    digest.update(chunk)
                    size += len(chunk)
            result[path] = {"sha256": digest.hexdigest(), "size": size, "executable": executable}
    return result


def read_file(path, maximum):
    *parents, name = path.split("/")
    directory = os.open(".", os.O_DIRECTORY)
    try:
        for part in parents:
            child = os.open(part, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            os.close(directory)
            directory = child
        with file_at(directory, name) as file:
            return file.read(maximum + 1)
    finally:
        os.close(directory)


def read_changed(paths, remaining):
    result = {}
    for path in paths:
        if any(part in ("", ".", "..") for part in path.split("/")):
            raise ValueError("diff requires workspace-relative paths")
        data = read_file(path, remaining)
        remaining -= len(data)
        if remaining < 0:
            raise ValueError("diff changed files exceed transfer limit")
        result[path] = base64.b64encode(data).decode("ascii")
    return result


if sys.argv[1] == "manifest":
    print(json.dumps(manifest(int(sys.argv[2]) if sys.argv[2] else None)))
else:
    print(json.dumps(read_changed(sys.argv[3:], int(sys.argv[2]))))
