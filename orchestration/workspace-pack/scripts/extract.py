"""Validate a workspace tar and atomically publish a fresh directory on Linux."""
import argparse
import ctypes
import hashlib
import io
import json
import os
from pathlib import Path
import secrets
import shutil
import stat
import tarfile

DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC


def directory_fd(path):
    path = Path(path).absolute()
    fd = os.open('/', DIR_FLAGS)
    try:
        for part in path.parts[1:]:
            if part in {'.', '..'}:
                raise ValueError('unsafe destination parent')
            child = os.open(part, DIR_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


def publish(parent, stage, name):
    # RENAME_NOREPLACE is essential: an existing destination must never be replaced.
    libc = ctypes.CDLL(None, use_errno=True)
    rename = libc.renameat2
    rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    rename.restype = ctypes.c_int
    if rename(parent, os.fsencode(stage), parent, os.fsencode(name), 1) != 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))


def extract(archive_path, destination, expected_sha256, limits=None):
    limits = limits or {}
    archive_limit = limits.get('archive_max_bytes')
    content_limit = limits.get('content_max_bytes')
    file_limit = limits.get('file_max_bytes')
    count_limit = limits.get('max_files')
    fd = os.open(archive_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as source:
        metadata = os.fstat(source.fileno())
        if not stat.S_ISREG(metadata.st_mode) or (archive_limit is not None and metadata.st_size > archive_limit):
            raise ValueError('archive type or byte cap')
        payload = source.read() if archive_limit is None else source.read(archive_limit + 1)
    if ((archive_limit is not None and len(payload) > archive_limit)
        or hashlib.sha256(payload).hexdigest() != expected_sha256):
        raise ValueError('archive digest or byte cap mismatch')
    destination = Path(destination)
    if destination.name in {'', '.', '..'}:
        raise ValueError('invalid destination')
    parent = directory_fd(destination.parent)
    stage = '.workspace-pack-' + secrets.token_hex(16)
    created = False
    try:
        with tarfile.open(fileobj=io.BytesIO(payload), mode='r:') as archive:
            members, names, total = [], set(), 0
            for member in archive:
                parts = member.name.split('/')
                if (member.type not in {tarfile.REGTYPE, tarfile.AREGTYPE} or
                    member.name.startswith('/') or '\\' in member.name or
                    any(p in {'', '.', '..', '.git'} for p in parts) or
                    member.name in names or member.size < 0):
                    raise ValueError('unsafe archive member')
                total += member.size
                if ((content_limit is not None and total > content_limit)
                    or (file_limit is not None and member.size > file_limit)
                    or (count_limit is not None and len(members) >= count_limit)):
                    raise ValueError('expanded-byte or file-count cap')
                members.append(member)
                names.add(member.name)
            # File/ancestor collisions are invalid, independently of archive ordering.
            if any('/'.join(name.split('/')[:i]) in names
                   for name in names for i in range(1, len(name.split('/')))):
                raise ValueError('file/directory collision')
            os.mkdir(stage, mode=0o700, dir_fd=parent)
            created = True
            root = os.open(stage, DIR_FLAGS, dir_fd=parent)
            try:
                for member in members:
                    current = os.dup(root)
                    try:
                        parts = member.name.split('/')
                        for part in parts[:-1]:
                            try:
                                os.mkdir(part, mode=0o700, dir_fd=current)
                            except FileExistsError:
                                pass
                            child = os.open(part, DIR_FLAGS, dir_fd=current)
                            os.close(current)
                            current = child
                        output = os.open(parts[-1], os.O_WRONLY | os.O_CREAT | os.O_EXCL |
                                         os.O_NOFOLLOW, 0o600, dir_fd=current)
                        with os.fdopen(output, 'wb') as target:
                            content = archive.extractfile(member)
                            remaining = member.size
                            while remaining:
                                block = content.read(min(65536, remaining))
                                if not block:
                                    raise ValueError('truncated archive')
                                target.write(block)
                                remaining -= len(block)
                            target.flush()
                            os.fchmod(target.fileno(), 0o755 if member.mode & 0o111 else 0o644)
                    finally:
                        os.close(current)
            finally:
                os.close(root)
        publish(parent, stage, destination.name)
        created = False
        return {'files': len(members), 'bytes': total}
    finally:
        try:
            if created:
                shutil.rmtree(stage, dir_fd=parent)
        finally:
            os.close(parent)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive')
    parser.add_argument('destination')
    parser.add_argument('sha256')
    parser.add_argument('limits', nargs='?', type=json.loads)
    args = parser.parse_args()
    print(extract(args.archive, args.destination, args.sha256, args.limits))
