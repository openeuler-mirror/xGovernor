"""Supervise a worktree command in a dedicated launchd resource coalition."""
import array
import ctypes
import errno
import fcntl
import json
import os
import select
import signal
import socket
import subprocess
import sys
import time

libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
PROC_PIDCOALITIONINFO = 20
PROC_PIDUNIQIDENTIFIERINFO = 17


def coalition(pid):
    # proc_pidcoalitioninfo starts with the resource and jetsam coalition IDs.
    info = (ctypes.c_uint64 * 5)()
    if libproc.proc_pidinfo(pid, PROC_PIDCOALITIONINFO, 0, info, ctypes.sizeof(info)) > 0:
        return info[0]


def members(identity):
    capacity = libproc.proc_listallpids(None, 0) + 64
    while True:
        pids = (ctypes.c_int * capacity)()
        count = libproc.proc_listallpids(pids, ctypes.sizeof(pids))
        if count <= 0:
            raise OSError("cannot enumerate worktree command processes")
        if count < capacity:
            break
        capacity *= 2
    for pid in pids[:count]:
        if pid != os.getpid() and coalition(pid) == identity:
            # Bind signals to this incarnation of the PID across concurrent exits.
            unique = (ctypes.c_uint32 * 14)()
            if libproc.proc_pidinfo(pid, PROC_PIDUNIQIDENTIFIERINFO, 0, unique,
                                    ctypes.sizeof(unique)) != ctypes.sizeof(unique):
                continue
            if coalition(pid) == identity:
                token = (ctypes.c_uint32 * 8)()
                token[5], token[7] = pid, unique[8]
                yield token


def run(connection, proxy):
    metadata = connection.recvmsg(1, socket.CMSG_SPACE(2 * array.array("i").itemsize))[1]
    fds = array.array("i")
    for level, kind, data in metadata:
        if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
            fds.frombytes(data)
    stdout, stderr = fds
    cwd, env, args = json.loads(connection.makefile("rb").readline())
    lease, stop, receipt, timeout_ms, grace_ms, *command = args
    identity = coalition(os.getpid())
    if not identity or identity == coalition(proxy) or list(members(identity)):
        raise RuntimeError("worktree requires its own launchd resource coalition")
    with open(lease, "r+b", opener=lambda p, f: os.open(p, f | os.O_NOFOLLOW)) as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            available = False
        else:
            available = True
        if not available or os.path.exists(stop) or select.select([connection], [], [], 0)[0]:
            with open(receipt, "x", encoding="ascii") as result:
                json.dump([None, False], result)
            connection.sendall(b"D")
            return
        timeout = int(timeout_ms) / 1000
        deadline = time.monotonic() + timeout
        timed_out = False
        try:
            child = subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                     stdout=stdout, stderr=stderr, start_new_session=True)
        except (OSError, ValueError) as error:
            os.write(stderr, str(error).encode())
            code = None
        else:
            try:
                while child.poll() is None:
                    timed_out = bool(timeout and time.monotonic() >= deadline)
                    if timed_out or os.path.exists(stop) or select.select([connection], [], [], 0.03)[0]:
                        break
            finally:
                grace = time.monotonic() + int(grace_ms) / 1000
                while True:
                    child.poll()
                    remaining = list(members(identity))
                    if not remaining:
                        break
                    now = time.monotonic()
                    if now > grace + 5:
                        raise TimeoutError("worktree command tree cleanup unconfirmed")
                    sig = signal.SIGTERM if now < grace else signal.SIGKILL
                    for token in remaining:
                        err = libproc.proc_signal_with_audittoken(token, sig)
                        if err not in (0, errno.ESRCH):
                            raise OSError(err, "cannot signal worktree command process")
                    time.sleep(0.02)
            code = child.wait()
        with open(receipt, "x", encoding="ascii") as result:
            json.dump([code, timed_out], result)
    connection.sendall(b"D")


path, label, proxy = sys.argv[1:]
with socket.socket(socket.AF_UNIX) as connection:
    try:
        connection.connect(path)
        run(connection, int(proxy))
    finally:
        # launchctl submit registers the job even if its client disappears.
        subprocess.run(["/bin/launchctl", "remove", label], check=False)
