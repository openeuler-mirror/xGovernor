"""Own one command and its output inside a Linux child subreaper."""
import array
import ctypes
import fcntl
import os
import selectors
import signal
import subprocess
import termios
import time

POLL_INTERVAL = 0.01
READ_SIZE = 65536


def adopt_descendants():
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "cannot supervise command descendants")


def _signal(pid, sig, send=os.kill):
    try:
        send(pid, sig)
    except ProcessLookupError:
        pass


def _reap_available(child):
    while True:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return True
        if not pid:
            return False
        if pid == child.pid:
            child.returncode = os.waitstatus_to_exitcode(status)


def _stop(child, grace_ms, pump):
    # The leader is still ours when the process group is signalled. After it
    # is reaped only direct children of this subreaper may be addressed.
    _signal(child.pid, signal.SIGTERM, os.killpg)
    notified = {child.pid}
    grace = time.monotonic() + grace_ms / 1000
    deadline = grace + 5
    with open(f"/proc/self/task/{os.getpid()}/children", encoding="ascii") as children:
        while True:
            _reap_available(child)
            children.seek(0)
            pids = list(map(int, children.read().split()))
            if not pids:
                return
            sig = signal.SIGTERM if time.monotonic() < grace else signal.SIGKILL
            for pid in pids:
                if sig == signal.SIGKILL or pid not in notified:
                    _signal(pid, sig)
                    notified.add(pid)
            if time.monotonic() >= deadline:
                raise TimeoutError("command tree cleanup unconfirmed")
            pump(POLL_INTERVAL)


def run_command(argv, cwd, env, timeout_ms, grace_ms, cancelled, output, cancel_fd=None,
                *, stop_on_exit=False):
    if cancelled():
        return None, False

    try:
        child = subprocess.Popen(
            argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, start_new_session=True,
        )
    except (OSError, ValueError) as error:
        output("stderr", str(error).encode())
        return None, False
    deadline = time.monotonic() + timeout_ms / 1000 if timeout_ms else None
    streams = (child.stdout, child.stderr)
    with child.stdout, child.stderr, selectors.DefaultSelector() as selector:
        for name, stream in zip(("stdout", "stderr"), streams):
            selector.register(stream, selectors.EVENT_READ, name)
        if cancel_fd is not None:
            selector.register(cancel_fd, selectors.EVENT_READ)
        disconnected = False

        def pump(wait):
            nonlocal disconnected
            for key, _ in selector.select(wait):
                if key.data is None:
                    disconnected = True
                    selector.unregister(key.fileobj)
                    continue
                data = os.read(key.fd, READ_SIZE)
                if data:
                    try:
                        output(key.data, data)
                    except BrokenPipeError:
                        disconnected = True
                else:
                    selector.unregister(key.fileobj)

        timed_out = False
        while True:
            # Keep the leader's PID owned until either reporting its exit or
            # using it to signal the command's process group.
            exited = os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
            if exited is not None:
                if stop_on_exit:
                    _stop(child, grace_ms, pump)
                    # Confirm with waitpid even if procfs listed no children.
                    if not _reap_available(child):
                        raise ChildProcessError("command tree cleanup unconfirmed")
                else:
                    _reap_available(child)
                break
            timed_out = deadline is not None and time.monotonic() >= deadline
            if timed_out or disconnected or cancelled():
                _stop(child, grace_ms, pump)
                break
            wait = POLL_INTERVAL if deadline is None else min(POLL_INTERVAL, deadline - time.monotonic())
            pump(max(0, wait))

        # EOF can belong to a background descendant. Read the bytes already
        # in each pipe at exit without waiting for another writer.
        for name, stream in zip(("stdout", "stderr"), streams):
            queued = array.array("i", [0])
            fcntl.ioctl(stream, termios.FIONREAD, queued, True)
            remaining = queued[0]
            while remaining:
                data = os.read(stream.fileno(), min(READ_SIZE, remaining))
                if not data:
                    break
                output(name, data)
                remaining -= len(data)
    return child.returncode, timed_out
