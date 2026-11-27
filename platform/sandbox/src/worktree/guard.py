"""Run a command and acknowledge only after all of its descendants exit."""

import ctypes
import fcntl
import json
import os
import signal
import subprocess
import sys
import time


stopping = False


def cancel(_signum, _frame):
    global stopping
    stopping = True


def main():
    lease, stop, receipt, timeout, encoded_env, *command = sys.argv[1:]
    fd = os.open(lease, os.O_RDWR | os.O_NOFOLLOW)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    signal.signal(signal.SIGTERM, cancel)
    prctl = ctypes.CDLL(None, use_errno=True).prctl
    parent = os.getppid()
    if prctl(1, signal.SIGTERM, 0, 0, 0) != 0 or os.getppid() != parent:
        raise RuntimeError("cannot bind worktree supervisor to its parent")
    # Adopt descendants even if they leave the original process group.
    if prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "cannot supervise worktree descendants")

    child = None
    code = None
    timed_out = False
    timeout_ms = int(timeout)
    try:
        if not stopping and not os.path.exists(stop):
            child = subprocess.Popen(command, env=json.loads(encoded_env))
            deadline = time.monotonic() + timeout_ms / 1000 if timeout_ms else None
            while not stopping and not os.path.exists(stop):
                result = os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
                if result is not None:
                    code = result.si_status if result.si_code == os.CLD_EXITED else None
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    timed_out = True
                    break
                time.sleep(0.01)
    except OSError as error:
        print(error, file=sys.stderr)
        code = 127
    finally:
        deadline = time.monotonic() + 5
        children_path = f"/proc/self/task/{os.getpid()}/children"
        while True:
            with open(children_path, encoding="ascii") as children:
                pids = children.read().split()
            if not pids:
                break
            for pid in pids:
                try:
                    os.kill(int(pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
            while True:
                try:
                    pid, _ = os.waitpid(-1, os.WNOHANG)
                    if pid == 0:
                        break
                except ChildProcessError:
                    break
            if time.monotonic() >= deadline:
                raise TimeoutError("worktree process tree did not exit")
            time.sleep(0.01)
        if child is not None:
            child.returncode = code if code is not None else -signal.SIGKILL

    with open(receipt, "x", encoding="ascii") as result:
        json.dump([code, timed_out], result)


if __name__ == "__main__":
    main()
