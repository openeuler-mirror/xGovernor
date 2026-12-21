"""Run a worktree command under its existing branch lock."""
import json
import os
import signal
import sys

stopping = False


def cancel(_signum, _frame):
    global stopping
    stopping = True


def main():
    lease, stop, receipt, timeout_ms, grace_ms, *command = sys.argv[1:]
    if lease.isdecimal():
        fd = int(lease)
        os.set_inheritable(fd, False)
    else:
        fd = os.open(lease, os.O_RDWR | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        with open(receipt, "x", encoding="ascii") as result:
            json.dump([None, False], result)
        return
    signal.signal(signal.SIGTERM, cancel)
    parent = os.getppid()
    if ctypes.CDLL(None, use_errno=True).prctl(1, signal.SIGTERM, 0, 0, 0) != 0 or os.getppid() != parent:
        raise RuntimeError("cannot bind worktree supervisor to its parent")
    env = json.load(sys.stdin)
    adopt_descendants()

    def output(name, data):
        stream = getattr(sys, name).buffer
        stream.write(data)
        stream.flush()

    code, timed_out = run_command(
        command, None, env, int(timeout_ms), int(grace_ms),
        lambda: stopping or os.path.exists(stop), output,
        # No writer may outlive the exclusive branch lock.
        stop_on_exit=True,
    )

    # Confirm cancellation and timeout cleanup even if procfs missed a child.
    try:
        os.waitpid(-1, os.WNOHANG)
    except ChildProcessError:
        pass
    else:
        raise ChildProcessError("worktree command cleanup unconfirmed")

    with open(receipt, "x", encoding="ascii") as result:
        json.dump([code, timed_out], result)


if __name__ == "__main__":
    main()
