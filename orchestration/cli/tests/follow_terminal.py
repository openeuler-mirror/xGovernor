"""Exercise the CLI screen with a live run and a real terminal."""
import json
import os
import pty
import select
import struct
import subprocess
import sys
import termios
import time
import fcntl

cli, config, run = sys.argv[1:]
observed = b"#3 candidate running"
leave_screen = b"\x1b[?1049l"

for key in (b"q", b"\x1b", b"\x03"):
    terminal, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 120, 0, 0))
    child = subprocess.Popen([cli, "--config", config, "status", run, "--after-sequence", "0"],
                             stdin=slave, stdout=slave, stderr=slave)
    os.close(slave)
    try:
        output = b""
        deadline = time.monotonic() + 5
        while observed not in output:
            ready, _, _ = select.select([terminal], [], [], max(0, deadline - time.monotonic()))
            assert ready, output
            output += os.read(terminal, 65536)
        os.write(terminal, key)
        assert child.wait(timeout=5) == 0
        while select.select([terminal], [], [], 0)[0]:
            try:
                output += os.read(terminal, 65536)
            except OSError:
                break
        assert leave_screen in output, output
        tail = output.split(leave_screen, 1)[1]
        assert observed in tail, output
        assert f"Detached. Resume with: xg-go status {run}".encode() in tail, output
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
        os.close(terminal)

for flags in ([], ["--json"]):
    snapshot = subprocess.check_output([cli, "--config", config, "status", run, *flags], timeout=5)
    assert json.loads(snapshot)["run"]["status"] == "running"
