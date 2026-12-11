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
terminal, slave = pty.openpty()
fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 120, 0, 0))
child = subprocess.Popen([cli, "--config", config, "status", run, "--after-sequence", "0"],
                         stdin=slave, stdout=slave, stderr=slave)
try:
    output = b""
    deadline = time.monotonic() + 5
    while b"candidate" not in output:
        ready, _, _ = select.select([terminal], [], [], max(0, deadline - time.monotonic()))
        assert ready, output
        output += os.read(terminal, 65536)
    os.write(terminal, b"q")
    assert child.wait(timeout=5) == 0
finally:
    if child.poll() is None:
        child.kill()
        child.wait()
    os.close(slave)
    os.close(terminal)

snapshot = subprocess.check_output([cli, "--config", config, "status", run, "--json"], timeout=5)
value = json.loads(snapshot)
assert value["run"]["status"] == "running"
assert value["next_sequence"] >= 3
