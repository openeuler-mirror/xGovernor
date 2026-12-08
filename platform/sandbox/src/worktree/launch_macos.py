"""Start one user launchd job so its descendants share a private resource coalition."""
import array
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import uuid

guard, parent, *args = sys.argv[1:]
label = "local.xgovernor.worktree." + uuid.uuid4().hex
request = json.dumps([os.getcwd(), json.load(sys.stdin), args]).encode() + b"\n"
with tempfile.TemporaryDirectory(dir="/tmp") as directory, socket.socket(socket.AF_UNIX) as server:
    path = os.path.join(directory, "control")
    server.bind(path)
    server.listen(1)
    server.settimeout(0.2)
    subprocess.run(["/bin/launchctl", "submit", "-l", label, "--", sys.executable,
                    "-I", "-c", guard, path, label, str(os.getpid())], check=True)
    accepted = False
    try:
        deadline = time.monotonic() + 8
        while os.getppid() == int(parent):
            try:
                connection, _ = server.accept()
            except socket.timeout:
                if time.monotonic() >= deadline:
                    raise TimeoutError("worktree launchd supervisor did not connect")
                continue
            accepted = True
            with connection:
                fds = array.array("i", [1, 2])
                connection.sendmsg([b"F"], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, fds)])
                connection.sendall(request)
                connection.settimeout(0.2)
                while os.getppid() == int(parent):
                    try:
                        if connection.recv(1) != b"D":
                            raise RuntimeError("worktree supervisor exited without a receipt")
                        break
                    except socket.timeout:
                        continue
            break
    finally:
        # Once connected, the guard owns cleanup even if the worker disappears.
        if not accepted:
            subprocess.run(["/bin/launchctl", "remove", label], check=False)
