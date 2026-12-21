"""Container-only initialization, invoked by the provider before exposing tools."""
import os
import shutil
import tempfile
import sys
from pathlib import Path

with open('/proc/self/status', encoding='ascii') as status_file:
    status = dict(line.split(':', 1) for line in status_file if ':' in line)
if (os.geteuid() != 0
        or any(int(status[key], 16) != 1 for key in ('CapBnd', 'CapPrm', 'CapEff'))
        or status['NoNewPrivs'].strip() != '1'
        or status['Seccomp'].strip() != '2'):
    raise PermissionError('bootstrap requires only CHOWN with seccomp and no-new-privileges')

workspace = Path(sys.argv[1])
# Bootstrap deliberately does not recursively change ownership of system trees.
if workspace == Path('/') or workspace.is_symlink():
    raise ValueError('bootstrap requires a non-root, non-symlink workspace directory')
workspace.mkdir(parents=True, exist_ok=True)
if not workspace.is_dir():
    raise ValueError('workspace is not a directory')

# Tool processes run as this uid:gid; the provider passes the configured user.
# Images owned by another user keep that owner instead of being copied to 10001.
spec = sys.argv[2] if len(sys.argv) > 2 else '10001:10001'
parts = spec.split(':')
if len(parts) != 2 or not all(
    part.isascii() and part.isdigit() and len(part) <= 10 and 0 < int(part) <= 2147483647
    for part in parts
):
    raise ValueError('tool user must be decimal uid:gid, each in 1..2147483647')
tool_uid, tool_gid = int(parts[0]), int(parts[1])

for name in ('helper.py', 'command_tree.py'):
    helper = Path('/usr/local/lib/xgovernor') / name
    helper.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_helper = tempfile.mkstemp(prefix=f'.{name}.', dir=helper.parent)
    try:
        with os.fdopen(fd, 'wb') as stream, (Path('/opt/xgovernor-bootstrap') / name).open('rb') as source:
            shutil.copyfileobj(source, stream)
        os.chmod(temporary_helper, 0o555)
        os.replace(temporary_helper, helper)
    finally:
        Path(temporary_helper).unlink(missing_ok=True)
python = Path('/usr/local/bin/python3')
python.parent.mkdir(parents=True, exist_ok=True)
if os.path.realpath(python) != os.path.realpath(sys.executable):
    if python.exists() or python.is_symlink():
        python.unlink()
    python.symlink_to(sys.executable)

home = Path('/home/agent')
home.mkdir(parents=True, exist_ok=True)
for root in (workspace, home):
    # Never follow repository symlinks into other parts of the image.
    paths = [root]
    for directory, dirs, files in os.walk(root, followlinks=False):
        paths.extend(Path(directory) / name for name in dirs + files)
    for path in paths:
        info = path.lstat()
        if info.st_uid != tool_uid or info.st_gid != tool_gid:
            os.chown(path, tool_uid, tool_gid, follow_symlinks=False)
print('xgovernor bootstrap complete')
