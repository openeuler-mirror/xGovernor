import json
import os
import stat
import sys
import tarfile
import tempfile

limit = int(sys.argv[1]) if sys.argv[1] else None
include_vcs = sys.argv[2] == 'true'
if len(sys.argv) == 4:
    path = sys.argv[3]
    fd = os.open(path, os.O_WRONLY | os.O_NOFOLLOW)
else:
    fd, path = tempfile.mkstemp(prefix='xgovernor-workspace-', suffix='.tar')
archive_path = os.path.realpath(path)
count = 0

class TooLarge(Exception):
    pass

class Bounded:
    def __init__(self, output):
        self.output = output
        self.size = 0

    def write(self, data):
        if limit is not None and self.size + len(data) > limit:
            raise TooLarge()
        self.size += len(data)
        return self.output.write(data)

try:
    with os.fdopen(fd, 'wb') as output:
        with tarfile.open(fileobj=Bounded(output), mode='w|', dereference=False) as archive:
            for path_in_workspace in iter_product_paths(include_vcs=include_vcs):
                if os.path.abspath(path_in_workspace) == archive_path:
                    continue
                mode = os.lstat(path_in_workspace).st_mode
                if not (stat.S_ISREG(mode) or stat.S_ISDIR(mode) or stat.S_ISLNK(mode)):
                    raise RuntimeError(f'unsupported workspace file type: {path_in_workspace}')
                archive.add(path_in_workspace, arcname=str(path_in_workspace), recursive=False)
                count += int(stat.S_ISREG(mode))
    print(json.dumps({'path': path, 'files': count, 'size': os.path.getsize(path)}))
except BaseException as error:
    os.unlink(path)
    if isinstance(error, TooLarge):
        sys.exit(42)
    raise
