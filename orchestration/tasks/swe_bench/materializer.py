"""Prepare the SWE-bench workspace in an offline instance root."""

from __future__ import annotations

import re

from xgovernor_tasks.common.mode import MATERIALIZERS, register

NO_GIT_ROOT = "SWE_ROOT_WITHOUT_GIT"
TESTBED = "/testbed"
TESTBED_BIN = "/opt/miniconda3/envs/testbed/bin"


@register(MATERIALIZERS, "swe-instance")
def swe_instance(task) -> str:
    """Configure the command runner for the instance already at /testbed."""
    has_base_commit = re.fullmatch(r"[0-9a-fA-F]{40}", str(task.row.get("base_commit", "")))
    no_git_check = "true" if has_base_commit else (
        'echo "A Git-free SWE root requires a full base_commit in the task definition" >&2; exit 1'
    )
    return f'''set -euo pipefail
test -d {TESTBED}
{TESTBED_BIN}/python -c 'import pytest' || {{
  echo "The root template must include pytest in the testbed Python environment" >&2
  exit 1
}}
if [ ! -e {TESTBED}/.git ] && [ ! -L {TESTBED}/.git ]; then
  {no_git_check}
  runner="${{HOME:?The sandbox must provide a home directory}}/.swe-bench/run_in_instance.sh"
  mkdir -p "$(dirname "$runner")"
  cat > "$runner" <<'EOF'
#!/bin/bash
set -euo pipefail
export PATH={TESTBED_BIN}:$PATH
export PYTHONDONTWRITEBYTECODE=1
cd {TESTBED}
if [ "${{1:-}}" = pytest ]; then
    shift
    exec python -m pytest -p no:cacheprovider "$@"
fi
exec "$@"
EOF
  chmod +x "$runner"
  printf '%s %s\\n' {NO_GIT_ROOT} "$runner"
  exit 0
fi
test -d /testbed/.git
mkdir -p /home/user/workspace
if [ "$(readlink /home/user/workspace/repo)" != /testbed ]; then
  ln -sT /testbed /home/user/workspace/repo
fi
cat > /home/user/workspace/ensure_instance.sh <<'EOF'
#!/bin/bash
set -euo pipefail
test -d /testbed/.git
EOF
cat > /home/user/workspace/run_in_instance.sh <<'EOF'
#!/bin/bash
set -euo pipefail
export PATH=/opt/miniconda3/envs/testbed/bin:$PATH
cd /testbed
if [ "${{1:-}}" = pytest ]; then
    shift
    exec python -m pytest "$@"
fi
exec "$@"
EOF
chmod +x /home/user/workspace/ensure_instance.sh /home/user/workspace/run_in_instance.sh
'''
