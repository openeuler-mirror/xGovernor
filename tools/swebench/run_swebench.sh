#!/usr/bin/env bash
set -euo pipefail
script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_dir="$(dirname -- "$(dirname -- "$script_dir")")"
venv_dir="${XGOVERNOR_SWE_VENV:-${XDG_CACHE_HOME:-$HOME/.cache}/xgovernor/swebench-runner-venv}"
runner_python="${XGOVERNOR_SWE_PYTHON:-$venv_dir/bin/python}"

parser_python=python3
if [[ -x "$runner_python" ]]; then
    parser_python="$runner_python"
fi
help_text="$("$parser_python" -B -c '
import runpy
import sys

runpy.run_path(sys.argv[1])["parse_args"](sys.argv[2:])
' "$script_dir/run_swebench.py" "$@")"
if [[ -n "$help_text" ]]; then
    printf '%s\n' "$help_text"
    exit 0
fi

if [[ ! -x "$runner_python" ]]; then
    mkdir -p "$(dirname -- "$venv_dir")"
    if command -v uv >/dev/null 2>&1; then
        UV_CACHE_DIR="$(dirname -- "$venv_dir")/uv" uv venv --python '>=3.11' "$venv_dir"
    else
        python3 -m venv "$venv_dir"
    fi
fi
"$runner_python" -c 'import sys; sys.exit("Python 3.11+ is required") if sys.version_info < (3, 11) else None'
if ! "$runner_python" -c 'import importlib.metadata; assert importlib.metadata.version("swebench") == "4.1.0"' >/dev/null 2>&1; then
    if command -v uv >/dev/null 2>&1; then
        UV_CACHE_DIR="$(dirname -- "$venv_dir")/uv" uv pip install --python "$runner_python" -r "$script_dir/swebench-requirements.txt"
    else
        "$runner_python" -m pip install -r "$script_dir/swebench-requirements.txt"
    fi
fi
if ! "$runner_python" -c 'from xgovernor_tasks.swe_bench.official import evaluate_instance' >/dev/null 2>&1; then
    if command -v uv >/dev/null 2>&1; then
        UV_CACHE_DIR="$(dirname -- "$venv_dir")/uv" uv pip install --python "$runner_python" \
            -e "$repo_dir/orchestration/sdk" -e "$repo_dir/orchestration/tasks"
    else
        "$runner_python" -m pip install -e "$repo_dir/orchestration/sdk" -e "$repo_dir/orchestration/tasks"
    fi
fi
exec "$runner_python" "$script_dir/run_swebench.py" "$@"
