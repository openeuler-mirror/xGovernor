#!/bin/sh
set -eu

testbed_python=/opt/miniconda3/envs/testbed/bin/python
if ! "$testbed_python" -c 'import pytest' 2>/dev/null; then
    "$testbed_python" -m pip install --disable-pip-version-check --no-cache-dir pytest
fi
"$testbed_python" -c 'import pytest; print(pytest.__version__)'
