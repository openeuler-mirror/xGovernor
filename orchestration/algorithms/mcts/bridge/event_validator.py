"""Validate managed event envelopes against the installed MCTS schema."""
from __future__ import annotations

import json
from pathlib import Path
import sys

from xgovernor_tasks.common.imports import dependency_imports

with dependency_imports():
    import jsonschema
    from xgovernor_sdk.stdio_transport import receive


def load_validator():
    schema = json.loads((Path(__file__).resolve().parents[1] /
                         "resources" / "events-v1.schema.json").read_text())
    validator = jsonschema.Draft202012Validator(schema)
    validator.check_schema(schema)
    return validator


def main():
    validator = load_validator()
    while (line := receive(sys.stdin.buffer)) is not None:
        try:
            validator.validate(json.loads(line))
            response = {"valid": True}
        except (ValueError, jsonschema.ValidationError):
            response = {"valid": False}
        print(json.dumps(response), flush=True)


if __name__ == "__main__":
    main()
