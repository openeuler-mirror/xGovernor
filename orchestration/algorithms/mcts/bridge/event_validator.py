"""Validate managed event envelopes against the installed MCTS schema."""
from __future__ import annotations

import json
from pathlib import Path

from xgovernor_tasks.common.imports import dependency_imports

with dependency_imports():
    import jsonschema


def load_validator():
    schema = json.loads((Path(__file__).resolve().parents[1] /
                         "resources" / "events-v1.schema.json").read_text())
    validator = jsonschema.Draft202012Validator(schema)
    validator.check_schema(schema)
    return validator
