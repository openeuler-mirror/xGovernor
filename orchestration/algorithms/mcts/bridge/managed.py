"""MCTS configuration, presets and managed entry point."""
import json
from pathlib import Path

from xgovernor_tasks.common.imports import dependency_imports
from xgovernor_algorithm_common.bridge import managed

with dependency_imports(managed.parameter_error if __name__ == "__main__" else None):
    import jsonschema  # Check dependencies before importing SDK modules.
    from xgovernor_sdk.stdio_transport import StdioTransport

VERSION = "1"
SCHEMA_PATH = Path(__file__).resolve().parents[1] / "resources" / "run-config-v1.schema.json"
SCHEMA = json.loads(SCHEMA_PATH.read_text())
DEFAULTS = {key: spec["default"] for key, spec in SCHEMA["properties"].items() if "default" in spec}


def validate_parameters(parameters):
    effective = managed.validate_parameters(parameters, SCHEMA, DEFAULTS)
    for key in ("max_iters", "branching"):
        if effective[key] > 2**64 - 1:
            raise ValueError(f"{key} exceeds the unsigned 64-bit range")
    return effective


def normalize_parameters(layers):
    parameters = {}
    for layer in layers:
        if "preset" in layer:
            name = layer.pop("preset")
            preset = SCHEMA["x-presets"].get(name.lower()) if isinstance(name, str) else None
            if preset is None:
                raise ValueError("invalid preset")
            if preset:
                for key in ("fork_policy", "search_policy", "challenge", "challenge_mode"):
                    parameters[key] = DEFAULTS[key]
                parameters.update(preset)
        parameters.update(layer)
    return validate_parameters(parameters)


def main():
    with dependency_imports():
        from .event_validator import load_validator
        from .launch_spec import load_manifest
        from .lifecycle import MANIFEST
        from ..engine.executor import BenchmarkStrategy, RunExecutor

    managed.serve(manifest=MANIFEST, version=VERSION, schema=SCHEMA, validate=validate_parameters,
                  validator=load_validator(), profiles=load_manifest(), strategy_type=BenchmarkStrategy,
                  executor_type=RunExecutor, transport=StdioTransport())


if __name__ == "__main__":
    managed.validate_stdin(normalize_parameters)
