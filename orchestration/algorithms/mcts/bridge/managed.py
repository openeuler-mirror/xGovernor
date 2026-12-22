"""Run configuration and event bridge for the durable stdio host."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from xgovernor_tasks.common.imports import dependency_imports


def parameter_error(detail):
    # Consume the request before returning the validator's existing error string.
    sys.stdin.buffer.read()
    print(json.dumps(detail))
    sys.exit(0)


with dependency_imports(parameter_error if __name__ == "__main__" else None):
    import jsonschema
    from xgovernor_sdk.stdio_transport import StdioTransport

SCHEMA_PATH = Path(__file__).resolve().parents[1] / "resources" / "run-config-v1.schema.json"
SCHEMA = json.loads(SCHEMA_PATH.read_text())
DEFAULTS = {key: spec["default"] for key, spec in SCHEMA["properties"].items() if "default" in spec}


def validate_parameters(parameters):
    jsonschema.validate(parameters, SCHEMA)
    # JSON Schema also accepts integral numbers such as 2.0. Normalize before scheduling.
    effective = DEFAULTS | parameters
    for key, spec in SCHEMA["properties"].items():
        if spec.get("type") == "integer" and key in effective:
            effective[key] = int(effective[key])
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


def validate_admission(payload):
    if isinstance(payload, dict):
        from xgovernor_mcts.roles.prompt_profile import validate_snapshot
        validate_snapshot(payload["snapshot"])
        payload = payload["layers"]
    return normalize_parameters(payload)


def main():
    with dependency_imports():
        from xgovernor_mcts.bridge.event_validator import load_validator
        from xgovernor_mcts.bridge.lifecycle import RunRegistry
        from xgovernor_mcts.bridge.server import LifecycleServer
        from xgovernor_mcts.engine.executor import BenchmarkStrategy, RunExecutor
        from xgovernor_tasks.common.mode import MODES

    runtime = json.loads(Path(os.environ["XGOVERNOR_TASK_RUNTIME"]).read_text())
    request = runtime["request"]
    algorithm = request["config"]["algorithm"]
    if (algorithm["namespace"] != "mcts" or algorithm["version"] != "1"
            or algorithm["schema"] != SCHEMA["$id"]):
        raise ValueError("expected MCTS configuration version 1")
    parameters = validate_parameters(algorithm["parameters"])
    temporary = Path("tmp").resolve()
    temporary.mkdir(exist_ok=True)
    os.environ["TMPDIR"] = str(temporary)
    task_config = parameters["task"]
    with dependency_imports():
        spec = MODES.get(task_config["mode"])

    profile = None
    if "prompt_profile" in parameters:
        from xgovernor_mcts.roles.prompt_profile import ProfileRenderer, load_snapshot
        profile = load_snapshot(parameters["prompt_profile"])

    def strategy_factory(params):
        arguments = dict(task_config.get("arguments", {}))
        arguments.setdefault("goal", params["goal"])
        arguments["goal"] = "\n\n".join(dict.fromkeys(
            text for text in (params["goal"], arguments["goal"], params["content"]) if text
        ))
        arguments.setdefault("task_id", params["run_id"])
        task = spec.loader()(spec, **arguments)
        renderer = ProfileRenderer(task, params, profile) if profile else None
        return BenchmarkStrategy(task, renderer=renderer, oracle=getattr(task, "oracle_host_path", None),
                                 evaluation_version=f"{spec.id}:{spec.scorer}:v1")

    def executor_factory(params, transport, emit, *, strategy):
        return RunExecutor(params, transport, emit, strategy=strategy, managed_parameters=parameters)

    validator = load_validator()

    class ManagedRegistry(RunRegistry):
        def initialize(self, params):
            return {**super().initialize(params), "event_schema": validator.schema["$id"]}

        def emit(self, method, params):
            event = params.get("event")
            if event is None:
                data = {k: v for k, v in params.items()
                        if k not in ("run_id", "plugin_id", "sequence", "result")}
                event = {"type": "extension", "payload": {
                    "namespace": self.manifest.plugin_id, "version": algorithm["version"],
                    "schema": validator.schema["$id"], "name": method, "data": data,
                }}
            validator.validate(event)
            return super().emit(method, params)

    LifecycleServer(StdioTransport(), ManagedRegistry(), executor_factory=executor_factory,
                    strategy_factory=strategy_factory).serve_forever()


if __name__ == "__main__":
    # Admission sends defaults, deployment settings and request overrides in order.
    try:
        result = validate_admission(json.load(sys.stdin.buffer))
    except jsonschema.ValidationError as error:
        detail = error.message if error.validator in ("required", "additionalProperties") else error.validator
        result = f"invalid algorithm parameter {error.json_path}: {detail}"
    except ValueError as error:
        result = str(error)
    print(json.dumps(result))
