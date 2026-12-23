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


def load_validator(path):
    with dependency_imports():
        import jsonschema
    schema = json.loads(path.read_text())
    validator = jsonschema.Draft202012Validator(schema)
    validator.check_schema(schema)
    return validator


def validate_parameters(parameters, schema, defaults):
    import jsonschema
    jsonschema.validate(parameters, schema)
    # JSON Schema also accepts integral numbers such as 2.0. Normalize before scheduling.
    effective = defaults | parameters
    for key, spec in schema["properties"].items():
        if spec.get("type") == "integer" and key in effective:
            effective[key] = int(effective[key])
    return effective


def validate_admission(payload, normalize_parameters):
    if isinstance(payload, dict):
        from xgovernor_algorithm_common.roles.prompt_profile import validate_snapshot
        validate_snapshot(payload["snapshot"])
        payload = payload["layers"]
    return normalize_parameters(payload)


def validate_stdin(normalize_parameters):
    import jsonschema
    # Admission sends defaults, deployment settings and request overrides in order.
    try:
        result = validate_admission(json.load(sys.stdin.buffer), normalize_parameters)
    except jsonschema.ValidationError as error:
        detail = error.message if error.validator in ("required", "additionalProperties") else error.validator
        result = f"invalid algorithm parameter {error.json_path}: {detail}"
    except ValueError as error:
        result = str(error)
    print(json.dumps(result))


def serve(*, manifest, version, schema, validate, validator, profiles,
          strategy_type, executor_type, transport, initial_policy=None):
    with dependency_imports():
        from xgovernor_sdk.lifecycle import RunRegistry
        from xgovernor_tasks.common.mode import MODES
        from .server import LifecycleServer

    runtime = json.loads(Path(os.environ["XGOVERNOR_TASK_RUNTIME"]).read_text())
    request = runtime["request"]
    algorithm = request["config"]["algorithm"]
    if (algorithm["namespace"] != manifest.plugin_id or algorithm["version"] != version
            or algorithm["schema"] != schema["$id"]):
        raise ValueError(f"expected {manifest.plugin_id.upper()} configuration version {version}")
    parameters = validate(algorithm["parameters"])
    temporary = Path("tmp").resolve()
    temporary.mkdir(exist_ok=True)
    os.environ["TMPDIR"] = str(temporary)
    task_config = parameters["task"]
    with dependency_imports():
        spec = MODES.get(task_config["mode"])

    profile = None
    if "prompt_profile" in parameters:
        from xgovernor_algorithm_common.roles.prompt_profile import ProfileRenderer, load_snapshot
        profile = load_snapshot(parameters["prompt_profile"])

    def strategy_factory(params):
        arguments = dict(task_config.get("arguments", {}))
        arguments.setdefault("goal", params["goal"])
        arguments["goal"] = "\n\n".join(dict.fromkeys(
            text for text in (params["goal"], arguments["goal"], params["content"]) if text
        ))
        arguments.setdefault("task_id", params["run_id"])
        task = spec.loader()(spec, **arguments)
        renderer = ProfileRenderer(task, params, profile, manifest=profiles) if profile else None
        return strategy_type(task, renderer=renderer, initial_policy=initial_policy, oracle=getattr(task, "oracle_host_path", None),
                             evaluation_version=f"{spec.id}:{spec.scorer}:v1")

    def executor_factory(params, transport, emit, *, strategy):
        return executor_type(params, transport, emit, strategy=strategy, managed_parameters=parameters)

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

    LifecycleServer(transport, ManagedRegistry(manifest), executor_factory=executor_factory,
                    strategy_factory=strategy_factory).serve_forever()
