"""Bundled algorithm metadata and offline configuration schema assembly."""
import json
from pathlib import Path

RESOURCES = Path(__file__).parent / "resources"
CATALOG = json.loads((RESOURCES / "catalog.json").read_text())
ALGORITHMS = CATALOG["algorithms"]
PROFILE_ROLES = CATALOG["profile_roles"]  # true for roles accepting a turn template


def _require_local_references(value):
    if isinstance(value, dict):
        for key, child in value.items():
            if key in ("$ref", "$dynamicRef") and not child.startswith("#"):
                raise ValueError(f"unresolved schema reference: {child}")
            _require_local_references(child)
    elif isinstance(value, list):
        for child in value:
            _require_local_references(child)


def config_schema(path, name):
    schema = json.loads(path.read_text())
    spec = ALGORITHMS[name]
    if schema["$id"] != spec["schema"]:
        raise ValueError(f"{name}: configuration schema mismatch")
    common = json.loads((RESOURCES / "parameters.schema.json").read_text())
    definitions = common["$defs"]
    profile = definitions["prompt_profile"]["properties"]
    profile["roles"]["items"]["enum"] = list(PROFILE_ROLES)
    profile["turns"]["items"]["enum"] = [k for k, turn in PROFILE_ROLES.items() if turn]
    for key, field in schema["properties"].items():
        if "$ref" in field:
            if field["$ref"] != f'{common["$id"]}#/$defs/{key}':
                raise ValueError(f"unknown schema reference: {key}")
            schema["properties"][key] = definitions[key] | {k: v for k, v in field.items() if k != "$ref"}
    schema["$defs"] = {"roleSetting": definitions["roleSetting"], "roleName": {"enum": spec["roles"]}}
    _require_local_references(schema)
    return schema


def check_runtime(name, *, schema, validator, manifest, profiles, version, **kwargs):
    """Verify the same runtime arguments the plugin supplies to managed.serve."""
    from .bridge.launch_spec import resolve_profile_source
    spec = ALGORITHMS[name]
    if (version != spec["version"] or manifest.plugin_id != name or schema["$id"] != spec["schema"]
            or validator.schema["$id"] != spec["events"]):
        raise ValueError(f"{name}: installed plugin identity mismatch")
    for role in spec["roles"]:
        resolve_profile_source("generic", role, manifest=profiles).read_text()
