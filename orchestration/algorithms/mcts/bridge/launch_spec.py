"""MCTS roles and independent benchmark launch command."""
from pathlib import Path
from typing import Any, Mapping

from xgovernor_algorithm_common.bridge import launch_spec
from xgovernor_algorithm_common.bridge.launch_spec import LaunchSpecError, manifest_mode
from .lifecycle import MANIFEST

validate_manifest = launch_spec.validate_manifest
ENTRYPOINT = ["python", "-m", "xgovernor_mcts.engine.main"]


def load_manifest():
    return launch_spec.load_manifest(Path(__file__).with_name("plugin_manifest.json"))


def configure_profiles(host, mode, roles=()):
    launch_spec.configure_profiles(host, mode, roles, manifest=load_manifest(), plugin_id=MANIFEST.plugin_id)


def build_command(
    mode: str,
    request: Mapping[str, Any] | None = None,
    *,
    manifest: Mapping[str, Any] | None = None,
) -> list[str]:
    """Build the command for the registered generic task."""
    manifest_mode(manifest or load_manifest(), mode)
    if mode != "generic":
        raise LaunchSpecError(f"no launch command configured for mode: {mode}")
    request = request or {}
    if not request.get("task_id"):
        raise LaunchSpecError("generic launch requires task_id")
    command = [*ENTRYPOINT, "--mode", mode, "--task-id", str(request["task_id"])]
    for key in ("goal", "task_spec"):
        if key in request:
            command.extend(["--" + key.replace("_", "-"), str(request[key])])
    return command
