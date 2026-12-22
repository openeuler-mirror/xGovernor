"""Validate role resources and resolve them within their installed packages."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping

PACKAGE_ROOT = Path(__file__).resolve().parents[1]


class LaunchSpecError(ValueError):
    """Raised when a launch spec or plugin manifest is invalid."""


def _require_relative_plugin_source(source: str) -> str:
    path = Path(source)
    if path.is_absolute():
        raise LaunchSpecError(f"profile source must be relative: {source}")
    if ".." in path.parts:
        raise LaunchSpecError(f"profile source must not contain '..': {source}")
    value = path.as_posix()
    if not value.startswith(("tasks/", "roles/")):
        raise LaunchSpecError(
            f"profile source must stay under tasks or roles/: {source}"
        )
    return value


def validate_manifest(payload: Any) -> dict[str, Any]:
    """Validate the profile manifest and return it if valid."""

    if not isinstance(payload, dict):
        raise LaunchSpecError("plugin manifest must be a JSON object")

    resource_root = payload.get("resource_root")
    if not isinstance(resource_root, str) or not resource_root:
        raise LaunchSpecError("plugin_manifest.resource_root is required")
    if Path(resource_root).is_absolute() or ".." in Path(resource_root).parts:
        raise LaunchSpecError("plugin_manifest.resource_root must be relative")

    modes = payload.get("modes")
    if not isinstance(modes, dict) or not modes:
        raise LaunchSpecError("plugin_manifest.modes must be a non-empty object")

    for mode_id, mode_config in modes.items():
        if not isinstance(mode_id, str) or not mode_id:
            raise LaunchSpecError("plugin_manifest mode names must be non-empty")
        if not isinstance(mode_config, dict):
            raise LaunchSpecError(f"mode {mode_id!r} must be an object")

        task_plugin_root = mode_config.get("task_plugin_root")
        if not isinstance(task_plugin_root, str) or not task_plugin_root:
            raise LaunchSpecError(f"mode {mode_id!r} needs task_plugin_root")
        _require_relative_plugin_source(f"{task_plugin_root}/")

        profiles = mode_config.get("profiles")
        if not isinstance(profiles, dict) or not profiles:
            raise LaunchSpecError(f"mode {mode_id!r} needs profiles")

        seen_sources: set[str] = set()
        for profile_id, profile in profiles.items():
            if not isinstance(profile_id, str) or not profile_id:
                raise LaunchSpecError("profile names must be non-empty")
            if not isinstance(profile, dict):
                raise LaunchSpecError(f"profile {profile_id!r} must be an object")
            if profile.get("owner") != "xgovernor":
                raise LaunchSpecError(
                    f"profile {profile_id!r} must be owned by xgovernor"
                )
            if not isinstance(profile.get("role"), str) or not profile["role"]:
                raise LaunchSpecError(f"profile {profile_id!r} needs a role")
            if "prompt_metadata" in profile and not isinstance(profile["prompt_metadata"], dict):
                raise LaunchSpecError(f"profile {profile_id!r} prompt_metadata must be an object")

            source = profile.get("source")
            if not isinstance(source, str) or not source:
                raise LaunchSpecError(f"profile {profile_id!r} needs a source")
            normalized = _require_relative_plugin_source(source)
            if normalized in seen_sources:
                raise LaunchSpecError(f"duplicate profile source: {normalized}")
            seen_sources.add(normalized)

    return payload


def load_manifest(extra_path: Path | None = None):
    manifest = json.loads(Path(__file__).with_name("profiles.json").read_text())
    if extra_path is not None:
        profiles = manifest["modes"]["generic"]["profiles"]
        for name, spec in json.loads(extra_path.read_text()).items():
            if name in profiles:
                raise LaunchSpecError(f"duplicate profile: {name}")
            profiles[name] = dict(spec, package_root=extra_path.parent.parent)
    return validate_manifest(manifest)


def manifest_mode(manifest: Mapping[str, Any], mode: str) -> dict[str, Any]:
    if not isinstance(manifest, Mapping):
        raise LaunchSpecError("invalid plugin manifest")
    modes = manifest.get("modes", {})
    if mode not in modes:
        raise LaunchSpecError(f"unknown mode: {mode}")
    mode_config = modes[mode]
    if not isinstance(mode_config, Mapping):
        raise LaunchSpecError(f"mode {mode!r} must be an object")
    return dict(mode_config)


def configure_profiles(host, mode, roles=(), *, manifest, plugin_id):
    profiles = manifest_mode(manifest, mode)["profiles"]
    for role in roles:
        if role not in profiles:
            raise LaunchSpecError(f"Unknown {plugin_id.upper()} role {role!r} for mode {mode!r}")
    if getattr(host, "profile_prompt", None) is None:
        host.profile_prompt = lambda name: resolve_profile_source(mode, name, manifest=manifest).read_text()
    host.profile_policies = {name: spec["tool_policy"] for name, spec in profiles.items() if "tool_policy" in spec}


def resolve_profile_source(
    mode: str,
    profile: str,
    *,
    manifest: Mapping[str, Any] | None = None,
) -> Path:
    manifest = manifest or load_manifest()
    mode_config = manifest_mode(manifest, mode)
    profiles = mode_config.get("profiles", {})
    if profile not in profiles:
        raise LaunchSpecError(f"unknown profile {profile!r} for mode {mode!r}")
    source = profiles[profile]["source"]
    normalized = _require_relative_plugin_source(source)
    package_root = profiles[profile].get("package_root", PACKAGE_ROOT)
    base = (package_root / manifest["resource_root"]).resolve()
    if normalized.startswith("tasks/"):
        import xgovernor_tasks
        base = Path(xgovernor_tasks.__file__).resolve().parent
        normalized = normalized.removeprefix("tasks/")
    path = (base / normalized).resolve()
    if not path.is_relative_to(base):
        raise LaunchSpecError(f"profile path outside package: {source}")
    return path
