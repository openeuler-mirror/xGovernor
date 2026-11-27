"""Lifecycle configuration for the MCTS stdio process."""
from xgovernor_sdk.lifecycle import RunRegistry as SdkRunRegistry
from xgovernor_sdk.protocol import CAPABILITIES, PluginManifest


_REQUIRED = ("snapshot", "fork", "agent_turn")
MANIFEST = PluginManifest(
    plugin_id="mcts",
    version="1.0.0",
    triggers=("/mcts",),
    required_capabilities=_REQUIRED,
    optional_capabilities=tuple(sorted(CAPABILITIES - set(_REQUIRED))),
)


class RunRegistry(SdkRunRegistry):
    def __init__(self, manifest=MANIFEST):
        super().__init__(manifest)
