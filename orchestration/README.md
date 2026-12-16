# Orchestration

For installation and operation, see the [installation guide](../docs/install.md),
[CLI usage](../docs/usage.md), [MCP tools and confirmation](mcp/README.md), and
[configuration reference](../docs/configuration.md).

- [Run manager](run-manager/README.md) owns admission, durable run state
  and worker lifecycle.
- [CLI](cli/README.md) and [MCP](mcp/README.md) adapt requests to the same
  application entry. Platform plugins register the MCP application and
  [Skill](skills/xg-go/SKILL.md). Read the [OpenCode](plugins/opencode/README.md) or
  [xiaoO](plugins/xiaoo/README.md) guide, or view the
  [shared command template](plugins/opencode/commands/xg-go.md).
- [Execution contract](contract/README.md) defines the algorithm-facing interface.
  [Own backend](backends/own/README.md) implements it using the platform.
- [Algorithms](algorithms/mcts/README.md), [tasks](tasks/README.md) and the Python
  SDK run in the installed Python environment. The algorithms communicate with
  the worker over stdio.
- The [replay viewer](../docs/viewer.md) reads portable run records without execution
  access. [Compatibility tests](tests/README.md) cover the backend interface.

**Plugin file conflicts.** If installation or removal stops at an existing or
modified file, back up and inspect that path. Stop if unsure who owns it. If
you edited the installer-generated OpenCode plugin file `commands/xg-go.md`
without a backup of the original, you can move the edited file outside the
plugin directory and reinstall. Your edits stay in the moved file and are not
merged into the regenerated file. For shared configuration, check only the
conflicting entry. Never replace the whole configuration or edit
`.xg-go-install.json`.

```sh
cargo test --locked -p orchestration-cli -p orchestration-mcp -p orchestration-run-manager
```
