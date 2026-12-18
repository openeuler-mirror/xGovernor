# OpenCode plugin

See the [installation guide](../../../docs/install.md#安装平台插件) and
[platform usage](../../../docs/usage.md#平台插件与-skill).

By default, the installer writes `plugins/xg-go.js`, `plugins/xg-go-view/`,
`commands/` and `skills/xg-go/` under the OpenCode configuration directory.

The installer owns the plugin, `commands/xg-go.md`, and Skill files recorded in
its manifest. Enter `/xg-go <goal>` in your repository. The plugin sends the
model and optional variant from the initiating message and reuses them on confirmation.
See the [MCP confirmation instructions](../../mcp/README.md) for missing
submodules and workspace uploads.

Use `/mcts-tree RUN_ID` to open a running or completed MCTS tree.
Omit the ID to pick a run.

Stopping live updates does not cancel the run. To resume, ask "Keep following
`RUN_ID`" in the same conversation using the original run ID. If exiting OpenCode
closes its local stdio MCP connection, xg-go cancels only active runs started over
that connection.

The plugin supports the V1 config hook and the V2 MCP transform API. It
launches `xg-go --config /absolute/path/config.json mcp --agent opencode`
using the configuration selected at installation. The plugin leaves the
user's JSON/JSONC configuration in place.

`--config-dir` sets the common root for `plugins/xg-go.js`,
`commands/xg-go.md`, `skills/xg-go/SKILL.md`, and `.xg-go-install.json`.
The default root is `$XDG_CONFIG_HOME/opencode` or `~/.config/opencode`.

For install or uninstall conflicts, see [Plugin file conflicts](../../README.md).

Run the installer test from the repository root.

```sh
python3 -m unittest discover -s orchestration/plugins/opencode -p test_install.py
```
