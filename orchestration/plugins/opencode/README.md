# OpenCode plugin

See the [installation guide](../../../docs/install.md#安装平台插件) and
[platform usage](../../../docs/usage.md#平台插件与-skill).

The installer owns the plugin, `commands/xg-go.md`, and Skill files recorded in
its manifest. Enter `/xg-go <goal>` in OpenCode to start the Skill workflow.
Confirm the goal and code source before the Agent submits the run.

The plugin supports the V1 config hook and the V2 MCP transform API. Local mode
launches `xg-go --config /absolute/path/config.json mcp` using the configuration
selected at installation. Remote mode connects to the configured HTTP MCP
endpoint and supplies its bearer and optional lease client ID. The plugin
leaves the user's JSON/JSONC configuration in place.

`--config-dir` sets the common root for `plugins/xg-go.js`,
`commands/xg-go.md`, `skills/xg-go/SKILL.md`, and `.xg-go-install.json`.
The default root is `$XDG_CONFIG_HOME/opencode` or `~/.config/opencode`.

## Remote session service

Set `XG_GO_MCP_URL` to the HTTP MCP endpoint and supply
`XGOVERNOR_BEARER_TOKEN`. For a session endpoint set `XG_GO_CLIENT_ID`
to the lease holder. [Platform usage](../../../docs/usage.md#平台插件与-skill)

When `xg_go_command` returns `confirmation_required`, show the preview,
including any missing submodules and upload manifest. Once the user agrees,
append `--confirm TOKEN` using `confirm_token` and retry with the same
arguments. Review a new preview if the workspace or credentials change.

Run the installer test from the repository root.

```sh
python3 -m unittest discover -s orchestration/plugins/opencode -p test_install.py
```
