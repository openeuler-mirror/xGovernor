# xiaoO plugin

See the [installation guide](../../../docs/install.md#安装平台插件) and
[platform usage](../../../docs/usage.md#平台插件与-skill).

By default, the installer writes commands under `~/.xiaoo/commands/` and the
Skill under `~/.xiaoo/skills/xg-go/`.

Explicit MCP settings and the workspace’s `.mcp.json` take precedence over user settings in xiaoO. Make sure the active configuration includes `xg-go`.

The installer merges one server into `mcpServers`. The installed registration
launches `xg-go --config /absolute/path/config.json mcp --agent xiaoo` using the configuration
selected at installation.

By default, the installer checks `[[mcp.servers]]` in `~/.config/xiaoo/config.toml`
for a server with `name` equal to `xg-go` and stops on a duplicate before writing
`mcpServers.xg-go` in `~/.config/xiaoo/mcp.json`. With `--config-dir`, both files are
in that directory.

To keep an existing server named `xg-go` in xiaoO, stop here. To let the installer
register xg-go instead, back up and inspect `config.toml` first. Rename only that
server to an unused name. Retry `xg-go install --target xiaoo` using the original
`--config-dir` if specified. Restart xiaoO after registration succeeds.

If `mcp.json` contains a conflicting `mcpServers.xg-go` entry, back up the file.
Keep a custom entry if needed. Do not overwrite the whole file or bypass ownership
checks.

The installer keeps `.xg-go-install.json` in the same configuration directory.
Changing this directory does not move the commands or Skill. A second config root
under the same account will encounter the first root's Skill as an unowned
file. Uninstall validates the owned entry and Skill before removing them.

For install or uninstall conflicts, see [Plugin file conflicts](../../README.md).

See the [MCP confirmation instructions](../../mcp/README.md) for missing
submodules and workspace uploads.
