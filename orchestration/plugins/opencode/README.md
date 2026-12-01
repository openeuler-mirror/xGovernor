# OpenCode plugin

See the [installation guide](../../../docs/install.md#安装平台插件) and
[platform usage](../../../docs/usage.md#平台插件与-skill).

The installer owns the plugin and Skill files recorded in its manifest. The
plugin supports the V1 config hook and the V2 MCP transform API. Local mode
launches `["xg-go", "mcp"]`; remote mode connects to the configured HTTP MCP
endpoint and supplies its bearer and optional lease client ID. The plugin
leaves the user's JSON/JSONC configuration in place.

## Remote session service

Set `XG_GO_MCP_URL` to the HTTP MCP endpoint and supply
`XGOVERNOR_BEARER_TOKEN`. For a session endpoint set `XG_GO_CLIENT_ID`
to the lease holder. [Platform usage](../../../docs/usage.md#平台插件与-skill)

For a workspace upload, show the manifest and obtain confirmation. Send the
returned `workspace_approval` as `approval.workspace` with the same start
key. Copy `manifest_ref` unchanged as an opaque string. Request a new preview
after a workspace or upload credential change.

Run the installer test from the repository root.

```sh
python3 -m unittest discover -s orchestration/plugins/opencode -p test_install.py
```
