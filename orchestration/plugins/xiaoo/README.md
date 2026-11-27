# xiaoO plugin

See the [installation guide](../../../docs/install.md#安装平台插件) and
[platform usage](../../../docs/usage.md#平台插件与-skill).

The installer merges one server into `mcpServers` and stores its ownership
manifest beside the MCP file. It installs the shared Skill separately.
Uninstall validates the owned entry and Skill before removing them.

For a workspace upload, show the manifest and obtain confirmation. Send the
returned `workspace_approval` as `approval.workspace` with the same start
key. Copy `manifest_ref` unchanged as an opaque string. Request a new preview
after a workspace or upload credential change.

Run the installer test from the repository root.

```sh
python3 -m unittest discover -s orchestration/plugins/xiaoo -p test_install.py
```
