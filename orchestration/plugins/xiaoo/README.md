# xiaoO plugin

See the [installation guide](../../../docs/install.md#安装平台插件) and
[platform usage](../../../docs/usage.md#平台插件与-skill).

The installer merges one server into `mcpServers`. The installed registration
launches `xg-go --config /absolute/path/config.json mcp` using the configuration
selected at installation.

`--config-dir` sets the root for `mcp.json` and `.xg-go-install.json` and
defaults to `~/.config/xiaoo`. The Skill always goes to
`~/.xiaoo/skills/xg-go/SKILL.md`, where xiaoO discovers it. A second config root
under the same account will encounter the first root's Skill as an unowned
file. Uninstall validates the owned entry and Skill before removing them.

When `xg_go_command` returns `confirmation_required`, show the preview,
including any missing submodules and upload manifest. Once the user agrees,
append `--confirm TOKEN` using `confirm_token` and retry with the same
arguments. Review a new preview if the workspace or credentials change.

Run the installer test from the repository root.

```sh
python3 -m unittest discover -s orchestration/plugins/xiaoo -p test_install.py
```
