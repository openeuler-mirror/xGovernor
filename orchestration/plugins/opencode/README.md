# OpenCode 插件

安装与用法见[安装平台插件](../../../docs/install.md#安装平台插件)和[平台插件与 Skill](../../../docs/usage.md#平台插件与-skill)。

默认情况下，安装器会在 OpenCode 配置目录下写入 `plugins/xg-go.js`、`plugins/xg-go-view/`、`commands/` 和 `skills/xg-go/`。

安装器管理其清单中记录的插件、`commands/xg-go.md` 和 Skill 文件。在仓库对话中输入 `/xg-go <目标>` 即可发起任务。插件会自动附带发起消息所用的模型及可选变体，并在确认后复用。缺失子模块和工作区上传的确认流程见 [MCP 确认说明](../../mcp/README.md)。

使用 `/mcts-tree RUN_ID` 可查看运行中或已完成的 MCTS 搜索树；省略 ID 则弹出运行列表供选择。

停止实时刷新不会取消运行。如需继续查看，在同一对话中使用原运行 ID 回复「继续跟随 `RUN_ID`」即可。如果退出 OpenCode 导致本机 stdio MCP 连接关闭，`xg-go` 仅取消通过该连接启动的活跃运行。

插件同时支持 V1 配置钩子和 V2 MCP 转换 API，会使用安装时选定的配置启动 `xg-go --config /absolute/path/config.json mcp --agent opencode`，并保持用户原有的 JSON/JSONC 配置不变。

`--config-dir` 指定 `plugins/xg-go.js`、`commands/xg-go.md`、`skills/xg-go/SKILL.md` 和 `.xg-go-install.json` 的共同根目录，默认为 `$XDG_CONFIG_HOME/opencode` 或 `~/.config/opencode`。

遇到安装或卸载冲突时，见[插件文件冲突](../../README.md)。

在仓库根目录运行安装器测试：

```sh
python3 -m unittest discover -s orchestration/plugins/opencode -p test_install.py
```
