# xiaoO 插件

安装与用法见[安装平台插件](../../../docs/install.md#安装平台插件)和[平台插件与 Skill](../../../docs/usage.md#平台插件与-skill)。

默认情况下，安装器会将命令写入 `~/.xiaoo/commands/`，将 Skill 写入 `~/.xiaoo/skills/xg-go/`。

在 xiaoO 中，显式 MCP 配置及工作区的 `.mcp.json` 优先级高于用户级设置；请确认当前生效的配置包含 `xg-go`。

安装器会在 `mcpServers` 中合并一条服务配置，使用安装时选定的配置启动 `xg-go --config /absolute/path/config.json mcp --agent xiaoo`。

默认情况下，安装器会先检查 `~/.config/xiaoo/config.toml` 的 `[[mcp.servers]]` 中是否已存在 `name` 为 `xg-go` 的服务；若重名则中止，不会写入 `~/.config/xiaoo/mcp.json` 的 `mcpServers.xg-go`。使用 `--config-dir` 时，这两个文件都位于指定目录下。

如需保留 xiaoO 中已有的同名 `xg-go` 服务，请在此停下。若希望由安装器注册 `xg-go`，请先备份并检查 `config.toml`，仅将该已有服务改名为未占用的名称，再按原 `--config-dir`（如有）重新运行 `xg-go install --target xiaoo`，注册成功后重启 xiaoO。

若 `mcp.json` 中已有冲突的 `mcpServers.xg-go` 条目，请先备份该文件；如需保留自定义条目则不要覆盖整份文件，也不要绕过归属检查。

安装器在同一配置目录下维护 `.xg-go-install.json`。更改该目录不会移动命令或 Skill；同一账号下再使用第二个配置根目录时，会把首个根目录的 Skill 视为非本安装器归属的文件。卸载前会校验归属条目和 Skill 再执行移除。

遇到安装或卸载冲突时，见[插件文件冲突](../../README.md)。

缺失子模块和工作区上传的确认流程见 [MCP 确认说明](../../mcp/README.md)。

MCTS 和 BoN 都可用 `--prompt-profile NAME` 选择配置中的提示词，或在 MCP 请求中指定 `prompt_profile`。确认时保留名称，不传模板正文。
