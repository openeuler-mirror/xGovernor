# 编排层

安装与操作说明见[安装指南](../docs/install.md)、[使用指南](../docs/usage.md)、[MCP 工具与确认机制](mcp/README.md)和[配置参考](../docs/configuration.md)。

- [运行管理器](run-manager/README.md)负责任务准入、持久化运行状态和 worker 生命周期。
- [CLI](cli/README.md) 和 [MCP](mcp/README.md) 将请求适配到同一个应用入口。平台插件负责注册 MCP 应用和 [Skill](skills/xg-go/SKILL.md)。可查阅 [OpenCode](plugins/opencode/README.md) 或 [xiaoO](plugins/xiaoo/README.md) 插件说明，或查看[共享命令模板](plugins/opencode/commands/xg-go.md)。
- [执行契约](contract/README.md)定义面向算法的接口。[own 后端](backends/own/README.md)基于执行平台实现该契约。
- [算法](algorithms/mcts/README.md)、[任务包](tasks/README.md)和 Python SDK 运行在已安装的 Python 环境中。算法通过 stdio 与 worker 通信。
- [回放查看器](../docs/viewer.md)直接读取可移植的运行记录，不需要执行权限。[兼容性测试](tests/README.md)覆盖后端接口契约。

**插件文件冲突。** 如果安装或卸载因已有文件或已被修改的文件而中止，请先备份并检查该路径；无法确认文件归属时请停下核实。如果你编辑过安装器生成的 OpenCode 插件文件 `commands/xg-go.md` 且没有保留原文件备份，可先将修改后的文件移到插件目录外再重新安装——你的改动会留在移出的文件中，不会合并到重新生成的文件里。对于共享配置文件，只检查冲突条目，切勿整份替换配置或手动编辑 `.xg-go-install.json`。

```sh
cargo test --locked -p orchestration-cli -p orchestration-mcp -p orchestration-run-manager
```
