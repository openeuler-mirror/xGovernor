# 执行平台

`xg-go` 通过执行平台在已配置的环境中运行 Agent 及其工具。

| 组件 | 职责 |
| --- | --- |
| [沙箱提供方](sandbox/README.md) | 置备并回收执行环境及其快照。 |
| [执行层](execution/README.md) | 将 Agent 绑定到执行环境，管理执行租约并支持取消回合。 |
| [Agent 运行时接入指南](docs/agent_runtime_guide.md) | 说明适配器使用的 Agent、沙箱与操作面接口。 |

求解者配置见 [OpenCode](agents/opencode-acp/README.md) 和 [xiaoO](agents/xiaoo/README.md)。
