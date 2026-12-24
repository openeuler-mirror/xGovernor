# platform-contracts-agent

`AgentRuntime` 定义宿主与 Agent 运行时之间的接口，包括启动、附着、停止、健康检查、回合提交与取消、交互以及状态导出与恢复。每个已接受的回合必须产生且只产生一个终态事件。

xiaoO 和 OpenCode 通过 `AcpAgent` 接入共享的 `AcpRuntime`。运行时通过 `RuntimeExecutionContext` 使用宿主注入的 `OperationBackend`。执行环境的创建、恢复、快照与删除由宿主通过 `InstanceManager` 完成。

本 crate 不依赖管理器、后端或具体运行时。
