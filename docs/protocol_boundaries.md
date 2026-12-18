# 协议边界

[编排层](../orchestration/README.md)通过执行接口使用后端。[own 后端](../orchestration/backends/own/README.md)将 Agent 运行时与工作区绑定，协调分支、快照和资源回收。

## 协议 crate

### `platform-contracts-agent`

这是 host 与 agent runtime 之间的 runtime contract。`AgentRuntime` 负责：

- `start`、`attach`、`stop`、`check_alive`
- `submit_turn`、`answer_interaction`、`cancel`
- `export_state`、`load_state`
- runtime capability 声明和标准化 runtime event

`RuntimeExecutionContext` 包含宿主注入的 `operation_backend` 和 `network_policy`，不包含 `InstanceManager` 或快照管理接口。

worker 的 NDJSON 控制消息 (`WorkerRequest` / `WorkerResponse`) 也是 runtime protocol 的内部公共合同。worker 崩溃统一映射为 `RuntimeError::WorkerUnavailable`。

### `platform-contracts-sandbox`

这是 `InstanceManager` 与基础设施 provider 之间的控制面合同：create、load、pause、checkpoint、delete、inspect 及 provider capability。它不依赖具体的 Agent 运行时。

### `platform-contracts-operation`

这是 provider 实例启动后提供给 runtime 的操作面 trait，包含 exec、filesystem、search、path、export 和 permission 能力。它不负责 provider 生命周期，也不负责 runtime 生命周期。

## 工作区和运行时状态

[实例管理器](../platform/sandbox/src/quota/README.md)通过 `ProviderLifecycle` 管理环境，通过 `OperationAttach` 取得操作接口。运行时从 `RuntimeExecutionContext` 接收操作接口，不持有实例管理器。

搜索分支的工作区快照由执行环境提供，Agent 的对话状态由运行时导出和恢复。后端在创建和恢复快照前核对所需能力。实现适配器时参见[运行时接入指南](../platform/docs/agent_runtime_guide.md)。
