# 编排契约

本 crate 包含共享类型定义与 `execution::ExecutionBackend` trait，不包含具体的执行或运行管理实现。`run` 定义了五项共享入口动作：`start`、`status`、`cancel`、`result` 和 `list`；`event` 定义了持久化、支持游标寻址的运行事件及带命名空间的算法扩展。

`rpc` 将执行请求与作业通知映射到现有的 `mcts-rpc-v1` JSON-RPC 形态；`plugin.*` 仍保留作为算法生命周期的线协议命名。算法专属配置位于 `config.algorithm.parameters`，归属带版本号的命名空间和 schema。后端的 `execution::ForkRequest.network_policy` 是必填的 `NetworkPolicy`，没有默认值。运行管理从持久化运行记录中加载生效策略（已解析的任务默认值或用户覆盖值）。算法插件不能向 `host.fork` 传入 `offline`；运行管理校验运行 ID 授权，并将持久化策略应用于每个分支。宿主发起的分支（包括评分与正式评测）均通过 `RunConfig::fork_request` 使用同一份已记录配置，无论是否继承对话历史，评测不享有例外。

在线协议上，`Unsupported` 归类为 `INCOMPATIBLE_PROTOCOL`（-32008）：既有错误分类已涵盖“所需能力不可用”，不会把 -32008 重新定义为新错误。`data.kind = "rejected"` 与 `data.code = "unsupported"` 用于标识后端能力拒绝，而协议/版本不兼容保留既有分类语义。

幂等键按运行和方法划分作用域，在结果不确定时仍持久保留，直至运行回收完成。同一幂等键搭配不同参数会报冲突。结果未知的操作会携带其操作标识，宿主在重试或清理前通过 `reconcile` 按该标识对账。`Pending` 和 `Unknown` 既不代表成功，也不代表资源不存在。`wait_job` 和 `reconcile` 属于后端侧查询，不是额外的算法 RPC。

Agent 回合与命令执行先返回回执，随后按序发送 `host.job.*` 通知。命令非零退出属于已完成的执行；执行超时、传输失败和取消不得折算为零分。取消已受理与已确认停止是两个独立阶段。清理必须等待确认停止，保留未决资源标识，并在记录的有效期内保留已选中的快照和产物。

各后端实现须强制保障归属校验、能力准入、分支互斥、有限超时、快照一致性和所请求的网络策略。能力声明必须反映实际保障（包括部署隔离级别）；不支持的需求直接拒绝，不做静默降级。模型凭据仅归宿主/Agent 适配器持有，严禁写入分支文件、对话状态、事件载荷或日志。

运行管理还会调用四项仅限宿主使用的操作，它们不属于算法 RPC 方法。`PrepareRoot` 接受镜像/模板引用、Git 仓库及不可变提交（或已有快照）、工作目录和已记录的网络策略，返回归属本次运行的不可变快照。工作区包携带 `content_base64`、完整的结构化 `manifest` 以及 `confirmation`（该清单的 SHA-256）。`PrepareWorkspacePackage` 在 `PrepareRoot` 之外显式声明对该来源的支持；未声明此能力的后端必须以 `Unsupported` 拒绝。置备前必须校验有界归档字节数、归档摘要、清单中的每个文件以及确认绑定。清单包含所选提供方与非涉密配置指纹；入口必须在受理前对照当前配置重新校验两者并复查源文件内容。已确认的工作区包是不可变输入，不授予读取任意宿主路径的权限。上传到归属该操作的沙箱暂存区后，使用安全解压器原子发布全新工作区，无论成功或失败都移除暂存区，并返回归属本次运行的不可变快照，绝不返回残缺根节点。工作区包字节不得进入持久化变更参数、日志或运行记录，仅持久化其摘要和清单/确认标识。worker 上传前会从本机仓库重新准备已批准的快照；归档字节仅在操作期间驻留内存，消费后即丢弃。初始任务根节点描述由运行管理器配置提供。

`RenewRunLease` 在置备根节点前建立租约，并按正数 `ttl_ms` 周期性续期。每次续期使用新的幂等键；重试旧键返回其原始过期时间。租约过期后，后端独立停止作业并回收全部运行资源。`ReclaimRun` 在释放前等待在途作业停止，返回 `complete`、`unknown` 或 `failed`；`unknown` 和 `failed` 会保留资源标识，`complete` 则无残留。已导出到运行目录的产物在回收后继续保留。不支持租约的后端不声明 `RenewRunLease`；准入阶段核对运行需求，绝不静默忽略必需的租约。trait 默认实现将这些新增能力显式拒绝为 `Unsupported`。

`ExportWorkspace` 接受归属本次运行的快照或分支、经管理器授权的运行目录、相对目标路径和字节上限，写出一致且完整的 tar 归档（包含已跟踪文件与新增文件，默认排除 `.git`，传入 `include_vcs_metadata` 时显式包含仓库元数据）。路径必须停留在运行目录内且不得通过符号链接逃逸，发布须原子完成且不得覆盖其他操作的目标文件。返回归档大小、普通文件数量和小写 SHA-256。超出归档上限时返回 `ExportTooLarge`（线协议为 invalid params，`data.code=export_too_large`），且不留下残缺目标文件。既有 `diff` 继续负责提供补丁。

以上四项入口均采用变更上下文，遵循既有幂等性、超时、归属校验与结果未知对账规则。其方法标识分别为 `host.prepare_root`、`host.renew_run_lease`、`host.reclaim_run` 和 `host.export_workspace`；带类型的成功对账结果包含在 `MutationResult` 中，且不改变已有方法的行为。

算法线协议使用 `rpc::WireCapability`（含 `job_progress`），后端能力声明使用 `execution::Capability`。仅宿主使用的根节点、租约、回收和导出能力绝不进入算法握手。仅当宿主实际推送进度时才声明 `job_progress`，其载荷与算法注册表的用量和批次统计保持一致；输出增量要求流名称非空。后端取消状态区分 `cancelling`、`stopped`、`completed` 和 `failed`；线协议将 `stopped` 映射为 `failed`（已确认取消），对已先期完成的作业保留 `completed`，且绝不发送 `stopped`。

算法生命周期响应类型沿用既有状态词汇；`AlgorithmRunStatus` 不包含仅管理器使用的 `interrupted` 状态。等待结果保留可选的 `reason`、`findings` 和 `required_input`。

结果不确定的变更会在有界后端调用超时内按原标识对账。若仍未决，worker 会终止算法并在清理前记录运行失败及未决的操作/资源标识，不返回可能诱导换键重试的普通 RPC 错误。`RpcError::try_from` 拒绝 `OutcomeUnknown`，强制调用方显式处理。

运行准入失败时返回 `run::RunError`（含 `code`、`message`），不生成运行 ID。CLI 与 MCP 适配器返回一致的 JSON 拒绝结构。后端选择、能力不匹配、工作区审批不匹配和启动键冲突均有稳定错误码。隔离级别满足顺序为 `none`、`workspace`、`container`、`sandbox`：裸 worktree 无安全隔离，Docker 与宿主机共享内核（`container`），E2B 提供沙箱边界（`sandbox`）。能力声明须如实反映部署保障。需求项包含 `can_reset_history`；若后端不支持该能力，准入阶段必须拒绝不继承历史的评分模式。

已完成的作业携带可选的 `outcome`。缺省表示自然完成；`max_turns` 表示适配器拒绝了继续发起模型步进；`model_output_limit` 表示最终响应触及模型输出上限并携带 `truncated: true`。两者均保留 `output` 和 `usage`。未完整结束的回合仍可产出通过独立评分的不可变工作区交付物，最终选择会记录停止原因。失败的作业保留错误信息和用量，并可能通过 `partial_output` 附带失败前已收到的文本。

无需工作负载截止时间时，宿主请求可省略 `timeout_ms`；显式指定时须为正毫秒数。超时与不确定变更处理不能替代显式的取消确认。`ExportWorkspaceRequest.max_bytes` 为可选项；配置上限后，超限归档会被拒绝且不发布残缺输出。

## 控制单回合的工作区工具

在 `host.agent_turn` 的参数中添加 `tool_policy`。以下示例允许读取、写入前询问，并禁止执行 shell 命令：

```json
{"tool_policy": {"read": "allow", "write": "ask", "exec": "deny"}}
```

省略的类别默认均为 `allow`。若需防止通过 shell 命令写入文件，请将 `exec` 设为 `deny`。

设为 `ask` 时，宿主会向算法发送 `plugin.permission` 请求，包含运行 ID、分支 ID、作业 ID、工具类别、标题和受影响的路径。请使用相同的 JSON-RPC ID 回复 `allow` 或 `reject`。例如拒绝请求 `manager-permission-0`：

```json
{"jsonrpc":"2.0","id":"manager-permission-0","result":{"decision":"reject"}}
```

宿主默认无限期等待回复。设置 `limits.permission_timeout_ms` 可在指定毫秒数后自动拒绝未答复的请求。

被拒绝的工具不会执行，该回合会在 `host.job.completed` 中以 `policy_rejected` 结束。

ACP 搜索操作计为 `read`；编辑、移动和删除计为 `write`。该策略不影响 `think`、`switch_mode` 和 `fetch`。宿主会拒绝缺失或未知类别的请求（包括 `other`）。
