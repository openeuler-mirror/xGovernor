# manager (platform-sandbox)

`InstanceManager`：面向 `platform-contracts-sandbox` 契约、跨具体 provider 通用的实例编排层。[own 后端](../../../../orchestration/backends/own/README.md)通过它管理分支实例。

**做什么**：

- `start_instance`/`stop_instance`：创建/销毁一个 provider 实例，并把结果注册进内存registry + SQLite 账本(`platform_sandbox::ProviderInstanceLedger`)。
- 配额：`max_sandboxes_global` 是同一部署、同一 backend 的总量上限。各运行进程共用 `xgovernor.db` 中的 SQLite `provider_capacity` 账本。create/load 在调用 provider 前以 `BEGIN IMMEDIATE` 检查并预占。运行的实例记录仍在运行目录，各进程的内存计数服务于本地执行控制。所有 owner 共用上限。
- 失败重试：创建明确被拒绝或资源确认释放后结清预占。传输错误、超时或删除结果不明时保留预占和归属证据，供所属运行对账。
- `reconcile()`：进程重启后，用账本记录逐条尝试 `attach()` 重建内存 registry——`attach()` 成功即恢复；仅明确 `NotFound` 才视为孤儿，Transport/Timeout/权限等错误保留台账并返回错误，不再依赖 provider 自己的 `list_instances()` 做门槛判断。
- `cleanup_target` / `lock_cleanup_target`：关闭前记录 provider、实例 ID 和代次，持锁复核后才停止或结清。冷启动可以用账本中的实例身份删除。

**边界**：实例管理器只面向 `platform_contracts_sandbox::ProviderLifecycle` + 本 crate 从 `backend` 引入的 `OperationAttach` 这两个 trait 编程，可以对着任意 provider(local/e2b/未来新增的)工作而不用改代码。

创建重试的同一次逻辑请求通过 `correlation.request_id` 保持稳定身份，供 Docker 等 provider 消除创建响应丢失导致的重复资源。

并发上限和回收步骤见[资源配额与回收](../../../../docs/configuration.md#资源配额与回收)和[定期回收](../../../../docs/configuration.md#定期回收)。
