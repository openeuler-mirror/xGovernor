# 执行环境

本 crate 实现 [sandbox 控制面](../contracts/sandbox/README.md)与
[operation 操作面](../contracts/operation/README.md)。每个 provider 通过
`OperationAttach` 将已创建的实例绑定到操作接口。

- `local` 在宿主目录执行，可为文件和进程配置 bubblewrap 或 seatbelt 路径隔离。
- [`docker`](src/docker/README.md) 暂缓支持。使用宿主配置的镜像，能力取决于网络和快照设置。
- `e2b` 通过 E2B API 管理沙箱，经 envd 执行操作。
- [`worktree`](src/worktree/README.md) 在 Linux 上默认用 bubblewrap 隔离委托命令，共享宿主网络，拒绝显式离线。

[实例管理器](src/quota/README.md)绑定 provider 实例、分配容量并协调资源回收。
SQLite 账本记录实例身份、部署绑定、提供方元数据和回收状态。实例管理器在对账、重附着及删除前核对绑定。E2B 重附着从当前部署设置解析控制面、数据面和凭据。

`xg-go` 的[后端选择](../../docs/configuration.md#后端)和[上传步骤](../../docs/configuration.md#本机工作区上传)见配置参考。

```sh
cargo test --locked -p platform-sandbox
```

The instance manager is internal to xGovernor. The [own backend](../../orchestration/backends/own/README.md)
stores the operation intents needed for recovery.

See [E2B request timeouts](../../docs/configuration.md#资源配额与回收).
Connection failure detection still applies. If the response is lost, the
provider checks the original request identity before returning its outcome.
