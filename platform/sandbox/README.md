# 执行环境

本 crate 实现 [sandbox 控制面](../contracts/sandbox/README.md)与
[operation 操作面](../contracts/operation/README.md)。每个 provider 通过
`OperationAttach` 将已创建的实例绑定到操作接口。

- `local` 在宿主目录执行，可为文件和进程配置 bubblewrap 或 seatbelt 路径隔离。
- [`docker`](src/docker/README.md) 使用宿主配置的镜像，能力取决于网络和快照设置。
- `e2b` 通过 E2B API 管理沙箱，经 envd 执行操作。
- `worktree` 从 Git 基线物化工作树，由外层部署声明容器和网络隔离能力。

[实例管理器](src/quota/README.md)绑定 provider 实例、分配容量并协调资源回收。
SQLite 账本记录实例身份、部署绑定、提供方元数据和回收状态。会话管理器在对账、重附着及删除前核对绑定。E2B 重附着从当前部署设置解析控制面、数据面和凭据。

会话服务提供部署启用的 Docker 和 E2B。local 供命令行与内部集成宿主使用。
E2B 会话使用部署方配置的控制面地址和允许模板；客户端只可提出沙箱租期，Docker 会话资源参数来自部署方。
会话创建与恢复使用部署模板或已有快照。宿主工作区上传通过独立的[工作区批准流程](../../docs/usage.md#本机工作区上传)。
部署配置见[配置指南](../../docs/configuration.md#xg-server-环境变量)。

```sh
cargo test --locked -p platform-sandbox
```

The instance manager is internal to xGovernor. Use it through the session
service or the own backend, which store the operation intents needed for
recovery.

E2B provider options `create_timeout_ms` and `snapshot_timeout_ms` optionally
set the duration of the corresponding control-plane request. Omission and
zero leave the request duration unlimited. Connection failure detection still
applies. If the response is lost, the provider checks the original request
identity before returning its outcome.
