# Worktree 提供方

对于本机 Git 任务，`xg-go` 会为每次运行创建一个私有 Git 仓库，每个分支拥有独立的检出目录。详见[处理子模块](../../../../docs/usage.md#处理子模块)。

## 要求与限制

请使用普通用户账号和可信仓库，安装 Git，并将运行目录放在源检出目录及其 Git 目录之外。Linux 默认使用 bubblewrap，启动前可用 `xg-go check` 检查。macOS 只支持 [`none` 模式](../../../../docs/configuration.md#worktree-命令隔离)。

仅支持通过 ACP 将全部工具调用委托给 xGovernor 的 Agent。Agent 进程、文件接口和快照采集在宿主机运行。bubblewrap 只隔离委托执行的命令，包括验证脚本。命令共享宿主网络，可访问回环服务和抽象 Unix 套接字。worktree 不支持离线执行或单分支资源限额，隔离级别为 `workspace`。

### Linux 默认模式

- 命令可写当前工作树、分支私有的 `TMPDIR=/tmp` 和 `HOME=/home/xg`。恢复快照后需重建临时文件和用户缓存。
- 系统运行时、部分系统配置、证书与软件包数据库只读。外置补丁、完整 venv 和 rustup 工具链需通过 [`read_only_paths`](../../../../docs/usage.md#使用外置输入和工具链) 授权。以 root 启动时，即使只读挂载也可能包含敏感数据。
- 候选工作树没有 `.git`，请勿依赖 `git status`。每条命令退出时会回收其后台进程。
- 准入、后台装配和 `xg-go check` 共用挂载规划。每次命令执行前，在分支锁内重新检查规范路径和私有 `/tmp` 内的挂载点。清理和用量恢复无需 bubblewrap 或外置输入。

### 验证

在仓库根目录运行两个独立的 CI 作业。

```sh
tests/ci/worktree.sh regular
tests/ci/worktree.sh bwrap
```

常规作业无需用户命名空间。隔离作业要求 Linux、可用的用户命名空间、bubblewrap、GCC、patch、带 venv 的系统 Python、rustup 管理的 Rust 工具链、RPM 数据库和 rpmbuild。需能解析并通过 HTTPS 访问 `repo.openeuler.org`。该作业强制运行隔离、快照、归档、恢复及工具链测试，探测失败会使作业失败。

## 支持的功能

分支空闲时可创建快照；Git 会排除被忽略的未跟踪文件（例如构建产物）。恢复快照会创建拥有独立可写文件的新检出目录。

## Known issues

运行中断后，请[重试清理](../../../../docs/usage.md#取消与清理)。如果清理报告错误或残留资源，请保留原始运行目录；账本缺失、租约不可读或 Git 注册信息不匹配都可能阻塞清理。

待 worker 停止后，将残留检出目录与运行目录下 `worktree/repository/worktrees/` 中的 `gitdir` 条目逐一核对。仅在管理员确认文件与注册项确实归属该运行且不再使用后，再行删除。
