# xgovernor-bridge-extension

一个 [Pi](https://github.com/badlogic/pi-mono) 扩展（`@earendil-works/pi-coding-agent`），用于覆盖 Pi 内置的 `read`、`write`、`edit`、`bash`、`ls`、`find`、`grep` 工具，将所有文件与命令执行操作代理至本机 HTTP 桥接服务，而不会直接触碰 `pi` 进程自身所在的本机文件系统。完整的线协议契约和三个必填环境变量见 `CONTRACT.md`。

## 加载方式

本目录隶属于本仓库（`xGovernor`）的 Rust crate `platform/agents/pi`，该 crate 以 `RuntimeAdapter`（`platform/agents/pi/src/lib.rs`）形式启动并驱动 `pi --mode rpc`。加载命令如下：

```
pi -e platform/agents/pi/extension --mode rpc
```

`platform/agents/pi::PiRuntime::start` 会在本扩展的默认导出执行前，为拉起的子进程设置 `XGOVERNOR_BRIDGE_URL`、`XGOVERNOR_BRIDGE_TOKEN` 和 `XGOVERNOR_WORKSPACE_ROOT`。

**本扩展不可独立运行。** 如果缺少上述三个环境变量（或另一端未运行 `platform/agents/pi::Bridge` HTTP 服务），扩展会在加载时立即抛错。
