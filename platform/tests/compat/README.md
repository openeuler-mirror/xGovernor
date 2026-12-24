# 平台 Agent 兼容性测试

Linux 上的默认矩阵使用本地 ACP 对端，通过 xiaoO 和 OpenCode 的正式适配器检查可执行文件、启动 worktree 并提交回合。它检查会话启动失败后的资源释放，以及模型认证失败、模型不存在与其他错误的分类以及错误消息脱敏。需要 Git 和 `/usr/bin/python3`。

```sh
cargo test --locked -p platform-compat --test matrix
```

原生测试用本机 HTTP 服务模拟模型，检查工具委托、权限、轨迹、快照恢复与角色模型选择。请先将支持 ACP 的 xiaoO 和 OpenCode 加入 `PATH`，并按[源码构建说明](../../../docs/build.md)准备 Python 环境。以下命令假设使用默认的 Cargo 输出目录。

```sh
cargo build --locked -p orchestration-cli -p xg-opencode-acp
export PATH="$PWD/target/debug:$PATH"
export COMPAT_XIAOO_ACP="$(command -v xiaoo)"
export OPENCODE_EXECUTABLE="$(command -v opencode)"
export COMPAT_OPENCODE_ACP="$(command -v xg-opencode-acp)"
export XGOVERNOR_TEST_PYTHON="$(command -v python3)"
cargo test --locked -p platform-compat --test acp -- --ignored
```
