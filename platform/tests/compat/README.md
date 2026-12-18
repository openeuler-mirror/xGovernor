# 平台 Agent 兼容性测试

Linux 启动矩阵对 xiaoO 使用 ACP 对端，对 Pi 模型请求则通过锁定版本的原生 Pi 扩展运行；Pi 的安装与启动故障注入复用现有的 `fake_pi` 二进制。

静态检查与安装检查随 `cargo test --workspace` 运行，要求 `/usr/bin/python3` 为 Python 3.11。原生矩阵测试还需要 Node 22 和锁定版本的 Pi CLI。在工作区根目录执行：

```sh
npm ci --prefix platform/agents/pi/extension
cargo test --locked --offline -p platform-compat --test matrix -- --include-ignored
```

如果将锁定依赖安装在其他目录，请将 `COMPAT_PI_EXTENSION` 设为该扩展目录的绝对路径，且其下的 `node_modules/.bin/pi` 必须解析到锁定版本的可执行文件。
