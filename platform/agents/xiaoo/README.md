# xiaoO ACP 适配器

使用 `xg-go` 时，请安装[支持 ACP 的 xiaoO](../../../docs/build.md#准备-xiaoo-acp) 并将 `xiaoo` 加入 `PATH`。本机 worktree 与 E2B 运行共用[共享 ACP 运行时](../../../orchestration/run-manager/src/entry/solver.rs)。适配器会校验 ACP v1、xiaoO 受控模式及可移植对话状态 v1，并以启动方的 `HOME` 和环境变量运行 `xiaoo acp --config <file>`。该私有配置文件提供工具委派设置与模型请求限制，xiaoO 自行加载其默认模型与凭据，工作区操作均在对应分支中执行。

求解者会应用已配置的终端超时和输出上限，详见[限制与上限](../../../docs/configuration.md#限制与上限)。

适配器通过 xiaoO 的 ACP 扩展导出和导入可移植对话状态。共享运行时检查快照的运行时类型和版本，xiaoO 解析已保存的模型配置。

回合取消与进程清理见[运行时接入指南](../../docs/agent_runtime_guide.md#回合与取消)。
