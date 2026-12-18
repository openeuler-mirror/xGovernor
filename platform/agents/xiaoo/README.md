# xiaoO ACP 适配器

使用 `xg-go` 时，请安装[支持 ACP 的 xiaoO](../../../docs/build.md#准备-xiaoo-acp) 并将 `xiaoo` 加入 `PATH`。本机 worktree 与 E2B 运行共用[共享 ACP 运行时](../../../orchestration/run-manager/src/entry/solver.rs)。适配器会校验 ACP v1、xiaoO 受控模式及可移植对话状态 v1，并以启动方的 `HOME` 和环境变量运行 `xiaoo acp --config <file>`。该私有配置文件提供角色与委派设置，xiaoO 自行加载其默认模型与凭据，工作区操作均在对应分支中执行。

求解者会应用已配置的终端超时和输出上限，详见[限制与上限](../../../docs/configuration.md#限制与上限)。

适配器为分支快照导出可移植对话状态。恢复时会校验部署绑定，并要求相同的逻辑工作区根目录；由 xiaoO 解析已保存的模型配置。

回合被取消后，会拦截新的分支操作并等待提供方完成清理。操作面接口暴露按回合作用域生效的取消能力；若 Agent 自行终止了仍在运行的终端，适配器会取消受影响的回合并上报终端中断。
