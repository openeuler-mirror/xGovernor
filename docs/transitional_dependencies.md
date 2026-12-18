# 过渡期依赖

xiaoO 适配器通过 stdio 启动外部 `xiaoo acp` 子命令，并使用 ACP v1 与其通信。配置方式见 [xiaoO ACP 适配器说明](../platform/agents/xiaoo/README.md)。

使用 OpenCode 时，将 `xg-opencode-acp` 与 `xg-go` 安装在一起，并确保 `opencode` 在 `PATH` 中。`xg-go` 安装包已内置该适配器。

适配器通过 `platform/agents/support` 使用宿主桥接与执行上下文。
xiaoO 适配器的仅测试依赖包括 `platform/execution`、`platform/sandbox` 和 `platform/contracts/sandbox`。其 stdio 测试使用夹具进程，Docker 集成测试需要带 ACP 子命令的 `xiaoo` 构建。适配器测试借助 `platform/sandbox` 验证后端集成。
