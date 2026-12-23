# 运行 MCP 适配器

`orchestration-mcp` 通过经典 MCP JSON-RPC stdio 暴露 `run_status`、`run_cancel`、`run_result`、`run_follow`、`xg_go_command` 和 `run_list`。它本身不包含运行引擎或存储。CLI 的 `xg-go mcp` 入口构造 `McpServer::new(client)`，并在带缓冲的 stdin 和 stdout 上调用 `serve`；诊断输出一律写到 stderr。

使用 `xg_go_command` 发起运行，在 `command` 中传入目标描述与选项。启动请求还接受 `start_key`、`content`、`code_source`、`config`、`algorithm_parameters`、`prompt_profile` 和 `source_session`。

`tools/list` 的命令说明列出当前默认算法和已发现的算法能力。用 `command` 中的 `--algorithm` 指定算法。只有支持 `preset` 的算法才询问档次。BoN 与 MCTS 都默认跟随进度。

```json
{
  "command": "--algorithm bon -- 修复导入失败",
  "algorithm_parameters": {"n": 6, "max_concurrent": 3},
  "prompt_profile": "team"
}
```

`prompt_profile` 是部署中已有的模板名称，等价于 `--prompt-profile team`。只选一种写法，使用内置模板时省略。确认和重试时保留原算法、参数、模板名称和 `start_key`。

两种算法的通用任务都按顺序由 `command` 中的目标、`config.algorithm.parameters.task.arguments.goal` 和 `content` 拼接最终目标：跳过空段落，对完全重复的段落仅保留首次出现的那一份，其余段落之间用空行连接。

选择 MCTS 档次本身并不授权上传。本机 Git worktree 通常不需要工作区确认。遇到 `confirmation_required` 时，向用户展示预览并妥善保管 `confirm_token`（勿泄露）：

- 若存在未初始化的子模块，列出其路径；用户可先初始化后重试，或批准跳过。
- 上传前，根据 `workspace.manifest` 向用户展示上传目标（提供方和非涉密配置指纹）、包含文件、排除项和警告。若工作区、目标或凭据发生变化，需重新获取预览。
  针对上传场景，请求批准前还需展示 `workspace.patch`，并说明此次批准是否同时授权在成功后尝试将选中补丁写回本机工作区，或仅保存供手动应用。

只有在用户批准后，才用返回的 `confirm_token` 替换 `TOKEN`，将 `--confirm TOKEN` 追加到 `command` 末尾，并保持其余字段不变重发请求。

对于 `status`、`list`、`cancel` 和 `result`，只需发送 `command`。实时跟随使用 `run_follow`。

`run_status` 返回包含算法及已记录求解者 Agent 的快照。传入 `after_sequence` 或 `limit` 可分页读取事件；状态查询与实时跟随均从 `next_sequence` 续读。`status`、`follow` 和 `list` 默认每页 100 条（范围 1–1000）。调用 `run_list` 时初次不传参数，后续把 `next_cursor` 作为 `cursor` 传入继续翻页。调用 `run_cancel` 时可省略 `reason` 以记录用户主动取消，并检查返回的 `effective` 判断是否生效。结构化响应位于 `structuredContent.result`。无效查询参数会置 `isError` 并在文本内容中返回错误码 `invalid_request`。

应用层负责强制校验工作区确认与准入、对 `start_key` 去重、在返回运行 ID 前持久化受理记录、管理后台执行、确认取消以及返回带受控产物引用的摘要。本机 `xg-go mcp` 入口在 stdio 传输关闭时，会取消经由该连接启动的活跃运行。调用方提供运行客户端；测试客户端仅记录调用并返回回执，不执行实际任务。

本机请求参数与示例见[工具参考与示例](#mcp-tools)。

stdio 消息以换行分隔。初始化阶段会回显受支持的请求协议版本，否则提供 `2025-11-25`。stdio 支持 `2024-11-05`、`2025-03-26`、`2025-06-18` 和 `2025-11-25`。不带游标或 `limit` 的状态查询返回当前快照；事件分页和列表查询接受 1 到 1000 的 `limit`。

`run_follow` 读取与 CLI 相同的受权状态流。省略 `after_sequence` 获取快照，或传入上次返回的 `next_sequence` 接收新行；新受理的运行从 `after_sequence: 0` 开始。每次工具调用最多返回一页新数据。当游标追上最新进度时，调用会等待直至有可见事件到达、运行结束或调用方中断请求；若返回 `has_more`，应立即继续拉取。支持进度重绘的客户端可刷新 `frame`，仅支持追加输出的客户端可展示 `text`。即使没有新的可见事件，文本响应也会携带游标与终态标志。当 `terminal` 为 `true` 或需要脱离跟随时停止调用。

使用 `run_result` 获取补丁元数据与产物引用；完整补丁可从本机运行目录或[查看器](../../docs/viewer.md)获取。

## MCP tools

使用 `xg-go mcp` 启动 stdio 服务。在 `command` 中直接发送目标，不要加 CLI 的 `run` 子命令，也不要在 `command` 中传入 `--agent` 和 `--detach`。当目标以 `status` 等查询动词开头，或包含形似选项的词时，在目标前加上 `--`。

例如，向 `xg_go_command` 传入以下参数可在本地仓库启动 MCTS（请替换仓库路径，并为每次新任务更换新的 `start_key`）：

```json
{
  "command": "--algorithm mcts -- Fix the punctuation in the greeting",
  "start_key": "greeting-1",
  "code_source": {
    "kind": "local_repository",
    "path": "/work/greeting"
  },
  "algorithm_parameters": {
    "branching": 1
  }
}
```

查询进度时，将 `RUN_ID` 替换为已受理的运行 ID，仅向 `xg_go_command` 发送如下参数：

```json
{
  "command": "status RUN_ID"
}
```

| 工具 | 参数 |
| --- | --- |
| `xg_go_command` | `command` 传入目标与选项，或传入查询命令（`status`、`list`、`cancel`、`result`）。仅启动请求接受额外字段。 |
| `run_follow` | `run_id`，可选 `after_sequence` 和 `limit`。受理后传 `0`，重新连接时可省略游标。 |
| `run_status` | `run_id`，可选 `after_sequence` 和 `limit` 用于事件分页。 |
| `run_list` | 可选 `limit`、`source_session_id` 和 `cursor`。 |
| `run_result` | `run_id`。 |
| `run_cancel` | `run_id` 和可选 `reason`。在响应中检查 `effective`。 |
