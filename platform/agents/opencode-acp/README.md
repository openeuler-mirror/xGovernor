# 通过 ACP 运行 OpenCode

使用 `xg-opencode-acp` 让客户端接管 OpenCode 2.3.0 及以上版本的文件访问与 shell 命令执行。客户端与 OpenCode 通过标准输入输出以 Agent Client Protocol（ACP）v1 交换消息。

## 启动会话

1. 在仓库根目录构建可执行文件：

   ```sh
   cargo build --locked -p xg-opencode-acp
   ```

2. 配置 ACP 客户端启动构建出的可执行文件：

   ```sh
   target/debug/xg-opencode-acp
   ```

   进程会等待客户端的第一条消息，默认使用 `PATH` 中的 `opencode` 以及你现有的 OpenCode 模型设置和登录状态。设置 `OPENCODE_EXECUTABLE` 可指定其他可执行文件，设置 `OPENCODE_CONFIG` 可指定特定配置文件。

3. 在客户端中启用文件读取、文件写入和终端能力，并在打开会话时传入工作区的绝对路径。

每次工具运行前，客户端都会收到权限请求。搜索按读取处理，编辑按写入处理。允许执行 shell 命令同样意味着允许 Agent 通过 shell 写入文件。OpenCode 不会向你发起交互式提问。

## 受管工具的执行规则

新建和恢复的会话都只开放六个工具。同一受管实例中的 `edit`、`write`、`shell` 在授权后按入队顺序执行。`read`、`glob`、`grep` 可以并发运行。不同候选使用独立进程，互不等待。

- `edit` 从读取到写入确认期间独占队列。可以用 LF 匹配 CRLF 文本，插入的换行沿用目标区域的格式。旧文本已被改掉时，编辑失败。
- `write` 会覆盖整个文件。新内容未带 UTF-8 BOM 时，写入前只检查已有普通文件的前 3 个字节，以保留原有 BOM。此检查包含在写入权限内，不向模型返回文件内容。
- 取消会跳过排队中的操作。已发出的写入仍会等待回执，取消不会撤销已落盘的更改。终端在退出确认前发生异常或取消时，适配器会请求停止、确认退出并释放终端。若写入结果或终端清理无法确认，当前实例会拒绝后续修改。请先检查工作区，再启动新实例。

`XGOVERNOR_AGENT_SEARCH_ENTRIES` 限制每页目录项和搜索结果条数，与工具请求的条数取较小值。未设置时不额外限制条数，设置时须为正整数。结果被截断时，提示会显示在分页内容之后。如果终端输出已被裁剪，返回的首条结果可能并非实际第一条。

写入、目录列表、搜索和命令依赖客户端终端中的 Bash 及标准 Linux 工具。除非调用指定了毫秒级超时，否则命令会一直运行直至结束。

在 worktree 和远程会话中，OpenCode 看到的工作区路径均为 `.`，写入、编辑和搜索均以相对路径上报工作区文件；客户端仍会收到绝对文件路径和终端工作目录。在 shell 命令中请使用 `"${TMPDIR:-/tmp}"` 存放临时文件。shell 输出和文件内容中已包含的绝对路径会原样保留。

## 在另一个 worktree 中继续会话

1. 等待当前回合结束，然后使用原始会话 ID 和数据目录导出对话：

   ```sh
   target/debug/xg-opencode-acp export "$SESSION" > conversation.json
   ```

2. 将 `WORKTREE` 设为目标 worktree 的绝对路径。因为导入可能会保留原始会话 ID，请为每个目标使用独立的数据目录：

   ```sh
   export XDG_DATA_HOME="$HOME/.local/share/branch-a"
   target/debug/xg-opencode-acp import conversation.json "$WORKTREE"
   ```

   该命令仅输出导入后的会话 ID。

3. 使用与导入时相同的 `XDG_DATA_HOME` 启动端点，向其发送携带上述 ID 和目标 worktree 路径的 `session/load`，即可在该 worktree 中继续对话。
