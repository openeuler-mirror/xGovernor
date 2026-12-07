# 使用指南

作业和模型输出的部署上限可分别配置，缺省值见[限制与上限](configuration.md#限制与上限)。

## 常用命令

```sh
xg-go run "<目标>"                  # 在当前 Git 仓库直接发起后台运行
xg-go status RUN_ID                 # 查看进度和事件
xg-go result RUN_ID                 # 查看结果、选中的候选和交付文件
xg-go list                          # 列出运行
xg-go cancel RUN_ID                 # 取消运行
xg-go view                          # 在浏览器中回放运行
xg-go export RUN_ID --output r.json # 导出运行记录
xg-go reap                          # 回收已结束运行的沙箱
xg-go algorithms                    # 列出已安装的算法
```

使用非默认配置时，在子命令前加 `--config PATH`。每个命令的参数用 `xg-go help <命令>` 查看。

在 OpenCode、xiaoO、dsh 中用法相同：`/xg-go <目标>`、`/xg-go status RUN_ID` 等，或用算法名 `/mcts <目标>`。在 Pi、xiaoO 托管会话中也可发送 `/xg-go <目标>`，代码取自会话工作区，`status`、`result`、`cancel` 可省略运行 ID，默认指最近一次运行。

## 发起运行

```sh
xg-go run "<目标>" [--repo PATH] [--algorithm NAME] [--param KEY=VALUE]...
```

- **目标**：用自然语言描述要完成的任务，引号和标点原样保留。目标以 `-` 开头时，在它前面加 `--`。
- **代码来源**：默认是当前目录的 Git 仓库，也可用 `--repo PATH` 指定，或用 `--task NAME --ref REF` 选择配置中的评测（如 SWE-bench 实例）。
- **算法和参数**：默认算法为 MCTS。`--param` 覆盖算法参数，例如 `--param max_iters=1 --param branching=2`。MCTS 默认使用 `max_iters=3`、`branching=3` 和 `max_concurrent=3`，可在[配置文件](configuration.md#算法默认参数)中修改。参数说明见 [MCTS 参数](../orchestration/algorithms/mcts/resources/run-config-v1.schema.json)。
- **搜索开关**：控制 MCTS 的重测、分叉和挑战行为，均通过 `--param KEY=VALUE` 传入。
  - `--param search_policy=versioned`：Author 更新 verify 后，用最新 verify 重测整棵树并重建 UCT；默认 `default` 不全局重测。
  - `--param fork_policy=pre_write`：第一层从“首次写之前”的状态分叉；`fixed` 固定分 `branching` 个，`dynamic` 由 fork judge 决定是否继续分叉（需 host `job_progress`，否则回退 `fixed`）。
  - `--param challenge=true --param challenge_mode=any_pass`：整批 `branching` 个叶子全 1.0 时强制 Author 演进并重测；`any_pass` 任一节点 1.0 即成功，`all_pass` 要求全部 1.0。`challenge` 仅在 `fork_policy=fixed|pre_write` 下生效。
  - 组合示例：`xg-go run "<目标>" --param search_policy=versioned --param fork_policy=pre_write --param challenge=true --param challenge_mode=any_pass`

本机 Git 仓库默认由 worktree 直接受理并返回运行 ID。运行在后台进行，关闭终端不影响运行。终端中受理后自动跟随，结束时显示结果和补丁位置，使用 `--detach` 可只打印受理回执。按 Ctrl-C 脱离观察后，可用 `xg-go status RUN_ID` 继续查看仍在后台进行的运行。重复执行同一条命令会发起新的运行。

需要完整控制时，也可以用 JSON 请求发起：`xg-go run --request request.json`，格式见[示例请求](../orchestration/cli/examples/generic-request.json)。代码来源为配置中的任务（如 SWE-bench 实例）时，命令不再确认，直接开始运行；上传本机仓库时仍需确认上传文件。

generic 模式用私有执行请求构题。题面的顺序是顶层 `goal`、显式 `config.algorithm.parameters.task.arguments.goal`、顶层 `content`。其中非空且互不重复的段落用空行连接，保留段落原文。

## 实时跟随

在已安装插件的入口输入 `/mcts <目标>`，确认受理后会显示运行 ID 并跟随解题。
通过 SSH 使用终端版 OpenCode 和本机 xg-go 时，提交新的 `/mcts <目标>` 后，输入框上方立即切换到本次任务并显示等待受理；收到运行 ID 后自动刷新 MCTS 树、出题轮次、评分脚本版本和得分。绿色标出选中路径，◆ 标出选中的节点。终态树保留在会话中。输入 `/mcts-tree RUN_ID` 可单独查看实时树或最终树，也可输入 `/mcts-tree` 选择运行。按 Esc 关闭查看窗口。

OpenCode 的本机与远程插件会在同一个工具进度区更新画面。xiaoO 和 dsh 的 MCP 客户端按页追加新事件，每页附当前状态与续读序号。在 Pi、xiaoO 托管会话中，`/xg-go status` 查看最近运行。HTTP 客户端为 `/sessions/turns` 请求设置 `Accept: text/event-stream`，可用 `/xg-go follow RUN_ID --after N` 从序号 N 持续接收进度和终态。普通 JSON 调用返回本次查询的画面。

```sh
xg-go status RUN_ID                  # 从当前状态开始跟随
xg-go status RUN_ID --from 0          # 从受理开始跟随
xg-go status RUN_ID --json --after-sequence 12  # 读取一页事件
```

终端首行以英文显示阶段、轮次、活跃节点、出题版本、当前版本的最高分、用时和已报告的 token，随后逐条显示事件摘要。方向键和 PgUp/PgDn 翻看详情，End 回到最新事件，q、Esc 或 Ctrl-C 脱离观察，并将本次已观察的历史写回终端。`xg-go status RUN_ID` 在终端持续跟随，带 `--json` 或输出到非终端时返回一次快照。终端画面按窗口大小显示；插件与 MCP 画面的详情区行数和折行宽度分别由 `XG_FOLLOW_HEIGHT`（默认 8）和 `XG_FOLLOW_WIDTH`（默认 100 列）控制。使用快照模式时，指定 `--after-sequence` 或 `--limit` 可取得对应事件及续读游标。Markdown 与文本长内容可按事件序号从 `run_status` 或导出记录读取，查看器可离线打开导出的记录。跟随断开后用最后显示的 `next_sequence` 续接。运行结束时，终端 `status` 显示选中候选、资源清理状态和补丁情况。`xg-go result RUN_ID` 显示运行结论、解答摘要、用时、token 和补丁位置，失败时显示原因。脚本可用 `--json` 读取结构化结果。本地运行可在运行目录读取 `selected.patch`。远程查看器通过受控制品接口按需读取已登记的补丁正文。托管会话在源工作区生成可应用的完整补丁，结果会给出补丁路径。

Agent 达到模型输出额度时记录 `model_output_limit`。失败前收到的文本保存在 `partial_output`。输出额度触顶的候选须有实际产品差异（不含 Author 的评分制品）且通过独立评估，才能参加终选。终选记录会标明入选候选的停止原因。


## 本机工作区上传

需要在 E2B 沙箱运行本机仓库时，用 JSON 请求显式选择 `config.backend: {"selection":"explicit","backend":"e2b"}`。上传前请核对文件清单、排除项和警告。

确认只对当时的文件和上传目标有效。文件或目标有变化，或者更换了 E2B 密钥、批准密钥，需要重新确认。在脚本中用 JSON 请求上传本机仓库时，先用 `xg-go run --request request.json --json </dev/null` 取得预览，核对后用 `--confirm-workspace` 原样传回预览中的 `workspace_approval.manifest_ref`。

## 平台插件与 Skill

插件安装见[安装指南](install.md#安装平台插件)。插件为 Agent 注册 xg-go 的 MCP 工具、`/xg-go` 和 `/<算法名>` 命令，以及 xg-go Skill（其中说明了哪些任务适合用 xg-go）。本机 worktree 直接受理。需要上传时，Agent 展示确认信息并等待用户同意。更新算法后重装插件，可刷新命令和 Skill 中的算法列表。

| Agent | 写入位置 | 工具名示例 |
| --- | --- | --- |
| OpenCode | `~/.config/opencode` 下的 `plugins/xg-go.js`、`commands/xg-go.md`、`skills/xg-go/` | `xg-go_run_start` |
| xiaoO | `~/.config/xiaoo/mcp.json` 的 `mcpServers.xg-go`，Skill 在 `~/.xiaoo/skills/xg-go/` | `mcp__xg-go__run_start` |
| dsh | `$DSH_HOME/cordis.patch.yml`（默认 `~/.dsh`）中的标记块，Skill 在 `$DSH_HOME/skills/xg-go/` | `mcp__xg-go__run_start` |

xiaoO 中显式的 MCP 配置或工作区 `.mcp.json` 优先于用户配置，请确认其中包含 `xg-go`。dsh 请使用支持 MCP 和 Skill 的 `headless` profile。

**远端模式。** 插件默认在本机运行 xg-go。要改为连接 xg-server，安装插件前设置：

| 变量 | 值 |
| --- | --- |
| `XG_GO_MCP_URL` | 服务地址加 `/api/v1/mcp`，绑定会话时为 `/api/v1/sessions/{id}/mcp`。跨机器时使用 HTTPS |
| `XGOVERNOR_BEARER_TOKEN` | 服务的访问令牌，Agent 启动时从环境读取，不写入配置文件 |
| `XG_GO_CLIENT_ID` | 只在绑定会话时需要，填会话的写者 ID |

OpenCode 在每次启动时读取这些变量；xiaoO 和 dsh 在安装插件时读取地址和客户端 ID，修改后需重装插件。

## 结果、导出与回放

- `xg-go result RUN_ID`：运行结论、选中的候选和交付文件。`--json` 中的 `stop_reason` 为 `no_candidates` 时没有可交付的补丁，原因见 `limitations`。
- 交付文件在运行目录 `~/.local/share/xg-go/runs/RUN_ID/` 下，如 `selected.patch`（选中的补丁）、`workspace.tar`，具体视任务而定。完整事件通过状态页或导出读取。
- `xg-go export RUN_ID --output run.json`：导出事件、结果、选择依据和补丁，不含 `workspace.tar`。
- `xg-go view [--port N]`：在前台启动本机回放查看器（默认端口 8765）。打开终端打印的一次性网址，可切换运行、查看补丁、载入导出的 JSON。该网址相当于临时凭据，不要分享。

worktree 启动时以 Git HEAD 加上工作区修改、删除和未忽略的新文件作为起点。结束时先检查再应用选中补丁，原仓库的 HEAD 和暂存区保持不变。如果补丁有冲突，工作区保持原样，结果会显示 Git 原因和补丁位置。

会话中的运行以会话工作区为补丁根，仓库在 `repo/` 下时用 `git apply -p2` 应用。

### 从另一台机器查看回放

查看器只监听本机地址。xg-go 运行在服务器上、浏览器在另一台电脑上时，通过 SSH 端口转发访问：

1. 在浏览器所在的电脑上建立 SSH 连接，并把本机的 8765 端口转发到服务器的 8765 端口（SSH 使用非默认端口时加 `-p <端口>`）：

   ```sh
   ssh -t -o ExitOnForwardFailure=yes -L 127.0.0.1:8765:127.0.0.1:8765 your-user@server
   ```

   使用 Xshell、MobaXterm 等终端工具时，在会话设置中添加一条本地端口转发（本机 `127.0.0.1:8765` 到目标 `127.0.0.1:8765`），然后重新连接。

2. 在该 SSH 会话中启动查看器：

   ```sh
   xg-go view --port 8765
   ```

3. 将终端打印的网址复制到本机浏览器中打开。

转发两端的端口须相同；8765 被占用时，将转发的两个端口和 `--port` 一并换成同一个空闲端口。查看器在前台运行，按 Ctrl+C 停止，再次启动时会生成新的网址。

## 取消与清理

`xg-go cancel RUN_ID` 后，用 `status` 等到运行结束，并查看结束行的清理状态。回收未完成时，再运行一次 `xg-go reap`，期间保留运行目录和后端配置。

SWE-bench 官方评测进行中取消时，可能残留评测容器。用 `docker ps -a --filter name=sweb.eval.` 检查，确认不属于其他评测后用 `docker rm -f` 删除。

### 定期回收

使用 E2B 时，建议定时运行 `xg-go reap`，使用与运行相同的账户和配置。它会跳过仍在进行的运行，并列出未能确认回收的项目，这些项目用 `xg-go status RUN_ID` 逐个核对。Docker 后端的清扫见[部署与运维](deploy.md#定期回收)。

## MCP 工具

供 Agent 或自己的客户端调用。本机用 `xg-go mcp`（stdio）；xg-server 提供 `/api/v1/mcp` 和绑定会话的 `/api/v1/sessions/{runtime_id}/mcp`，都用 bearer 令牌认证，绑定会话还需在 `X-XGovernor-Client-Id` 头中提供写者 ID。

| 工具 | 参数 |
| --- | --- |
| `xg_go_command` | `{"command":"…"}`，命令与 CLI 相同，如 `"<目标>"`、`"status RUN_ID"` |
| `run_start` | JSON 请求（`start_key`、`goal`、`content`、`code_source`、`config`、`approval`），可选 `algorithm` 和 `algorithm_parameters` |
| `run_follow` | 首次传 `run_id`、`after_sequence: 0`，重连可省略游标取当前快照，续读传返回的 `next_sequence` |
| `run_status` | `run_id`。指定 `after_sequence` 或 `limit`（1–1000）读取事件页并取得续读游标 |
| `run_list` | `limit`，可选 `source_session_id`、`cursor` |
| `run_result` | `run_id` |
| `run_cancel` | `run_id`、`reason` |

确认令牌 `confirm_token` 只用于核对确认的请求与预览一致；访问权限由 bearer 令牌和会话的写者租约决定。会话中的接口细节见[会话 HTTP API](../session/docs/http_api.md#hosted-xg-go)。

## 已知限制

使用时请留意以下限制。Docker、worktree 后端另见[已知缺陷](deploy.md#已知缺陷)。

- Pi 只能作为 xg-server 托管会话使用，没有本机插件。OpenCode 与 dsh 只提供本机插件，不能作为托管会话。
- 以数字开头命名的算法不会生成 dsh 斜杠命令，只能通过 Skill 使用。
- 跟随与状态快照显示算法最近报告的 token 用量。完整计量可从 `xg-go view` 或导出结果中查看。
- 托管会话中，运行在准备阶段（回执只有 `start_key`）时不能取消，等取得 `run_id` 后再取消。
- 指定会话后端时，Pi 与 xiaoO 的字段不同，分别为 `ext.runtime_pi.backend_id` 与 `ext.xiaoo.backend_id`。
- 模型服务持续限流时，单个分支启动失败可能使整个运行提前结束。
- 会话回合进行中宿主重启时，会话可能恢复到回合开始前的状态，而工作区的改动已经发生。
- 失败的运行经 `xg-go reap` 回收后，`status` 仍可能显示清理状态未知，以 `reap` 的输出为准。
- 不要对同一安装位置同时运行两次安装或升级。
- 运行记录和工作区归档会一直保留，请定期检查磁盘空间，导出需要的结果后清理。
- 定时 `xg-go reap` 恰在运行刚开始时执行，可能使该运行无法启动。建议把定时回收安排在不发起新运行的时段。
- HTTP MCP 与会话示例脚本不在安装包内，需从源码仓库取得。
