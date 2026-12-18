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
xg-go check                         # 检查默认解题环境，不请求模型
```

使用非默认配置时，在子命令前加 `--config PATH`。每个命令的参数用 `xg-go help <命令>` 查看。

在 OpenCode 和 xiaoO 中用法相同：`/xg-go <目标>`、`/xg-go status RUN_ID` 等，或用算法名 `/mcts <目标>`。在 xiaoO 托管会话中也可发送 `/xg-go <目标>`，代码取自会话工作区，`status`、`result`、`cancel` 可省略运行 ID，默认指最近一次运行。

## 发起运行

```sh
xg-go run "<目标>" [--agent opencode|xiaoo] [--repo PATH] [--algorithm NAME] [--preset LEVEL] [--param KEY=VALUE]...
```

- **目标**：用自然语言描述要完成的任务，引号和标点原样保留。目标以 `-` 开头时，在它前面加 `--`。
- **代码来源**：默认是当前目录的 Git 仓库，也可用 `--repo PATH` 指定。
- **解题 Agent**：`--agent opencode|xiaoo` 覆盖配置文件顶层的 `agent`，也可与 `--request` 一起使用。两者都省略时，从 PATH 依次查找 OpenCode、xiaoO。指定的 Agent 无法使用时，运行会报错。
- **算法和参数**：默认算法为 MCTS。`--param` 覆盖算法参数，例如 `--param max_iters=1 --param branching=2`。MCTS 默认使用 `max_iters=3`、`branching=3` 和 `max_concurrent=3`，可在[配置文件](configuration.md#算法默认参数)中修改。参数说明见 [MCTS 参数](../orchestration/algorithms/mcts/resources/run-config-v1.schema.json)。
- **搜索档次**：`xg-go run "修复解析错误" --preset Low`。Agent 启动 MCTS 前会询问 Low、Medium、High 或 Custom；已经指定档次、搜索参数或要求使用默认配置时，直接沿用。Custom 使用当前配置文件的 `algorithm_parameters.mcts`。省略档次也沿用当前配置。

| 档次 | 每批分支 `branching` | 迭代预算 `max_iters` | 并发 `max_concurrent` | `fork_policy` | `search_policy` |
| --- | ---: | ---: | ---: | --- | --- |
| Low | 2 | 2 | 3 | `fixed` | `default` |
| Medium | 3 | 3 | 4 | `fixed` | `default` |
| High | 3 | 5 | 4 | `fixed` | `versioned` |

三档都使用 `challenge=false` 和 `challenge_mode=any_pass`。同一次请求仍可覆盖单项，例如 `--preset High --param max_concurrent=2`。

- **搜索开关**：控制 MCTS 的重测、分叉、挑战和早停行为，均通过 `--param KEY=VALUE` 传入。
  - `scheduling_policy` 默认为 `auto`。Low、Medium、High 以及使用固定分叉的 Custom 在多并发且未开启 Challenge 时采用异步调度。用 `--param scheduling_policy=batch` 恢复整批等待。显式指定 `--param scheduling_policy=async` 时，遇到单并发、Challenge、`dynamic` 或 `pre_write` 仍沿用原调度，并提示原因。
  - 异步调度每次预留一组子节点，消耗一次展开预算。空闲槽优先执行排队任务，再选择最浅的可展开节点，同层按 UCT 路径排序。向更深层展开前，给仍在运行的浅层节点各留一次展开机会。High 收到新验证版本后暂停派发，等在途任务结束并完成最新版全树重测，再继续执行原队列。
  - `--param search_policy=versioned`：Author 更新 verify 后，用最新 verify 重测整棵树并重建 UCT；默认 `default` 不全局重测。
  - `fixed` 在每批开始时创建 `branching` 个求解分支。
  - 用 `--param fork_policy=pre_write` 让第一层分支共用已读的内容。求解者首次请求写文件时，宿主拒绝写入。回合结束后，各分支从同一份快照继续。允许执行命令时，命令仍可写文件。
  - `dynamic` 由 fork judge 决定是否继续分叉，缺少宿主的 `job_progress` 能力时回退到 `fixed`。
  - `--param challenge=true --param challenge_mode=any_pass`：整批 `branching` 个叶子全 1.0 时强制 Author 演进并重测；`any_pass` 任一节点 1.0 即成功，`all_pass` 要求全部 1.0。`challenge` 仅在 `fork_policy=fixed|pre_write` 下生效。
  - 新安装的 xg-go 默认开启满分早停，Agent 和 CLI 共用该设置。默认阈值为 3，要求一个 Solver 父节点和它的至少两个直接子节点都得 1.0。初始根节点不计入，父、子、孙各得 1.0 也不满足该条件。用 `--param early_stop_patience=2` 可改为父节点和一个直接子节点满分，设为 1 时单个 Solver 满分即可。用 `--param early_stop=false` 可单次关闭。升级保留原有配置，旧配置可按[算法默认参数](configuration.md#算法默认参数)开启。
  - 批次模式在两批之间检查早停，异步模式在节点完成和 Author 空闲后检查。评分必须来自最新 Oracle，且 Author 没有待合并、待处理的反馈或进行中的更新。Challenge 和版本重测优先。异步早停会清空队列、请求取消其余 Solver 和评分任务，等任务结束和分支释放后，从全树已接纳的合格满分节点中选点。宿主无法取消时等待自然结束，丢弃迟到结果。Author 更新失败后，本次运行不再触发满分早停。
  - 组合示例：`xg-go run "<目标>" --param search_policy=versioned --param fork_policy=pre_write --param challenge=true --param challenge_mode=any_pass`

本机 Git 仓库默认使用 worktree，受理后返回运行 ID。运行在后台进行，关闭终端不影响运行。终端默认跟随 MCTS 运行，结束时显示结果和补丁位置。使用 `--detach` 可只打印受理回执。按 Ctrl-C 脱离后，可用下方状态命令接回任意算法的运行。重复执行同一条命令会发起新的运行。已检出的 submodule 内容按普通文件参与运行，未初始化时会列出路径供确认。

需要完整控制时，也可以用 JSON 请求发起：`xg-go run --request request.json`，格式见[示例请求](../orchestration/cli/examples/generic-request.json)。上传本机仓库时仍需确认上传文件。

generic 模式用私有执行请求构题。题面的顺序是顶层 `goal`、显式 `config.algorithm.parameters.task.arguments.goal`、顶层 `content`。其中非空且互不重复的段落用空行连接，保留段落原文。

在 OpenCode 中，先切换模型和变体，再提交 `/mcts <目标>` 或 `/xg-go <目标>`。插件会把提交消息实际使用的提供商、模型和可选变体保存到本次运行中。出题、求解和从父节点继续探索都沿用这次选择。运行中切换模型只影响下次提交。xg-go 在执行机器上按提供商读取凭据，启动请求只携带模型标识。直接使用 CLI 且未指定模型时，仍沿用 OpenCode 的默认模型。

## 实时跟随

通过本机插件发起运行时，由启动该插件的 Agent 解题。在已安装插件的入口输入 `/mcts <目标>`，确认受理后会显示运行 ID 并跟随解题。
通过 SSH 使用终端版 OpenCode 和本机 xg-go 时，提交新的 `/mcts <目标>` 后，输入框上方立即切换到本次任务并显示等待受理；收到运行 ID 后自动刷新 MCTS 树、出题轮次、评分脚本版本和得分。绿色标出选中路径，◆ 标出选中的节点。运行结束后树状图自动折叠为摘要条（已完成 · N 节点），后续对话中不再重复展开大树；点击摘要条可展开回溯，再次点击收起。输入 `/mcts-tree RUN_ID` 可单独查看实时树或最终树，也可输入 `/mcts-tree` 选择运行。点击标有「详情 ›」的节点，当前查看的卡片会显示双线边框和「● 查看中」。右侧栏在 Agent 执行期间显示当前模型和正在运行的工具。节点评分时显示评分阶段，节点结束后只显示最终结果。根节点在运行结束后显示整次运行的结果。点击另一张卡片可切换节点，再点当前卡片可收起。侧栏隐藏时或在 `/mcts-tree` 窗口中，详情在树下方展开，仍可点击其他节点。按 Esc 关闭查看窗口。

OpenCode 的本机与远程插件会在同一个工具进度区更新画面。xiaoO 的 MCP 客户端按页追加新事件，每页附当前状态与续读序号。在托管会话中，下面第一条命令查看最近运行，第二条从序号 N 之后跟随指定运行。向 `/api/v1/sessions/turns` 发送跟随请求时，设置 `Accept: text/event-stream` 可持续接收进度，普通 JSON 请求立即返回一页。

```text
/xg-go status
/xg-go follow RUN_ID --after N
```

```sh
xg-go status RUN_ID                  # 从当前状态开始跟随
xg-go status RUN_ID --after-sequence 0 # 从受理开始跟随
xg-go status RUN_ID --json --after-sequence 12  # 读取一页事件
```

终端首行以英文显示阶段、轮次、活跃节点、出题版本、当前版本的最高分、用时和已报告的 token，随后逐条显示事件摘要。方向键和 PgUp/PgDn 翻看详情，End 回到最新事件，q、Esc 或 Ctrl-C 脱离观察，并将本次已观察的历史写回终端。`xg-go status RUN_ID` 在终端持续跟随，带 `--json` 或输出到非终端时返回一次快照。终端画面按窗口大小显示；插件与 MCP 画面的详情区行数和折行宽度分别由 `XG_FOLLOW_HEIGHT`（默认 8）和 `XG_FOLLOW_WIDTH`（默认 100 列）控制。使用快照模式时，指定 `--after-sequence` 或 `--limit` 可取得对应事件及续读游标。Markdown 与文本长内容可按事件序号从 `run_status` 或导出记录读取，查看器可离线打开导出的记录。跟随断开后用最后显示的 `next_sequence` 续接。运行结束时，终端 `status` 显示选中候选、资源清理状态和补丁情况。`xg-go result RUN_ID` 显示运行结论、解答摘要、用时、token 和补丁位置，失败时显示原因。脚本可用 `--json` 读取结构化结果。本地运行可在运行目录读取 `selected.patch`。远程查看器通过受控制品接口按需读取已登记的补丁正文。托管会话在源工作区生成可应用的完整补丁，结果会给出补丁路径。

如果启动或任务加载失败并提示缺少 Python 模块，先核对报错中的解释器路径，再用同一配置执行 `xg-go check`。例如缺少 `_sqlite3` 时，请换用支持 SQLite 的 Python 并重新安装 xg-go。已取得运行 ID 时，可用 `xg-go result RUN_ID` 查看失败原因。

Agent 达到模型输出额度时记录 `model_output_limit`。失败前收到的文本保存在 `partial_output`。输出额度触顶的候选须有实际产品差异（不含 Author 的评分制品）且通过独立评估，才能参加终选。终选记录会标明入选候选的停止原因。


## 本机工作区上传

需要在 E2B 沙箱运行本机仓库时，用 JSON 请求显式选择 `config.backend: {"selection":"explicit","backend":"e2b"}`。上传前请核对文件清单、排除项和警告。

预览会说明补丁的去向。从本机命令行或本机 stdio MCP 上传 Git 检出根目录时，一次确认就会授权上传文件，并在运行成功后把选中的补丁应用到该目录。

确认只对当时的文件、上传目标和补丁处理方式有效。文件或目标有变化，或者更换了 E2B 密钥、批准密钥，需要重新确认。脚本可以用请求文件取得预览。

```sh
xg-go run --request request.json --json </dev/null
```

收到 `confirmation_required` 后，核对缺少的子模块或上传清单。确认继续时，把返回的 `confirm_token` 填到下面的 `TOKEN` 处，使用同一份请求文件。

```sh
xg-go run --request request.json --confirm TOKEN --json
```

## 平台插件与 Skill

插件安装见[安装指南](install.md#安装平台插件)。插件为 Agent 注册 xg-go 的 MCP 工具、`/xg-go` 和 `/<算法名>` 命令，以及 xg-go Skill（其中说明了哪些任务适合用 xg-go）。需要确认时，Agent 展示确认信息并等待用户同意。更新算法后重装插件，可刷新命令和 Skill 中的算法列表。

| Agent | 写入位置 | 工具名示例 |
| --- | --- | --- |
| OpenCode | `~/.config/opencode` 下的 `plugins/xg-go.js`、`commands/xg-go.md`、`skills/xg-go/` | `xg-go_xg_go_command` |
| xiaoO | `~/.config/xiaoo/mcp.json` 的 `mcpServers.xg-go`，Skill 在 `~/.xiaoo/skills/xg-go/` | `mcp__xg-go__xg_go_command` |

xiaoO 中显式的 MCP 配置或工作区 `.mcp.json` 优先于用户配置，请确认其中包含 `xg-go`。

**远端模式。** 插件默认在本机运行 xg-go。要改为连接 xg-server，安装插件前设置：

| 变量 | 值 |
| --- | --- |
| `XG_GO_MCP_URL` | 服务地址加 `/api/v1/mcp`，绑定会话时为 `/api/v1/sessions/{id}/mcp`。跨机器时使用 HTTPS |
| `XGOVERNOR_BEARER_TOKEN` | 服务的访问令牌，Agent 启动时从环境读取，不写入配置文件 |
| `XG_GO_CLIENT_ID` | 只在绑定会话时需要，填会话的写者 ID |

OpenCode 在每次启动时读取这些变量；xiaoO 在安装插件时读取地址和客户端 ID，修改后需重装插件。

## 结果、导出与回放

状态查询的 JSON 用 `algorithm` 表示算法，有解题 Agent 记录时还会返回 `agent`。

- `xg-go result RUN_ID`：运行结论、选中的候选和交付文件。`--json` 中的 `stop_reason` 为 `no_candidates` 时没有可交付的补丁，原因见 `limitations`。
- 交付文件在运行目录 `~/.local/share/xg-go/runs/RUN_ID/` 下，如 `selected.patch`（选中的补丁）、`workspace.tar`，具体视任务而定。完整事件通过状态页或导出读取。
- `xg-go export RUN_ID --output run.json`：导出事件、结果、选择依据和补丁，不含 `workspace.tar`。
- `xg-go view`：打开回放查看器。端口、SSH 转发、共享和 JSON 导入方式见[回放查看器](viewer.md)。

worktree 启动时以 Git HEAD 加上工作区修改、删除和未忽略的新文件作为起点。

在本机通过命令行、stdio MCP 或使用它们的插件运行 Git 仓库时，worktree 和 E2B 都会在运行成功后先检查再应用选中的补丁。停止跟随不影响这一步。原仓库的 HEAD 和暂存区保持不变。如果补丁有冲突，工作区保持原样，结果会显示 Git 原因和补丁位置。

通过 HTTP 或会话服务启动的运行只交付补丁。会话工作区中的补丁副本表示文件已送达。以会话工作区为补丁根、仓库在 `repo/` 下时，可在仓库中手动应用补丁。

```sh
git apply -p2 ../.xg-go/runs/RUN_ID/selected.patch
```

### 取回未评分的候选

如果 MCTS 通用任务在评分前结束，可从运行记录中找到 `stage` 为 `pending_score` 的 `node_stage` 事件，复制其中的 `data.node_id`。下面的命令取回节点 `root/c1` 的补丁，供人工检查。

```sh
xg-go export RUN_ID --pending root/c1 --output candidate.json
```

运行必须已进入终态。若进程被强制终止后仍显示运行中，可先用 `xg-go reconcile-usage RUN_ID` 核对中断状态。收到评分后，系统会删除该节点的副本。捕获提交前进程退出、提取失败、补丁为空、超出 `export_max_bytes` 或检测到凭据时，无法取回补丁。

输出为新的私有 JSON 文件，含运行和节点编号、`status: "unscored"`、`selected: false`、字节数、SHA-256 和 `patch`。文件可能含业务数据，请妥善保管。默认导出不包含这些副本，系统也不会自动应用它们。

## 取消与清理

- 停止跟随只脱离观察，可用原运行 ID 继续跟随。
- 经本机 stdio 发起的运行在发起 Agent 退出且 MCP 连接关闭后自动取消并回收资源。
- 从终端或远程入口发起的运行在发起方退出后继续在后台运行。

取消后，等运行结束，再看最后一行的清理状态。清理完成前，请保留运行目录和后端配置。

```sh
xg-go cancel RUN_ID
xg-go status RUN_ID
xg-go reap             # 清理未完成时，回收剩余资源
xg-go status RUN_ID    # 查看回收后的清理状态
```

回收后，运行记录会显示最新的清理状态。原先失败的运行仍显示失败。

### 定期回收

使用 E2B 时，建议用原来的账户和配置定时执行上面的回收命令。它会跳过仍在进行的运行，列出未能确认回收的项目，方便按运行 ID 逐个核对。Docker 后端的清扫见[部署与运维](deploy.md#定期回收)。

## MCP 工具

供 Agent 或自己的客户端调用。本机用 `xg-go mcp`（stdio）；xg-server 提供 `/api/v1/mcp` 和绑定会话的 `/api/v1/sessions/{runtime_id}/mcp`，都用 bearer 令牌认证，绑定会话还需在 `X-XGovernor-Client-Id` 头中提供写者 ID。

| 工具 | 参数 |
| --- | --- |
| `xg_go_command` | `command` 写目标和选项或查询（`status`、`list`、`cancel`、`result`）。启动时还可传 `start_key`、`content`、`code_source`、`config`、`algorithm_parameters` 和 `source_session` |
| `run_follow` | 传 `run_id`，从头跟随将 `after_sequence` 设为 0，重连可省略游标取当前画面，续读传返回的 `next_sequence` |
| `run_status` | `run_id`。指定 `after_sequence` 或 `limit` 读取事件页并取得续读游标 |
| `run_list` | 可选 `limit`、`source_session_id`、`cursor`，下一页用返回的 `next_cursor` |
| `run_result` | `run_id` |
| `run_cancel` | `run_id`，可选 `reason`，以 `effective` 判断是否生效 |

状态事件、跟随和列表每页默认 100 条，可用 `limit` 指定 1–1000 条。绑定会话跟随最近运行时，先用命令工具查一次 `status`，后续始终使用返回的运行 ID。

例如，在本机仓库启动 MCTS，传给 `xg_go_command` 的参数如下。

```json
{
  "command": "修复问候语的标点 --algorithm mcts",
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

需要确认时，核对预览，在原命令末尾加上 `--confirm TOKEN`，其余字段保持不变。确认令牌 `confirm_token` 只用于核对确认的请求与预览一致；访问权限由 bearer 令牌和会话的写者租约决定。会话中的接口细节见[会话 HTTP API](../session/docs/http_api.md#hosted-xg-go)。

## 已知限制

使用时请留意以下限制。Docker、worktree 后端另见[已知缺陷](deploy.md#已知缺陷)。

- OpenCode 只提供本机插件，不能作为托管会话。
- 跟随与状态快照显示算法最近报告的 token 用量。完整计量可从 `xg-go view` 或导出结果中查看。
- 托管会话中，运行在准备阶段（回执只有 `start_key`）时不能取消，等取得 `run_id` 后再取消。
- 指定 xiaoO 托管会话的后端时，使用 `ext.xiaoo.backend_id`。
- 模型服务持续限流时，单个分支启动失败可能使整个运行提前结束。
- 会话回合进行中宿主重启时，会话可能恢复到回合开始前的状态，而工作区的改动已经发生。
- 不要对同一安装位置同时运行两次安装或升级。
- 运行记录和工作区归档会一直保留，请定期检查磁盘空间，导出需要的结果后清理。
- 定时 `xg-go reap` 恰在运行刚开始时执行，可能使该运行无法启动。建议把定时回收安排在不发起新运行的时段。
- HTTP MCP 与会话示例脚本不在安装包内，需从源码仓库取得。
