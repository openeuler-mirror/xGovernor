# 使用 xg-go

## 命令行

全局选项 `--config PATH` 放在子命令前。默认配置路径为 `~/.config/xg-go/config.json`。

| 命令 | 参数与行为 |
| --- | --- |
| `run` | `--request PATH` 必填。用 `-a NAME` 或 `--algorithm NAME` 指定已安装算法，用 `--confirm-workspace SHA256` 非交互确认上传。返回受理回执，后台继续运行。 |
| `status RUN_ID` | `--after-sequence N` 默认 0，`--limit N` 默认 100。按回执的 `next_sequence` 增量读取。 |
| `list` | 可用 `--source-session-id ID` 筛选会话来源，`--cursor CURSOR` 翻页，`--limit N` 默认 100。 |
| `result RUN_ID` | 查询运行概要、评分和交付引用。用终态及回收字段判断最终结果。 |
| `cancel RUN_ID` | 可用 `--reason TEXT` 说明原因，默认 `user requested cancellation`。受理后继续查状态直到终态。 |
| `reconcile-usage RUN_ID` | 核对中断运行的模型用量，更新用量记录。可以重试。 |
| `export RUN_ID --output PATH` | 写入一个新文件，导出便携 JSON 运行记录。 |
| `view [--port N]` | 前台启动 loopback 回放查看器，默认端口 8765。 |
| `mcp` | 通过标准输入输出提供 MCP 服务。 |
| `reap` | 根据运行记录回收符合条件的过期 E2B 和 worktree 资源。 |
| `install --target TARGET` | 目标为 `opencode`、`xiaoo` 或 `dsh`。可用 `--config-dir PATH` 指定平台目录，`--uninstall` 移除安装器拥有的文件或条目。 |
| `help [COMMAND]` | 查看帮助。 |

`run` 需要 `start_key`、`goal`、`content`、`code_source`、`config` 和
`approval`。预算必须在 `config.budget` 与 `approval.budget` 中逐项相等。
使用新键发起新运行，受理结果未知时重试原请求和原键。省略
`config.backend` 时自动选择已配置的后端。请求与命令行均未指定算法时使用 MCTS。如果请求已提供
`config.algorithm`，命令行的算法名称须与其 `namespace` 相同。

## 解题 Agent

在[自有后端配置](configuration.md#后端)中选 OpenCode 或 xiaoO，用同一份运行请求从 CLI、MCP 或会话启动。xiaoO 使用固定的受控编码工具集和 30 次模型循环的单轮上限。托管 MCTS 的角色模板进入输入文本。两种原生适配器使用固定工具集，DeepSWE 的旧宿主专用提示元数据在这两种路径均不生效。

## MCP 工具

本机命令为 `xg-go mcp`，插件注册名为 `xg-go`。xg-server 提供
`/api/v1/mcp` 和绑定会话的 `/api/v1/sessions/{runtime_id}/mcp`。
两者均使用 bearer 令牌。绑定路径还需在 `X-XGovernor-Client-Id` 中提供会话的写者 ID。
[部署与示例](install.md#部署-xg-server)

| 工具 | 参数 |
| --- | --- |
| `run_start` | 与 CLI 请求共用字段。顶层还可选填 `algorithm`（字符串）和 `algorithm_parameters`（对象）。 |
| `run_status` | 必填 `run_id`、`after_sequence` 和 `limit`。从 `after_sequence: 0` 开始，后续可用返回的 `next_sequence`。 |
| `run_list` | 必填 `limit`，可选 `source_session_id` 和 `cursor`。 |
| `run_result` | `run_id`。 |
| `run_cancel` | 必填 `run_id` 和 `reason`。 |

没有算法选择时用 MCTS。用 `algorithm_parameters` 覆盖 MCTS 的默认参数。
提供完整的 `config.algorithm` 时，额外指定的名称和参数必须与完整配置一致。
普通 HTTP MCP 接受任务来源或服务器允许的本机 Git 仓库。绑定会话的
`run_start` 使用 `{"kind":"snapshot","state_id":"session_workspace"}`。
Pi 或 xiaoO 托管会话中也可发送 `/xg-go <目标>`。会话文件系统快照提供运行的工作区，结果会回写会话。HTTP 客户端在 `ext.xg_go.config`
指定运行配置，核对后用 `ext.xg_go.approval.budget` 确认相同预算。如果收到
`preparing`，使用原参数和键重复提交，保持租约直到结果交付。
[会话 HTTP API](../session/docs/http_api.md#hosted-xg-go)

## 平台插件与 Skill

用[安装指南](install.md#安装平台插件)安装后重启平台。请求 Agent 使用
[`xg-go` Skill](../orchestration/skills/xg-go/SKILL.md)，共同确认目标、来源和预算。

| 平台 | 安装位置与工具前缀 |
| --- | --- |
| OpenCode | 在 `$XDG_CONFIG_HOME/opencode`（默认 `~/.config/opencode`）安装插件和 Skill，启动时动态注册。工具如 `xg-go_run_start`。 |
| xiaoO | 合并 `~/.config/xiaoo/mcp.json` 的 `mcpServers["xg-go"]`，Skill 在 `~/.xiaoo/skills/xg-go/`。工具如 `mcp__xg-go__run_start`。显式 MCP 配置或工作区 `.mcp.json` 优先。 |
| dsh | 向 `$DSH_HOME/cordis.patch.yml`（默认 home 为 `~/.dsh`）追加带标记的条目，并写入其 `skills/xg-go/`。使用支持 MCP 和文件系统 Skill 的 profile（如 `headless`）。自定义目录时设置同一个 `DSH_HOME`。工具如 `mcp__xg-go__run_start`。 |

默认 stdio 注册只运行 `xg-go mcp`。xiaoO 与 dsh 可筛选子进程环境，推荐使用
`file:` 凭据。OpenCode 可用 `XG_GO_MCP_URL` 选择远端 HTTP MCP，
通过 `XGOVERNOR_BEARER_TOKEN` 认证，绑定会话时再设置同租约的
`XG_GO_CLIENT_ID`。URL 路径必须是 `/api/v1/mcp` 或 `/api/v1/sessions/{id}/mcp`。异机连接使用 HTTPS。本机 stdio 可省略 `XG_GO_MCP_URL`。

## 本机工作区上传

选择自有 E2B 后端、明确网络策略，将 `code_source` 设为
`{"kind":"local_repository","path":"/absolute/path/to/repo"}`。
预览会列出目标、文件、排除项、警告和 `workspace_approval`。

- 在 CLI 终端核对清单并输入 `yes`。非终端使用
  `xg-go run --request request.json </dev/null` 获取预览，再用
  `--confirm-workspace` 原样传入 `workspace_approval.manifest_ref`。它是服务签发的不透明字符串。
- MCP 首次省略 `approval.workspace`。收到 `workspace_confirmation_required` 后，
  向用户展示清单，确认后把返回的 `workspace_approval` 放入 `approval.workspace`，
  用原启动键提交。原样回传整个批准对象，保留其中的 `manifest_ref`，不要计算或改写它。

批准绑定本次启动键、清单、获准目录身份和实际上传目标。文件、目录或目标变化后重新预览并确认。
任何上传目标凭据变化都会使旧批准失效，同一 E2B 账户轮换密钥也是如此。轮换批准签发密钥也需要重新预览。

## 结果、导出与回放

`result` 返回运行概要。运行完成后可查询交付引用，结果详情视任务而定。结果目录由 `runs_dir` 配置，
可包含 `selected.patch`、`workspace.tar`、`workspace-summary.json` 和
`events.jsonl`。是否生成各项制品取决于运行结果和任务。

会话运行以会话工作区为补丁根目录。若仓库位于会话的 `repo/`，
在原 Git 仓库用 `git apply -p2 --check PATCH` 核对后再应用。
[Pi 会话示例](install.md#4-在-pi-会话中运行-xg-go) · [xiaoO 托管会话](install.md#xiaoo-托管会话)

用 `xg-go export RUN_ID --output run.json` 导出事件、结果、选择证据和可用的补丁。
导出文件不携带工作区 tar。在自己的终端前台运行 `xg-go view --port 8765`，
把终端打印的一次性 URL 原样打开，使用地址中的 `127.0.0.1` 和端口。
浏览器首次访问后会跳转到当前实例的页面，随后可以刷新、切换运行或载入导出的 JSON。
URL 在兑换前相当于凭据，避免分享或写入日志。用 Ctrl+C 停止服务，重新启动后使用新 URL。
通过管道或重定向启动时，查看器不会监听。

从另一台机器访问时，在浏览器所在机器运行以下命令，把 `your-user@server` 换成 SSH 登录地址：

```sh
ssh -t -o ExitOnForwardFailure=yes -L 127.0.0.1:8765:127.0.0.1:8765 your-user@server
```

在 SSH 终端运行 `xg-go view --port 8765`，再在本机浏览器打开该终端打印的原样 URL。
两端端口须相同，因为查看器按实际监听地址与端口核对 `Host`。端口冲突时同时替换转发的两个端口和 `--port`。
也可先下载导出文件，在自己的查看器中打开。

若 `result.stop_reason` 为 `no_candidates`，查看 `result.limitations` 和回放中的失败节点。
检查 `turn_failed` 事件中的原因，包括模型连接失败、限流或无法生成初始验证器。
[常见问题](install.md#常见问题)

## 打开 Docker 会话

向 `/api/v1/sessions/open` 提交以下请求体，将模板和模型名称换成部署方提供的名称：

```json
{
  "runtime_kind": "pi",
  "conversation_id": "coding-demo",
  "sender_id": "demo-client",
  "template": "coding-offline",
  "llm": {"profile": "solver"},
  "ext": {"runtime_pi": {"backend_id": "docker"}}
}
```

镜像、容器网络、工作目录和初始化取自所选模板。服务拒绝未知模板和请求中的 Docker provider 参数。Pi 扩展目录同样由部署方维护。
[Docker 会话模板](configuration.md#docker-会话模板) · [会话 HTTP API](../session/docs/http_api.md)

## 会话列表

在服务主机的 Bash 终端调用 `GET /api/v1/sessions`。使用实际监听地址，令牌仅随该次请求传递。

```sh
XG_SERVER_URL=http://127.0.0.1:8787
(
    . "$HOME/.config/xg-server/server.env" &&
    printf 'Authorization: Bearer %s\n' "$XGOVERNOR_BEARER_TOKEN"
) | curl --fail --silent --show-error --header @- "$XG_SERVER_URL/api/v1/sessions" &&
    printf '\n'
```

按最近更新时间返回最多 100 个活跃会话。`has_more: true` 表示列表被截断，接口无分页与筛选参数。
保留创建回执的 `runtime_id` 来跟踪会话。准备停止服务时，逐批关闭会话并重新查询，直到列表为空且 `has_more` 为 false。
[会话 HTTP API](../session/docs/http_api.md#会话列表)

## 取消与清理

取消后轮询终态，使用 `result` 核对回收状态。回收未确认时按原运行 ID 核对资源，
而后重跑 `xg-go reap`。在等待回收期间保留原运行目录和后端配置。若服务与
后台 worker 使用 systemd，让 worker 处于持久服务环境中，避免短时调用者退出
时一起终止后台任务。

### 定期回收

为 E2B 部署按时调度 `xg-go --config /absolute/path/config.json reap`。
使用与 worker 相同的账号、运行目录、`XGOVERNOR_DATA_DIR` 和 E2B 凭据。
清扫会跳过持运行锁或有效租约的运行。输出列出尝试清理的运行与未确认项。
卸载前按实际后端逐运行核对状态，检查 `error`、`cleanup.status` 和 `cleanup.remaining`。
命令退出成功时这些字段仍可能报告未结清项。跳过的运行需要用 `xg-go result RUN_ID` 核对。

会话服务隔离缺少代次或记录损坏的操作意图，并保留其预占。请保留原记录，核对原请求与远程实例的归属。
只有能证明原请求已结束时，才处理它的预占。同名运行可能已取得另一份资源。

实验性 Docker 部署的正常到期清理使用 [Docker 清扫脚本](../platform/sandbox/src/docker/reap_expired.py)。
恢复结果未知或有残留时，见[检查 Docker 残留](../platform/sandbox/src/docker/README.md#known-issues)。
每个运行的账本在 `<runs_dir>/<run_id>/docker-state`，
资源部署标签为 `xg-go-<run_id>`。在能访问同一 socket 的运行账号下
传入实际的 `--state-dir`、`--deployment` 和 `--socket`。从源码根目录执行，替换为实际运行 ID：

```sh
RUN_ID=YOUR_DOCKER_RUN_ID
DOCKER_SOCKET=/var/run/docker.sock
STATE_DIR="$HOME/.local/share/xg-go/runs/$RUN_ID/docker-state"
DEPLOYMENT="xg-go-$RUN_ID"
python3 platform/sandbox/src/docker/reap_expired.py \
    --state-dir "$STATE_DIR" --deployment "$DEPLOYMENT" --socket "$DOCKER_SOCKET" &&
docker --host "unix://$DOCKER_SOCKET" container ls -aq \
    --filter "label=io.xgovernor.docker-prototype=$DEPLOYMENT" &&
docker --host "unix://$DOCKER_SOCKET" image ls -aq \
    --filter "label=io.xgovernor.docker-prototype=$DEPLOYMENT"
```

脚本只清理已过期且能确认归属的资源。确认两个 Docker 列表均为空，并核对账本没有未决创建、加载或清理记录后，才可删除状态目录。
若 xg-server 自身也启用了 Docker，按其实际部署标签和 socket 核对会话资源。
