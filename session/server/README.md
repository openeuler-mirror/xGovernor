# 会话服务

`xgovernor-server` 提供单个 HTTP/SSE 监听面。设置 `XGOVERNOR_BEARER_TOKEN` 为不含空白的非空服务令牌；未设置或非法时拒绝启动。客户端对全部已挂载路由（包括 health）发送 `Authorization: Bearer <token>`。所有通过认证的客户端共享一个服务身份，并可操作现有会话与 checkpoint；请仅向受信调用方分发令牌。

`XGOVERNOR_BIND_ADDR` 默认为 `127.0.0.1:8787`。对外部署应在 TLS 反向代理后提供服务。`XGOVERNOR_DATA_DIR` 默认为 `~/.xgovernor`，保存会话库、provider 账本与运行时目录。令牌变更需重启服务。

[HTTP/SSE 接口](../docs/http_api.md) 描述会话、租约、checkpoint、文件操作与事件流。

## 配置迁移

| 旧配置或环境变量 | 当前配置或行为 |
| --- | --- |
| `[admin].tokens`、`[[tenant]].tokens`、`XGOVERNOR_TENANT_TOKENS_JSON` | 单个必填 `XGOVERNOR_BEARER_TOKEN` |
| `tenants.toml`、`XGOVERNOR_TENANTS_CONFIG_PATH` | 不再读取 |
| `SIGHUP` 策略热重载 | 不再安装热重载处理器；通过重启更换令牌 |
| `XGOVERNOR_TENANT_BIND_ADDR` | 不再读取；仅 `XGOVERNOR_BIND_ADDR` 监听 |
| admin 监听必须绑定 loopback | 由 `XGOVERNOR_BIND_ADDR` 配置唯一监听地址 |
| 租户 `max_sessions`、`max_requests_per_minute` | 删除会话数准入和每分钟请求限流 |
| 租户 `max_sandboxes`、`XGOVERNOR_{LOCAL,E2B}_MAX_SANDBOXES_PER_OWNER` | 不再读取；仅按 backend 全局上限准入 |
| 未配置令牌时的隐式 admin 模式 | 删除；启动必须配置服务令牌 |

租户管理路由已删除，返回 404。请求体或 header 中声明的租户身份不能改变服务端认证身份。请求体大小、非 SSE 并发、超时、事件流容量与租约限制继续生效。

## 实例配额

local 与 E2B 分别读取 `XGOVERNOR_LOCAL_MAX_SANDBOXES_GLOBAL`、`XGOVERNOR_E2B_MAX_SANDBOXES_GLOBAL`，默认 1024。Docker 使用 `XGOVERNOR_DOCKER_MAX_CONTAINERS`（默认 2）。上限对该进程内同一 backend manager 的全部实例生效，服务身份与内部运行身份均无豁免；关闭并确认资源释放后恢复额度。owner 仅记录资源归属，不产生单独的上限。

各进程/独立 manager 的计数互不共享；当前上限不是跨进程或外部平台账号配额。命令行运行的 manager 同样执行其配置的全局上限。

## Hosted MCTS entry

The service discovers the CLI configuration at `~/.config/mcts/config.json`.
It looks for `mcts` next to the server executable, then at
`~/.local/share/mcts/bin/mcts` from the
[default CLI installation](../../orchestration/README.md).
Use `XGOVERNOR_MCTS_CONFIG` and `XGOVERNOR_MCTS_EXECUTABLE` to override either
path with an absolute path. Missing default installation files leave ordinary
sessions available and MCTS requests return HTTP 503. Install both programs
under the same host account and use the same `XGOVERNOR_DATA_DIR`, E2B
deployment and credentials. The session database persists preparation and
writeback progress. Use one session service per database. Enable the
[E2B reaper](../../orchestration/cli/README.md#schedule-e2b-expiry-cleanup)
for the independent worker.

Drain runs submitted through the legacy HTTP API before upgrading. Retain
their archived results. Use the CLI or MCP for new runs and approve the
budget explicitly when starting from `/mcts`.

The same service bearer protects ordinary and session-bound MCP. Use loopback,
HTTPS or a trusted TLS tunnel. When an HTTP client sends an Origin header, it
must match the exact origin in `XGOVERNOR_MCTS_ALLOWED_ORIGIN`. Leave the setting
unset for native clients that omit Origin. To allow local repository packaging
at the ordinary endpoint, set `XGOVERNOR_MCTS_WORKSPACE_ROOTS` to a list of
absolute host directories separated by the host path separator. There is no
local repository access by default.

The bound entry uses a live writer lease on a hosted E2B session and its
existing workspace. For a generic task, prepare `/home/user/workspace/repo`
before confirming the run. Keep sending session heartbeats through result
delivery. If the session service restarts, the client resumes heartbeats
and can repeat its original request to recover the receipt. An authorized
replacement writer can repeat the same request to resume pending delivery.
The OpenCode solver uses the run's configured model and starts with a fresh
conversation. Supply a session model configuration for the feedback turn.
The optional host model at `XGOVERNOR_LLM_API_BASE` summarizes recent session
context into the goal, without selecting a new repository or files.

See the [session HTTP API](../docs/http_api.md#hosted-mcts) and
[OpenCode installation](../../orchestration/plugins/opencode/README.md#remote-session-service).
