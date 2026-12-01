# HTTP / SSE API 参考

> 性质：descriptive。本文从 `session/contract` 源码逐字段推导，描述当前已接线的 wire 面。协议的规范性设计见 [protocol_boundaries.md](../../docs/protocol_boundaries.md)。
> 任何与本文不符的行为都应视为 bug——要么改代码，要么改本文。

---

## 1. 约定

- Base path：`/api/v1`，请求与响应均为 JSON（`content-type: application/json`）。
- **鉴权**：服务启动必须设置非空 `XGOVERNOR_BEARER_TOKEN`；所有已挂载路由要求 `Authorization: Bearer <token>`，缺失或错误返回 401。服务端凭据检查产生服务身份，请求体或自定义身份 header 不提供授权身份。监听与配置见 [服务部署](../server/README.md)。
- **未知字段**：请求 DTO 一律 `deny_unknown_fields`——多传字段是 400 错误，不是静默忽略。唯一例外是 `ext` 扩展袋内部。
- **ext 扩展袋**：`ext` 是 `{命名空间: 任意 JSON}` 的映射，核心协议不解释其内容，由对应 `AgentRuntime` 消费（例如 `ext.runtime_mock`、`ext.runtime_pi`、`ext.xiaoo`）。
- **lease 声明**：所有控制请求可携带 `lease` 对象：

```json
{ "client_id": "tui-1234", "client_pid": 1234, "client_hostname": "my-host" }
```

  三个字段均可省略。带 `client_id` 即参与单写者租约；匿名请求在无活跃租约时放行；`daemon:` 前缀保留给 daemon 内部 principal。

## 2. 路由总表


| 路由                                                     | 方法   | 请求体                       | 成功响应                         |
| ------------------------------------------------------ | ---- | ------------------------- | ---------------------------- |
| `/api/v1/health`                                       | GET  | —                         | 200                          |
| `/api/v1/sessions`                                     | GET  | —                         | 200 SessionListResponse      |
| `/api/v1/checkpoints`                                  | GET  | query: `limit`, `offset`  | 200 SessionCheckpointListResponse |
| `/api/v1/sessions/open`                                | POST | SessionOpenRequest        | 200 SessionOpenResponse      |
| `/api/v1/sessions/turns`                               | POST | SessionTurnRequest        | 202 SessionSubmitReceipt     |
| `/api/v1/sessions/{runtime_id}/turns/{turn_id}/events` | GET  | —                         | 200 SSE 流                    |
| `/api/v1/sessions/interactions`                        | POST | SessionInteractionRequest | 202 SessionSubmitReceipt     |
| `/api/v1/sessions/cancel`                              | POST | SessionCancelRequest      | 202（空响应体）               |
| `/api/v1/sessions/fork`                                | POST | SessionForkRequest        | 200 SessionOpenResponse      |
| `/api/v1/sessions/heartbeat`                           | POST | SessionHeartbeatRequest   | 200 SessionHeartbeatResponse |
| `/api/v1/sessions/detach`                              | POST | SessionDetachRequest      | 200 SessionControlResponse   |
| `/api/v1/sessions/close`                               | POST | SessionCloseRequest       | 200 SessionControlResponse   |
| `/api/v1/sessions/checkpoint`                         | POST | SessionCheckpointRequest  | 200 SessionCheckpointResult  |
| `/api/v1/sessions/checkpoint/delete`                  | POST | SessionCheckpointDeleteRequest | 200 SessionCheckpointDeleteResult |
| `/api/v1/sessions/load`                               | POST | SessionLoadRequest        | 200 SessionOpenResponse      |


### 功能一览


| 路由                                                     | 方法   | 用途                             |
| ------------------------------------------------------ | ---- | ------------------------------ |
| `/api/v1/health`                                       | GET  | 存活探测                           |
| `/api/v1/sessions`                                     | GET  | 活跃会话列表       |
| `/api/v1/checkpoints`                                  | GET  | 查看持久化 checkpoint |
| `/api/v1/sessions/open`                                | POST | 打开会话（携带 `runtime_id` 时为幂等重附着）  |
| `/api/v1/sessions/turns`                               | POST | 提交 turn → 回执携带服务端签发的 `turn_id` |
| `/api/v1/sessions/{runtime_id}/turns/{turn_id}/events` | GET  | 单个 turn 的 SSE 事件流              |
| `/api/v1/sessions/interactions`                        | POST | 应答 runtime 发起的交互               |
| `/api/v1/sessions/cancel`                              | POST | 取消活跃（或指定）turn                  |
| `/api/v1/sessions/fork`                                | POST | fork 会话（能力门控）                  |
| `/api/v1/sessions/heartbeat`                           | POST | 维持租约心跳                         |
| `/api/v1/sessions/detach`                              | POST | 释放租约、保留会话                      |
| `/api/v1/sessions/close`                               | POST | 关闭会话（销毁沙箱）                     |
| `/api/v1/sessions/checkpoint`                         | POST | 创建持久化 checkpoint（沙箱快照 + runtime 状态） |
| `/api/v1/sessions/checkpoint/delete`                  | POST | 用户主动删除 checkpoint 及其归档资源      |
| `/api/v1/sessions/load`                               | POST | 从 checkpoint 创建新会话                 |




## 3. 会话控制面



### 会话列表

`GET /api/v1/sessions`，带服务 bearer，无请求体或查询参数。返回最多 100 条最近更新的活跃会话（`opening | idle | running | paused`），按 `updated_at_ms` 降序。结果不含 `failed`、`closed` 或历史记录。

```json
{
  "sessions": [
    {
      "runtime_id": "runtime-…", "conversation_id": "demo", "sender_id": "me",
      "status": "idle", "runtime_kind": "mock",
      "created_at_ms": 0, "updated_at_ms": 0
    }
  ],
  "has_more": false
}
```

`has_more` 为 true 时表示活跃会话超过 100 条。该接口无分页或按 ID 筛选参数。保留创建回执中的 `runtime_id` 以便对已知会话操作。需要排空活跃会话时，关闭已知会话并重新查询，直到返回空列表且 `has_more` 为 false。

### checkpoint 列表

`GET /api/v1/checkpoints?limit=100&offset=0` 返回持久化 checkpoint 的分页元数据。服务身份可查看全部 checkpoint。`limit` 默认为 `100`，服务端最大为 `200`；`offset` 默认为 `0`，结果按 `created_at_ms DESC, checkpoint_id DESC` 稳定排序。

```json
{
  "checkpoints": [
    {
      "checkpoint_id": "checkpoint-…",
      "source_runtime_id": "runtime-…",
      "tenant_id": null,
      "created_by": "service",
      "created_at_ms": 0
    }
  ],
  "total": 1,
  "has_more": false,
  "next_offset": null
}
```

列表不会返回 provider snapshot ID、opaque runtime state 或 workspace 归档路径；这些字段只在服务端用于 load/delete。

### open

```json
{
  "conversation_id": "demo",
  "sender_id": "me",
  "runtime_kind": "pi",
  "template": "greeting",
  "deployment": {"options":{"provider_options":{"timeout_secs":1800}}},
  "requested_capabilities": {"sandbox":["exec"]},
  "llm": {"profile":"solver"},
  "ext": {"runtime_pi":{"backend_id":"e2b","tools_enabled":false}},
  "lease": {"client_id":"tui-1"}
}
```

- 省略 `runtime_id` 时由服务端签发。携带已有 ID 可幂等重附着。客户端提供的 ID 为 1–128 个 ASCII 字符，仅允许字母、数字、点、下划线和连字符，首字符不能为点。该规则也适用于 load 和 fork 的新会话 ID。
- 工作区缺省使用部署模板或后端的默认位置。远端可提供 Git 源，Docker 的 Git 源要求 HTTPS。会话服务只注册部署启用的远端与容器后端。
- 未知能力名返回 400，超出有效能力上限返回 422。模型与模板按部署名称选择，见[会话部署](#会话部署)。

响应 `SessionOpenResponse`：

```json
{
  "runtime_id": "runtime-…", "conversation_id": "demo", "sender_id": "me",
  "status": "idle", "created_at_ms": 0, "updated_at_ms": 0,
  "runtime_kind": "mock",
  "workspace": { "workspace_id": "…", "root": "/work/repo", "access": "read_write", "revision": null, "metadata": null },
  "isolation": { "boundary": "host", "workspace_access": "read_write", "network": "none", "effective_capabilities": ["exec"], "metadata": null },
  "effective_capabilities": { "sandbox": ["exec"], "runtime": [] },
  "llm": null
}
```

- `status`：`opening | idle | running | paused | failed | closed`。
- `llm` 仅在 runtime 宣告 ModelOverride 能力时出现，且形态为 `ResolvedLlmDescriptor`——**类型上不存在 api_key 字段**。
- 响应侧能力集为容忍反序列化：客户端遇到未知能力名按缺席处理，不报错。



### close / detach / heartbeat / cancel

统一形态 `{ "runtime_id": "…", "lease": {…} }`；cancel 额外可带 `turn_id`（`null` 表示取消当前活跃 turn）。

- close / detach → `SessionControlResponse`：`{ "runtime_id", "status", "updated_at_ms" }`。
- cancel 成功返回 202（空响应体），不要求持有写租约。指定 `turn_id` 时必须匹配该会话当前活跃的 turn；不存在、不属于该会话或已结束的 turn 返回 404 `not_found`。省略 `turn_id` 或传 `null` 时取消当前活跃 turn，无活跃 turn 时仍返回 202。
- heartbeat → `{ "runtime_id", "accepted": true, "lease_expires_at_ms": … }`。匿名 heartbeat 直接 401 `lease_required`。
- detach 释放租约但保留会话（runtime 保温）；close 终结会话。



### fork（能力门控：Fork + StateExport）

```json
{
  "parent_runtime_id": "runtime-…",
  "conversation_id": null, "sender_id": null,
  "requested_capabilities": {}, "lease": {}
}
```

省略的字段继承父会话。成功返回新会话的 `SessionOpenResponse`；runtime 不支持时 422 `unsupported_capability`。

### checkpoint / load / checkpoint delete

`POST /api/v1/sessions/checkpoint` 创建一个 checkpoint。完整 checkpoint 同时包含 provider 快照和 runtime opaque state，成功响应携带 `checkpoint_id`。checkpoint 本身不创建执行实例。

`POST /api/v1/sessions/load` 根据 `checkpoint_id` 创建一个新的 session；provider load 前检查 sandbox 配额，失败会回滚已预占的配额和已创建资源。

```json
{ "checkpoint_id": "checkpoint-…" }
```

`POST /api/v1/sessions/checkpoint/delete` 由用户主动决定清理时机：

```json
{ "checkpoint_id": "checkpoint-…", "lease": {} }
```

删除会先通过 `InstanceManager` 清理 provider snapshot，再删除 SQLite checkpoint 记录。服务身份可删除任意 checkpoint；不存在时返回 404。provider 清理失败时保留 SQLite 记录，便于重试。当前不运行自动 GC，也不会因 session close 自动删除 checkpoint；重复删除已不存在的记录返回 404。

### 已删除的管理接口

`POST /api/v1/admin/tenants` 与 `PATCH` / `DELETE /api/v1/admin/tenants/{tenant_id}` 不再挂载，返回 404。

## 4. 会话交互面



### 提交 turn

```json
{
  "runtime_id": "runtime-…",
  "text": "hello",
  "entry": { "entry_kind": "tui", "instance_id": null, "message_id": null, "reply_to_message_id": null },
  "reasoning_effort": null,
  "client_request_id": "req-7f3a",
  "ext": {},
  "lease": {}
}
```

- 单轮选择模型使用 `"llm":{"profile":"solver"}`。模型切换需 ModelOverride，`reasoning_effort` 需 ReasoningControl，超出有效能力时返回 422。
- 响应 202：`{ "runtime_id", "turn_id", "accepted_kind": "turn" }`。`turn_id` **由服务端签发**，该 turn 的每条 SSE 事件携带同一值——这是回执与事件流之间唯一的相关性合同。
- **单活跃 turn**：同一会话同一时刻最多一个活跃 turn。前一个 turn 未到终态时再次提交返回 409 `conflict`（消息中携带活跃 turn 的 id）；收到终态事件后即可重新提交。
- **幂等重试**：`client_request_id` 为客户端自选的幂等键（会话内唯一）。网络超时后带同一键重试，服务端**重放原回执**（同一 `turn_id`）而不会启动第二个 turn；重放响应不产生新的事件流。省略该字段即每次提交都是新 turn。服务端只比对键本身，同键换正文属客户端错误。服务在会话存续期间保留请求键，daemon 重启后清空。



### 订阅事件流

`GET /api/v1/sessions/{runtime_id}/turns/{turn_id}/events`，SSE 格式，每条事件的 event 名等于 JSON 的 `kind`。完整事件流可领取一次。断线后，回合继续运行并结清。再次 GET 可读取仍待答的 `interaction_requested` 事件，问题、选项和 `interaction_id` 沿用原值。没有待答问题时，该次 GET 返回 404。需要停止活动回合时调用取消接口。托管运行的跟随游标见下文。

### 应答交互（能力门控：Interaction）

```json
{
  "runtime_id": "runtime-…", "turn_id": "turn-…",
  "interaction_id": "interaction-…",
  "answer": { "kind": "text", "value": "yes" },
  "ext": {}, "lease": {}
}
```

`answer.kind`：`text` / `selection`（value 为字符串数组）/ `confirm`（value 为布尔）/ `data`（任意 JSON）/ `cancelled`。响应 202 回执（`accepted_kind: "interaction"`）。

## 5. SSE 事件词汇

所有事件携带 `runtime_id` 与 `turn_id`（`extension` 的 turn_id 可为 null）。


| kind                    | 专有字段                                                                                            | 语义                                                       |
| ----------------------- | ----------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| `output_delta`          | `stream_id`、`sequence`、`delta`                                                                  | 增量文本输出                                                   |
| `tool_activity`         | `activity_id`、`phase`（begin/end）、`name`、`status`（running/succeeded/failed/cancelled）、`summary?` | 归一化工具活动                                                  |
| `interaction_requested` | `interaction_id`、`interaction_kind`、`prompt`、`options[]`、`ext`                                  | runtime 请求用户交互；用 §4 的 interactions 路由应答                  |
| `turn_completed`        | `outcome`（complete/max_turns/model_output_limit/budget_exhausted/cancelled）、`usage`                                | 软终态                                                      |
| `turn_failed`           | `error{code,message,retryable,details}`、`usage`                                                 | 硬终态。含服务端合成的 `event_stream_closed`（runtime 事件流未发终态即关闭时兜底） |
| `extension`             | `namespace`、`payload`                                                                           | runtime 专有事件的命名空间透传，客户端按 `runtime_kind` 决定是否解释           |


每个被接受的 turn 的完整事件流以 `turn_completed` 或 `turn_failed` 收尾。服务在发送终态前保存会话状态。

## 6. 错误模型

会话请求解码失败使用带 `code` 的 `SessionWireError`。会话请求中的重复键、类型错误和显式禁止的字段返回 400。托管运行错误的位置见[运行入口错误对照](#运行入口错误对照)。


| code                     | HTTP | 含义                                                                           |
| ------------------------ | ---- | ---------------------------------------------------------------------------- |
| `invalid_request`        | 400  | 请求形态/字段非法（含未知字段、未支持的 workspace 种类）                                           |
| `lease_required`         | 401  | 需要租约身份（如匿名 heartbeat）                                                        |
| `not_found`              | 404  | 会话或 turn 流不存在                                                                |
| `conflict`               | 409  | 会话状态冲突                                        |
| `lease_conflict`         | 409  | 他人活跃持有租约（附 holder_client_id / holder_pid / holder_hostname）                  |
| `unsupported_capability` | 422  | 能力门控拒绝（附 family: sandbox/runtime 与 capability 名，capability 保持字符串以便客户端解码未来能力） |
| `internal`               | 500  | 内部错误                                                                         |
| `unavailable`            | 503  | 暂不可用（含配额超限）                                                                  |
| `timeout`                | 504  | 操作超时                                                                         |




## 7. 演进承诺

- 新增字段一律 `#[serde(default)]`；请求侧未知字段拒绝、响应侧未知能力按缺席处理——客户端可以落后于服务端，反之需同步窗口。
- 协议 crate 的任何 JSON 形态变更都会触发其 schema/边界测试 diff，按 wire 变更评审。
- 操作面（exec / 文件读写 / checkpoint / checkout / pause / resume）的 DTO 已在 session-contract 定义但**尚未路由**，接线后并入本文 §2。


## 外部运行环境操作

三个接口均使用 JSON POST，执行已认证调用方的 ownership、lease 和 sandbox capability 检查；与同会话的活跃 turn、checkpoint、其他操作互斥，忙时返回 409。客户端应等待 turn 的终态事件，再评分或创建 checkpoint。read-only workspace 不允许 exec/write。操作通过该会话的 provider operation backend 执行。

| 路由 | 请求核心字段 | 成功响应 |
| --- | --- | --- |
| `/api/v1/sessions/exec` | `runtime_id`, `command: [executable, ...args]`, `cwd?`, `env: {}`, `timeout_ms?`, `lease` | `stdout`, `stderr`, `exit_code`, `timed_out` |
| `/api/v1/sessions/files/read` | `runtime_id`, `path`, `lease` | `path`, `content_base64`, `media_type` |
| `/api/v1/sessions/files/write` | `runtime_id`, `path`, `content_base64`, `create_parents`, `lease` | `path`, `bytes_written` |

文件内容用 base64 保持二进制完整。exec 输出按 UTF-8 解码，非法序列用替代字符表示。需要精确二进制输出时写入文件后调用 files/read。相对路径按 provider workspace 解析。shell 语法可用 `command: ["bash", "-lc", "..."]`。exec 的 `timeout_ms` 省略或为 `0` 时采用部署期限，部署期限也省略则不限。

前台进程退出时命令结清，返回当时已写入的输出和实际退出码。后台后代随环境管理，需要后台持续输出时显式等待或重定向到文件。命令中断时错误响应包含已捕获的 `stdout`、`stderr`，已知时同时返回 `exit_code`、`timed_out`。E2B 断流按原命令 tag 重连。无法确认退出时返回清理未定，原命令未结清期间保留会话执行围栏。

部署可用 `XGOVERNOR_SESSION_HTTP_TIMEOUT_SECS` 限制 HTTP 等待，并用 `XGOVERNOR_SESSION_STARTUP_TIMEOUT_SECS` 限制启动与恢复。会话 HTTP 与 HTTP MCP 默认接受完整请求体，可通过 `XGOVERNOR_SESSION_HTTP_REQUEST_BODY_BYTES` 设置字节额度，触顶返回 413。并发请求可用 `XGOVERNOR_SESSION_HTTP_MAX_CONCURRENT_REQUESTS` 限制，默认不限。stdio MCP 以换行分隔消息。

## 会话部署

会话模型清单供 Pi 和 xiaoO 对话使用。`xg-go` 的 `config.json` 供 CLI、stdio MCP、普通和绑定 HTTP MCP 及 `/xg-go` 发起的运行使用。会话 turn 的 `llm.profile` 按会话清单校验，解题模型由运行配置选定。[模型支持与配置生效时点](../../docs/configuration.md)

部署账户在 `server.env` 设置如下配置，服务启动时读取清单。凭据文件由部署账户持有，权限为 `0600`。按部署实际位置填写程序、扩展及连接。

```sh
XGOVERNOR_SESSION_MODELS=/srv/xg/private/session-models.json
XGOVERNOR_PI_EXECUTABLE=/opt/xg/bin/pi
XGOVERNOR_PI_WORKER=/opt/xg/bin/pi-worker
XGOVERNOR_PI_EXTENSION_DIR=/opt/xg/pi-extension
XGOVERNOR_E2B_TEMPLATES=greeting,solver-workspace
E2B_API_URL=https://api.e2b.example.invalid
E2B_DOMAIN=e2b.example.invalid
E2B_ENVD_SCHEME=https
XGOVERNOR_E2B_TIMEOUT_SECS=3600
```

由部署方在服务环境配置 `XGOVERNOR_BEARER_TOKEN` 和 `E2B_API_KEY`。E2B 要求显式 HTTPS 控制面地址和模板列表。列表按逗号分隔，首项为默认模板。名称匹配 `[a-z0-9][a-z0-9_-]{0,63}`。Docker 会话通过模板配置镜像、网络和工作目录。部署方可通过 `XGOVERNOR_DOCKER_SOCKET` 及其他 `XGOVERNOR_DOCKER_*` 配置控制容器服务。xiaoO 使用部署方配置的 `XGOVERNOR_XIAOO_ACP`。[运行和会话的 E2B 配置对应关系](../../docs/configuration.md#e2b-运行与会话)

以下是权限为 `0600`、由服务账户持有的 模型清单示例。清单路径须为绝对路径。省略 `revision` 时使用 1。修改连接描述时提升修订号。Pi 和 xiaoO 都读取 `capabilities.max_tokens`。[Agent 限制的部署配置](../../docs/configuration.md#限制与上限)。

```json
{
  "schema": 1,
  "models": {
    "solver": {
      "revision": 1,
      "provider": "openai",
      "model": "solver-model",
      "api": "openai-completions",
      "api_base": "https://models.example.invalid/v1",
      "credential_ref": "file:/srv/xg/private/solver.key",
      "capabilities": {"input":["text"],"context_window":128000,"max_tokens":16000}
    }
  }
}
```

`api` 取 `openai-completions`、`openai-responses` 或 `anthropic-messages`。`api_base` 使用绝对 HTTP 或 HTTPS URL，且不得包含用户信息、查询参数或片段。服务启动时会按条目名对非回环 HTTP 端点告警。`credential_ref` 支持 `env:NAME` 或 `file:/绝对路径`。缺少可用的清单时，会话接口返回 503。条目校验错误会指出名称和违反的规则，部署方修正文件后重启服务。

| 请求 | 会话模型 | 公共 provider 配置 |
| --- | --- | --- |
| `open` | `llm.profile` | E2B 可选顶层 `template` 和 `deployment.options.provider_options.timeout_secs`，均可省略。Docker 必须指定顶层 `template`，由服务端解析部署配置。 |
| 普通 `turn` | `llm.profile` 可选，`reasoning_effort` 按能力控制 | 沿用会话环境。 |
| `/xg-go` | 与 turn 共用请求校验 | `ext.xg_go` 承载运行配置和预算确认，使用当前会话工作区快照。 |
| `load`、`fork` | 继承来源的模型名称。若显式提供 `load.llm.profile`，名称须与绑定一致。 | 恢复使用归属校验后的 provider 快照和当前部署配置。 |

已配置的模型可用于 open 和普通 turn。`llm` 出现时必须为只含 `profile` 的对象。任意连接字段和 `ext.xiaoo.model_profiles` 属于部署设置。Pi 程序、扩展目录和资源发现由部署控制。E2B 的 `timeout_secs` 须为正整数，`timeout` 按同一字段处理。第二个等价字段、禁用字段的 `null`、Docker 的 `provider_options` 和自行提供的模板 ID 均返回 400。

会话 greeting 示例使用部署方的 `greeting` E2B 模板。模板的会话工作区需预置示例仓库的 `repo/greeting.py` 和 `repo/check_greeting.py`，客户端用 `--model-profile solver --template greeting` 选名。普通 MCP 分支仍通过工作区清单与上传批准运行。

### Docker 模板

在 `server.env` 设置 `XGOVERNOR_DOCKER_TEMPLATES=/srv/xg/private/docker-templates.json`。该文件使用绝对路径，由服务账户持有，权限为 `0600`。例如：

```json
{
  "schema": 1,
  "templates": {
    "solver-isolated": {
      "image": "registry.example.invalid/xg/tool:1",
      "network_mode": "none",
      "workspace_root": "/workspace/repo",
      "bootstrap": true
    }
  }
}
```

部署方预先在 Docker 中安装模板镜像。`network_mode` 取 `none` 或 `bridge`，`workspace_root` 是容器内规范化的绝对路径。`bootstrap` 由部署模板开关，启用时 Docker provider 只读挂载安装前缀中的初始化程序和工具辅助文件，并在容器内使用镜像提供的 Python 3.11 或更高版本运行初始化。模板清单随服务启动加载。

客户端使用顶层 `template` 按名选择。以下请求由默认的 Pi 运行时打开 Docker 会话：

```json
{
  "conversation_id": "demo-docker",
  "sender_id": "me",
  "template": "solver-isolated",
  "llm": {"profile": "solver"},
  "ext": {"runtime_pi": {"backend_id": "docker"}},
  "lease": {"client_id": "tui-1"}
}
```

清单缺失或校验失败时，Docker 会话不可用。清单可用时，缺少模板名、模板名不存在或提交公开 `provider_options` 均返回 400。

### 既有数据库清查与轮换

停止 xg-server 及共享此数据库的写入进程。实际库文件位于 `${XGOVERNOR_DATA_DIR}/xgovernor.db`，缺省为 `~/.xgovernor/xgovernor.db`。在服务账户的受限环境合并 WAL，确认结果的第一列为 `0` 后再清查或备份。第一列非零时先排查仍打开数据库的进程。

```sh
db="${XGOVERNOR_DATA_DIR:-$HOME/.xgovernor}/xgovernor.db"
test -f "$db" && sqlite3 -bail "$db" 'PRAGMA wal_checkpoint(TRUNCATE);'
```

部署绑定缺失或与当前部署不符时，会话恢复返回 409。认证后可用 `GET /api/v1/provider-instances/quarantined` 只读列出受隔离的 provider 实例，包括已停用后端的旧实例。接口直接读取本地账本，模型清单不可用时仍可清查。返回字段为 `backend`、`runtime_id` 和 `instance_id`。

以下查询检查会话、checkpoint 和 provider 账本中的 provider 选项，只输出表名、行标识和固定字段名。标记的自由格式对象需在受限环境复核。

```sql
WITH stored(source, row_id, document, root) AS (
  SELECT 'sessions', runtime_id, isolation_json, '$.metadata.provider_options'
  FROM sessions
  UNION ALL
  SELECT 'checkpoints', checkpoint_id, isolation_json, '$.metadata.provider_options'
  FROM checkpoints
  UNION ALL
  SELECT 'provider_instances', runtime_id, metadata_json, '$.provider_options'
  FROM provider_instances
)
SELECT DISTINCT stored.source, stored.row_id, field.key AS field_name
FROM stored
JOIN json_tree(CASE WHEN json_valid(stored.document) THEN stored.document ELSE '{}' END,
               stored.root) AS field
WHERE field.key IN ('api_key', 'apiKey', 'env_vars', 'envVars',
                    'api_key_env', 'metadata', 'mcp', 'network',
                    'volume_mounts', 'volumeMounts', 'bootstrap')
   OR (field.key IN ('api_base', 'apiBase', 'api_url', 'apiUrl')
       AND (instr(field.atom, '@') > 0 OR instr(field.atom, '?') > 0
            OR instr(field.atom, '#') > 0))
ORDER BY stored.source, stored.row_id, field_name;
```

检查旧库、WAL 副本、备份和留存的会话响应。轮换曾传入的 E2B 密钥与环境令牌，更新部署配置并验证恢复。按数据保留策略处理含秘密的旧记录与副本。

## Hosted xg-go

[会话服务](../server/README.md#hosted-xg-go-entry)默认发现 CLI 安装。自动发现缺少配置文件或 worker 文件时，会话服务仍启动，有效的 MCP 请求和 `/xg-go` 请求返回 HTTP 503。MCP 端点返回文本，`/xg-go` 返回 JSON `code: "unavailable"`。显式设置任一 `XG_GO_CONFIG` 或 `XG_GO_EXECUTABLE` 后，指向的配置或程序文件缺失、配置无法加载等初始化错误会使服务在监听前退出。修正部署路径或配置后重启服务。

- `POST /api/v1/mcp` 使用普通运行入口，支持任务和部署方通过 `XG_GO_WORKSPACE_ROOTS` 允许的本机 Git 工作区。用户确认本机上传预览后，将包含服务签发的 `manifest_ref` 的整个 `workspace_approval` 原样传回 `approval.workspace`，并复用启动键。向服务传入原始绝对路径，运行管理从允许根逐级打开目录。Git worktree 的管理目录可以位于另一个允许根内。若位于所有允许根外，需将主仓库根加入 `XG_GO_WORKSPACE_ROOTS`。可选来源标签使用 `plugin:<name>:<id>`。
- `POST /api/v1/sessions/{runtime_id}/mcp` 绑定一个托管会话，发送当前会话客户端的 `X-XGovernor-Client-Id`。启动、取消和写回校验会话写者租约；按 ID 查询和列表限于绑定会话及其当前代际。启动时使用 `"code_source": {"kind":"snapshot","state_id":"session_workspace"}`，由服务准备快照。无需传入 provider ID 或上传审批。
- 两个端点都使用带 bearer 的 MCP Streamable HTTP。带 Origin 的浏览器请求须匹配 `XG_GO_ALLOWED_ORIGIN`。POST 请求使用 `Content-Type: application/json` 和 `Accept: application/json, text/event-stream`，初始化后可发送协商的 `MCP-Protocol-Version`。请求返回 JSON，通知返回空 202，GET 返回 405。工具为 `xg_go_command`（接收与 `/xg-go` 相同的命令原文）、`run_start`、`run_status`、`run_follow`、`run_cancel`、`run_result` 和 `run_list`。
- 命令可用 `--max-tokens`、`--max-minutes` 分别设置上限。结构化请求可在 `config.budget` 和 `approval.budget` 提交一致的额度，省略或设为 `null` 的字段表示不限。确认、准备及受理回执的 `budget` 用 `null` 表示不限。
- `run_start` 绑定会话时可能先返回 `{"status":"preparing","start_key":"…"}`。重复提交相同参数查询进度。已有受理的重查回执包含 `run_id` 和账本当前的 `status`，可能是 `accepted`、`running`、`cancelling` 或终态。凭该 ID 通过绑定端点读取状态、结果和回写。不同请求不能复用同一启动键。准备确定失败时返回 `rejected`、`code` 和原因，重查返回已记录的拒绝码。
- `POST /api/v1/sessions/turns` 的 `/xg-go <目标> [选项]` 返回 HTTP 200 和 `confirmation_required`，用户批准后在原命令追加 `--confirm TOKEN`（取自 `confirm_token`）。也可提交 `ext.xg_go.config`，此时文字只写目标，预算核对后提交等额的 `ext.xg_go.approval.budget`。结构化批准必须带 `client_request_id`，它作为启动键，缺失时返回 `invalid_request`。批准后返回 HTTP 202 及准备或运行回执。用相同键和参数重查时，运行回执同样给出已有运行的 `run_id` 和账本当前状态。同键异参返回 409，确定拒绝返回 422，预算不符使用 `budget_approval_mismatch`。普通回合仍使用原回合回执和 SSE。
- 在 `POST /api/v1/sessions/turns` 中单独指定 `Accept: text/event-stream`，已取得运行 ID 的启动回执以 SSE 事件 `receipt` 返回，随后每个 `progress` 事件携带 `state`、`frame`、`next_sequence` 与 `terminal`。确认和待准备阶段仍返回 JSON。断开观察后，向同一端点发送 `/xg-go follow RUN_ID --after N`，用相同的 Accept 头从已显示的序号继续接收进度直至终态。普通 JSON 请求返回当前查询的画面。也可用绑定 MCP 的 `run_follow` 沿游标续读。
- `/xg-go` 和绑定 MCP 启动固定使用会话工作区，写者租约控制启动、取消和回写，当前代际限定查询范围。`/xg-go status`、`/xg-go result`、`/xg-go cancel` 与 `/xg-go list` 在会话内查询或取消，省略运行 ID 时指本会话当前代际最近一次已受理的运行；也可用绑定 MCP 查询或取消。会话关闭、代际变化或失去租约后，普通入口仍可查询运行记录。
- MCP 的 `run_status` 仅传 `run_id` 即可返回状态快照。`run_list` 显式要求 `limit`。`run_follow` 返回渲染后的进度，`text` 和 `rows` 携带渲染后的进度明细，`frame` 为当前画面。`details` 是 CLI 渲染器的内部字段。继续跟随时将 `next_sequence` 传为下一次调用的 `after_sequence`。需要完整公开事件时，调用 `run_status` 并传入 `after_sequence`（从 0 开始）和 `limit`。从响应的 `events` 读取本页事件，并在 `has_more` 为真时将 `next_sequence` 传为下一页的 `after_sequence`。完成、失败、取消或中断后可用 `run_result` 查询回写状态，`delivered` 表示已写入源会话工作区，`undelivered` 表示交付未完成并附原因。回写使用已登记的完整补丁正文，结果给出源会话工作区中的补丁路径。远程读取通过受控制品接口取回。`run_cancel` 显式要求 `reason`，以记录取消意图。CLI 可以使用默认分页和取消原因。
- `export`、`view`、`reap`、`reconcile-usage` 仅由宿主 CLI 提供。这些操作分别写宿主文件、启动本地回放服务、清理部署资源以及在运行锁下核对中断用量，权限留在部署账户。
- MCP 的运行查询读取最后一次已提交的状态。进程消失时反复轮询可能仍看到活跃状态。宿主可通过 `xg-go reap` 或 `xg-go reconcile-usage RUN_ID` 触发中断核对，随后查询已落账的 `interrupted` 状态。[运行管理](../../orchestration/run-manager/README.md)

### 运行入口错误对照

CLI 业务错误输出到 stderr 并退出 1。三个 MCP 入口共用 JSON-RPC 外层，HTTP 传输成功时，工具错误仍在 HTTP 200 的响应体中。JSON-RPC 的 `-32602` 表示参数错误，公共运行校验的业务码在 `error.data.code`。工具执行失败使用 `result.isError: true`，详情位于 `result.content[0].text`。

| 条件 | CLI | stdio MCP | 普通 HTTP MCP | 绑定会话 MCP | 会话 `/xg-go` |
| --- | --- | --- | --- | --- | --- |
| 请求和审批的预算不同 | stderr JSON `code: budget_approval_mismatch` | `error.code: -32602`，`error.data.code: budget_approval_mismatch` | 同 stdio | 同 stdio | HTTP 422，正文 `code: budget_approval_mismatch`、`message` |
| 已有运行库且查询不到运行 ID | stderr JSON `code: invalid_request`，`message: run was not found` | 工具错误，文本内 JSON `invalid_request` | 同 stdio | 同普通 HTTP。运行不属于当前会话代际时也用此码 | 通过绑定 MCP 查询 |
| 已用的启动键对应不同参数 | stderr JSON `code: start_key_conflict` | 工具错误，文本内 JSON `start_key_conflict` | 同 stdio | 工具错误，文本内 JSON `start_key_conflict` | HTTP 409，正文 `code: start_key_conflict`、`message` |
| 启动时来源会话不存在、缺少或冲突的写者租约 | 不适用 | 不适用 | 不适用 | 工具错误，`content[0].text` 可为纯文本。缺少必填客户端标头在 HTTP 层返回 400 | 正文 `not_found`（404）、`lease_required`（401）或 `lease_conflict`（409） |
| 会话准备已记录确定拒绝，按原键重查 | 不适用 | 不适用 | 不适用 | `result.isError: false`，`result.structuredContent.result` 中有 `status: rejected`、`code`、`reason` | HTTP 422，正文 `status: rejected`、`code`、`reason` |

普通入口同步拒绝使用各自的错误通道。会话准备可以先返回 `preparing`，客户端须读取下一次回执的业务状态。`/xg-go` 同步业务拒绝使用 `message`，已记录的准备拒绝使用 `reason`。

### 补丁与工作区

| 入口 | `patch_view` | 取得制品 |
| --- | --- | --- |
| CLI `status`、`result` | 读取选中补丁 | 在运行主机的 `<runs_dir>/<run_id>/` 读取已交付的 `selected.patch` 或 `workspace.tar`。可用 `xg-go view` 审阅补丁，或用 `xg-go export RUN_ID --output run.json` 导出。导出按 `export_max_bytes` 附带补丁文本，二进制工作区归档列在 `omitted`。 |
| stdio MCP、普通 HTTP MCP | 与普通 CLI 查询相同 | `run_result` 提供制品引用。补丁和工作区文件在运行主机取用，工具响应不包含文件正文。 |
| 绑定会话 MCP、会话 `/xg-go` | 绑定 `run_result` 返回已登记补丁的完整视图 | 通过绑定 `run_result` 看回写结果，在源工作区的 `.xg-go/runs/<run_id>/` 读取已回写的 `summary.txt` 和 `selected.patch`。`workspace.tar` 可向运行主机取得。 |

实际回写由绑定结果中的 `writeback.delivery` 和 `writeback.patch_delivery` 报告。摘要回合使用稳定请求 ID，结果不明时报告待核对。
