# xGovernor Pi 桥接：线协议契约

本文档定义 `index.ts`（本扩展）与 `platform/agents/pi/src/bridge.rs`（另一端的 Rust HTTP 服务）共同实现的契约。**原有契约未做任何变更**——在编写本扩展时已通过阅读 `platform/agents/pi/src/bridge.rs` 确认，该文件已完整实现下文全部 8 个端点及字段形态，并通过其自身的单元测试（`#[cfg(test)] mod tests`）。凡线协议形态本身未完全锁死、需要本扩展自行裁量的细节，均在「实现说明」中列出——这些属于契约**之内**的实现选择，而非对契约的修改。

## 环境变量

由 `platform/agents/pi::PiRuntime::start` 在拉起 `pi --mode rpc` 子进程时设置。三个变量均为必填，任一缺失时 `index.ts` 会在启动阶段抛出明确错误。

| 变量 | 说明 |
|---|---|
| `XGOVERNOR_BRIDGE_URL` | 桥接服务基地址，例如 `http://127.0.0.1:54321` |
| `XGOVERNOR_BRIDGE_TOKEN` | 本次会话的 Bearer 令牌；每次请求以 `Authorization: Bearer <token>` 发送 |
| `XGOVERNOR_WORKSPACE_ROOT` | 传给各个 Pi 工具工厂作为 `basePath`/`cwd` 的不透明路径字符串，确保 LLM 传入的相对路径在发往桥接服务前正确解析 |

## 端点

所有端点均使用 `POST` 与 JSON 请求/响应体，二进制内容采用 base64 编码。非 2xx 响应统一返回 `{"error": {"kind": string, "message": string}}`；`index.ts` 中的 `BridgeClient.post()` 会将任何非 2xx 响应转换为抛出的 `Error`，消息同时包含 `kind` 和 `message`。工具请求必须携带非空的 `x-xgovernor-turn` 和 `x-xgovernor-operation` 请求头。启动阶段可调用经鉴权的工作区根路径查询接口。

### `POST /v1/workspace-root`
无请求体。响应：`{"path": string}`。为保持接口完整性及便于调试而实现；正常运行期间不会调用，因为 `XGOVERNOR_WORKSPACE_ROOT` 已直接提供相同的值。

### `POST /v1/stat`
请求：`{"path": string}`
响应：`{"exists": boolean, "kind": "file"|"directory"|"symlink"|"other"|null, "size_bytes": number|null, "modified_at_ms": number|null}`

### `POST /v1/read`
请求：`{"path": string}`
响应：`{"content_base64": string}`

### `POST /v1/write`
请求：`{"path": string, "content_base64": string, "mode": "create"|"overwrite"|"atomic_overwrite"}`
响应：`{"path": string}`

### `POST /v1/mkdir`
请求：`{"path": string}`
响应：`{}`。递归创建目录（对应 `platform_contracts_operation::OperationFileSystem::create_dir_all`，已在 `bridge.rs` 的 `mkdir_handler` 中确认）。

### `POST /v1/exec`
请求：`{"command": string, "args": string[], "cwd": string|null, "env": Record<string,string>|null, "timeout_ms": number|null, "shell": string|null}`
响应：`{"stdout_base64": string, "stderr_base64": string, "exit_code": number|null, "timed_out": boolean}`

### `POST /v1/glob`
请求：`{"pattern": string, "base_dir": string|null, "limit": number|null}`
响应：`{"paths": string[]}`

### `POST /v1/grep`
请求：`{"query": string, "base_dir": string, "include": string|null, "mode": "files_with_matches"|"content"|"count", "head_limit": number|null}`
响应：`{"entries": string[]}`

## 实现说明（契约之内的选择，非契约变更）

以下结论均来自阅读 `platform/agents/pi/src/bridge.rs` 及其委托的 `platform-contracts-operation`/`backend` crate（`crates/platform-contracts-operation/src/capability/{exec,filesystem,search}.rs`、`platform/sandbox/src/local/exec.rs`），并非凭空猜测：

1. **`/v1/exec` 的 `command`/`args`/`shell` 拆分方式。** Pi 的 `BashOperations.exec` 传给本扩展的是单条完整 shell 命令行字符串（例如 `"ls -la | grep foo && echo done"`），而不是程序名加参数数组。本扩展统一发送 `command: <完整命令行>`、`args: []`、`shell: "bash"`——与仓内其他位置使用 `platform_contracts_operation::capability::exec::ExecRequest` 的方式完全一致（例如 `platform/sandbox/src/local/exec.rs` 的测试：`command: command.to_string(), args: vec![], shell: Some("bash".to_string())`）。

2. **Bash 执行并非真正流式输出。** `/v1/exec` 是一次阻塞式 HTTP 往返，桥接服务在命令结束后才返回。Pi 的 `BashOperations.exec` 期望在输出产生时持续触发 `onData` 回调；本扩展改为在桥接响应返回后最多调用两次 `onData`（完整 stdout 一次、完整 stderr 一次）。命令结束前 LLM 看不到实时/交互输出。这是已知限制，无法仅在扩展侧解决——真正流式输出需要为 `/v1/exec` 引入不同传输方式（如 SSE/分块传输），超出本文范围。

3. **`write`/`edit` 的写入模式始终为 `"atomic_overwrite"`。** Pi 的 `WriteOperations`/`EditOperations` 接口不会告知扩展某次 `writeFile()` 调用是新建还是覆盖已有文件，两者调用方式完全相同。`atomic_overwrite` 对两种情况均安全（文件不存在时同样会创建）。

4. **`ls` 的目录列举没有专用端点。** 本契约以及更底层的 `platform_contracts_operation::capability::filesystem::OperationFileSystem` 均未提供 `readdir`/`list_dir` 能力（后者仅有 `stat`、`read_bytes`、`write_bytes`、`create_dir_all`、`temp_path`）。新增该能力需要同步修改所有后端实现（local、e2b），超出纯 TypeScript 扩展的范围。因此 `LsOperations.readdir` 通过向目标目录发起 `pattern: "*"` 的 `POST /v1/glob` 并取每条返回路径的 basename 来合成。这假设桥接服务的 glob 实现遵循常规 shell glob 语义（`"*"` 仅匹配单级路径段、不跨 `/`）。若该假设不成立，`ls` 可能显示嵌套目录中的额外或重复条目——不会崩溃，但值得对照真实后端实现确认。**在此明确提示 Rust 侧**：要么保证 `"*"` 的非递归语义，要么考虑后续增加专用的目录列举端点。

5. **`find` 的 `ignore` 列表在客户端侧过滤。** Pi 的 `FindOperations.glob` 调用时总会传入 `ignore: string[]` 选项（如 `.git`、`node_modules`），但 `platform_contracts_operation::capability::search::GlobRequest` 与线协议 `/v1/glob` 均无对应字段。本扩展先从 `/v1/glob` 拉取结果，再用轻量本地 glob 转正则匹配器过滤命中的忽略模式（支持 `*`、`**`、`?`，不支持花括号或字符类展开）。这属于尽力而为的方案，在大型目录树下效率不如服务端过滤，但无需修改契约。

6. **`read` 的图片 MIME 检测纯属客户端启发式判断**（基于扩展名：`.png`/`.jpg`/`.jpeg`/`.gif`/`.webp`/`.bmp`/`.svg`）。桥接服务没有 MIME 检测端点，且 `ReadOperations.detectImageMimeType` 为可选方法，这并非缺口，仅记录实现选择。

7. **手写 `grep` 工具的参数 schema 比 Pi 内置 `grep` 更窄。** 它仅暴露直接映射到 `/v1/grep` 字段的 `pattern`、`path`、`glob`、`mode`、`limit`，不包含 `ignoreCase`、`literal` 或 `context`，因为 `/v1/grep` 契约（及 `platform_contracts_operation::capability::search::GrepRequest`）没有对应字段且匹配完全在服务端完成。虽然 Pi SDK 为 `createGrepTool()` 暴露了 `GrepOperations`（`isDirectory` + `readFile`），但该扩展点是把文件 I/O 委托给远程文件系统而仍由 Pi 在本地遍历和匹配，不适合匹配已完全服务端化的后端。因此本扩展与 Pi 官方 Gondolin 示例扩展出于同样原因，通过 `pi.registerTool()` 自行注册 `grep` 工具。

8. **转发前将宿主 `cwd` 路径重写为沙箱工作区根目录。** 原生 Pi 运行在私有工作目录中，并会将该路径写入系统提示词，模型可能在工具参数中返回该路径。因此每次文件与命令操作都会先通过 `rewriteHostCwdPath` 处理入参路径：位于宿主 `process.cwd()` 或其下的路径会被重映射到 `XGOVERNOR_WORKSPACE_ROOT`（保留相对层级）；已在沙箱工作区根目录内的路径原样透传；相对路径（仅作兜底，因为 Pi 在调用 Operations 前通常会自行解析）则锚定到工作区根目录。这只是扩展侧的路径替换，不影响线协议契约。

## 会话工具与发现策略

`ext.runtime_pi.tool_policy` 支持可选的 `allow` 和 `deny` 数组，元素仅限 `read`、`write`、`edit`、`bash`、`ls`、`find`、`grep`。省略 `allow` 表示允许全部七项；空数组表示全部禁用。`deny` 优先且会自动去重。`tools_enabled: false` 会覆盖两个列表。未知工具名会被拒绝。在每个回合边界，传入的数组会替换先前的值，省略的字段沿用原值。扩展同时校验工具暴露列表与实际工具调用。

适配器在启动时会关闭原生扩展、Skill、提示模板、主题和上下文文件的自动发现，仅显式加载 `index.ts`；模型探测也使用相同的发现禁用标志加载 `probe.ts`。配置适配器时请将 `XGOVERNOR_PI_EXTENSION_DIR` 设为同时包含这两个文件的目录绝对路径。请求中不得设置 `ext.runtime_pi.executable`、`ext.runtime_pi.extension_dir` 或 `ext.runtime_pi.discovery`。

示例：`{"tool_policy":{"allow":["read","ls","find","grep"]}}`。工具过滤仅控制向模型暴露哪些工具；文件系统访问权限仍由后端能力与租约约束。

## 模型协议与能力

部署的模型目录声明 `api_base` 以及 `api`（取值 `openai-completions`、`openai-responses` 或 `anthropic-messages` 之一）。请使用精确的模型 ID。OpenAI 基地址通常包含 `/v1`；Anthropic SDK 会自动追加 `/v1/messages`。

目录中的 `capabilities` 可选覆盖 `reasoning`、`input`（`text`/`image`）、`context_window` 和 `max_tokens`。未显式配置 `max_tokens` 时，扩展在 OpenAI 请求中不传生成上限；Anthropic 要求提供上限，Pi 会在可用时使用内置模型默认值并确保请求适配上下文窗口。对于未收录在目录中的模型，除非另行配置，Pi 默认按纯文本输入、无推理、128,000 上下文 token 及零成本处理。输出上限必须落在上下文窗口之内。

`model-config.ts` 基于干净的内置目录进行解析，供扩展启动、worker 的受鉴权环回模型通道以及 `probe.ts` 共用。扩展仅从这些启动和控制输入注册模型，提示词文本作为对话数据发往原生 prompt RPC。Rust 侧会写出仅含环境变量引用的最小化私有 `models.json` 用于凭据传递。worker 通过受鉴权通道注册解析后的模型，并在就绪前核对对应的 `set_model` 响应。切换模型会启动新的 worker 和原生 Pi 进程。检查点、分叉与恢复均通过部署绑定从当前目录解析已保存的模型配置。运行时在启动、恢复后以及每个终态回合事件中上报不含凭据的模型元数据。

启动探测使用同一 Pi 可执行文件，配合隔离的 Agent 目录、禁用全部自动发现、无工具且无会话历史：仅加载 `probe.ts`，从私有临时文件读取模型描述，并通过隔离环境接收单个模型凭据；调用 Pi 的 provider completion API 后通过 RPC UI 通知上报结构化结果。探测错误中会剔除提供方响应体、URL 和密钥。Rust 启动器将探测进程限时 60 秒，并在删除临时目录前回收该进程。

验证命令：`npm run typecheck`、`npm test`、`npm run test:integration`（需要 Pi 1.2.0 和本机环回访问）。完整运行时集成测试：`cargo test -p platform-agent-pi --test real_pi -- --ignored`。所有集成请求均使用本机 mock 提供方，不访问付费 API。
