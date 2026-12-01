# xGovernor

[English](README.md) | [中文](README.zh-CN.md)

xGovernor是一款面向生产、易于使用的多Agent控制面，提供兼容不同异构Agent Runtime 和热插拔各类沙箱后端、插件的灵活能力。

[License](License) · [Rust](https://www.rust-lang.org/) · [Version]()

## 安装

**1. Rust 工具链**（编译 server 用，最低 1.74）

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

**2. pi（agent runtime，必装）**

```bash
npm install -g @earendil-works/pi-coding-agent
pi --version
```

桥接扩展的依赖（Node.js >= 22.19.0）：

```bash
cd platform/agents/pi/extension && npm install
```

**3. LLM 配置**在创建 session 时传入；server 启动不需要绑定 DeepSeek 或其他 LLM key。

可选：`E2B_API_KEY=e2b_...` 启用远程 E2B 沙箱后端；不设则只有本机 `local` 沙箱。

## 启动

`xgovernor-server` 使用一个监听地址，启动时须设置非空且不含空白的服务令牌。

| 环境变量                               | 默认值        | 含义                  |
| ---------------------------------- | ---------- | ------------------- |
| `XGOVERNOR_BIND_ADDR` | `127.0.0.1:8787` | HTTP/SSE 监听地址 |
| `XGOVERNOR_BEARER_TOKEN` | *(必填)* | 所有路由共用的服务令牌 |
| `XGOVERNOR_DEFAULT_WORKSPACE_ROOT` | *(必填，无默认)* | 会话工作区根目录            |
| `E2B_API_KEY`                      | *(未设置)*    | 设置后注册 `e2b` 远程沙箱后端  |
| `E2B_API_URL`                      | `https://api.e2b.app` | E2B 控制面地址；自托管 E2B 时覆盖 |
| `E2B_DOMAIN`                       | `e2b.app` | 沙箱域名后缀（不带协议，可带端口） |
| `E2B_ENVD_SCHEME`                  | `https` | 沙箱 envd 的协议：`http` 或 `https` |

实例上限按服务进程内的 backend 分别计算，打开会话、加载 checkpoint 和 fork 共用对应后端的名额。令牌与实例上限的配置见[会话服务说明](session/server/README.md)。

最小启动配置：

```bash
export XGOVERNOR_BEARER_TOKEN=demo-service-token
cargo run -p session-server
```



## 最小跑通一个 case



以下请求发往默认的 `127.0.0.1:8787`，并携带 `Authorization: Bearer demo-service-token`。

**1. 打开一个 pi 会话**

`ext.runtime_pi.backend_id` 必填：`local`（本机沙箱，无额外依赖）或 `e2b`（远程沙箱，需配置 `E2B_API_KEY`）。

```bash
curl -s localhost:8787/api/v1/sessions/open -H 'content-type: application/json' \
  -H 'Authorization: Bearer demo-service-token' -d '{
  "conversation_id": "demo",
  "sender_id": "me",
  "workspace": { "kind": "daemon_default" },
  "llm": {
    "provider": "openai",
    "model": "gpt-4.1-mini",
    "api_key": "sk-..."
  },
  "ext": { "runtime_pi": { "backend_id": "local" } }
}'
# 记下响应里的 runtime_id
```

**2. 提交一个 turn**

```bash
curl -s localhost:8787/api/v1/sessions/turns -H 'content-type: application/json' \
  -H 'Authorization: Bearer demo-service-token' -d '{
  "runtime_id": "<runtime_id>",
  "text": "查看当前目录"
}'
# → { "runtime_id": "...", "turn_id": "...", "accepted_kind": "turn" }
```

**3. 订阅事件流**（SSE，直到收到 `turn_completed` / `turn_failed` 结束）

```bash
curl -N localhost:8787/api/v1/sessions/<runtime_id>/turns/<turn_id>/events \
  -H 'Authorization: Bearer demo-service-token'
```

看到 `turn_completed` 即跑通。更完整的走查（e2b 远程沙箱、多 agent 并行、`kill -9` 重启复原）见 [platform/docs/pi_walkthrough.md](platform/docs/pi_walkthrough.md) 和 [platform/docs/pi_parallel_walkthrough.md](platform/docs/pi_parallel_walkthrough.md)。

### 使用 E2B 上的 Git 工作区

设置 `E2B_API_KEY` 后可通过 `e2b` 后端打开公开 HTTPS Git 仓库。

```bash
curl -s localhost:8787/api/v1/sessions/open -H 'content-type: application/json' \
  -H 'Authorization: Bearer demo-service-token' -d '{
  "conversation_id": "demo",
  "sender_id": "me",
  "workspace": { "kind": "git", "url": "https://github.com/example/repo.git" },
  "llm": { "provider": "openai", "model": "gpt-4.1-mini", "api_key": "sk-..." },
  "ext": { "runtime_pi": { "backend_id": "e2b" } }
}'
# 记下响应里的 runtime_id；沙箱内会先 git clone 该仓库再作为工作区
```

## 开发

```bash
cargo test --workspace
```



## 许可证

[MulanPSL-2.0](License)
