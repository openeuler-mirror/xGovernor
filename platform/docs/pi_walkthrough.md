# 使用 Pi 会话

xg-server 在宿主机运行 `pi --mode rpc`，Pi 工具经桥接层访问 E2B 或 Docker 工作区。会话服务不提供 local 后端。[运行时接入指南](agent_runtime_guide.md)

## 准备服务

按[安装指南](../../docs/install.md#安装-opencode-和-pi)安装 Pi 1.2.0 和 Node.js 22.19.0 或更新版本。按[部署步骤](../../docs/install.md#部署-xg-server)设置 Pi 程序、扩展目录与模型清单，再启动服务。探测、正常启动和恢复使用部署方安装目录，只加载部署方的桥接扩展。Pi 与 worker 使用私有目录和按角色构造的环境。

下例按名使用会话模型 `solver` 和部署允许的默认 E2B 模板。模型的端点和凭据由[会话模型清单](../../docs/configuration.md#会话模型清单)配对。

## 打开会话

在服务主机的 Bash 客户端终端定义以下函数。示例使用支持 `--json` 的 curl 7.82 或更新版本。认证头通过 Bash 进程替换交给 curl，标准输入用于 JSON 请求体。

```bash
XG_SERVER_URL=http://127.0.0.1:8787
pi_api() {
    local path="$1"
    shift
    curl --fail --silent --show-error \
        --header @<(
            . "$HOME/.config/xg-server/server.env" &&
            printf 'Authorization: Bearer %s\n' "$XGOVERNOR_BEARER_TOKEN"
        ) \
        "$XG_SERVER_URL$path" "$@"
}

open_pi() {
    python3 - "$1" "$2" <<'PY' |
import json
import sys

conversation, profile = sys.argv[1:]
print(json.dumps({
    "conversation_id": conversation,
    "sender_id": "pi-example",
    "runtime_kind": "pi",
    "workspace": {"kind": "daemon_default"},
    "llm": {"profile": profile},
    "ext": {"runtime_pi": {"backend_id": "e2b"}},
}))
PY
    pi_api /api/v1/sessions/open --json @-
}

open_pi pi-example solver
```

服务返回 `runtime_id`、沙箱工作区根路径 `workspace.root`、隔离信息与生效模型。把下面的 `RUNTIME_ID` 替换为返回值。

## 提交任务并接收事件

```bash
RUNTIME_ID=YOUR_RUNTIME_ID
submit_pi() {
    python3 - "$1" "$2" <<'PY' |
import json
import sys
from uuid import uuid4

print(json.dumps({
    "runtime_id": sys.argv[1],
    "text": sys.argv[2],
    "client_request_id": uuid4().hex,
}))
PY
    pi_api /api/v1/sessions/turns --json @-
}
submit_pi "$RUNTIME_ID" "Use the available tools to list the workspace directory."
```

回执返回 `turn_id`。替换下面的值并立即读取事件流，默认 30 秒内领取登记的流。正常完成时会收到 `turn_completed`。

```bash
TURN_ID=YOUR_TURN_ID
pi_api "/api/v1/sessions/$RUNTIME_ID/turns/$TURN_ID/events" --no-buffer
```

需要应答交互或取消当前任务时，使用[会话 HTTP API](../../session/docs/http_api.md)中的 `/interactions` 或 `/cancel`。会话重附着必须使用原运行 ID 与仍可用的工作区。需要持久化会话快照时，先核对执行环境的 checkpoint 能力。

## 关闭会话

```bash
pi_api /api/v1/sessions/close --json "{\"runtime_id\":\"$RUNTIME_ID\"}"
```

预期返回 `status: "closed"`。E2B 会话关闭时由会话服务回收它的沙箱。托管的 `/xg-go` 编排示例见[部署指南](../../docs/install.md#4-在-pi-会话中运行-xg-go)。
