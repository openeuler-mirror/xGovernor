# 部署与运维

本文面向部署 xg-server 的管理员。xg-server 是可选的会话服务，只在两种情况下需要：多人通过 HTTP MCP 共用一个入口；或由服务在 E2B 中托管 Pi、xiaoO 会话，在会话里使用 `/xg-go`。在命令行或本机的 OpenCode、xiaoO、dsh 中使用 xg-go 不需要它，看[安装指南](install.md)即可。

## 部署 xg-server

开始前请准备：

- 用同一版本的安装包装好 xg-go 和 xg-server（`install.sh --with-server`），并完成 xg-go 的[配置](install.md#配置)。
- Pi 1.2.0：`npm install --global --prefix "$HOME/.local" @earendil-works/pi-coding-agent@1.2.0`，需要 Node.js 22.19 或更高。
- 一个 E2B 模板，其工作区中预置示例的 `repo/greeting.py` 和 `repo/check_greeting.py`（与安装包内的示例相同）。

使用 `server.env` 配置 Pi 与 xiaoO 的回合、模型请求、命令时限和重试次数。见 [Agent 限制配置](configuration.md#限制与上限)。

### 1. 准备服务与配置环境

先生成示例仓库和请求文件，供后面的示例使用。若已按安装指南建过 `~/xg-go-greeting`，先删除它：

```sh
EXAMPLES="$HOME/.local/share/xg-go/examples"
DEMO="$HOME/xg-go-greeting"
mkdir "$DEMO"
cp "$EXAMPLES"/generic/*.py "$DEMO/"
git -C "$DEMO" init
git -C "$DEMO" add greeting.py check_greeting.py
git -C "$DEMO" -c user.name=Example -c user.email=example@example.invalid commit -m "Add greeting example"

python3 - "$EXAMPLES/generic-request.json" "$DEMO" <<'PY'
import json
from pathlib import Path
import sys

request = json.loads(Path(sys.argv[1]).read_text())
demo = Path(sys.argv[2]).resolve()
request["code_source"]["path"] = str(demo)
(demo.parent / "greeting-request.json").write_text(json.dumps(request, indent=2) + "\n")
PY
```

再生成服务配置。下面的脚本会询问 E2B 模板列表（逗号分隔，第一个为默认，填问候示例的模板），从 xg-go 配置中读取 E2B 设置和模型，自动生成访问令牌，写出 `~/.config/xg-server/server.env` 和 `session-models.json`（权限 `0600`）。服务监听 `127.0.0.1:8787`；从其他机器访问时，在前面加 HTTPS 反向代理。

```sh
XG_SERVER_PREFIX="$HOME/.local/share/xg-server"
PI_EXTENSION_DIR="$XG_SERVER_PREFIX/share/xgovernor/pi-extension"
```

```sh
SERVER_ENV="$HOME/.config/xg-server/server.env"
DEMO="$HOME/xg-go-greeting"
read -r -p 'E2B template allowlist: ' E2B_TEMPLATES &&
python3 - "$SERVER_ENV" "$DEMO" "$(command -v pi)" "$PI_EXTENSION_DIR" "$E2B_TEMPLATES" "$(command -v node)" <<'PY'
import json
import os
from pathlib import Path
import re
import secrets
import sys
from urllib.parse import urlsplit

target, demo, pi, extension = (Path(value) for value in sys.argv[1:5])
templates = [name.strip() for name in sys.argv[5].split(",")]
if len(set(templates)) != len(templates) or any(
    not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", name) for name in templates
):
    sys.exit("Enter a comma-separated list of unique E2B template names.")
home = Path.home()
config_path = Path(os.environ.get("XG_GO_CONFIG", home / ".config/xg-go/config.json")).expanduser().resolve()
models_path = target.with_name("session-models.json")
config = json.loads(config_path.read_text())
e2b_entries = [entry["e2b"] for entry in config["backends"]
               if entry["kind"] == "e2b" and entry["driver"] == "own"]
if len(e2b_entries) != 1:
    sys.exit("Configure exactly one E2B backend with driver own in the xg-go configuration.")
e2b, = e2b_entries
api_url = urlsplit(e2b["api_url"])
if api_url.scheme != "https" or not api_url.hostname:
    sys.exit("The E2B session control plane requires an HTTPS API URL.")
ref_kind, _, ref_value = e2b["credential_ref"].partition(":")
credential_env = None
if ref_kind == "file" and Path(ref_value).is_absolute():
    e2b_key = Path(ref_value).read_text()
elif ref_kind == "env" and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ref_value):
    credential_env = ref_value
    e2b_key = os.environ.get(ref_value, "")
else:
    sys.exit("Configure E2B credential_ref as file:/absolute/path or env:NAME.")
e2b_key = e2b_key.strip(" \t\n\r\v\f")
solver = config["models"]["solver"]
models = {"schema": 1, "models": {"solver": {
    "revision": 1, "provider": "openai", "model": solver["model"], "api": "openai-completions",
    "api_base": solver["api_base"], "credential_ref": solver["credential_ref"],
    "capabilities": {"input": ["text"]},
}}}
values = {
    "XGOVERNOR_BEARER_TOKEN": secrets.token_urlsafe(32),
    "XGOVERNOR_BIND_ADDR": "127.0.0.1:8787",
    "XGOVERNOR_DATA_DIR": str(home / ".xgovernor"),
    "XG_SERVER_EXECUTABLE": str(home / ".local/share/xg-server/bin/xg-server"),
    "XGOVERNOR_DOCKER_BOOTSTRAP_DIR": str(home / ".local/share/xg-server/share/xgovernor/docker-bootstrap"),
    "XG_GO_WORKSPACE_ROOTS": str(demo.resolve(strict=True)),
    "XG_GO_CONFIG": str(config_path),
    "XG_GO_EXECUTABLE": str(home / ".local/share/xg-go/bin/xg-go"),
    "XGOVERNOR_PI_WORKER": str(home / ".local/share/xg-server/bin/pi-worker"),
    "XGOVERNOR_PI_EXECUTABLE": str(pi.resolve(strict=True)),
    "XGOVERNOR_PI_NODE": str(Path(sys.argv[6]).resolve(strict=True)),
    "XGOVERNOR_SESSION_MODELS": str(models_path),
    "XGOVERNOR_E2B_TEMPLATES": ",".join(templates),
    "E2B_API_URL": e2b["api_url"],
    "E2B_DOMAIN": e2b["domain"],
    "E2B_ENVD_SCHEME": e2b["envd_scheme"],
    "E2B_API_KEY": e2b_key,
    "XGOVERNOR_E2B_TIMEOUT_SECS": str(e2b["timeout_secs"]),
    "PATH": os.environ["PATH"],
}
if credential_env:
    if credential_env in values and values[credential_env] != e2b_key:
        sys.exit("Use a dedicated E2B credential variable that does not conflict with server.env.")
    values[credential_env] = e2b_key
if not all(values.values()) or not pi.is_file() or not (extension / "probe.ts").is_file():
    sys.exit("Set the template, fill in the credential files and install Pi and its extension.")
if any("\n" in value or "\r" in value for value in values.values()):
    sys.exit("Environment values must be single lines.")

def quoted(value):
    return '"' + "".join("\\" + c if c in '\\"$`' else c for c in value) + '"'

target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
if target.exists() or models_path.exists():
    sys.exit("Reuse the existing deployment files or update them explicitly.")
with os.fdopen(os.open(models_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
    json.dump(models, output, indent=2)
    output.write("\n")
with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
    for name, value in values.items():
        output.write(f"{name}={quoted(value)}\n")
print(f"Created {target}")
PY
```

生成的配置只允许 HTTP MCP 上传 `~/xg-go-greeting` 下的代码，要开放其他目录请修改 `XG_GO_WORKSPACE_ROOTS`。各变量的含义见[配置参考](configuration.md#xg-server-环境变量)。

### 2. 启动并检查服务

用 systemd 用户服务启动：

```sh
mkdir -p "$HOME/.config/systemd/user"
install -m 644 "$HOME/.local/share/xg-server/share/xg-server.service" \
    "$HOME/.config/systemd/user/xg-server.service"
systemctl --user daemon-reload
systemctl --user start xg-server
```

要在退出登录后继续运行，执行 `loginctl enable-linger "$(id -un)"` 和 `systemctl --user enable xg-server.service`。日志用 `journalctl --user -u xg-server` 查看。没有 systemd 用户实例时，也可在单独的终端前台运行：

```sh
(
    set -a
    . "$HOME/.config/xg-server/server.env"
    set +a
    exec "$XG_SERVER_EXECUTABLE"
)
```

检查服务，应返回 `{"status":"ok"}`：

```sh
XG_SERVER_URL=http://127.0.0.1:8787
(
    . "$HOME/.config/xg-server/server.env" &&
    printf 'Authorization: Bearer %s\n' "$XGOVERNOR_BEARER_TOKEN"
) | curl --fail --silent --show-error --header @- "$XG_SERVER_URL/api/v1/health" &&
    printf '\n'
```

### 3. 通过 HTTP MCP 运行问候示例

示例脚本不在安装包内，需在源码仓库根目录运行。脚本展示文件清单和示例请求中的预算，输入 `yes` 后开始运行，完成时输出结果，`completed` 时退出码为 0：

```sh
XG_SERVER_URL="$XG_SERVER_URL" XGOVERNOR_BEARER_TOKEN="$(
    . "$HOME/.config/xg-server/server.env" && printf '%s' "$XGOVERNOR_BEARER_TOKEN"
)" python3 session/server/examples/run_greeting.py mcp --request "$HOME/greeting-request.json"
```

HTTP MCP 与会话均可分别省略 token 或时间上限。回执的 `budget` 中，`null` 表示不限。

### 4. 在 Pi 会话中运行 /xg-go

脚本在默认 E2B 模板中打开 Pi 会话，发送 `/xg-go`，确认预算后等运行完成、结果写回会话，最后关闭会话：

```sh
(
    . "$HOME/.config/xg-server/server.env" &&
    XG_SERVER_URL="$XG_SERVER_URL" XGOVERNOR_BEARER_TOKEN="$XGOVERNOR_BEARER_TOKEN" \
        python3 session/server/examples/run_greeting.py session \
        --request "$HOME/greeting-request.json" --model-profile solver \
        --template "${XGOVERNOR_E2B_TEMPLATES%%,*}"
)
```

会话补丁以会话工作区为根（路径形如 `a/repo/greeting.py`），在示例仓库中用 `git apply -p2 --include=greeting.py PATCH` 应用。补丁位于服务主机的 `~/.local/share/xg-go/runs/RUN_ID/selected.patch`。

### xiaoO 托管会话

在 `server.env` 中把 `XGOVERNOR_XIAOO_ACP` 设为 xiaoO [预览构建](build.md#准备-xiaoo-预览构建)的绝对路径，重启服务。打开会话时请求 `"runtime_kind": "xiaoo"`：

```json
{
  "runtime_kind": "xiaoo",
  "conversation_id": "greeting-xiaoo",
  "sender_id": "greeting-example",
  "lease": {"client_id": "greeting-xiaoo"},
  "template": "greeting",
  "llm": {"profile": "solver"},
  "ext": {"xiaoo": {"backend_id": "e2b"}}
}
```

之后向 `/api/v1/sessions/turns` 发送 `/xg-go <目标>`，用法与 Pi 会话相同。完整接口见[会话 HTTP API](../session/docs/http_api.md#hosted-xg-go)。

### 可选：Docker 会话

Docker 是[实验后端](#实验后端)。旧工具镜像需要用当前版本的 [Docker 工具镜像源码](../platform/sandbox/src/docker/README.md)重建，以安装共享的命令监督模块。启用 `bootstrap: true` 时，服务从安装包挂载 `bootstrap.py`、`helper.py` 和 `command_tree.py`。

工具命令在前台进程退出时结清，收回退出前已写入的输出。后台后代沿用环境的生命周期。需要持续接收后台输出时，让前台显式等待，或把输出重定向到文件再读取。为部署账户准备 Docker daemon 和已配置好的工具镜像，在启动服务前运行下面的命令，它把离线的 `coding-offline` 模板写入配置：

```sh
read -r -p 'Docker 工具镜像（本地名称或 ID）：' DOCKER_IMAGE &&
DOCKER_IMAGE_ID="$(docker --host unix:///var/run/docker.sock image inspect --format '{{.Id}}' -- "$DOCKER_IMAGE")" &&
python3 - "$HOME/.config/xg-server/server.env" "$DOCKER_IMAGE_ID" <<'PY'
import json
import os
from pathlib import Path
import re
import sys

server_env = Path(sys.argv[1]).resolve(strict=True)
image = sys.argv[2]
if not re.fullmatch(r"sha256:[0-9a-f]{64}", image):
    sys.exit("请选择本地 Docker daemon 中的一张镜像。")
if not server_env.is_file() or server_env.stat().st_mode & 0o777 != 0o600:
    sys.exit("请先创建权限为 0600 的 server.env。")
templates_path = server_env.with_name("docker-templates.json")
templates = {"schema": 1, "templates": {"coding-offline": {
    "image": image, "network_mode": "none", "workspace_root": "/workspace", "bootstrap": False,
}}}
with os.fdopen(os.open(templates_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
    json.dump(templates, output, indent=2)
    output.write("\n")
path = "".join("\\" + c if c in '\\"$`' else c for c in str(templates_path))
with server_env.open("a") as output:
    output.write(f'XGOVERNOR_DOCKER_TEMPLATES="{path}"\n')
    output.write('XGOVERNOR_DOCKER_SOCKET="/var/run/docker.sock"\n')
print(f"Created {templates_path}")
PY
```

打开会话的请求见[打开 Docker 会话](#打开-docker-会话)，模板字段见[配置参考](configuration.md#docker-会话模板)。

## 日常运维

### 会话列表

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

### 定期回收

E2B 的定期回收见[使用指南](usage.md#定期回收)。会话服务遇到无法确认归属的资源记录时，会保留记录和资源，不会自动删除；请核对原请求与实际实例的归属，确认原请求已结束后再处理。

实验性 Docker 后端的到期清理使用 [Docker 清扫脚本](../platform/sandbox/src/docker/reap_expired.py)。每个运行的状态目录为 `<runs_dir>/<run_id>/docker-state`，资源标签为 `xg-go-<run_id>`。在能访问同一 Docker socket 的账户下，从源码根目录执行（替换为实际运行 ID）：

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

脚本只清理已过期且能确认归属的资源。两个 Docker 列表均为空，且状态目录中没有未完成的创建、加载或清理记录后，才可删除状态目录。xg-server 自身也启用了 Docker 时，按其实际部署标签和 socket 核对会话资源。恢复结果未知或有残留时，见[检查 Docker 残留](../platform/sandbox/src/docker/README.md#known-issues)。

## 清查旧会话和 checkpoint

升级或迁移 xg-server 前执行：

1. 停止受理新请求，记下活跃会话、checkpoint 和对应的后端资源。
2. 停止旧服务，备份数据目录（默认 `~/.xgovernor`）。启动使用同一数据库的新服务前，核对会话、checkpoint 和实例的归属。
3. 按部署记录和 E2B 的资源清单清理不再需要的资源，撤销或轮换旧的凭据和服务令牌。
4. 轮换凭据后，待提交的本机代码需重新预览和确认。

## 卸载

1. **停止受理。** 关闭入口 Agent 和定时任务，等运行结束、会话关闭（用[会话列表](#会话列表)确认），然后停止服务：

```sh
systemctl --user disable --now xg-server.service &&
rm -f -- "$HOME/.config/systemd/user/xg-server.service" &&
systemctl --user daemon-reload
```

2. **导出并回收运行。** 导出需要保留的运行，回收沙箱，再确认没有进行中的运行，并在 E2B 控制台核对没有残留的沙箱：

```sh
xg-go export RUN_ID --output "$HOME/run-RUN_ID.json"
xg-go reap
xg-go list
```

`reap` 的输出中 `cleanup.remaining` 不为空或报错时，按[取消与清理](usage.md#取消与清理)处理后再继续。

3. **卸载插件**（只卸已安装的）：

```sh
xg-go install --target opencode --uninstall
xg-go install --target xiaoo --uninstall
xg-go install --target dsh --uninstall
```

4. **卸载 xg-server**，同时删除其配置和数据目录：

```sh
(
 set -eu
 set +x
 SERVER_ENV="$HOME/.config/xg-server/server.env"
 if [ -f "$SERVER_ENV" ]; then
     . "$SERVER_ENV"
     rm -f -- "${XGOVERNOR_SESSION_MODELS:?}"
     if [ -n "${XGOVERNOR_DOCKER_TEMPLATES:-}" ]; then
         rm -f -- "$XGOVERNOR_DOCKER_TEMPLATES"
     fi
     rm -rf -- "${XGOVERNOR_DATA_DIR:?}"
     rm -- "$SERVER_ENV"
 fi
 python3 "$HOME/.local/share/xg-server/uninstall.py" --uninstall
)
```

5. **卸载 xg-go**，运行记录保留在 `~/.local/share/xg-go/runs`：

```sh
python3 "$HOME/.local/share/xg-go/uninstall.py" --uninstall
```

## 实验后端

生产环境请使用 E2B。Docker 和 worktree 只适合能接受中断和人工清理的测试。

- **Docker**：每个分支一个容器，代码来自镜像内的 Git 仓库，不支持本机代码上传。容器与宿主共享内核，请只用可信镜像。网络策略在后端配置中固定。需自行定时运行[到期清扫脚本](../platform/sandbox/src/docker/README.md#resource-expiry)。
- **worktree**：只供自行集成的宿主使用，发行版不包含。文件和命令直接在宿主上运行，需要隔离时由部署方提供外层沙箱。快照只包含 Git 能记录的内容，有子模块时会被拒绝。不支持 xiaoO 解题。

### 打开 Docker 会话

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

### 已知缺陷

- Docker 服务崩溃后可能残留容器、快照镜像或未结清的配额。先核对实际的容器和镜像，再决定是否重试，无法确认归属的资源保留不动。
- worktree 在崩溃或文件损坏后可能留下工作树及 Git 引用。确认没有活跃 worker 后再检查，无法确定归属时交由管理员处理。
- 实验性的 Docker SWE-bench 批跑需要初始化程序目录，见[批跑配置](../tools/swebench/README.md#依赖与配置)。

[检查 Docker 残留](../platform/sandbox/src/docker/README.md#known-issues)
· [检查 worktree 残留](../platform/sandbox/src/worktree/README.md#known-issues)
