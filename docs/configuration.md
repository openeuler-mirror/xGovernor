# 配置参考

## xg-go 配置

默认文件为 `~/.config/xg-go/config.json`。安装器写入与实际安装位置对应的路径，并带有一套 E2B 配置。可参考随包安装的[示例配置](../orchestration/cli/examples/config.json)。下表区分解析缺省值和示例填入的值。配置使用 JSON。

| 字段 | 缺省值或要求 |
| --- | --- |
| `runs_dir` | 必填。运行、制品、账本和游标存储目录。安装器写入前缀下的 `runs`。 |
| `algorithms_dir` | 必填。每个算法入口为 `<namespace>/__main__.py`。安装器写入前缀下的 `algorithms`。 |
| `python_executable` | 默认 `python3`。安装器指定私有 venv 的 Python。 |
| `swebench_python` | 默认空。指定主机官方评测所用 Python 环境的绝对路径。 |
| `models` | 必填对象。以部署自选别名区分模型，后端默认引用 `solver`。 |
| `record_execution` | 默认 `false`。启用后为运行保留私有执行交互记录。 |
| `backends` | 默认空数组。记录可选执行后端与各自配置。 |
| `tasks` | 默认包含 SWE-bench 与 DeepSWE，`instances` 均为空。见下文。 |
| `lease_ttl_ms` | 默认 30,000，最小 300。运行租约期限。 |
| `job_timeout_ms` | 默认 1,800,000，须为正数。作业及交付调用上限，仍受剩余运行时间约束。 |
| `export_max_bytes` | 默认 268,435,456。随包示例设置为 16,777,216 字节。 |
| `package_directory` | 默认空。插件安装需要包含 `plugins/` 与 `skills/` 的发行包路径。 |

`runs_dir`、`algorithms_dir`、`package_directory` 的相对路径以配置目录为基准。带目录的相对 `python_executable` 也以配置目录为基准，单独的程序名通过 PATH 解析。

### 模型与凭据

每个 `models.<alias>` 要求 `provider`、`model`、`api_base` 和 `credential_ref`。此处配置供 xg-go CLI、stdio、普通 HTTP MCP 与会话内 `/xg-go` 的运行使用。会话 Agent 使用[独立模型清单](#会话模型清单)。

```json
{
  "provider": "openai-compatible",
  "model": "model-name",
  "api_base": "https://models.example.invalid/v1",
  "credential_ref": "file:/home/your-user/.config/xg-go/credentials/solver.key"
}
```

`file:/absolute/path` 指向 worker 宿主上的单行凭据文件。文件对组或其他用户可读时会拒绝读取，使用 `chmod 600 /absolute/path` 修复。运行期间 worker 的进程环境会持有凭据副本。
`env:VARIABLE` 从 worker 宿主环境读取，需保证入口 Agent 启动的 stdio
子进程可以获得该变量。勿将密钥写入 JSON、请求、任务源码或日志。

`workspace_approval_key_ref` 引用同一部署的独立签发密钥，例如
`file:/home/your-user/.config/xg-go/credentials/workspace-approval.key`。
使用系统随机源生成，文件须由部署账户拥有，是权限为 `0600` 的普通文件。
入口和 worker 共同使用该文件。缺失时无法批准本机上传。签发密钥或上传目标凭据变化后，须重新预览和批准。

### 后端

`backends[]` 需要 `kind` 与 `driver`。发行版装配 `driver: "own"` 的
`kind: "e2b"` 或 `kind: "docker"`，每种 kind 至多一个。自动选择按已配置的
优先级 ThinkProcess、E2B、Docker、worktree 取第一个候选，然后核对能力和
网络策略。发行版可用的自动选择为 E2B、Docker，能力不匹配会拒绝。

| 后端子对象 | 字段 |
| --- | --- |
| `e2b` | `api_url`、`domain`、`envd_scheme`、`credential_ref`、`timeout_secs` 必填。随包示例使用 `https://api.e2b.app`、`e2b.app`、`https`、文件引用、3600 秒。 |
| `e2b` | `model` 默认 `solver`，`opencode_executable` 默认 `/usr/local/bin/opencode`，`image_templates` 默认空对象，按镜像引用映射到模板 ID。可选 `solver_agent`。 |
| `docker` | `image` 必填，填写部署方已准备的镜像。`socket` 默认 `/var/run/docker.sock`，`model` 默认 `solver`，`opencode_executable` 默认 `/usr/local/bin/opencode`，可选 `solver_agent`。 |

```json
{
  "kind": "docker",
  "driver": "own",
  "docker": {
    "image": "coding-sandbox:local",
    "socket": "/var/run/docker.sock",
    "model": "solver",
    "opencode_executable": "/usr/local/bin/opencode"
  }
}
```

请求显式选择可用 `{"selection":"explicit","backend":"docker"}`。
在 `backends[].e2b` 或 `backends[].docker` 中添加以下字段可使用 xiaoO 解题。

```json
{
  "solver_agent": {
    "kind": "xiaoo",
    "executable": "/home/your-user/.local/bin/xiaoo"
  }
}
```

`solver_agent.kind` 可用 `opencode` 或 `xiaoo`，`executable` 必须是 worker 主机上的绝对路径。省略整个对象时使用 OpenCode 和 `opencode_executable`。显式对象的路径优先。每次运行使用受理时记录的解题程序。发起运行的 CLI、插件或会话可独立选择。xiaoO 使用 [ACP 预览构建](install.md#准备-xiaoo-预览构建) 和后端 `model` 指定的 OpenAI 兼容模型。

xiaoO 按已经报告的 token 执行软预算，单轮及已经开始的并发轮次可能超过阈值。要求轮内硬 token 上限（`agent_turn_token_budget`）的请求会在受理时拒绝。轮次用量不足以完整计量时，结果标记 `token_usage_incomplete`，已观察到的 token 仍计入总量。

Docker 后端的
`image` 和 `socket` 来自此处的 JSON，运行时会启用快照。
服务内 Docker 会话使用[部署模板](#docker-会话模板)及下表的环境变量。
资源限定、镜像及回收维护见 [Docker provider](../platform/sandbox/src/docker/README.md)。
worktree 的网络和容器隔离由外部部署提供，宿主应声明对应能力并执行准入检查。

## 任务和镜像

`tasks.<name>` 包含必填的 `image`（可含 `{reference}`）、`working_directory`、
`default_network_policy`，以及可选 `instances`（默认空对象）。
每个实例提供 HTTPS `repository` 和不可变的完整 Git `commit`。

| 任务 | 默认镜像规则 | 默认目录 | 默认网络 |
| --- | --- | --- | --- |
| `swe_bench` | `swebench/sweb.eval.x86_64.{reference}:latest` | `/testbed` | `offline` |
| `deepswe` | `deepswe/{reference}:latest` | `/testbed` | `allow_internet` |

SWE-bench 进阶请求用 `code_source.kind: "task"` 加任务名和实例 ID。E2B 把解析后的镜像
名映射到已预装目标仓库、准确提交及测试依赖的模板。Docker 使用配置中的本地
镜像。请求填写有效的 `config.network_policy`。官方评测在宿主配置
`swebench_python`、Docker 和实例镜像后执行。实例 JSON 用正常问题描述和
元数据，省去 gold patch 和测试补丁。配置细节见 [SWE-bench 任务](../orchestration/tasks/swe_bench/README.md)。

ZSoft 是可选任务模式。发行包不含外部任务包，也未预设 `tasks.zsoft`。在 xg-go 配置文件的顶层设置 `"zsoft_tasks_dir": "/path/to/zsoft-l1/tasks"`，并按所用执行后端配置任务来源。相对路径以配置文件所在目录为基准。xg-go 在接受 ZSoft 运行前检查该目录可读，再将绝对路径通过 `ZSOFT_TASKS_DIR` 传给算法子进程。详见 [任务模块](../orchestration/tasks/README.md)。

## xg-server 环境变量

| 名称 | 缺省值与作用 |
| --- | --- |
| `XGOVERNOR_BEARER_TOKEN` | 必填。非空、无空白的服务令牌。 |
| `XGOVERNOR_BIND_ADDR` | `127.0.0.1:8787`。 |
| `XGOVERNOR_DATA_DIR` | `~/.xgovernor`。存储会话库、provider 账本及运行时数据。同一 E2B 部署的服务、CLI 和清扫应使用同一目录。未找到用户目录时使用系统临时目录。 |
| `XGOVERNOR_DEFAULT_WORKSPACE_ROOT` | 部署方设置的默认工作区根。使用远端后端时指沙箱内路径。 |
| `XG_GO_CONFIG` | 默认 `~/.config/xg-go/config.json`。托管运行的配置绝对路径。 |
| `XG_GO_EXECUTABLE` | 默认先找服务二进制同目录的 `xg-go`，再找 `~/.local/share/xg-go/bin/xg-go`。 |
| `XG_GO_ALLOWED_ORIGIN` | 默认未配置。浏览器请求带 Origin 时必须匹配允许的 HTTP(S) origin。 |
| `XG_GO_WORKSPACE_ROOTS` | 默认空。普通 HTTP MCP 允许上传的服务主机目录。在 Linux 上用冒号分隔多个绝对路径。Git worktree 的检出与管理目录必须分别位于某个允许根下。管理目录在所有允许根外时，将主仓库根加入该配置。 |
| `XGOVERNOR_SESSION_MODELS` | 会话模型清单的绝对文件路径，文件权限 `0600`。 |
| `XGOVERNOR_E2B_TEMPLATES` | 逗号分隔的唯一模板名列表，首项为默认。模板名使用小写字母、数字、下划线和连字符，首字符为字母或数字，最多 64 字符。单独设置 E2B 密钥不会启用会话连接。 |
| `XGOVERNOR_DOCKER_TEMPLATES` | Docker 会话模板清单的绝对文件路径，文件权限 `0600`。会话按模板名选择镜像与隔离配置。 |
| `E2B_API_URL`、`E2B_DOMAIN`、`E2B_API_KEY` | E2B 会话部署的控制面 HTTPS URL、数据面域和服务凭据。控制面地址独立配置。 |
| `XGOVERNOR_PI_WORKER`、`XGOVERNOR_PI_EXECUTABLE` | 分别指定 Pi worker 和 Pi CLI。默认由服务自身运行 worker 子进程，从 PATH 查找 `pi`。 |
| `XGOVERNOR_PI_NODE` | 可信 Node 可执行文件绝对路径，供 Pi worker 和探测共用。省略时在服务启动时从绝对 PATH 条目查找 `node`。 |
| `XGOVERNOR_PI_EXTENSION_DIR` | 部署方安装的 Pi 桥接扩展目录绝对路径，含 `index.ts` 和 `probe.ts`。缺省使用安装前缀下的目录。 |
| `XGOVERNOR_XIAOO_ACP` | 可指定 xiaoO ACP 可执行文件，默认从 PATH 查找 `xiaoo`。 |
| `XGOVERNOR_E2B_MAX_SANDBOXES_GLOBAL` | 默认 1024。E2B 并发上限。 |
| `XGOVERNOR_E2B_TIMEOUT_SECS`、`XGOVERNOR_E2B_ACTIVITY_REFRESH_SECS` | 默认 3600、60 秒。沙箱租期和活跃刷新节流。 |
| `XGOVERNOR_LEASE_STALE_SECS`、`XGOVERNOR_ORPHAN_THRESHOLD_SECS` | 默认 45、1800 秒。会话租约和孤儿判定窗口，租约窗口最多取孤儿判定窗口。 |
| `XGOVERNOR_ORPHAN_REAPER_INTERVAL_SECS`、`XGOVERNOR_RECLAIM_SWEEP_INTERVAL_SECS` | 默认 600、300 秒。清扫周期。 |
| `XGOVERNOR_STREAM_ENTRY_TTL_SECS` | 默认 30 秒。未领取事件流登记期限。 |
| `XGOVERNOR_LLM_API_BASE`、`XGOVERNOR_LLM_MODEL`、`XGOVERNOR_LLM_KEY_ENV` | 可配置会话目标整理模型的端点、模型与密钥环境变量名。未设置端点时使用原始目标。设置端点时必须显式设置 `XGOVERNOR_LLM_MODEL`，缺少模型名时服务拒绝启动。 |
| `XGOVERNOR_DOCKER_SOCKET` | 会话使用的 Docker socket，默认 `/var/run/docker.sock`。镜像由会话模板选择。 |
| `XGOVERNOR_DOCKER_BOOTSTRAP_DIR` | 初始化程序的可信安装目录。默认是服务可执行文件所在安装前缀下的 `share/xgovernor/docker-bootstrap`。 |
| `XGOVERNOR_DOCKER_SNAPSHOT_ENABLED` | 默认 `0`。设置为 `1` 启用会话的 Docker 文件系统快照。 |
| `XGOVERNOR_DOCKER_STATE_DIR` | Docker 状态目录默认在服务数据目录下的 `docker-state`。 |
| `XGOVERNOR_DOCKER_TOOL_FILE_BYTES` | Docker 工具文件传输上限，默认 4 MiB。 |
| `XGOVERNOR_DOCKER_FILE_BYTES` | 默认未设置，HTTP 请求体限额为 2 MiB。设置后，请求体限额为该字节数（最多计 64 MiB）的两倍再加 1 MiB。 |

有活会话时不要切换 E2B 账户。先在原账户下完成或关闭活会话，再更换部署凭据。

有效的会话模型清单和 Docker 模板清单共同启用 Docker 会话与恢复轮询。`XGOVERNOR_DOCKER_FILE_BYTES` 只调整 HTTP 请求体上限。
恢复轮询对持续的同一故障只提示一次。纯 E2B 部署可以省略所有 Docker 设置。
[Docker 环境参数](../platform/sandbox/src/docker/README.md)

会话服务不注册 local 后端。local 供命令行及内部集成宿主使用，会在宿主权限范围内执行。

### 会话模型清单

`XGOVERNOR_SESSION_MODELS` 指向部署账户拥有的 `0600` JSON 文件。每个条目同时声明端点与对应凭据。`api_base` 使用绝对 HTTP 或 HTTPS URL，且不得包含用户信息、查询参数或片段。xg-server 启动时会按条目名对非回环 HTTP 端点告警。下面是使用 Chat Completions 的会话模型。

```json
{
  "schema": 1,
  "models": {
    "solver": {
      "revision": 1,
      "provider": "openai",
      "model": "model-name",
      "api": "openai-completions",
      "api_base": "https://models.example.invalid/v1",
      "credential_ref": "file:/home/your-user/.config/xg-server/credentials/solver.key",
      "capabilities": {"input": ["text"]}
    }
  }
}
```

模型条目的 `revision` 默认 1。HTTP 的模型选择字段为 `"llm":{"profile":"solver"}`。
服务从当前清单解析模型和凭据。Pi 与 xiaoO 在启动和单轮选模时使用所选条目。冷恢复根据会话部署绑定重新解析原模型。
[会话 API 和租约](../session/docs/http_api.md) · [服务部署](install.md#部署-xg-server)

### Docker 会话模板

此模板用于[实验后端](install.md#实验后端)。生产环境请使用 E2B。

`XGOVERNOR_DOCKER_TEMPLATES` 指向部署账户维护的 `0600` JSON 文件。
模板名称使用小写字母、数字、下划线和连字符，首字符为字母或数字，最多 64 字符。
每个模板指定服务使用的 Docker daemon 上的镜像、容器网络、容器内绝对工作目录和可信初始化开关。

```json
{
  "schema": 1,
  "templates": {
    "coding-offline": {
      "image": "coding-sandbox:local",
      "network_mode": "none",
      "workspace_root": "/workspace",
      "bootstrap": false
    }
  }
}
```

`network_mode` 取 `none` 或 `bridge`。离线任务使用 `none`。`bootstrap` 为布尔值，启用时，provider 从安装前缀只读挂载随发行包交付的 `bootstrap.py` 和 `helper.py`，在容器内用 Python 3.11 或更高版本运行初始化。镜像提供 Python 即可。已预配置的镜像可以使用 `false`。
打开 Docker 会话时传入已配置的 `template` 名称与 `llm.profile`。未知模板会被拒绝。
镜像、网络、工作目录、初始化和 Pi 扩展目录都由部署方配置。
[安装与启动](install.md#部署-xg-server) · [打开会话](usage.md#打开-docker-会话)
