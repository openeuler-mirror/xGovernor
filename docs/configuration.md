# 配置参考

## xg-go 配置

配置文件默认为 `~/.config/xg-go/config.json`，由安装器生成。通常只需填写模型和密钥（见[安装指南](install.md#配置)），下表供需要调整时查阅。完整示例见[示例配置](../orchestration/cli/examples/config.json)。

| 字段 | 缺省值或要求 |
| --- | --- |
| `runs_dir` | 必填。运行记录与交付文件的存储目录。安装器写入安装目录下的 `runs`。 |
| `algorithms_dir` | 必填。每个算法入口为 `<namespace>/__main__.py`。安装器写入前缀下的 `algorithms`。 |
| `python_executable` | 默认 `python3`。安装器指定私有 venv 的 Python。 |
| `swebench_python` | 默认空。指定主机官方评测所用 Python 环境的绝对路径。 |
| `models` | 必填对象。以部署自选别名区分模型，后端默认引用 `solver`。 |
| `record_execution` | 默认 `false`。启用后为运行保留私有执行交互记录。 |
| `backends` | 默认空数组。记录可选执行后端与各自配置。 |
| `tasks` | 默认包含 SWE-bench 与 DeepSWE，`instances` 均为空。见下文。 |
| `lease_ttl_ms` | 默认 30,000，最小 300。运行租约期限。 |
| `job_timeout_ms` | 默认 1,800,000，须为正数。作业及交付调用上限，仍有运行时间上限时还受剩余运行时间约束。 |
| `export_max_bytes` | 默认 268,435,456。随包示例设置为 16,777,216 字节。 |
| `package_directory` | 默认空。插件安装需要包含 `plugins/` 与 `skills/` 的发行包路径。 |

相对路径以配置文件所在目录为基准。

### 配置生效时点

一次性 CLI 命令每次启动时读取配置，修改后立即生效。常驻进程（`xg-go mcp`、xg-server）只在启动时读取，修改后需重启它们及启动它们的 Agent。修改配置前，先停止受理并等在途运行结束，避免新旧配置混用（例如修改 `runs_dir` 后，worker 会去新目录查找运行）。

### 模型与凭据

`models` 下每个条目以别名区分，后端默认使用 `solver`：

```json
{
  "provider": "openai-compatible",
  "model": "model-name",
  "api_base": "https://models.example.invalid/v1",
  "credential_ref": "file:/home/your-user/.config/xg-go/credentials/solver.key"
}
```

- `api_base`：OpenAI 兼容端点，须为不含用户名、查询参数的 HTTP(S) 地址。
- `credential_ref`：`file:/绝对路径` 指向密钥文件（属于部署账户，权限 `0600` 或 `0400`），或 `env:变量名` 从环境变量读取。不要把密钥写进 JSON、请求或日志。
- 可选 `api`（`openai-completions` 默认、`openai-responses`、`anthropic-messages`）、`revision`（正整数，默认 1）和 `capabilities`（`reasoning`、`input`、`context_window`、`max_tokens`）。各 Agent 支持的范围不同：

| Agent | 协议 | `capabilities` 支持 |
| --- | --- | --- |
| OpenCode 解题 | `openai-completions` | 省略整个对象，显式声明会被拒绝。 |
| xiaoO 解题和会话 | `openai-completions` 用于 `openai`、`openai-compatible`、`deepseek`，`anthropic-messages` 用于 `anthropic` | 可声明 `input: ["text"]` 和至少 4,096 token 的 `context_window`。显式 `max_tokens`、`reasoning` 或图像输入会被拒绝。 |
| Pi 会话 | `openai-completions`、`openai-responses`、`anthropic-messages` | 支持 `reasoning`、文本或图像输入、上下文和输出 token 上限。省略的字段取 Pi 内置目录值，其次取默认值（关闭推理、文本、128,000 上下文 token、32,000 输出 token）。 |

`workspace_approval_key_ref` 引用本机代码上传的批准密钥，由安装器生成，无需修改；缺失时无法批准上传。更换该密钥或上传目标的凭据后，需重新确认上传。

### 后端

`backends[]` 中每项包含 `kind`、`driver` 和同名子对象。发行版支持 `driver: "own"` 的 E2B 和 Docker，每种最多一个；未指定时自动选择 E2B，其次 Docker。

| 后端子对象 | 字段 |
| --- | --- |
| `e2b` | `api_url`、`domain`、`envd_scheme`、`credential_ref`、`timeout_secs` 必填。随包示例使用 `https://api.e2b.app`、`e2b.app`、`https`、文件引用、3600 秒。 |
| `e2b` | `model` 默认 `solver`，`opencode_executable` 默认 `/usr/local/bin/opencode`，`image_templates` 默认空对象，按镜像引用映射到模板 ID。可选 `solver_agent`。 |
| `docker` | `image` 必填，填写部署方已准备的镜像。`socket` 默认 `/var/run/docker.sock`，`model` 默认 `solver`，`opencode_executable` 默认 `/usr/local/bin/opencode`，可选 `solver_agent`。 |

**改用 xiaoO 解题。** 在 `backends[].e2b` 或 `backends[].docker` 中加入下面的字段，`executable` 为 worker 主机上 xiaoO [预览构建](build.md#准备-xiaoo-预览构建)的绝对路径。省略时使用 OpenCode。

```json
{
  "solver_agent": {
    "kind": "xiaoo",
    "executable": "/home/your-user/.local/bin/xiaoo"
  }
}
```

xiaoO 按已报告的 token 软性控制预算，单轮可能略超阈值；用量不完整时结果标记 `token_usage_incomplete`。

**Docker 后端**（实验功能，见[实验后端](deploy.md#实验后端)）：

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

请求中用 `{"selection":"explicit","backend":"docker"}` 显式选择。

### 运行预算与单轮上限

| 范围 | 字段与单位 | 生效范围 |
| --- | --- | --- |
| 运行总预算 | 可选的 `config.budget.max_tokens`（累计 token）、`max_time_ms`（毫秒）、`max_cost_microunits`（金额微单位） | 上限可分别省略或设为 `null`，表示不限。零表示零额度。`approval.budget` 须批准相同额度。当前自有解题后端拒绝正金额上限。 |
| 运行中的单个作业 | 部署的 `job_timeout_ms`（毫秒，默认 1,800,000） | 限制单个 Agent turn 或 exec 作业，有运行时间上限时还受剩余运行时间约束。 |
| OpenCode 单轮 | `steps`（模型请求次数，默认 30）、`turn_timeout_s`（秒，默认 1,800） | OpenCode 运行时每轮计数，计时包含模型退避。直接启动适配器时可在 `ext.opencode` 设置。 |
| xiaoO 单轮 | `max_turns`（Agent 循环次数） | xiaoO 解题使用 30 次循环的配置和作业时限。会话可在 `ext.xiaoo` 配置循环次数，回合时间受下文的会话回合上限约束。 |
| 单次模型输出 | Pi 模型的 `capabilities.max_tokens`、OpenCode 运行时的 `output_tokens`（默认 2,048），单位均为输出 token | 限制单个模型请求的输出，OpenCode 也计入提供方的推理额度。xiaoO 不接受这一输出上限的显式覆盖。 |

命令未给出上限时会逐项读取 `defaults.budget`。新安装省略此项，已有配置可继续使用。

会话中，每回合工作时间上限为 `XGOVERNOR_SESSION_TURN_TIMEOUT_SECS`（秒，默认 600，等待用户回答时暂停计时），每段交互等待上限为 `XGOVERNOR_SESSION_INTERACTION_TIMEOUT_SECS`（秒，默认 1800）。到期时回合停止并报告 `deadline_exceeded`。

## 任务和镜像

`tasks.<name>` 包含 `image`（可含 `{reference}`）、`working_directory`、`default_network_policy` 和可选的 `instances`。每个实例提供 HTTPS `repository` 和完整的 Git `commit`。

| 任务 | 默认镜像规则 | 默认目录 | 默认网络 |
| --- | --- | --- | --- |
| `swe_bench` | `swebench/sweb.eval.x86_64.{reference}:latest` | `/testbed` | `offline` |
| `deepswe` | `deepswe/{reference}:latest` | `/testbed` | `allow_internet` |

SWE-bench 请求用 `code_source.kind: "task"` 加任务名和实例 ID（CLI 为 `--task swe_bench --ref <实例 ID>`）。E2B 需把镜像名映射到预装了仓库、提交和测试依赖的模板（`image_templates`）。官方评测在宿主上运行，需配置 `swebench_python`、Docker 和实例镜像。详见 [SWE-bench 任务](../orchestration/tasks/swe_bench/README.md)。

ZSoft 是可选任务模式，需另行提供任务包，在配置顶层设置 `"zsoft_tasks_dir": "/path/to/zsoft-l1/tasks"`。详见[任务模块](../orchestration/tasks/README.md)。

### 宿主官方评测的离线数据集

官方评测离线读取 SWE-bench 数据集，需事先下载到 worker 账户的 `~/.cache/huggingface`：Verified 用 `SWE-bench/SWE-bench_Verified`，Lite 用 `princeton-nlp/SWE-bench_Lite`，split 默认 `test`。worker 会清空环境变量，终端中设置的 `HF_HOME` 不起作用；需要代理时，在启动 xg-go 或 xg-server 的环境中设置 `HTTPS_PROXY` 等标准代理变量，worker 会传给评测。

下面的命令以 worker 账户先联网下载一次，再离线读取一次确认缓存可用。把账户、Python 路径和实例 ID 换成自己的；需要代理时，第一次调用写成 `read_instance HTTPS_PROXY="$HTTPS_PROXY"`。

```sh
worker_user=xg-runner
swebench_python=/opt/swebench/bin/python
dataset=SWE-bench/SWE-bench_Verified
split=test
instance_id=your-instance-id

read_instance() {
    sudo -u "$worker_user" -- env -i PATH=/usr/local/bin:/usr/bin:/bin "$@" \
        "$swebench_python" -I -B - "$dataset" "$split" "$instance_id" <<'PY'
import sys
from swebench.harness.utils import load_swebench_dataset

dataset, split, instance_id = sys.argv[1:]
rows = [row for row in load_swebench_dataset(dataset, split) if row["instance_id"] == instance_id]
if len(rows) != 1:
    raise SystemExit(f"Expected one row for {instance_id} in {dataset} ({split})")
print(f"Read {instance_id} from {dataset} ({split})")
PY
}

read_instance && read_instance HF_HUB_OFFLINE=1 HF_DATASETS_OFFLINE=1
```

## xg-server 环境变量

写在 `server.env` 中，由[部署脚本](deploy.md#1-准备服务与配置环境)生成，修改后重启服务。

| 名称 | 缺省值与作用 |
| --- | --- |
| `XGOVERNOR_BEARER_TOKEN` | 必填。非空、无空白的服务令牌。 |
| `XGOVERNOR_BIND_ADDR` | `127.0.0.1:8787`。 |
| `XGOVERNOR_DATA_DIR` | `~/.xgovernor`。存储会话库、资源记录及运行时数据。同一 E2B 部署的服务、CLI 和清扫应使用同一目录。未找到用户目录时使用系统临时目录。 |
| `XGOVERNOR_DEFAULT_WORKSPACE_ROOT` | 部署方设置的默认工作区根。使用远端后端时指沙箱内路径。 |
| `XG_GO_CONFIG` | 默认 `~/.config/xg-go/config.json`。托管运行的配置绝对路径。 |
| `XG_GO_EXECUTABLE` | 默认先找服务二进制同目录的 `xg-go`，再找 `~/.local/share/xg-go/bin/xg-go`。 |
| `XG_GO_ALLOWED_ORIGIN` | 默认未配置。浏览器请求带 Origin 时必须匹配允许的 HTTP(S) origin。 |
| `XG_GO_WORKSPACE_ROOTS` | 默认空。普通 HTTP MCP 允许上传的服务主机目录。在 Linux 上用冒号分隔多个绝对路径。Git worktree 的检出与管理目录必须分别位于某个允许根下。管理目录在所有允许根外时，将主仓库根加入该配置。 |
| `XGOVERNOR_SESSION_MODELS` | 会话模型清单的绝对文件路径，文件权限 `0600` 或 `0400`。 |
| `XGOVERNOR_E2B_TEMPLATES` | 逗号分隔的唯一模板名列表，首项为默认。模板名使用小写字母、数字、下划线和连字符，首字符为字母或数字，最多 64 字符。单独设置 E2B 密钥不会启用会话连接。 |
| `XGOVERNOR_DOCKER_TEMPLATES` | Docker 会话模板清单的绝对文件路径，文件权限 `0600` 或 `0400`。会话按模板名选择镜像与隔离配置。 |
| `E2B_API_URL`、`E2B_DOMAIN`、`E2B_API_KEY` | E2B 会话部署的控制面 HTTPS URL、数据面域和服务凭据。控制面地址独立配置。 |
| `XGOVERNOR_PI_WORKER`、`XGOVERNOR_PI_EXECUTABLE` | 分别指定 Pi worker 和 Pi CLI。默认由服务自身运行 worker 子进程，从 PATH 查找 `pi`。 |
| `XGOVERNOR_PI_NODE` | 可信 Node 可执行文件绝对路径，供 Pi worker 和探测共用。省略时在服务启动时从绝对 PATH 条目查找 `node`。 |
| `XGOVERNOR_PI_EXTENSION_DIR` | 部署方安装的 Pi 桥接扩展目录绝对路径，含 `index.ts` 和 `probe.ts`。缺省使用安装前缀下的目录。 |
| `XGOVERNOR_XIAOO_ACP` | 可指定 xiaoO ACP 可执行文件，默认从 PATH 查找 `xiaoo`。 |
| `XGOVERNOR_E2B_MAX_SANDBOXES_GLOBAL` | 默认 1024。E2B 并发上限。 |
| `XGOVERNOR_E2B_TIMEOUT_SECS`、`XGOVERNOR_E2B_ACTIVITY_REFRESH_SECS` | 默认 3600、60 秒。沙箱租期和活跃刷新节流。 |
| `XGOVERNOR_E2B_CREATE_TIMEOUT_MS`、`XGOVERNOR_E2B_SNAPSHOT_TIMEOUT_MS` | 分别设置 E2B 创建或加载请求、快照请求的整体截止时间。接受非负整数毫秒，`0` 和缺省均表示不限。适用于 xg-go 和 xg-server。回复丢失后仍按原资源关联信息对账。 |
| `XGOVERNOR_LEASE_STALE_SECS`、`XGOVERNOR_ORPHAN_THRESHOLD_SECS` | 默认 45、1800 秒。会话租约和孤儿判定窗口，租约窗口最多取孤儿判定窗口。 |
| `XGOVERNOR_ORPHAN_REAPER_INTERVAL_SECS`、`XGOVERNOR_RECLAIM_SWEEP_INTERVAL_SECS` | 默认 600、300 秒。清扫周期。 |
| `XGOVERNOR_STREAM_ENTRY_TTL_SECS` | 默认 30 秒。未领取事件流登记期限。 |
| `XGOVERNOR_LLM_API_BASE`、`XGOVERNOR_LLM_MODEL`、`XGOVERNOR_LLM_KEY_ENV` | 可配置会话目标整理模型的端点、模型与密钥环境变量名。未设置端点时使用原始目标。设置端点时必须显式设置 `XGOVERNOR_LLM_MODEL`，缺少模型名时服务拒绝启动。 |
| `XGOVERNOR_DOCKER_SOCKET` | 会话使用的 Docker socket，默认 `/var/run/docker.sock`。镜像由会话模板选择。 |
| `XGOVERNOR_DOCKER_BOOTSTRAP_DIR` | 初始化程序的可信安装目录。默认是服务可执行文件所在安装前缀下的 `share/xgovernor/docker-bootstrap`。 |
| `XGOVERNOR_DOCKER_SNAPSHOT_ENABLED` | 默认 `0`。设置为 `1` 启用会话的 Docker 文件系统快照。 |
| `XGOVERNOR_DOCKER_TIMEOUT_MS`、`XGOVERNOR_DOCKER_MAX_TIMEOUT_MS` | Docker exec 的缺省期限与最大期限，省略时不限。 |
| `XGOVERNOR_DOCKER_SNAPSHOT_TIMEOUT_MS` | Docker 快照操作期限，省略时不限。 |
| `XGOVERNOR_DOCKER_STATE_DIR` | Docker 状态目录默认在服务数据目录下的 `docker-state`。 |
| `XGOVERNOR_DOCKER_OUTPUT_BYTES` | Docker 工具命令输出额度，正整数字节数，缺省不限。命中后仍收齐并结清命令，返回真实退出码及额度诊断。 |
| `XGOVERNOR_DOCKER_TOOL_FILE_BYTES` | Docker 工具文件传输额度，正整数字节数，缺省不限。登记交付的文件可分块读取，沿用运行的 `export_max_bytes`。 |
| `XGOVERNOR_DOCKER_SEARCH_ENTRIES` | Docker 工具搜索条目额度，正整数，缺省不限。命中时返回包含参数、配置值与实际条数的诊断。 |

### E2B 运行与会话

xg-go 运行使用 `config.json` 中的 E2B 设置，xg-server 会话使用 `server.env` 中的变量，两者须指向同一个 E2B 账户：

| `config.json` 的 E2B 字段 | 会话服务环境 | 用途 |
| --- | --- | --- |
| `api_url` | `E2B_API_URL` | 控制面地址，服务要求显式 HTTPS。 |
| `domain` | `E2B_DOMAIN` | 数据面域，服务缺省为 `e2b.app`。 |
| `envd_scheme` | `E2B_ENVD_SCHEME` | 数据面协议，服务缺省为 `https`。 |
| `credential_ref` | `E2B_API_KEY` | 将运行配置的凭据引用解析为同一账户的密钥，交给服务环境。 |
| `timeout_secs` | `XGOVERNOR_E2B_TIMEOUT_SECS` | 沙箱租期（秒）。运行配置要求正整数，服务缺省或非有效值使用 3,600。会话 open 可显式传入正整数 `deployment.options.provider_options.timeout_secs`。 |
| `image_templates` | `XGOVERNOR_E2B_TEMPLATES` | 前者把运行的任务镜像映射到模板 ID，后者列出允许打开会话的模板，首项为缺省。 |

有活跃会话时不要切换 E2B 账户。纯 E2B 部署可以省略所有 Docker 设置。

### 会话模型清单

`XGOVERNOR_SESSION_MODELS` 指向的 JSON 文件（权限 `0600` 或 `0400`），字段与[模型与凭据](#模型与凭据)相同。打开会话时用 `"llm":{"profile":"solver"}` 选择。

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

### Docker 会话模板

实验功能。`XGOVERNOR_DOCKER_TEMPLATES` 指向的 JSON 文件（权限 `0600` 或 `0400`），每个模板指定镜像、网络（`none` 或 `bridge`）、容器内工作目录和是否初始化。`bootstrap` 为 `true` 时在容器内用 Python 3.11 或更高版本运行随包的初始化程序；镜像已配置好时用 `false`。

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

打开会话见[打开 Docker 会话](deploy.md#打开-docker-会话)。
