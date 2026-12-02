# 配置参考

## xg-go 配置

配置文件默认为 `~/.config/xg-go/config.json`，由安装器生成。通常只需填写模型和密钥（见[安装指南](install.md#配置)），下表供需要调整时查阅。完整示例见[示例配置](../orchestration/cli/examples/config.json)。

| 字段 | 缺省值或要求 |
| --- | --- |
| `runs_dir` | 必填。运行记录与交付文件的存储目录。安装器写入安装目录下的 `runs`。 |
| `algorithms_dir` | 必填。每个算法入口为 `<namespace>/__main__.py`。安装器写入前缀下的 `algorithms`。 |
| `python_executable` | 默认 `python3`。安装器指定私有 venv 的 Python。 |
| `swebench_python` | 仅在运行 SWE-bench 评测时需要。填写评测所用 Python 的绝对路径。 |
| `models` | 必填对象。以部署自选别名区分模型，后端默认引用 `solver`。 |
| `record_execution` | 默认 `false`。启用后为运行保留私有执行交互记录。 |
| `backends` | 默认空数组。记录可选执行后端与各自配置。 |
| `tasks` | 仅在运行 SWE-bench 或 DeepSWE 评测时需要，安装生成的配置不包含此项。未配置时使用下文“任务和镜像”中的默认设置。 |
| `lease_ttl_ms` | 默认 30,000，最小 300。运行租约期限。 |
| `job_timeout_ms` | 可选正整数。作业及交付调用的毫秒上限，缺省不限。 |
| `export_max_bytes` | 可选字节上限，适用于工作区归档和 CLI 导出中的补丁，缺省不限。 |
| `limits` | 可选。与作业、宿主、评测和产物相关的限制。见[限制与上限](#限制与上限)。 |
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
| OpenCode 解题 | `openai-completions` | 可声明 `max_tokens`、`context_window` 和文本输入。 |
| xiaoO 解题和会话 | `openai-completions` 用于 `openai`、`openai-compatible`、`deepseek`，`anthropic-messages` 用于 `anthropic` | 可声明 `max_tokens`、`input: ["text"]` 和至少 4,096 token 的 `context_window`。显式 `reasoning` 或图像输入会被拒绝。 |
| Pi 会话 | `openai-completions`、`openai-responses`、`anthropic-messages` | 支持 `reasoning`、文本或图像输入、上下文和输出 token 上限。省略的字段优先取 Pi 内置目录值。目录中没有的模型必须显式声明 `context_window`，推理与输入类型分别缺省为关闭与文本。 |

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

### 限制与上限

除评测、暂态重试和下文标注的 Agent 自身限制外，以下上限缺省不限。持续使用已有配置时，已写入的上限仍然生效。时间、次数和大小上限使用正整数。重试次数可设为零以只尝试一次。

| 范围 | 配置与默认值 |
| --- | --- |
| 运行总预算 | `config.budget.max_tokens`、`max_time_ms` 和 `max_cost_microunits` 可分别省略。命令行与 MCP 发起运行均逐项读取 `defaults.budget`；新安装省略该项。零预算表示零额度。批准值须与请求一致，自有后端拒绝正金额上限。 |
| 每次模型输出 | OpenCode、Pi 和 xiaoO 读取 `models.<name>.capabilities.max_tokens`。提供方计入输出的推理 token 也计入上限。缺省时 OpenAI 协议交给提供方决定。Anthropic Messages 必须发送上限，Pi 缺省使用内置模型值，未知模型按上下文可用空间计算。xiaoO 在 Anthropic Messages 路径缺省发送 16,384。xiaoO 后台摘要使用 ACP 的独立上限 `limits.summary_llm_max_tokens`。 |
| 实验后端命令 | Docker 需用随附的 helper 重建工具镜像。Local 的退出码只确认命令及原进程组。即使命令成功，已脱组并关闭输出的后代仍可能运行，其清理状态未定。 |
| Agent 回合 | xg-go 用 `limits.agent_turn_requests` 限制每回合请求数，用 `limits.agent_turn_timeout_s` 限制 Agent 的工作时间。直接启动 OpenCode 的 `ext.opencode.steps`、`turn_timeout_s`、`output_tokens` 可进一步收紧。xg-server 配置见下表。 |
| 模型请求、命令与 Git 克隆 | `limits.model_request_timeout_s`、`limits.command_timeout_s` 设 OpenCode 上游模型请求和 shell 工具的秒数。xiaoO 解题使用同一配置，每次非流式模型尝试使用模型请求时限。终端命令由沙箱执行命令时限，超时结果返回给当前回合。经终端运行的搜索同受命令时限约束，直接文件操作沿用自身设置。`limits.git_clone_timeout_ms` 设托管 Git 克隆的毫秒数。独立会话服务可用 `XGOVERNOR_GIT_CLONE_TIMEOUT_MS`。 |
| 作业与其他 Host 操作 | `job_timeout_ms` 限制 Agent、exec 和交付作业，`limits.host_operation_timeout_ms` 限制其他 Host 操作，均为毫秒。Agent 作业截止取 `job_timeout_ms` 和剩余运行时间的较小值。OpenCode bridge 仍按剩余 token 预算收紧模型请求。 |
| 会话 | 环境变量 `XGOVERNOR_SESSION_TURN_TIMEOUT_SECS`、`XGOVERNOR_SESSION_INTERACTION_TIMEOUT_SECS` 分别限制工作回合和等待应答。可用同前缀的 `HTTP_TIMEOUT_SECS`、`STARTUP_TIMEOUT_SECS`、`FEEDBACK_TIMEOUT_SECS` 和 `MODEL_TIMEOUT_SECS` 分别限制 HTTP 等待、启动与恢复、回填写入和上下文提取。工作时间在等待用户回答时暂停。 |
| 评测 | `limits.evaluation_timeout_s` 统一覆盖。Generic 和 ZSoft 缺省 180 秒，SWE-bench pytest 和官方评测缺省 1,800 秒。普通任务文件和命令操作可用 `limits.task_operation_timeout_ms`。 |
| 暂态重试 | `limits.transient_retries`，缺省重试 3 次。xg-server 可用 `XGOVERNOR_TRANSIENT_RETRIES`。 |
| 启动请求与执行记录 | `limits.goal_max_bytes`、`limits.context_max_bytes`、`limits.recording_max_bytes`。 |
| 本地工作区上传和差异 | `limits.workspace` 中可设置 `archive_max_bytes`、`content_max_bytes`、`file_max_bytes`、`max_files`、`git_index_max_bytes`、`git_auxiliary_file_max_bytes`、`git_metadata_max_bytes`、`git_max_entries`、`git_max_depth`、`diff_max_bytes` 和 `diff_max_files`。 |
| 交付工作区和补丁 | `export_max_bytes`。 |
| E2B bootstrap 输入 | `limits.e2b_bootstrap` 的 `max_entries`、`max_file_bytes`、`max_total_bytes`。独立会话服务可用 `XGOVERNOR_E2B_BOOTSTRAP_MAX_ENTRIES`、`XGOVERNOR_E2B_BOOTSTRAP_MAX_FILE_BYTES`、`XGOVERNOR_E2B_BOOTSTRAP_MAX_TOTAL_BYTES`。E2B 沙箱租期按提供方配置执行，受监督命令运行期间按活跃节流续租。命令断流后按原 tag 重新观察；无法确认退出时保留已收到的输出并报告清理未定。运行管理对账回收原分支实例；会话仍可关闭并回收原实例。 |
| 候选材料与终选 | `limits.candidate_file_max_bytes`、`limits.candidate_file_max_chars`、`limits.candidate_max_chars`、`limits.selection_max_chars`、`limits.selection_model_timeout_ms`。候选材料省略二进制和无法解码的文件。 |
| MCTS token 熔断 | `XIAOO_MCTS_TOKEN_FUSE_LIMIT`，缺省关闭。显式零继续关闭。 |

xg-server 的 Pi 和 xiaoO 会话通过部署环境变量配置相同的 Agent 限制。会话中显式配置的 `ext.runtime_pi.max_turns` 或 `ext.xiaoo.max_turns` 可进一步收紧次数。

| xg-go `limits` 字段 | xg-server 环境变量 |
| --- | --- |
| `agent_turn_requests` | `XGOVERNOR_SESSION_AGENT_TURN_REQUESTS` |
| `agent_turn_timeout_s` | `XGOVERNOR_SESSION_TURN_TIMEOUT_SECS` |
| `model_request_timeout_s` | `XGOVERNOR_SESSION_AGENT_MODEL_TIMEOUT_SECS` |
| `command_timeout_s` | `XGOVERNOR_SESSION_AGENT_COMMAND_TIMEOUT_SECS` |
| `transient_retries` | `XGOVERNOR_TRANSIENT_RETRIES` |

重试次数接受非负整数，`0` 禁用重试，非法环境值导致配置失败。OpenCode、Pi 和 xiaoO 工具使用以下可选部署额度，均接受正整数且缺省不限。触顶时工具说明配置值与实际量或已知下界，并在支持分页的工具上给出续读位置。

| 变量 | 作用 |
| --- | --- |
| `XGOVERNOR_AGENT_TOOL_OUTPUT_BYTES` | 工具输出字节数。 |
| `XGOVERNOR_AGENT_READ_LINES` | 文件读取每页的最大行数。 |
| `XGOVERNOR_AGENT_SEARCH_ENTRIES` | 目录或搜索结果每页的最大条数。 |
| `XGOVERNOR_AGENT_TERMINAL_OUTPUT_BYTES` | 终端输出字节数，与工具输出额度取较小值。 |

模型请求时限应用到 Pi 的提供方请求和 xiaoO 的非流式模型尝试，命令时限应用到 Bash。

## 任务和镜像

运行 SWE-bench 或 DeepSWE 评测时，在配置中添加 `tasks.<name>`，填写 `image`（可含 `{reference}`）、`working_directory`、`default_network_policy` 和可选的 `instances`。每个实例提供 HTTPS `repository` 和完整的 Git `commit`。未添加时，使用下表中的默认设置。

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
| `XGOVERNOR_SESSION_HTTP_REQUEST_BODY_BYTES` | 会话 HTTP 和 HTTP MCP 的请求体额度，正整数字节数，缺省不限。超出返回 413。 |
| `XGOVERNOR_SESSION_HTTP_MAX_CONCURRENT_REQUESTS` | 会话 HTTP 同时处理的请求数，缺省不限。 |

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
