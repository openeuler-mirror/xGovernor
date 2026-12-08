# SWE-bench Verified 批量运行

`tools/swebench/run_swebench.sh` 统一执行环境准备、xGovernor Docker/pi 解题、trace 导出、SWE-bench 验证和资源清理。支持指定题目或 `--all` 运行所选数据集 split 的全部题目；默认顺序执行，可用 `--jobs 2` 最多同时运行两题。每题失败不会阻止其他题，最终总会生成 JSON 和 Markdown 汇总。

## 运行解题任务

在能够访问本地 Docker daemon 的 Linux 主机上，从源码根目录执行。先按下文准备依赖，然后在 Bash 中设置 OpenAI Chat Completions 兼容端点和对应模型。密钥可以用 `--api-key-env` 引用环境变量，或用 `--api-key-file` 引用私有文件。

```bash
SWE_MODEL_BASE=https://models.example.invalid/v1
SWE_MODEL_NAME=your-model-id
read -r -s -p 'Model API key: ' MODEL_API_KEY
printf '\n'
export MODEL_API_KEY
./tools/swebench/run_swebench.sh \
  --instance-ids astropy__astropy-12907 astropy__astropy-14995 \
  --api-base "$SWE_MODEL_BASE" --model "$SWE_MODEL_NAME" --api-key-env MODEL_API_KEY
```

解题模式要求同时提供 `--api-base`、`--model` 和一种凭据来源。为所选 HTTPS 端点使用其对应的密钥。缺少端点时，工具在读取密钥或联网之前报错。启动前检查 `/models` 中是否存在指定模型；不支持该接口的服务可显式使用 `--skip-model-check`。

要使用本机缓存批量运行，先准备数据集缓存，再执行以下命令。根据主机资源和服务配额调整并发与限额。

```bash
./tools/swebench/run_swebench.sh \
  --dataset-cache "$HOME/.cache/huggingface/datasets" \
  --api-base "$SWE_MODEL_BASE" --model "$SWE_MODEL_NAME" --api-key-env MODEL_API_KEY \
  --all --jobs 2 --run-id verified-two-workers --output-dir "$HOME/swebench-traces" \
  --cpus 1 --memory-mb 3072 \
  --agent-timeout 1800 --prepare-timeout 1800 --test-timeout 1800
```

`--all` 与显式 instance ID 或 `--instances-file` 互斥。`--jobs` 接受 `1` 或 `2`，默认 `1`。用完后执行 `unset MODEL_API_KEY`。

## 从文件输入题目

`instances.txt` 可以逐行填写 ID，也可以使用逗号分隔，并支持 `#` 注释：

```text
# Astropy
astropy__astropy-12907
astropy__astropy-14995
```

```bash
./tools/swebench/run_swebench.sh --instances-file instances.txt \
  --api-base "$SWE_MODEL_BASE" --model "$SWE_MODEL_NAME" --api-key-env MODEL_API_KEY
```

可与 `--instance-ids` 混用；重复 ID 只运行一次。所有 ID 会在请求模型前检查是否存在于数据集中。

## 只验证补丁，不调用模型

验证已有单题补丁：

```bash
./tools/swebench/run_swebench.sh --mode evaluate \
  --instance-ids astropy__astropy-12907 \
  --patch /path/to/model.patch
```

批量验证使用 SWE-bench 格式的 JSON/JSONL，每条记录包含 `instance_id`、`model_name_or_path`、`model_patch`：

```bash
./tools/swebench/run_swebench.sh --mode evaluate \
  --instances-file instances.txt --predictions predictions.jsonl
```

检查未修改代码的基线：

```bash
./tools/swebench/run_swebench.sh --mode baseline \
  --instance-ids astropy__astropy-12907 astropy__astropy-14995
```

基线模式期望 FAIL_TO_PASS 测试失败、PASS_TO_PASS 测试通过，结果标为 `baseline_verified`。验证模式和基线模式不需要 API key、pi 或运行中的 xGovernor。

## 输出和清理

`pi-trace` 保留 pi 的原始上下文 `trace.jsonl`：包括 pi 会话元数据、用户消息、模型返回内容、工具调用和工具结果；另外在每次 run 根目录保留 `summary.json` 和 `summary.md`。不生成 HTML、事件流副本、独立补丁、预测文件或逐题判分报告。

默认路径是当前目录下的 `pi-trace/<UTC时间-随机ID>/<instance-id>/trace.jsonl`。可以通过 `--output-dir` 指定根目录、`--run-id` 指定新的子目录名；已有运行目录不会覆盖。

```text
<run-id>/
  astropy__astropy-12907/
    trace.jsonl
  astropy__astropy-14995/
    trace.jsonl
```

构建文件、daemon 状态、补丁和判分数据只放在系统临时目录中，处理完每题后删除。运行结果、汇总和错误诊断只在终端输出。`--mode evaluate`、`--mode baseline` 不产生 pi 上下文，因此不留下输出文件；`--predictions` 或 `--patch` 接收用户自行提供的文件，脚本不再额外导出这些文件。

每题创建独立 daemon、端口、session 和容器。正常结束、错误、Ctrl-C、SIGTERM 均尝试保留已有上下文，并清理本次临时文件、session、进程和容器；最多 `--jobs` 个 case 同时活动。尚未产生 pi 上下文的失败不保留空 case 目录，但会计入根目录 summary。镜像和依赖缓存不属于 trace，仍保留供后续运行复用。SIGKILL、机器掉电等无法执行清理逻辑的情况不在此保证内。

退出码：`0` 表示所有题目通过（或基线符合预期）；`1` 表示至少一题未解决/执行失败；`2` 表示参数或启动前检查失败；`130` 表示中断。

## 依赖与配置

- Linux、本地 Docker socket、cgroup v2。模型请求由宿主机发出；agent 工具容器和验收容器均使用 `network=none`。
- Python **3.11+**。入口自动准备独立 venv 并安装 `tools/swebench/swebench-requirements.txt`，固定使用 `swebench==4.1.0` 的测试规范和判分 API，并安装本仓的任务包与执行 SDK。
- 数据集默认 `SWE-bench/SWE-bench_Verified`，使用数据集客户端的默认缓存。可用 `--dataset-file` 指定完整的 JSON/JSONL/Arrow 数据集，或 `--dataset-cache` 指定缓存。
- 解题使用从 `swebench/sweb.eval...` 官方实例镜像派生的[本地初始化镜像](#docker-镜像初始化)。运行器在解题容器内恢复到 `base_commit`，准备过程不放入参考补丁或官方测试补丁。
- 验收使用单独的官方实例容器，应用生成补丁，然后运行官方 `TestSpec.eval_script` 和 `get_eval_report`。脚本自行管理 Docker 容器，未调用 harness 的整个 CLI。离线环境缺少构建依赖时会在终端显示失败信息，需要补全镜像环境；不会用其他测试命令悄悄替代官方脚本。

构建管控进程和安装 pi 扩展依赖：

```bash
cargo build --locked -p session-server -p platform-agent-pi \
  --bin xg-server --bin pi-worker
(cd platform/agents/pi/extension && npm ci)
```

自动查找二进制顺序：`target/release`、`target/debug`、仓库同级 `.cache/xgovernor-pi-target/debug`。可用 `--server-bin`、`--worker-bin`、`--pi`、`--extension-dir` 显式覆盖。pi 优先使用扩展目录 `node_modules/.bin/pi`，避免全局版本漂移。

Docker 解题需要三份可信初始化文件 `bootstrap.py`、`helper.py` 和 `command_tree.py`。使用已部署的 xg-server 时，provider 默认从服务安装前缀下的 `share/xgovernor/docker-bootstrap` 读取。使用源码构建的服务时，可从仓库根目录执行以下命令，再在同一终端启动批跑。

```bash
export XGOVERNOR_DOCKER_BOOTSTRAP_DIR="$(pwd -P)/platform/sandbox/src/docker/image"
```

也可将该变量设为包含同版本辅助文件的其他可信绝对目录。

运行脚本要求 server/worker 支持[部署端 Docker 模板](../../docs/configuration.md#docker-会话模板)和[会话模型清单](../../docs/configuration.md#会话模型清单)。每题启动独立服务，启动前在私有目录生成两个 `0600` JSON 文件，通过 `XGOVERNOR_DOCKER_TEMPLATES` 和 `XGOVERNOR_SESSION_MODELS` 提供给该服务。模板固定官方实例镜像的本地内容 ID、`/testbed` 工作目录、`network_mode: none` 和 `bootstrap: true`。模型清单使用该题服务进程环境中的凭据引用。

请求使用 `template` 和 `llm.profile` 选择条目。Pi 桥接目录由服务通过 `XGOVERNOR_PI_EXTENSION_DIR` 加载，其中须同时包含 `index.ts` 和 `probe.ts`。提交 prompt 前检查容器工作目录、网络、UID 和挂载。

正式部署应使用同一版本源码编译的 server 和 worker 二进制。

常用限制：`--max-turns 80`、`--agent-timeout 1800`、`--test-timeout 1800`、`--prepare-timeout 1800`、`--cpus 2`、`--memory-mb 4096`。多个 ID 默认顺序执行。批量并发用 `--jobs 2`，已中断的批次需使用新运行目录。事件流断开时保留已有记录并将该题标记失败，不重新提交 prompt。

`XGOVERNOR_SWE_VENV` 可指定 venv 目录；`XGOVERNOR_SWE_PYTHON` 可指定已经准备好的 Python。运行单元测试：

```bash
python3 -m unittest discover -s tools/swebench -p 'test_run_swebench.py' -v
```


## Docker 镜像初始化

`workspace_root` 是模板中配置的规范容器内绝对路径。未指定 cwd 的命令、相对路径解析和默认 glob 使用该目录。

运行器将官方实例镜像固定到本地内容 ID，并在会话模板中配置该 ID。批跑的 Docker 后端为实验功能，会话服务使用部署配置中的初始化辅助程序。

模板设置 `bootstrap: true` 后，provider 只读挂载部署目录中的 `bootstrap.py`、`helper.py` 和 `command_tree.py`，并在容器中执行初始化脚本。初始化使用 Python 3.11+，在 seccomp 和 `no-new-privileges` 下只持有 CHOWN 能力，用于准备工作目录和 `/home/agent` 的所有权。后续工具命令以 UID/GID `10001:10001` 执行。初始化目录不能为 `/` 或符号链接，子目录的所有权处理不跟随符号链接。

## E2B root templates

Use a SWE-bench image with the instance checked out under `/testbed`.
The template build can reach the package index to install pytest for the
testbed interpreter. Set `E2B_API_KEY` in the builder process environment.

```sh
python3 -m pip install ./orchestration/sdk ./orchestration/tasks 'e2b==2.64.0'
python3 tools/swebench/build_e2b_template.py --image IMAGE --name TEMPLATE_NAME
```

Use the returned template ID in the provider's image mapping. Runs default
to internet access. Select an offline network policy when needed.
