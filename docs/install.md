# 安装 xGovernor

本文介绍如何安装 xg-go，并在命令行或 OpenCode、xiaoO、dsh 等 Agent 中使用。部署会话服务 xg-server 见[部署与运维](deploy.md)，自己构建安装包见[从源码构建](build.md)。

## 准备

- Linux（x86_64、aarch64）或 macOS（Apple Silicon、Intel）。安装时的 `python3` 需为 CPython 3.11–3.14，主次版本须与安装包构建时一致。
- 一个可用的大模型服务，以及其端点地址、模型名和 API 密钥。
- 一个 E2B 账户的 API 密钥。Agent 在 E2B 沙箱中运行。
- OpenCode 2.3.0 或更高版本（xg-go 默认使用 OpenCode 解题），安装方法见[准备入口 Agent](#准备入口-agent)。

如需在 xiaoO 或 dsh 中使用 xg-go，还需安装相应的 Agent，见同一节。

## 安装

Linux v0.1.0 安装包在[发布页](https://atomgit.com/hypothesiser/xg-release/releases/v0.1.0)提供，可在线或离线安装。安装脚本会先校验安装包的 SHA-256，再进行安装。

macOS 可按[从源码构建](build.md)生成本机安装包，然后使用下方离线安装命令。Apple Silicon 对应 `darwin-arm64`，Intel Mac 对应 `darwin-x86_64`。请使用同一批构建输出中的 `install.sh`、归档和校验文件。macOS 上的 CLI 可使用 E2B，worktree 后端的宿主进程监管仍要求 Linux。

### 在线安装

主机可以访问发布页时，执行以下命令下载并安装：

```bash
(set -o pipefail; curl -fsSL --proto '=https' --proto-redir '=https' https://atomgit.com/hypothesiser/xg-release/releases/download/v0.1.0/install.sh | sh -s -- --base-url https://atomgit.com/hypothesiser/xg-release/releases/download/v0.1.0)
```

### 离线安装

1. 将下载或构建得到的以下文件放在同一目录下，例如 `~/xg-release`：
   - `install.sh`
   - 对应架构的 `xg-go-<版本>-<平台>-<架构>.tar.gz` 及其 `.sha256` 文件
   - 如需同时安装 xg-server，还需 `xg-server-<版本>-<平台>-<架构>.tar.gz` 及其 `.sha256` 文件
2. 在该主机上执行：

```sh
sh "$HOME/xg-release/install.sh" --from "$HOME/xg-release"
```

### 安装选项

默认安装 xg-go 及 OpenCode 插件，所有文件位于当前用户目录下，无需 root 权限。可在安装命令末尾添加以下选项：

- `--plugin <名称>`：安装指定 Agent 的插件，名称为 `opencode`、`xiaoo` 或 `dsh`；可重复使用以安装多个插件。指定后不再默认安装 OpenCode 插件。
- `--no-plugin`：仅安装 xg-go，不安装插件。
- `--with-server`：同时安装 xg-server。

例如，安装 OpenCode 与 xiaoO 插件并同时安装 xg-server：

```bash
# 在线安装：选项写在 --base-url 的地址之后
(set -o pipefail; curl -fsSL --proto '=https' --proto-redir '=https' https://atomgit.com/hypothesiser/xg-release/releases/download/v0.1.0/install.sh | sh -s -- --base-url https://atomgit.com/hypothesiser/xg-release/releases/download/v0.1.0 --plugin opencode --plugin xiaoo --with-server)

# 离线安装：选项写在 --from 的目录之后
sh "$HOME/xg-release/install.sh" --from "$HOME/xg-release" --plugin opencode --plugin xiaoo --with-server
```

安装插件前，需先安装相应的 Agent，见[准备入口 Agent](#准备入口-agent)。安装完成后，也可单独安装或卸载插件，见[安装平台插件](#安装平台插件)。

安装中断后，重新执行同一条命令可继续完成安装。

### 设置 PATH

安装完成后，将 xg-go 加入 PATH，并写入 `~/.bashrc` 等 shell 启动文件：

```sh
export PATH="$HOME/.local/share/xg-go/bin:$HOME/.local/share/xg-server/bin:$PATH"
```

## 配置

安装完成后，需要填写以下三项：

1. `~/.config/xg-go/config.json`：在 `models.solver` 中把 `api_base` 改为模型服务的端点，把 `model` 改为模型名。其他字段保持不变。

   ```json
   "solver": {
     "provider": "openai-compatible",
     "model": "your-model",
     "api_base": "https://models.example.invalid/v1",
     "credential_ref": "file:/home/your-user/.config/xg-go/credentials/solver.key"
   }
   ```

2. `~/.config/xg-go/credentials/solver.key`：写入模型服务的 API 密钥，一行。
3. `~/.config/xg-go/credentials/e2b.key`：写入 E2B 的 API 密钥，一行。

密钥文件的权限须为 `0600`（安装器已设置）。不要把密钥写进配置文件或命令参数。

检查安装：

```sh
xg-go --help
xg-go algorithms
```

第二条命令应列出 `mcts`。更多配置项（改用 xiaoO 解题、Docker 后端等）见[配置参考](configuration.md)。

## 第一次运行

使用随安装包提供的问候示例验证安装与配置。示例中的 `greet` 函数缺少结尾的感叹号，由 xg-go 调度 Agent 修复，约需 5 到 10 分钟。

1. 新建示例目录，并复制示例文件：

   ```sh
   mkdir ~/xg-go-greeting && cd ~/xg-go-greeting
   cp ~/.local/share/xg-go/examples/generic/*.py .
   ```

2. 初始化 Git 仓库，并提交示例文件：

   ```sh
   git init
   git add greeting.py check_greeting.py
   git -c user.name=Example -c user.email=example@example.invalid commit -m "Add greeting example"
   ```

3. 发起运行。`--param` 将示例限定为一轮搜索、一个分支，以缩短时间、减少用量：

   ```sh
   xg-go run 'Fix greeting.py so greet(name) returns "Hello, NAME!" with one final exclamation mark. Change only greeting.py; check_greeting.py defines the expected behavior. For the verification script verify.sh, run python3 -B check_greeting.py and print PASS on success or FAIL and exit 1 on failure.' \
       --param max_iters=1 --param branching=1 --param max_concurrent=1
   ```

   终端列出目标、预算和要上传的文件。新安装的 token 和时间上限默认显示“不限”。输入 `yes` 后，运行回执包含 `run_id`。

4. 查询状态，直到输出中 `run.status` 为 `completed`：

   ```sh
   xg-go status RUN_ID    # 将 RUN_ID 替换为第 3 步返回的 run_id
   ```

5. 应用补丁并验证：

   ```sh
   git apply --include=greeting.py ~/.local/share/xg-go/runs/RUN_ID/selected.patch    # 将 RUN_ID 替换为第 3 步返回的 run_id
   python3 -B check_greeting.py && echo ok
   ```

   输出 `ok`，即表示运行成功。

运行过程和补丁也可以通过 `xg-go view` 在浏览器中查看；xg-go 运行在服务器上时，见[从另一台机器查看回放](usage.md#从另一台机器查看回放)。命令的完整用法见[使用指南](usage.md)。

## 在 Agent 中使用

### 准备入口 Agent

OpenCode 与 dsh 通过 npm 安装，需要 Node.js（OpenCode 需 22.19 或更高，dsh 需 24.9 或更高），可从 [nodejs.org](https://nodejs.org/) 下载。

| Agent | 安装 | 说明 |
| --- | --- | --- |
| OpenCode | `npm install --global --prefix "$HOME/.local" @opencode/cli@2.3.0` | 支持 2.3.0 及以上。首次启动后用 `/connect` 连接模型服务，用 `/models` 选择模型 |
| dsh | `npm install --global --prefix "$HOME/.local" @deepseek-ai/dsh@0.2.2-rc.1` | 运行 `dsh web --host 127.0.0.1 --no-open`，在打开的本机页面中设置模型。执行 shell 工具需要 Bubblewrap（`bwrap`）或 Landlock |
| xiaoO | 在 xiaoO 源码目录执行 `cargo install --path apps/endside`（需要 Rust），详见 xiaoO 项目说明 | 需为 v0.2.0 或更高版本。在 `~/.config/xiaoo/config.toml` 的 `[llm]` 中配置模型，密钥通过 `api_key_env` 指定的环境变量传入。用 xiaoO 解题或托管 xiaoO 会话时，需使用 [ACP 预览构建](build.md#准备-xiaoo-预览构建) |

`npm --prefix "$HOME/.local"` 把程序装到 `~/.local/bin`，请确认它在 PATH 中。

### 安装平台插件

```sh
xg-go install --target opencode   # install.sh 已默认安装
xg-go install --target xiaoo
xg-go install --target dsh
```

安装后重启 Agent。在 Agent 中输入 `/xg-go <目标>` 或 `/mcts <目标>` 发起运行，也可以直接请 Agent 使用 xg-go 处理任务。Agent 先展示目标、预算和上传文件，经用户确认后才开始运行；受理后会在当前对话中跟随进度。中断跟随可随时脱离，之后可凭运行 ID 重新跟随或查询结果。使用 dsh 时，请以 `dsh --profile headless` 启动。若 dsh 使用了非默认的配置目录（通过 `DSH_HOME` 指定），安装或卸载 dsh 插件时需在同一环境中设置相同的 `DSH_HOME`。

**示例：在 OpenCode 中运行问候示例**

1. 将示例仓库恢复到初始状态（第一次运行时已应用过补丁），并在该目录启动 OpenCode：

   ```sh
   cd ~/xg-go-greeting
   git checkout -- greeting.py
   opencode
   ```

2. 在 OpenCode 底部的输入框中粘贴以下命令，按回车发送：

   ```text
   /xg-go Fix greeting.py so greet(name) returns "Hello, NAME!" with one final exclamation mark. Change only greeting.py; check_greeting.py defines the expected behavior. For the verification script verify.sh, run python3 -B check_greeting.py and print PASS on success or FAIL and exit 1 on failure. --param max_iters=1 --param branching=1 --param max_concurrent=1
   ```

3. OpenCode 展示目标、预算和要上传的文件，核对后回复确认。OpenCode 发起运行并返回 `run_id`。

4. 输入 `/xg-go status RUN_ID`（将 RUN_ID 替换为上一步返回的 run_id）查询进度，直到运行状态为 `completed`。

5. 按 Ctrl+C 退出 OpenCode，按[第一次运行](#第一次运行)第 5 步应用补丁并验证，输出 `ok` 即表示运行成功。

卸载插件：`xg-go install --target <名称> --uninstall`。各插件写入的文件见[平台插件与 Skill](usage.md#平台插件与-skill)。

## 升级与卸载

### 升级或重装

先等运行结束，停止入口 Agent 和 xg-server。将新版本的安装包下载到 `~/xg-release` 后执行：

```sh
mkdir ~/xg-upgrade && cd ~/xg-upgrade
tar -xzf ~/xg-release/xg-go-<版本>-<平台>-<架构>.tar.gz
python3 xg-go/install.py --upgrade
```

已安装 xg-server 时，再解包 `xg-server-<版本>-<平台>-<架构>.tar.gz` 并执行 `python3 xg-server/install.py --upgrade`。升级完成后可删除 `~/xg-upgrade`。配置、密钥和运行记录都会保留。不要对同一位置同时运行两次安装或升级。部署了 xg-server 时，升级前还要清查会话，见[部署与运维](deploy.md#清查旧会话和-checkpoint)。

### 卸载

```sh
xg-go reap                                  # 回收已结束运行的沙箱
xg-go list                                  # 确认没有进行中的运行
xg-go install --target opencode --uninstall # 卸载插件；其他插件将 opencode 换成 xiaoo 或 dsh
python3 ~/.local/share/xg-go/uninstall.py --uninstall
```

运行记录保留在 `~/.local/share/xg-go/runs`，不需要时可手动删除。最后从启动文件的 PATH 中删去 xg-go 的目录。部署了 xg-server 或需要逐项核对后端资源时，见[部署与运维](deploy.md#卸载)。

## 常见问题

- **安装时提示无法创建 Python 虚拟环境**：安装系统的 venv 软件包，例如 Debian 和 Ubuntu 的 `python3-venv`，然后重新运行安装命令。
- **读取凭据失败**：检查密钥文件有内容、权限为 `0600`、属于当前用户。
- **E2B 额度不足**：用 `xg-go list` 查看是否有未结束的运行，运行 `xg-go reap` 回收后再试。
- **模型服务连不上或返回 429**：用 `xg-go result RUN_ID` 查看失败原因，核对端点、模型名和密钥；遇到限流时降低并发后重试。主机需要代理时，在启动 xg-go 的环境中设置 `HTTPS_PROXY` 等变量。
- **结果为 `no_candidates`**：本次没有可交付的补丁。查看 `result.limitations` 中的原因，或在 `xg-go view` 中查看失败的节点。
- **先装了 xg-go、后装 OpenCode**：把 `command -v opencode` 输出的路径填入 `config.json` 中 `backends[].e2b.opencode_executable`。
- **端口被占用**：查看器用 `xg-go view --port N` 换端口。OpenCode 提示服务端口被占用时，用 `opencode service set port N` 换一个空闲端口。

已知限制见[使用指南](usage.md#已知限制)。
