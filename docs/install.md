# 安装 xGovernor

在本机的 Git 仓库里，用 `xg-go` 让编程助手（Agent）给问候语补上一个感叹号。

## 准备

- Linux（x86_64 或 ARM64），已安装 Git。在线安装还需要 `curl`，使用本地发布目录（`--from`）时无需 `curl`。
- 默认本机任务需要 `bubblewrap`（`/usr/bin/bwrap`）、`/usr/bin/python3` 和可用的用户命名空间。请以普通用户运行。
- CPython 3.11–3.14，主次版本与安装包匹配。
- 准备好 OpenCode 或 xiaoO，见[准备入口 Agent](#准备入口-agent)。

### 安装前检查

一键安装脚本在复制或下载软件包前检查系统工具和 Python。直接运行解包后的 `install.py` 也会检查 Python 和启动器所需的工具。预检失败时会列出缺失项和修复建议，不创建安装日志、临时目录或部署文件。修复后重新执行安装命令即可。

按报错中的 Python 路径确认要修复的解释器。安装器用它创建独立环境并离线安装软件包，MCTS 还需要它提供 SQLite 支持。

| 缺失项 | 修复方法 |
| --- | --- |
| `venv`、`ensurepip` | Debian/Ubuntu 可用 `apt install python3-venv`，或安装与解释器版本匹配的包，如 `python3.11-venv`。openEuler/Fedora 请检查 Python 及其配套的 pip 引导包。 |
| `sqlite3`、`zlib` 等标准库模块 | 换用包含相应模块的完整 Python。自行编译 Python 时，先安装开发包（openEuler/Fedora 为 `sqlite-devel zlib-devel`，Debian/Ubuntu 为 `libsqlite3-dev zlib1g-dev`），再重新编译 Python。 |
| `readlink -f --` 或其他系统工具 | 安装支持所需选项的工具（如 GNU coreutils），确认可从当前 `PATH` 找到。 |

## 安装

1. 用 Bash 下载并安装 `xg-go` [v0.1.0](https://atomgit.com/hypothesiser/xg-release/releases/v0.1.0)。

   ```bash
   (
     set -o pipefail
     base=https://atomgit.com/hypothesiser/xg-release/releases/download/v0.1.0
     curl -fsSL --proto '=https' --proto-redir '=https' "$base/install.sh" |
       sh -s -- --base-url "$base"
   )
   ```

2. 从提示列出的 Agent 中选一个已配好模型的。下面的例子中，输入 `opencode` 后按回车。

   ```text
   Which agent should xg-go use by default? [opencode, Enter to skip]
   ```

   如果模型检查失败，先按[配置](#配置)中的说明处理。

3. 检查安装。如果安装器提示要把某个目录加入 `PATH`，先按提示设置。

   ```bash
   xg-go algorithms
   ```

   首次安装后应看到以下输出。

   ```text
   ["bon","mcts"]
   ```

## 第一次运行

`xg-go` 默认在本机另建一个临时工作目录（worktree）。请先运行 `xg-go check`。Linux 默认隔离委托命令的文件系统，Agent 进程仍在宿主机运行，命令可以联网。请只用你信任的代码。

1. 把示例复制到新目录。目录已存在时，换个新名字。

   ```bash
   mkdir ~/xg-go-greeting && cd ~/xg-go-greeting &&
     cp ~/.local/share/xg-go/examples/generic/*.py .
   ```

2. 把两个文件提交到新的 Git 仓库，方便稍后查看改动。

   ```bash
   git init
   git add greeting.py check_greeting.py
   git -c user.name=Example -c user.email=example@example.invalid commit -m 'Add greeting example'
   ```

3. 让 Agent 修改 `greeting.py`。最后一行参数用来减少示例的模型用量。

   ```bash
   xg-go run '只改 greeting.py，让 greet(name) 在问候语末尾加一个感叹号，例如 "Hello, Ada!"。
   在验证脚本里运行 python3 -B check_greeting.py。成功输出 PASS，失败输出 FAIL 并以状态码 1 退出。' \
     --param max_iters=1 --param branching=1 --param max_concurrent=1
   ```

   目标里的第二句话告诉 `xg-go` 怎么判断问候语有没有改对。

   终端先显示运行编号，接着显示进度。记下编号，等命令结束。

   ```text
   Run <ID> accepted
   ```

4. 在示例目录里检查问候语。任务完成后，`xg-go` 会尝试把改动写回这里，不会自动提交。

   ```bash
   python3 -B check_greeting.py && echo ok
   ```

   两条问候语都正确时，会看到这一行。

   ```text
   ok
   ```

### 检查没通过怎么办？

把 `RUN_ID` 换成第 3 步的编号，查看结果。

```bash
xg-go result RUN_ID
```

任务成功时，结果首行说明补丁有没有写回。下面是写回成功和失败时的样子。

```text
Finished · Completed · Patch: applied to /home/you/xg-go-greeting (uncommitted)
Finished · Completed · Patch not applied: <原因>. Apply <补丁文件> manually.
```

如果任务失败，结果里会显示原因。也可以[回放运行](viewer.md)，查看 Agent 做了什么。

## 配置

安装完成和 `xg-go setup` 结束时会检查当前配置对应的本机解题环境。缺少依赖时保留已安装的程序和插件，按提示修复后执行 `xg-go check` 复查。必需项缺失时该命令返回非零，查看器常驻和命令补全问题只提示。

使用默认 worktree 时，检查会按实际挂载规则通过 `bwrap` 运行 `/bin/true`。检查失败时，新的本机任务也会被拒绝。请按提示处理后重新检查。

| 提示 | 处理方法 |
| --- | --- |
| 找不到 `/usr/bin/bwrap` | 安装发行版提供的 `bubblewrap` 软件包。 |
| 用户命名空间受限 | 请管理员核对 `user.max_user_namespaces`、`kernel.unprivileged_userns_clone` 和 AppArmor 的 userns 策略。 |
| 不支持所需选项 | 升级 `bubblewrap`，需支持 `--die-with-parent`、`--share-net` 和 `--remount-ro` 等选项。 |

如果本机无法提供隔离，可在允许上传代码时[配置并选择 E2B](configuration.md#添加-e2b)。仅在接受宿主文件读写风险时才[关闭命令隔离](configuration.md#worktree-命令隔离)。

检查覆盖运行 Python、默认算法、随包算法、Git、默认 Agent 和本机默认后端。会逐项检查算法入口、校验器、模板和默认参数。外部插件只检查入口。同时配置 worktree 和 E2B 时优先检查 worktree。选择 E2B 时只核对本机上传凭据和工具，不连接远端。检查会显示 Git 路径和版本。目前尚未验证最低版本，检查通过不能保证旧版 Git 支持所有快照操作。

安装或配置时选定 Agent 后会单独请求默认模型。连通成功只说明这个模型能回复，各角色指定的提供商凭据仍需在运行时验证。`xg-go check` 只执行本地准入探测，不请求模型。

即使模型检查失败，安装也会完成。先核对服务地址、模型名和密钥。改好后运行下面的命令，重新选择这个 Agent 就能再检查一次。

```bash
xg-go setup
```

### 准备入口 Agent

下面的 npm 命令把程序装到 `~/.local/bin`。请确认这个目录在 `PATH` 中。

#### OpenCode

请使用 OpenCode 2.3.0 或更高版本，并确保安装包中的 `xg-opencode-acp` 与 `xg-go` 位于同一目录且可执行。通过 npm 安装需要 [Node.js 22.19 或更高版本](https://nodejs.org/)。

```bash
npm install --global --prefix "$HOME/.local" @opencode/cli@2.3.0
```

在 OpenCode 里登录模型服务商，选好默认模型。

#### xiaoO

请用 xiaoO v0.2.0 或更高版本。装好 Rust 后，在 xiaoO 源码目录中运行下面的命令，详情见 xiaoO 项目说明。

```bash
cargo install --path apps/endside
```

在 `~/.config/xiaoo/config.toml` 的 `[llm]` 中设置模型。把密钥放在 `api_key_env` 指定的环境变量里。

用 xiaoO 解题时，需使用 [支持 ACP 的 xiaoO](build.md#准备-xiaoo-acp)。

### 安装平台插件

安装器默认会注册 OpenCode 和 xiaoO 插件。要重新注册插件或选择默认 Agent，请运行下面的命令。

```bash
xg-go setup
```

如果已选过默认 Agent，按回车就能保留。

- **xiaoO 提示已有同名服务**。安装器默认检查 `~/.config/xiaoo/config.toml` 中的 `xg-go`，目标文件为 `~/.config/xiaoo/mcp.json`。如果想保留现有服务，可直接停止安装。

  如果改用插件管理，先备份并检查原配置。接着只把旧服务改为未使用的名称，再重试 `xg-go install --target xiaoo`。曾使用 `--config-dir` 时，这两个文件都在该目录下，重试时继续沿用。

- **OpenCode 提示命令文件冲突**。请先按报错路径确认文件归属。如果是安装器生成、你修改过的 `commands/xg-go.md`，请将修改版移出插件目录，再重试 `xg-go install --target opencode`。

  此操作无需原版备份。你的修改会留在移出的文件中，不会自动合并。不要移动或覆盖整份共享配置，也不要手改安装清单。

设置完成后重启 Agent。在对话里输入以下任一条命令，把 `<目标>` 换成你想做的事。

```text
/xg-go <目标>
/mcts <目标>
/bon <目标>
```

- 本机任务通常会直接开始，进度显示在当前对话里。
- 如果中途停止查看，把运行编号发给 Agent，让它继续显示进度或查询结果。

### 从源码安装算法

在仓库根目录用 `python_executable` 指定的解释器安装开发包。以下示例同时安装两种算法。

```bash
python3 -m pip install -e orchestration/sdk -e orchestration/tasks \
  -e orchestration/algorithms/common -e orchestration/algorithms/mcts \
  -e orchestration/algorithms/bon -e orchestration/viewer
```

把 `algorithms_dir` 指向 `orchestration/algorithms` 的绝对路径。只安装一种算法时，在安装命令中省去另一种算法的包，并把已安装的算法设为[默认算法](configuration.md#算法默认参数)。

## 升级与卸载

保留旧记录不保证可读。缺少 `auto_apply` 可能导致查询和列表失败。升级前请先用旧版取回补丁，升级后需重新预览并确认 E2B 上传。

1. 查看正在运行的任务。等它们结束，或[取消任务](usage.md#取消与清理)。

   ```bash
   xg-go list
   ```

2. 回收已结束任务的资源。

   ```bash
   xg-go reap
   ```

3. 退出 Agent。

### 升级或重装

换用新版本的发布地址或安装包，重新执行[安装命令](#安装)。升级会保留配置、凭据和运行记录。

安装脚本会识别已有安装，只升级 `xg-go` 这一个包。也可以在解包后的新版本目录运行 `python3 install.py --upgrade`。

升级失败或中断时，安装器会撤销本次插件注册，恢复升级前的程序、配置和查看器服务状态。模型连通性检查的警告不影响升级。

如果安装器被强制终止，请重新运行安装命令。安装器会先恢复上次未完成的升级。若恢复失败，请保留报错中列出的备份目录，按提示处理未恢复的项目后再重试。

### 卸载

卸载 `xg-go` 时，卸载程序会一并移除默认位置的插件注册。

如果只想移除某个插件，按需执行下面一条命令。注册时指定过 `--config-dir` 的插件，请在卸载程序前用相同的目录参数单独移除。

```bash
xg-go install --target opencode --uninstall
xg-go install --target xiaoo --uninstall
```

要卸载整个 `xg-go`，运行下面的命令。它会删除配置和安装器创建的凭据，保留 `~/.local/share/xg-go/runs` 中的运行记录。

```bash
python3 ~/.local/share/xg-go/uninstall.py --uninstall
```
