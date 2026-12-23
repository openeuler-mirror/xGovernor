# 使用指南

## 发起运行

只在你信任的 Git 仓库里运行任务。Agent 在宿主机运行，委托命令可访问宿主机网络。

发起任务前，可用 `xg-go check` [检查默认解题环境](install.md#配置)。这一步不请求模型。

1. 在仓库根目录打开终端，写清要改什么。

   ```bash
   xg-go run '修复读取空文件时的解析错误，并补一个回归用例'
   ```

2. 记下运行编号。看到下面这行后，终端会自动更新进度。下文用 `RUN_ID` 代表这个编号。

   ```text
   Run <ID> accepted
   ```

`xg-go` 默认在本机的临时工作目录（worktree）里尝试修改。它会带上未提交的改动和未被 Git 忽略的新文件。

Linux 默认启用 [worktree 命令隔离](configuration.md#worktree-命令隔离)。评分脚本可读取工作树和[显式授权的外置输入](#使用外置输入和工具链)。默认看不到宿主机的临时文件、个人工具链或其他候选目录。分支私有的 `/tmp` 和 `/home/xg` 不进快照。命令结束后后台进程会被回收，需要的服务应在同一次命令内启动和使用。

如果终端列出还没检出的路径，先[处理子模块](#处理子模块)。

如果启动或任务加载失败并提示缺少 Python 模块，先核对报错中的解释器路径，再用同一配置执行 `xg-go check`。例如缺少 `_sqlite3` 时，请换用支持 SQLite 的 Python 并重新安装 xg-go。已取得运行 ID 时，可用 `xg-go result RUN_ID` 查看失败原因。

### 选择求解算法

希望各路从同一份代码独立尝试、使用同一份脚本评分时，选 BoN（Best-of-N）。希望根据上一轮结果继续改进时，选 MCTS。用 `xg-go algorithms` 列出已安装的算法。

```bash
xg-go run -a bon --param n=6 --param max_concurrent=3 -- "修复导入失败"
xg-go run -a mcts --preset Low -- "修复导入失败"
```

BoN 默认独立尝试 6 次，同时最多处理 3 个候选。单路失败消耗一次机会，提前得到满分也会继续。相同补丁会在终选时去重。所有实测都得零分时仍会选出一个结果，请查看验证报告再决定是否采用。没有可用实测时，运行失败。

两种算法都默认跟随进度。回放时，BoN 的候选在根节点下并列展示。未指定算法时，使用[部署默认值](configuration.md#算法默认参数)，初次安装为 MCTS。

### 使用外置输入和工具链

在 `config.json` 的 [worktree 配置](configuration.md#worktree-命令隔离)中填写需要只读访问的路径。下面是 `backends` 数组中的一项。按需删减，把路径换成本机实际位置，再运行 `xg-go check`。

```json
{
  "kind": "worktree",
  "driver": "own",
  "worktree": {
    "read_only_paths": ["/opt/patches", "/opt/project-venv", "~/.rustup"]
  }
}
```

在工作树的验证脚本中可以直接读取补丁、运行虚拟环境中的程序。请挂载完整的 venv 根目录，确保其依赖的解释器也可见。安装和升级依赖请在宿主机上完成。

```sh
patch -p1 < /opt/patches/fix.patch
/opt/project-venv/bin/python -m pytest
```

在宿主机执行 `rustup show home` 和 `rustup which cargo`，确认 rustup 根目录及已安装的工具链。把下例中的路径换成实际值，在验证脚本里直接使用工具链的 `bin`。命令的 `HOME` 是分支私有的 `/home/xg`，因此不能用 `~/.rustup` 指代宿主路径。

```sh
export RUSTUP_HOME=/home/lin/.rustup
export PATH="$RUSTUP_HOME/toolchains/stable-aarch64-unknown-linux-gnu/bin:$PATH"
export CARGO_HOME="$HOME/.cargo"
cargo build
```

RPM 数据库可供 `rpm -q` 和 `rpmbuild` 查询依赖。若系统默认使用 `/var/tmp`，把临时文件和构建产物放到分支可写目录。

```sh
rpmbuild --define "_tmppath $TMPDIR" --define "_topdir $HOME/build" -bp package.spec
```

## 实时跟随

### 在终端里看进度

按 Ctrl+C 或关掉终端，任务仍在后台运行。重新打开终端后，凭原编号接着看。重复发起会另开任务。

1. 忘了编号时，列出最近的任务。每行开头是运行编号。

   ```bash
   xg-go list
   ```

2. 把 `RUN_ID` 换成原编号。任务结束后，终端会显示结果或失败原因。

   ```bash
   xg-go status RUN_ID
   ```

启动时加 `--detach`，拿到编号就能继续用终端。查询时加 `--json` 只返回一次当前状态。

用 `xg-go status RUN_ID --after-sequence 0` 从头跟随。中断后，用最后收到的 `next_sequence` 替换 0。

### 在 Agent 对话里看进度

**退出本机 Agent 并断开连接后，它通过插件发起的任务会被取消。** 如果打算中途退出 Agent，请从终端发起任务。

1. [装好插件](install.md#安装平台插件)后，在对话里输入任务。

   ```text
   /xg-go 修复读取空文件时的解析错误，并补一个回归用例
   ```

   也可以用 `/bon` 或 `/mcts` 指定算法。仅 MCTS 需要选择[搜索档次](#搜索档次)。任务开始后，对话里会显示运行编号和进度。

2. 中途停止查看后，在对话里用原编号查当前进度。

   ```text
   /xg-go status RUN_ID
   ```

3. 想看后续更新，可以在对话里这样说。

   ```text
   请继续显示运行 RUN_ID 的实时进度。
   ```

OpenCode 在工具进度区更新搜索树。xiaoO 按页追加事件，支持 MCP 进度通知的版本还能在终端刷新搜索树。运行结束后，可以在原对话中追问改动、验证结果和补丁去向。

## 结果、导出与回放

1. 查看结果。成功时可以看到选中的方案和用时，失败时会显示原因。

   ```bash
   xg-go result RUN_ID
   ```

   任务成功时，结果首行说明补丁有没有写回原仓库。

   ```text
   Finished · Completed · Patch: applied to /home/you/project (uncommitted)
   Finished · Completed · Patch not applied: <原因>. Apply <补丁文件> manually.
   ```

   `Patch: applied` 表示补丁已写回，请勿重复应用。`saved for manual application` 表示补丁已保存待手动应用。

   写回失败时，先处理冲突的文件，再按提示手动应用。

2. 在原仓库核对改动。从本机命令行或 stdio MCP 发起的 worktree 任务，以及已确认写回的 E2B 任务，会在成功后尝试应用选中的补丁，包括涉及的子模块。停止跟随不会阻止写回。发生冲突时保留原有改动，原仓库的 `HEAD` 和暂存区保持不变。

   ```bash
   git status --short
   git diff
   ```

   对照文件列表和差异检查改动。新文件要单独打开检查。

[回放任务](viewer.md)可以逐步查看 Agent 的尝试。想发给同事，先[导出单次运行](viewer.md#把某一次运行分享给别人)。

### 取回单个候选

如果 MCTS 或 BoN 通用任务在评分前结束，可从运行记录中找到 `stage` 为 `pending_score` 的 `node_stage` 事件，复制其中的 `data.node_id`。下面的命令取回节点 `root/c1` 的补丁，供人工检查。

```sh
xg-go export RUN_ID --pending root/c1 --output candidate.json
```

运行必须已进入终态。若进程被强制终止后仍显示运行中，可先用 `xg-go reconcile-usage RUN_ID` 核对中断状态。默认在第一次评分后删除该节点的副本。捕获提交前进程退出、提取失败、补丁为空、超出 `export_max_bytes` 或检测到凭据时，无法取回补丁。

要抽查已评分的落选补丁，请在启动前设置 [`candidate_archive_max_bytes`](configuration.md)，在预览中核对每次运行的留存上限。系统按首次评分顺序扣减额度。单份补丁超出剩余额度时跳过，后续复测不会重新扣减。用量包含最终获选的候选，未评分副本另计。副本随运行记录一起回收。

在 `candidate_retention` 事件中找到 `status` 为 `retained` 的节点。确认运行已结束且另一个节点获选后执行下列命令。

```sh
xg-go export RUN_ID --candidate root/c1 --output reviewed.json
```

两个选项互斥，只写新的私有 JSON 文件。文件含运行和节点编号、评分状态（`unscored` 或 `scored`）、`selected: false`、字节数、SHA-256 和 `patch`。系统复核快照、评分、摘要、敏感内容和当前单份 `export_max_bytes` 限制。文件可能含业务数据，请妥善保管。常规导出只带这些副本的元数据。两种手工导出都不会应用补丁。

### 核对搜索过程

- 按运行内 `sequence` 查看事件。用 `dispatch_index` 串起每次预留、提交和结束或丢弃。实际分支创建从 `node_stage.forking` 开始。
- `candidate_artifact` 使用任务准备后的干净根。查看器按同一运行、基准和完整差异摘要归组，区分最先待评分的节点、最浅深度、送审代表与赢家。空补丁、无法解析的补丁和二进制摘要不计为已核实的产品。交付相对原始输入，`selected_artifact.comparable` 为假时请分别检查两份差异。
- 评分看 `evaluation` 的脚本 SHA-256、评分器版本、候选快照和实测结果。相同版本号可能对应不同脚本。失败的复测见 `evaluation_failed`。终选逐节点依据见 `selection_decision`，实际入围数、修复和回退见 `selection_review`。
- 首次可评分指首个节点进入评分阶段，首次通过要求存在完整补丁且对应快照实测通过。用时从受理算至终态。按 `job_id` 关联 `turn_binding`、`agent.job_started` 和 `agent.job_usage`。总量取 `usage`，请勿累加进度快照。标为不完整时，已观察到的 token 数仅为下界。缺失费用和缓存量无法推算。

### 开发测试用的同题对照

在源码目录执行下列命令。测试部署需使用 worktree、显式开启已评分留存，并使用装好两种算法包的 Python。测试目录需要足够空间容纳两个独立副本，临时目录应位于输入仓库外。

```sh
python3 orchestration/tests/paired/runner.py /path/to/config.json /path/to/repo "修复导入失败" --python /path/to/venv/bin/python --index 0
```

驱动只在副本上运行，使用 MCTS Low（关闭早停和 Challenge）和 BoN 六次采样、三路并发。两臂共用 MCTS 配置中的共同角色设置及送审上限。按 `--index` 奇偶交替首臂。首臂出题并封存初稿，次臂检查题意、输入内容和脚本摘要。两臂都禁用在线修题，从各自干净根启动终选。打印的私有目录中，`pair.json` 保留两次分配和可比性，`initial.json` 含脚本和题意。请妥善保管，勿把封存材料当作独立验收结果。

## 取消与清理

1. 要停止任务，在终端发出取消请求。

   ```bash
   xg-go cancel RUN_ID
   ```

2. 查看 `run.status`。如果还在取消中（`cancelling`），稍后再查。取消成功后状态为 `cancelled`。

   ```bash
   xg-go status RUN_ID --json
   ```

3. 任务结束后，查看同一份输出里的 `run.cleanup`。值为 `complete` 表示清理完成。否则保留运行目录和原配置，重试清理。

   ```bash
   xg-go reap
   ```

   在 `runs` 里按 `run_id` 找到对应记录。若有 `error` 或 `cleanup.remaining` 仍有内容，见[检查本机残留](../platform/sandbox/src/worktree/README.md#known-issues)。

回收后用 `xg-go status RUN_ID --json` 再查清理状态。回收不会改变任务本身的成败。

## 处理子模块

子模块是当前仓库里引用的另一个 Git 仓库。`xg-go` 会一起处理已检出的子模块文件。遇到下面的提示时，列出的子模块还没检出。

```text
Uninitialized submodules:
  path/to/module
```

- **要用这些文件**，直接按回车退出。执行下面的命令，再发起任务。

  ```bash
  git submodule update --init
  ```

- **这次用不到**，输入 `yes` 并按回车，跳过列出的路径。

## 选择 Agent 和搜索范围

用 `--agent opencode` 或 `--agent xiaoo` 选择本次任务的 Agent，也可以和 `--request` 一起用。

在 OpenCode 中，先切换模型和变体，再提交 `/bon <目标>`、`/mcts <目标>` 或 `/xg-go <目标>`。插件会把提交消息实际使用的提供商、模型和可选变体保存到本次运行中。为[角色指定模型](configuration.md#算法默认参数)时，该角色的设置优先。运行中切换模型只影响下次提交。xg-go 在执行机器上按提供商读取凭据，启动请求只携带模型标识。直接使用 CLI 且未指定模型时，仍沿用 OpenCode 的默认模型。

用 `--repo PATH` 指定另一个仓库。

### 搜索档次

使用 MCTS 时，想快点看结果就选 Low，想多试几种改法就选 High，不指定档次时用默认设置。

```bash
xg-go run '修复读取空文件时的解析错误' --preset Low
```

`scheduling_policy` 默认为 `auto`。Low、Medium、High 以及使用固定分叉的 Custom 在多并发且未开启 Challenge 时采用异步调度。用 `--param scheduling_policy=batch` 恢复整批等待。显式指定 `--param scheduling_policy=async` 时，遇到单并发、Challenge、`dynamic` 或 `pre_write` 仍沿用原调度，并提示原因。

异步调度每次预留一组子节点，消耗一次展开预算。空闲槽优先执行排队任务，再选择最浅的可展开节点，同层按 UCT 路径排序。向更深层展开前，给仍在运行的浅层节点各留一次展开机会。High 收到新验证版本后暂停派发，等在途任务结束并完成最新版全树重测，再继续执行原队列。

新安装的 xg-go 为 MCTS 默认开启满分早停，Agent 和 CLI 共用该设置。默认阈值为 3，要求一个 Solver 父节点和它的至少两个直接子节点都得 1.0。初始根节点不计入，父、子、孙各得 1.0 也不满足该条件。用 `--param early_stop_patience=2` 可改为父节点和一个直接子节点满分，设为 1 时单个 Solver 满分即可。用 `--param early_stop=false` 可单次关闭。升级保留原有配置，旧配置可按[算法默认参数](configuration.md#算法默认参数)开启。

批次模式在两批之间检查早停，异步模式在节点完成和 Author 空闲后检查。评分必须来自最新 Oracle，且 Author 没有待合并、待处理的反馈或进行中的更新。Challenge 和版本重测优先。异步早停会清空队列、请求取消其余 Solver 和评分任务，等任务结束和分支释放后，从全树已接纳的合格满分节点中选点。宿主无法取消时等待自然结束，丢弃迟到结果。Author 更新失败后，本次运行不再触发满分早停。

## 用请求文件发起任务

1. 把[示例请求](../orchestration/cli/examples/generic-request.json)保存为 `request.json`。把 `code_source.path` 改成仓库的绝对路径。
2. 在 `goal` 里写要做的事。补充说明写在 `content` 里，没有就保留空字符串。
3. 为新任务设置新的 `start_key`。重试同一个请求时保留原值。

   ```bash
   xg-go run --request request.json
   ```

## 本机工作区上传

需要在 E2B 沙箱运行本机仓库时，用 JSON 请求显式选择 `config.backend: {"selection":"explicit","backend":"e2b"}`。上传前请核对[上传目标、文件清单、排除项和警告](configuration.md#本机工作区上传)。

在插件中同意上传前先看 `workspace.patch`，分清是仅保存补丁还是同时授权成功后向原仓库尝试写回。

本机 CLI 或 stdio MCP 上传 Git 检出根目录时，若预览标明写回，一次确认会同时授权上传，并在成功后尝试写回选中的非空补丁，遇到冲突时不保证成功。

确认只对当时的文件、上传目标和补丁处理方式有效。文件或目标有变化，或者更换了 E2B 密钥、批准密钥，需要重新确认。脚本可以用请求文件取得预览。

```sh
xg-go run --request request.json --json </dev/null
```

收到 `confirmation_required` 后，核对缺少的子模块或上传清单。确认继续时，把返回的 `confirm_token` 填到下面的 `TOKEN` 处，使用同一份请求文件。

```sh
xg-go run --request request.json --confirm TOKEN --json
```

## 平台插件与 Skill

插件把 `xg-go` 的命令和工具加到对话中。Skill 告诉 Agent 何时使用这些工具。安装算法后，[重新注册插件](install.md#安装平台插件)可更新命令和 Skill 中的算法列表。

| Agent | 写入位置 | 工具名示例 |
| --- | --- | --- |
| OpenCode | `~/.config/opencode` 下的 `plugins/xg-go.js`、`commands/xg-go.md`、`skills/xg-go/` | `xg-go_xg_go_command` |
| xiaoO | `~/.config/xiaoo/mcp.json` 的 `mcpServers.xg-go`，Skill 在 `~/.xiaoo/skills/xg-go/` | `mcp__xg-go__xg_go_command` |

## MCP 工具

工具参数、请求示例和确认方式见 [MCP 说明](../orchestration/mcp/README.md#mcp-tools)。

## 已知限制

Agent 达到模型输出额度时记录 `model_output_limit`。失败前收到的文本保存在 `partial_output`。输出额度触顶的候选须有实际产品差异（不含 Author 的评分制品）且通过独立评估，才能参加终选。终选记录会标明入选候选的停止原因。

出题时如果模型输出达到上限，系统仍会检查已经写出的初始验证脚本。脚本通过检查后才能用于评分。

- 看到 `partial` 时，统计的 token 用量不完整，回放和导出记录里也只有这部分用量。
- 模型服务持续限流时，一个分支启动失败就可能让整个任务提前结束。

## 接下来

- 要查看或分享一次运行的记录，见[回放指南](viewer.md)。
- 要调整搜索参数或换个运行环境，见[配置参考](configuration.md)。
