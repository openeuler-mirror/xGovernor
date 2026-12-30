# 配置参考

默认配置文件是 `~/.config/xg-go/config.json`。

- 改设置时，见[换 Agent](#换-agent)、[调整搜索档次](#调整搜索档次)或[在 E2B 上运行](#在-e2b-上运行)。
- 查默认值时，见 [xg-go 配置](#xg-go-配置)、[限制与上限](#限制与上限)或 [资源配额与回收](#资源配额与回收)。

## 修改配置

1. 等任务结束后，打开 `config.json`。
2. 按下面的示例添加字段。已有同名字段就只改它的值。
3. 保存文件。

### 配置生效时点

- 在终端里，下次执行命令就会用新设置。
- 用本机插件时，重启 Agent。
- 自己启动的 MCP 服务，重启后才会读到新设置。

临时改用另一份配置时，把 `--config` 放在子命令前。下面的命令列出这份配置下的任务。

```bash
xg-go --config ./config.json list
```

## 换 Agent

想让终端默认用 xiaoO，在 `config.json` 最外层设置 `agent`。

```json
{
  "agent": "xiaoo"
}
```

只想换一次，见[选择 Agent 和搜索范围](usage.md#选择-agent-和搜索范围)。默认模型在 [Agent 自己的配置](install.md#配置)里选。

## 调整搜索档次

MCTS 会尝试多种改法，再比较得分。[档次](#搜索档次和参数)决定试几轮、同时试几种。

1. 在 `config.json` 中把默认档次改为 Medium，最多同时试两种改法。

   ```json
   {
     "algorithm_parameters": {
       "mcts": {
         "preset": "Medium",
         "max_concurrent": 2,
         "early_stop": true,
         "early_stop_patience": 3
       }
     }
   }
   ```

2. 这次要多试几轮，就选 High 档。想继续保持最多两个分支同时运行，用 `--param` 指定上限。

   ```bash
   xg-go run '修复读取空文件时的解析错误' --preset High --param max_concurrent=2
   ```

   看到运行编号后，终端会显示[任务进度](usage.md#实时跟随)。

在对话里使用 MCTS 时，Agent 会先问你选哪一档。如果你已指定档次、给出搜索参数或要求用默认配置，Agent 就按你的选择执行。

## 在 E2B 上运行

安装器只配置了本机工作目录（worktree）。要把任务放到 E2B 的远程沙箱里跑，先添加 E2B，再在[请求文件](#本机工作区上传)里选它。

### 添加 E2B

1. 把 E2B API 密钥单独保存到 `~/.config/xg-go/credentials/e2b.key`。文件里只写密钥。

2. 设置文件权限，记下命令打印的绝对路径。

   ```bash
   chmod 600 ~/.config/xg-go/credentials/e2b.key
   realpath ~/.config/xg-go/credentials/e2b.key
   ```

   你会看到类似的路径。

   ```text
   /home/lin/.config/xg-go/credentials/e2b.key
   ```

3. 在 `config.json` 的 `backends` 数组里追加下面这一项，和前一项用逗号隔开。保留 `file:`，把后面的路径换成上一步的输出。

   ```json
   {
     "kind": "e2b",
     "driver": "own",
     "e2b": {
       "api_url": "https://api.e2b.app",
       "domain": "e2b.app",
       "envd_scheme": "https",
       "credential_ref": "file:/home/lin/.config/xg-go/credentials/e2b.key",
       "timeout_secs": 3600
     }
   }
   ```

### 本机工作区上传

1. 在仓库外新建 `request.json`。把 `path` 换成仓库的绝对路径，把 `goal` 换成你的目标。每个新任务用一个新的 `start_key`。

   ```json
   {
     "start_key": "parse-empty-file-1",
     "goal": "修复读取空文件时的解析错误，并补一个回归用例",
     "content": "",
     "code_source": {
       "kind": "local_repository",
       "path": "/home/lin/project"
     },
     "config": {
       "backend": {
         "selection": "explicit",
         "backend": "e2b"
       }
     }
   }
   ```

2. 在 `request.json` 所在目录查看完整的上传清单。

   ```bash
   xg-go run --request request.json --json </dev/null
   ```

   预览成功后，`status` 会显示下面的值。

   ```text
   confirmation_required
   ```

3. 先看 `workspace.patch` 中的补丁去向，再核对 `workspace.manifest` 里的目标 `target`（服务商和非敏感配置指纹）、文件 `files`、排除项 `excluded` 和警告 `warnings`。

   未提交的改动和未被 Git 忽略的新文件也可能上传。[文件筛选规则](../orchestration/workspace-pack/README.md#rules-and-bounds)不会扫描文件里的密钥，请自己检查。

4. 在本机上传 Git 仓库根目录时，确认上传也会授权在成功后尝试写回补丁。确认后，把 `TOKEN` 换成预览中的 `confirm_token` 原值，运行下面的命令。

   ```bash
   xg-go run --request request.json --confirm TOKEN
   ```

   看到下面这行后，记下编号，方便[接着看进度](usage.md#实时跟随)。

   ```text
   Run <ID> accepted
   ```

如果文件、上传目标、补丁处理方式、E2B 密钥、上传确认密钥或 `start_key` 变了，重新预览并确认。

### 定期回收

用发起任务的账号和配置定期回收过期的 E2B 资源。避开新任务启动的时间。

```bash
xg-go reap
```

在输出的 `runs` 里按 `run_id` 查找任务。如果有 `error` 或 `cleanup.remaining` 仍有内容，保留运行目录和原配置，排除报错后再试。

## xg-go 配置

下表列出 `config.json` 的顶层字段。可对照[安装示例](../orchestration/cli/examples/config.json)查看。

| 字段 | 默认值或要求 |
| --- | --- |
| `runs_dir` | 必填。安装目录下的 `runs`，存放运行记录和补丁。只允许自己访问。 |
| `algorithm` | 默认用 `mcts`。可改为 `bon`、`crosssolve` 或其他已安装的算法名。 |
| `algorithms_dir` | 必填。安装目录下的 `algorithms`，每个算法的入口是 `<算法名>/__main__.py`。 |
| `package_directory` | 注册插件时用。安装器填入包含 `plugins/` 和 `skills/` 的安装目录，省略时为空。 |
| `python_executable` | 安装器写入自带虚拟环境的 Python 路径。省略时用 `python3`。 |
| `agent` | 可填 `opencode` 或 `xiaoo`。命令行 `--agent` 优先于此项。两者都没设时，先在 `PATH` 中查找 OpenCode，找不到再查找 xiaoO。 |
| `prompt_profiles` | 自定义角色和轮次模板，见[自定义提示词](#自定义提示词)。 |
| `algorithm_parameters` | 默认 `{}`。按算法名分组，见[算法默认参数](#算法默认参数)。 |
| `backends` | 默认 `[]`。安装器加入 `worktree`，见[后端](#后端)。 |
| `workspace_approval_key_ref` | 上传确认密钥的 `file:` 绝对路径。安装器自动生成。手动配置时，用当前账号私有的 `0600` 文件保存 32 个随机字节。 |
| `tasks` | 默认 `{}`。见[任务与网络](#任务与网络)。 |
| `lease_ttl_ms` | 任务续租前可以占用资源的时间。默认 30000 毫秒，至少 300 毫秒。 |
| `record_execution` | 默认 `false`。设为 `true` 后，新任务会保存私有执行记录。记录可能包含代码和输出，请勿直接分享。 |
| `candidate_archive_max_bytes` | 默认关闭。设为正整数后，每次运行最多保留这么多字节的已评分候选补丁。启动时披露并确认，受理后改配置不会改变该次运行的额度。未评分副本不占此额度。留存可能包含业务源码，请限制运行目录的访问权限。 |
| `export_max_bytes` | 工作区归档和导出补丁的字节上限。安装示例设为 `16777216`（16 MiB），省略时不限。工作区归档超限时，若过滤后的 `selected.patch` 为空或可解析且不含缺失内容的二进制摘要，则省略 `workspace.tar` 并记入 `limitations`。否则交付失败，保留补丁供检查，不自动写回。超限的补丁列在导出记录的 `omitted` 中。 |
| `limits` | 见[限制与上限](#限制与上限)。 |

相对目录从配置文件所在目录算起。`python_executable` 填 `bin/python3` 时也从这里算起，只填 `python3` 时从 `PATH` 查找。

### 自定义提示词

在 `config.json` 顶层添加以下配置。相对路径以配置文件所在目录为基准。

```json
{
  "prompt_profiles": {
    "strict": {"directory": "strict-prompts", "fallback": "generic"},
    "performance": {"directory": "prompts/performance"}
  }
}
```

在 `strict-prompts/` 中放入下表任意一个或多个 UTF-8 普通文本文件。`fallback` 只能填 `generic`，也可省略。第一层定义角色，第二层描述本轮任务。两层独立覆盖，实际输入按角色模板、空行、本轮内容拼接。缺少第一层文件时使用内置角色模板。缺少第二层文件时调用原有 generic 方法。提供第二层文件后，对应轮次只使用新内容，不追加原来的指令。

| 角色 | 第一层 | 第二层 | 第二层额外变量 |
| --- | --- | --- | --- |
| Solver 首轮 | `prompt_solver_init.txt` | `turn_solver_init.txt` | 无 |
| Solver 后续 | `prompt_solver_step.txt` | `turn_solver_step.txt` | `{{feedback}}` 必填，可用 `{{score}}`、`{{parent_solution}}`、`{{query}}`、`{{reflection}}` |
| Author 首轮 | `prompt_author_init.txt` | `turn_author_init.txt` | `{{oracle_path}}` |
| Author 后续 | `prompt_author_step.txt` | `turn_author_step.txt` | `{{findings}}` 必填，可用 `{{oracle_path}}` |
| 最终选择 | `prompt_submission_selector.txt` | 框架提供候选差异 | 无 |

两层都支持 `{{goal}}`、`{{content}}`、`{{repo_path}}`。第一层 Solver 后续模板仍支持 `{{score}}`、`{{feedback}}`、`{{parent_solution}}`，建议将动态反馈集中在第二层。变量值只替换一次，不执行表达式。替换模板不会改变工具权限、评分方式、验证脚本路径、候选选择输出格式或交付规则。

例如只创建 `strict-prompts/turn_solver_step.txt`：

```text
目标：{{goal}}
上轮得分：{{score}}
验证输出：{{feedback}}
请根据反馈补充测试，仅修改 tests/ 下的文件。
```

```bash
xg-go run "补充解析器边界测试" --repo . --prompt-profile strict
```

未指定 Profile 时沿用 generic。MCTS 和 BoN 都可以选择 Profile。CrossSolve 使用内置提示词，不接受 `--prompt-profile`。名称为 1 至 128 个字符，不含空白和控制字符。Profile 只改变提示词，和 MCTS 搜索档次 `--preset Custom` 相互独立。MCP 结构化请求使用 `"prompt_profile": "strict"`，也可在请求文件的 `config.algorithm.parameters.prompt_profile` 中指定名称。只选一种方式，不能内联模板。

单文件最多 64 KiB，所有模板合计最多 256 KiB。请求和确认回执只记录名称、覆盖列表和 SHA-256 摘要。确认前修改模板需要重新确认。启动时将正文冻结到运行私有文件 `prompt-profile.json`，后续修改只影响新任务。最终提示词会发送给模型，请勿写入密钥。选择器的 `SELECTED: candidate_XX` 输出要求由框架追加。

### 算法默认参数

单次指定的算法优先，其次是配置文件顶层的 `algorithm`，省略时用 `mcts`。只读取所选算法的参数。选择未安装的算法会报错。命令行和请求文件同时指定算法时，名称必须一致。

要把默认算法换成 BoN，在 `config.json` 中合并以下字段。原来的 `algorithm_parameters.mcts` 可以保留。

```json
{
  "algorithm": "bon",
  "algorithm_parameters": {
    "bon": {"n": 6, "max_concurrent": 3}
  }
}
```

`n` 是从干净根目录独立求解的次数，默认 6，最少 1。`max_concurrent` 是单次运行的在途候选上限，默认 3，须为正整数，同时最多处理 `n` 个。等待评分和释放分支也占用名额。出题单独进行。BoN 不接受档次、早停和树搜索策略参数。

BoN 的 `roles` 只允许设置 `author-init`、`solver-init` 和 `submission-selector`。可以复用包含后续轮次模板的完整 Profile，只有实际调用的角色会用到模板。每次运行单独指定 `prompt_profile`，不能放进部署默认参数。

同一项设置，本次命令或请求文件优先，其次是配置文件，最后才用内置值。在同一处既选了档次又指定了单项参数时，以单项参数为准。

新安装的 xg-go 为 MCTS 默认开启满分早停。[默认阈值 3](usage.md#搜索档次) 要求一个 Solver 父节点和至少两个直接子节点在最新 Oracle 下都得 1.0。四个档次都继承此设置。升级保留原配置，缺少 `early_stop` 时仍关闭早停。要开启，在 `algorithm_parameters.mcts` 中加入[示例](#调整搜索档次)里的 `early_stop` 和 `early_stop_patience`，并按[配置生效时点](#配置生效时点)重启使用该配置的助手或 MCP 服务。

要给某个角色指定模型，在 `algorithm_parameters.mcts.roles` 下填写角色名。例如，以下配置只指定求解者第一轮使用的模型。把示例值换成 Agent 提供的选项。无需指定推理档时，删掉 `reasoning`。

```json
{
  "solver-init": {
    "model": "model-id",
    "reasoning": "high"
  }
}
```

MCTS 可配置的角色有 `author-init`、`author-step`、`solver-init`、`solver-step`、`submission-selector`、`memory-merge` 和 `fork-judge`。选项不受支持时，该角色的回合会报错。角色配置优先。未单独配置的角色沿用同一助手发起任务时的消息模型和变体，包括从快照恢复后的回合。没有适用的消息选择时，使用助手默认设置。配置会随运行记录保存，请勿填写密钥。

#### CrossSolve

单次运行用 `xg-go run -a crosssolve -- "修复导入失败"`。若要设为默认算法，将以下字段合并到 `config.json`，其他算法的参数可以保留。

```json
{
  "algorithm": "crosssolve",
  "algorithm_parameters": {
    "crosssolve": {
      "max_concurrent": 3,
      "fork_policy": "fixed",
      "early_stop": "both"
    }
  }
}
```

- `max_concurrent` 限制求解、恢复快照和交叉验证共用的并发数。默认值为 3。
- `fork_policy=pre_write` 可复用首次写入前的阅读历史，最多多用一个 Agent 回合。默认的 `fixed` 让首轮三个节点各自开始。
- `early_stop` 是字符串。默认 `both` 可在首轮没有明确修复目标或完整矩阵同分时停止。设为 `all_pass` 或 `all_equal` 只启用相应的严格条件。设为 `off` 关闭首轮早停，仍需要有效测试才能继续评分。
- `max_matrix_runs` 可选，最小值 9，包含重试。若下一轮预算不足，返回最近一次完整排名。
- 角色覆盖仅支持 `solver-init` 和 `solver-step`。CrossSolve 不接受 `--preset`。

详见[加权评分与早停规则](../orchestration/algorithms/crosssolve/README.md)和[参数定义](../orchestration/algorithms/crosssolve/resources/run-config-v1.schema.json)。

#### 产物路径

MCTS、BoN 和 CrossSolve 共用 `task.artifact_policy`。默认无需配置。要排除任务生成的临时目录，同时保留仓库忽略的交付文件，可在请求文件的 `algorithm_parameters` 或配置文件的 `algorithm_parameters.mcts`、`algorithm_parameters.bon` 或 `algorithm_parameters.crosssolve` 中设置以下字段。

```json
{
  "task": {
    "mode": "generic",
    "artifact_policy": {
      "ignore_new_paths": ["temporary/", "dist/"],
      "include_new_paths": ["dist/release/"]
    }
  }
}
```

两个列表都可省略。路径相对于仓库根目录，按文件名或目录及其子路径匹配，不展开通配符。配置只作用于新增文件。显式包含优先于任务忽略、仓库忽略和默认缓存规则，不能放行平台、任务私有路径或新增的敏感文件。`include_new_paths` 不得与 [Worktree 预装依赖](#worktree-预装依赖)的目录重叠。

任务启动时冻结仓库各级 `.gitignore`，包括输入中尚未跟踪的规则文件，按 Git 语义处理 `!`。子模块和嵌套仓库使用各自的规则。候选修改的 `.gitignore` 可以交付，其规则留到下次运行生效。导入和交付均不读取个人全局忽略配置。原仓库的 `.git/info/exclude` 只参与输入导入。已有产品文件的修改、删除及权限和类型变化会保留。`build/`、`dist/` 和 `target/` 默认按普通目录处理。新增的 `.hypothesis/`、`venv/`、`__pycache__/` 等运行缓存默认排除，普通文件 `fixtures/.hypothesis` 仍可交付。

#### 搜索档次和参数

`algorithm_parameters.mcts.preset` 和 `--preset` 都忽略大小写。选 Custom 或在终端省略档次时沿用配置文件的设置。

| 档次 | 每批分支 `branching` | 迭代次数 `max_iters` | 并发上限 `max_concurrent` | `fork_policy` | `search_policy` |
| --- | ---: | ---: | ---: | --- | --- |
| 未配置 | 3 | 3 | 3 | `fixed` | `default` |
| Low | 2 | 2 | 3 | `fixed` | `default` |
| Medium | 3 | 3 | 4 | `fixed` | `default` |
| High | 3 | 5 | 4 | `fixed` | `versioned` |

前三个数值都要填正整数。各档都设 `challenge=false`、`challenge_mode=any_pass`。完整取值见 [MCTS 参数](../orchestration/algorithms/mcts/resources/run-config-v1.schema.json)。

**按参数调整搜索策略**

- `search_policy=versioned` 会在评分脚本更新后重测所有方案，再决定接下来试哪个分支。`default` 不做全局重测。
- `fork_policy=fixed` 每批建 `branching` 个分支。`dynamic` 根据进度增加分支。运行环境不提供 `job_progress` 时改用 `fixed`。
- `fork_policy=pre_write` 让第一层分支共用已读的内容。求解者首次请求写文件时，宿主拒绝写入。回合结束后，各分支从同一份快照继续。允许执行命令时，命令仍可写文件。
- `challenge=true` 只适用于 `fixed` 和 `pre_write`。整批分支都得满分时，会要求更新评分脚本并重测。`challenge_mode=any_pass` 表示一个方案满分就通过，`all_pass` 要求全部满分。

### 后端

后端决定任务在哪里运行。`backends` 每种只填一项，`driver` 填 `own`。本机 Git 仓库优先用已配置的 worktree。选中的环境不满足要求时会报错。

| `kind` | 同一项里还要填什么 | 使用条件 |
| --- | --- | --- |
| `worktree` | 可选 `worktree.isolation`、`worktree.read_only_paths`、`worktree.environment_paths` | Linux 默认 `bwrap`，macOS 仅支持 `none`。共享网络，拒绝离线或强于 `workspace` 的隔离要求。 |
| `e2b` | `e2b` 对象，见[示例](#添加-e2b)和[字段表](#e2b-配置) | 只有 E2B 支持[上传本机仓库](#本机工作区上传)，使用 `base` 模板。 |
| `docker` | `docker.image` 填本机已有的镜像，`docker.socket` 默认 `/var/run/docker.sock` | 支持 `--task generic` 任务引用，不支持上传本机仓库。 |

升级前，若配置中有 `e2b.opencode_executable` 或 `docker.opencode_executable`，请删除这些字段，否则配置校验会失败。

#### Worktree 命令隔离

Linux 上省略 `worktree` 或 `isolation` 时，默认值为 `bwrap`。在 `config.json` 的 `backends` 数组中，对应的完整条目如下。

```json
{
  "kind": "worktree",
  "driver": "own",
  "worktree": {
    "isolation": "bwrap",
    "read_only_paths": []
  }
}
```

执行 `xg-go check` 可[检查本机环境](install.md#配置)。隔离不可用时，新任务会报错，系统不会自动关闭隔离或改用其他后端。运行目录的 `state.json` 记录受理时的 `worktree_isolation` 和 `worktree_read_only_paths`。后台进程启动时会核对模式和规范化后的路径列表。若路径消失、符号链接改指其他位置或策略改变，请检查配置并重新提交。清理和用量恢复不要求这些输入仍然存在。

`read_only_paths` 默认为空数组。仅在 `bwrap` 模式下可添加外置文件或目录。每条命令都能读取这些内容，目录授权包括其子目录。请只提供必要的输入，检查目录中有无密钥、令牌等敏感数据。运行锁定的是路径，宿主机对文件内容的更新仍会生效。

- 使用已有的绝对路径或 `~/` 开头的路径。`~` 按启动用户的宿主主目录展开。符号链接会解析到实际位置，命令内请使用解析后的绝对路径。相对路径、断链和循环链接会报错。
- 不允许挂载 `/`、整个宿主主目录，或与 `runs_dir`（含所有候选工作树和临时目录）、xGovernor 数据目录、配置文件所在目录或凭据目录重叠的路径。重叠包括目录本身、上级目录和子路径。请将外置输入放在这些目录以外。
- 请勿重复列出同一路径、同时列出目录及其子路径，或覆盖系统挂载和 `/home/xg`。可以单独授权 `/tmp` 下的文件或目录。其他宿主临时文件仍不可见。

见[使用外置输入和工具链](usage.md#使用外置输入和工具链)。

**关闭隔离会允许命令以你的权限读写和删除工作树外的宿主文件。** 只在完全信任代码且能接受该风险时，将上例的 `"bwrap"` 改为 `"none"`，并保持 `read_only_paths` 为空。macOS 默认且仅支持 `none`。

使用 `none` 时，命令行会在受理任务时向标准错误输出告警。`--json` 的标准输出仍是 JSON。stdio MCP 在文本和 `structuredContent.result.warning` 中返回告警，OpenCode 和 xiaoO 插件沿用该结果。

#### Worktree 预装依赖

本机仓库已安装的 Node.js 依赖可以直接带进工作树。`worktree.environment_paths` 默认为 `[]`，不复制被 Git 忽略的依赖。要启用它，在 `config.json` 的 `backends` 中修改 Worktree 条目。下面的示例同时选中前后端依赖。

```json
{
  "kind": "worktree",
  "driver": "own",
  "worktree": {
    "environment_paths": ["backend/node_modules", "frontend/node_modules"]
  }
}
```

只列出仓库根目录下已存在、被 Git 忽略且不含跟踪文件的目录。使用相对路径，不能包含 `..`、通配符，也不能重复或互相包含。任务受理时锁定列表，记录在 `state.json` 的 `worktree_environment_paths` 中。运行请求、Agent 和算法插件都不能更改它。

依赖目录里的相对符号链接可以指向其他已选目录，也可以指向随源码快照保存的仓库内文件或目录。使用 pnpm 工作区时，请同时列出根目录和各子包用到的 `node_modules`。相对链接不能越出仓库、经过 `.git`、成环或指向不存在的目标。

仅在 Linux `bwrap` 模式下，依赖中的绝对软链可以指向只读挂载的 `/usr` 或 `read_only_paths` 内的普通可执行文件，例如 `/usr/bin/python3`。只保留链接，不复制宿主文件。路径必须规范，不能经过敏感目录或软链目录。可执行文件本身可以通过相对链接指向同目录的另一个文件。

后台进程准备工作树时才复制依赖。只选择可信目录，事先移除凭据和私钥。检测到敏感文件或越界链接会报错。每个分支使用独立副本，续跑保留该分支的修改，独立评分使用初始副本。这些目录及其改动均不进入补丁或 `workspace.tar`。

依赖可以包含 `credentials/` 代码目录、无凭据的 `.env.example`、`.env.sample`、`.env.template` 和通过格式检查的 X.509 证书。所有文件仍会扫描私钥和凭据。错误中的 `root` 和 `relative` 分别表示依赖根和根内路径。带 `#` 的分段是原名称 SHA-256 的前 12 位十六进制字符。

独立评分使用初始依赖。如果候选删除或重命名了源码包，或将源码目录替换为普通文件，评分工作树会跳过因此失效的初始链接。即使为了恢复子包依赖而重新创建了父目录，指向已删除源码包的链接也会跳过。跳过时会发出脱敏的 `tracing` 警告，默认 worker 不将其写入运行日志。保存快照和正常续跑仍要求链接有效。

Python `.venv` 中的脚本常在首行写死解释器的绝对路径，建议使用[外置只读工具链](usage.md#使用外置输入和工具链)。构建缓存换路径后也可能失效。

#### Docker generic 任务

显式选择 Docker 或自动选中 Docker 时，`generic` 任务默认要求容器隔离（`container`，与宿主机共享内核）。若请求显式要求 `sandbox`，则拒绝受理，不降低隔离等级。

Docker 使用宿主机配置的 `backends[].docker.image`，任务中的 `tasks.generic.image` 不会覆盖它。任务配置仍提供工作目录、网络策略、仓库地址和完整提交号。镜像需提供 Python 3.11+ 和 Git，工作目录需包含 Git 仓库。离线运行时，仓库中必须已有目标提交。

#### Docker 工具用户和资源限额

在 `config.json` 的 `backends` 数组中配置 Docker。以下是一项后端配置，镜像名需换成本机实际使用的名称。

```json
{
  "kind": "docker",
  "driver": "own",
  "docker": {
    "image": "your-image:latest",
    "tool_user": "1000:1000",
    "cpus": 4,
    "memory_mb": 8192,
    "pids": 1024,
    "max_containers": 8,
    "disk_bytes": 21474836480,
    "snapshot_max_count": 64,
    "snapshot_max_bytes": 53687091200
  }
}
```

工具用户和下表字段均可省略。每个字段优先使用 JSON 中的值，省略或填 `null` 时读取同名大写环境变量（加前缀 `XGOVERNOR_DOCKER_`），两处都没设置时使用默认值。例如文件只设置 `cpus`，仍可通过 `XGOVERNOR_DOCKER_MEMORY_MB` 设置内存。合并后统一校验，非法值会报错。数值请使用 JSON 正整数。

| 字段 | 用途 | 默认值 |
| --- | --- | --- |
| `cpus`、`memory_mb`、`pids` | 单容器 CPU 核数、内存（MB）、进程数 | 1、1024、128 |
| `max_containers` | 最大容器数量 | 2 |
| `disk_bytes`、`reserve_bytes` | 可写层限额、磁盘预留空间（字节） | 2 GiB、5 GiB |
| `monitor_ms` | 资源监控间隔（毫秒） | 5000 |
| `resource_ttl_secs`、`snapshot_ttl_secs` | 资源、快照存活时间（秒） | 各 86400 |
| `snapshot_max_count`、`snapshot_max_bytes` | 快照数量和容量上限（字节） | 16、8 GiB |
| `snapshot_timeout_ms` | 快照超时（毫秒） | 未设置 |
| `timeout_ms`、`max_timeout_ms` | 默认和最大命令超时（毫秒），前者不能超过后者 | 未设置 |
| `tool_file_bytes`、`output_bytes`、`search_entries` | 工具文件字节数、命令输出字节数、搜索条数上限 | 未设置 |

xg-go 仍会启用快照。`export_max_bytes` 是独立的顶层交付限制，不属于 Docker 资源配置。

通过 `tool_user` 或环境变量 `XGOVERNOR_DOCKER_TOOL_USER` 设置工具用户。默认值为 `10001:10001`。UID 和 GID 分别使用 1 至 10 位 ASCII 十进制数字，范围为 1 至 2147483647。建议使用与镜像中源码属主匹配的非特权用户，例如 `1000:1000`。初始化仍会遍历工作区，但只修改属主或属组不匹配的条目。

配置文件和环境变量均不允许 UID 或 GID 为 0。容器初始化由 Docker Provider 单独管理。

恢复快照时，工具用户必须与快照镜像记录的用户一致。若配置已更改，请恢复原配置后重试，或使用新配置重新创建快照。

### 任务与网络

MCTS、BoN 和 CrossSolve 只接受 `generic` 任务，默认允许联网。

**修改 tasks.generic 的默认网络策略**

要修改默认网络策略，需同时提供任务镜像和工作目录。

| 字段 | 默认值或要求 |
| --- | --- |
| `image`、`working_directory` | 必填。Docker 使用后端镜像，其他后端的任务镜像名中的 `{reference}` 代表任务实例，工作目录指运行环境里的路径。 |
| `default_network_policy` | 默认 `allow_internet`，可设为 `offline`。请求里的 `config.network_policy` 优先。 |
| `instances` | 默认 `{}`。按实例名填写 `repository` 和 `commit`。 |

### 限制与上限

下表字段都写在 `limits` 里。除表中另有说明外，省略时不限，填写时用正整数。`_s` 表示秒，`_ms` 表示毫秒，`_bytes` 表示字节，`_chars` 表示字符。

| 字段 | 限制什么 |
| --- | --- |
| `goal_max_bytes`、`context_max_bytes` | 任务目标、补充说明的大小。 |
| `model_request_timeout_s` | xiaoO 处理任务时，每次非流式模型请求的时限。 |
| `command_timeout_s` | 沙箱命令的时限，包括通过终端运行的搜索。直接读写文件沿用各自的设置。 |
| `tool_idle_timeout_s` | ACP 工具执行中允许连续无进展的秒数。可观察的终端各自计时。 |
| `model_idle_timeout_s` | 已观察到模型生成后，允许连续没有有效增量的秒数。 |
| `git_clone_timeout_ms` | Git 克隆的时限。 |
| `permission_timeout_ms` | 等待工具权限决定的时限。 |
| `host_operation_timeout_ms` | 单次宿主操作的时限，Agent 回合和执行命令除外。 |
| `evaluation_timeout_s` | 每次执行 `generic` 评分脚本的时限，默认不限。宿主报告超时时记录 `evaluation_failed` 和错误码 `deadline_exceeded`，本次不计分。CrossSolve 对该格最多重试一次。 |
| `task_operation_timeout_ms` | 任务读写文件和执行命令的时限。 |
| `transient_retries` | 设为 `0` 只尝试一次。省略时使用 `XGOVERNOR_TRANSIENT_RETRIES`，默认重试 3 次。 |
| `recording_max_bytes` | 单次任务的私有执行记录大小。 |
| `candidate_file_max_bytes`、`candidate_file_max_chars` | 每个候选文件的大小和字数。跳过二进制和无法解码的文件。 |
| `candidate_max_chars`、`selection_max_chars`、`selection_model_timeout_ms` | 单个方案的材料长度、最终选择时的材料总长度、模型调用时限。 |
| `e2b_bootstrap` | 初始化文件的条目数 `max_entries`、单文件大小 `max_file_bytes`、总大小 `max_total_bytes`。 |

两项空闲时限默认均不限。例如在配置文件中只设置 `{"limits":{"tool_idle_timeout_s":120}}`，模型生成就没有空闲时限。

- 模型从首个非空回复或推理增量开始计时。等待首个增量、执行工具、等待权限和清理期间不计算模型空闲时间。
- 工具报告 `in_progress` 后独立计时。缺少状态的更新不能启动计时。文本、文件差异或结构化输出发生变化时只刷新对应工具的计时。重复状态、相同输出和文本重新分块不续时。等待权限只暂停发起请求的工具，其他工具和已登记的文件操作继续独立计时。
- worktree 和 E2B 终端各自计时，标准输出或错误输出新增字节会刷新计时。只有通过 ACP 终端引用或显式工具调用 ID 关联的外层工具，才会在终端启动计时后沿用该终端的计时。终端尚未报告启动或输出时，外层工具继续独立计时。Docker 不提供执行中的终端输出，无法判定单条命令是否空闲。长时间静默的编译可放宽或省略工具空闲时限。要限制持续输出的命令，请另设 `command_timeout_s`。

终端超时只停止对应命令。确认停止并收到退出状态后，Agent 可在本回合继续。模型或外层工具超时，或终端停止无法确认时，宿主会取消当前回合并报告作业失败。

#### 工作区限制

下表字段写在 `limits.workspace` 里，省略时不限。

| 字段 | 限制什么 |
| --- | --- |
| `file_max_bytes`、`content_max_bytes`、`archive_max_bytes`、`max_files` | 上传时单文件大小、内容总大小、归档大小和文件数。 |
| `git_index_max_bytes`、`git_auxiliary_file_max_bytes`、`git_metadata_max_bytes` | Git 索引、单个辅助文件和元数据总大小。 |
| `git_max_entries`、`git_max_depth` | Git 条目数和目录深度。 |
| `diff_max_bytes`、`diff_max_files` | 产品差异的变更字节数和单侧产品清单文件数。 |

## E2B 配置

在 `config.json` 的 `backends` 中添加 [E2B 后端](#添加-e2b)。以下字段写入 `e2b` 对象，前五项必填。

| 字段 | 用途 |
| --- | --- |
| `api_url` | E2B API 地址。 |
| `domain` | 访问沙箱的域名。 |
| `envd_scheme` | 访问沙箱的协议。 |
| `credential_ref` | 密钥引用，填 `file:/绝对路径` 或 `env:变量名`。密钥文件归运行账号所有，权限为 `0600` 或 `0400`。 |
| `timeout_secs` | 沙箱租期，填正整数秒。 |
| `image_templates` | 任务镜像名到模板 ID 的映射，默认 `{}`。 |

## 资源配额与回收

同一部署的运行和[回收命令](#定期回收)要使用相同的数据目录与并发上限。调整上限前，先释放该环境的实例和预留名额。

| 环境变量 | 默认值与作用 |
| --- | --- |
| `XGOVERNOR_DATA_DIR` | 存放共享配额账本 `xgovernor.db` 的目录，默认 `~/.xgovernor`。 |
| `XG_GO_WORKSPACE_ROOTS` | 限定上传来源目录，多个绝对路径用冒号分隔。未设置时使用本次指定的仓库。 |
| `XGOVERNOR_E2B_MAX_SANDBOXES_GLOBAL` | E2B 沙箱并发上限，默认 1024，填正整数。 |
| `XGOVERNOR_E2B_ACTIVITY_REFRESH_SECS` | 活跃沙箱两次续租的最短间隔，默认 60 秒。 |
| `XGOVERNOR_E2B_CREATE_TIMEOUT_MS`、`XGOVERNOR_E2B_SNAPSHOT_TIMEOUT_MS` | 创建或加载沙箱、创建快照的请求时限。单位为毫秒，省略或填 `0` 表示不限。 |
| `XGOVERNOR_E2B_BOOTSTRAP_MAX_ENTRIES`、`XGOVERNOR_E2B_BOOTSTRAP_MAX_FILE_BYTES`、`XGOVERNOR_E2B_BOOTSTRAP_MAX_TOTAL_BYTES` | 初始化文件的条目数、单文件大小和总大小，默认不限。 |

## Agent 限制

以下环境变量控制工具输出。填正整数，默认不限。

| 环境变量 | 用途 |
| --- | --- |
| `XGOVERNOR_AGENT_TOOL_OUTPUT_BYTES` | 工具输出字节数。 |
| `XGOVERNOR_AGENT_READ_LINES` | 每页读取的文件行数。 |
| `XGOVERNOR_AGENT_SEARCH_ENTRIES` | 每页列出的目录项或搜索结果数。 |
| `XGOVERNOR_AGENT_TERMINAL_OUTPUT_BYTES` | 终端输出字节数，与工具输出上限取较小值。 |
