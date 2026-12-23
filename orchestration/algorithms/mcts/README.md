# MCTS 算法

Python 3.11+ 软件包 `xgovernor-mcts`。搜索调度位于 `engine/`，共享记忆位于 `memory/`，算法生命周期装配位于 `bridge/`，离线驱动位于 `benchmarks/`。

请在仓库根目录运行以下命令：

```sh
python3 -m pip install ./orchestration/sdk ./orchestration/tasks \
    ./orchestration/algorithms/common ./orchestration/algorithms/mcts
python3 -m unittest discover -s orchestration/algorithms/common/tests -v
python3 -m unittest discover -s orchestration/algorithms/mcts/tests -v
```

开发时将 `algorithms_dir` 设为仓库中 `orchestration/algorithms` 的绝对路径，用 `python_executable` 指定的解释器在同一环境安装上述四个包。`xgovernor-algorithm-common` 提供执行、评分和终选逻辑，导入名为 `xgovernor_algorithm_common`。通用任务的角色模板在 [common/roles/tasks/generic](../common/roles/tasks/generic/)，记忆合并和分叉裁判模板在 [MCTS 的 roles 目录](roles/)。

宿主为每次托管运行准备快照，使用 `python -u <algorithms_dir>/mcts/__main__.py` 启动求解，通过 stdio 提供模型与工作区操作。`python -I -B -m xgovernor_mcts.bridge.managed` 仅从 stdin 读取 JSON 并校验参数。两条入口都使用已安装的包，无需设置 PYTHONPATH。

独立驱动使用 `python -m xgovernor_mcts.engine.main --mode generic --task-id <id> --goal <goal>`，仍需连接实现宿主协议的 stdio 客户端。

配置时使用 `config.algorithm.namespace: "mcts"`、`version: "1"`、`schema: "urn:xgovernor:mcts:run-config:1"`，参数示例如下：

```json
{
  "max_iters": 1,
  "branching": 1,
  "max_concurrent": 1,
  "task": {"mode": "generic", "arguments": {"task_id": "repair"}}
}
```

参数 schema 见 [run-config-v1.schema.json](resources/run-config-v1.schema.json)。任务参数会传递给任务加载器；通用任务直接使用本次运行的目标描述。

## MCTS 运行参数

`xg-go` 入口接受 `--preset Low|Medium|High|Custom`（不区分大小写）或启动请求中的 `algorithm_parameters.preset`，并在将任务交给 MCTS 前展开对应档次。`Custom` 使用当前生效的 `xg-go` 配置。各档次说明见[搜索档次表](../../../docs/usage.md)。

搜索行为由运行参数控制；权威 schema 为 [run-config-v1.schema.json](resources/run-config-v1.schema.json)，不接受未定义字段。除 `task` 对象外，与搜索相关的参数如下：

| 参数 | 类型 / 默认值 | 取值范围 | 说明 |
| --- | --- | --- | --- |
| `max_iters` | int，必填 | `>= 1` | 搜索迭代上限。当 `expansion_count` 达到 `max_iters + 1` 时停止扩展。 |
| `branching` | int，必填 | `>= 1` | 每批扩展生成的子节点数量。 |
| `max_concurrent` | int，默认 `3` | `>= 1` | 同时运行的求解者（Solver）作业数上限。 |
| `selection_max_candidates` | int，默认不限 | `>= 1` | 最高分候选按遍历顺序去重后，最多送审的份数。超过上限的候选会写入终选说明。 |
| `scheduling_policy` | string，默认 `auto` | `auto`、`async`、`batch` | 兼容时对固定宽度扩展启用流水线调度，或使用 `batch` 强制采用原有批处理调度器。 |
| `search_policy` | string，默认 `default` | `default`、`versioned` | `versioned` 在每次出题者（Author）/ Oracle 修订后用最新 Oracle 重评整棵树并重建 UCT；`default` 保持原有的逐节点评测，不全局重建。 |
| `fork_policy` | string，默认 `fixed` | `fixed`、`dynamic`、`pre_write` | `fixed` 每批调度 `branching` 个兄弟节点；`dynamic` 由分叉评审决定是否继续探索，宿主不支持 `job_progress` 时回退为 `fixed`；`pre_write` 让首批兄弟节点共享求解者的阅读历史。 |
| `challenge` | bool，默认 `false` | `true`、`false` | 当一整批 `branching` 个叶子节点均得 1.0 时，强制触发出题者修订并重评整棵树。 |
| `challenge_mode` | string，默认 `any_pass` | `any_pass`、`all_pass` | 挑战修订后，`any_pass` 只要任一重评节点得 1.0 即通过；`all_pass` 要求所有候选节点均得 1.0。 |
| `early_stop` | boolean，新安装 xg-go 默认 `true`，省略时为 `false` | `true`、`false` | 达到满分早停阈值且出题者空闲时停止搜索。 |
| `early_stop_patience` | integer，默认 `3` | `>= 1` | 阈值为 N 时，要求一个满分求解者节点及其至少 N − 1 个直接子节点均得 1.0。 |

### 调度与早停

在 Low、Medium、High 和 Custom 运行中，当存在多个求解者并发槽位且采用固定分叉时，`auto` 和 `async` 会启用流水线调度。单并发、Challenge、`dynamic` 和 `pre_write` 分叉保持原有调度器。显式指定 `async` 但无法启用时，会报告回退原因。使用 `--param scheduling_policy=batch` 可等待同批兄弟节点全部完成后再扩展下一个父节点。

每次预留会消耗一次扩展配额，并按 FIFO 顺序将全部兄弟节点入队。当槽位空出时，已完成的节点可在其他兄弟节点仍在运行期间继续扩展。调度器优先选择更浅层的候选节点，其次按 UCT 路径顺序，最后按节点 ID 打破平局。在向更深层扩展前，会为每个较浅层的在途节点保留一次扩展机会。当 `versioned` 模式下发布新 Oracle 时，调度器会暂停派发、排空在途作业并重评整棵树，然后再恢复预留队列。

在流水线模式下，`batch_id` 和 `round` 表示可以重叠的逻辑扩展组。`scheduler` 扩展事件会记录预留、派发、等待原因、队列与槽位数量、早停和清理情况。可通过对比 `parent_choice`、`scheduler` 和 `node_stage`（forking）时间戳分析派发延迟。

新安装的 `xg-go` 在所有档次下默认为 Agent 和 CLI 运行开启早停，升级则保留原有配置。传入 `--param early_stop=false` 可在单次运行中关闭早停。默认情况下，需要一个求解者节点和它的两个直接子节点在最新 Oracle 下均得 1.0；这可以跨两批完成。初始根节点不计入，三节点连成的直链也不满足条件。阈值为 1 时，只需单个符合条件的满分求解者节点即可。Challenge 会优先于早停触发。在 `versioned` 模式下，协调器在重评后检查整棵树；在 `default` 模式下，仅使用最新修订版本上已有的评测结果。

当存在待处理的记忆合并、未读发现或进行中的出题者回合时，搜索不会早停。若出题者更新失败，本次运行剩余阶段会关闭早停。触发早停时，常规选择器会在该修订版本下遍历整棵树的合格满分候选。`search_stopped` 事件会记录 `early_stop_satisfied`、触发节点（`consecutive_nodes` 中父节点在前，随后是其直接子节点）、`patience`、Oracle 版本以及已用和剩余扩展次数。流水线模式下也会在作业进行期间检查早停条件。早停确认后，调度器会丢弃排队中的任务，并请求取消未完成的求解者回合和评测作业；即使取消不可用，也会等待终态通知后再释放分支。迟到的结果会被排除。如果最后一组扩展已预留但仍在运行，剩余扩展次数可能为 0。当工作队列和预算同时耗尽时，停止原因为 `node_budget`。

参数组合规则：

- `challenge=true` 仅在 `fork_policy=fixed` 或 `fork_policy=pre_write` 时生效；否则会自动关闭并输出进度提示。
- 当宿主未授予 `job_progress` 能力时，`fork_policy=dynamic` 会降级为 `fixed`。

使用 `pre_write` 时，宿主会拒绝求解者的首次文件写入。该回合结束后，每个兄弟节点都会从同一快照恢复并独立写入。如果角色允许执行命令，命令本身仍可能修改文件。如果求解者在结束时未请求任何写入，其余兄弟节点将从根节点启动。

托管运行通过 `plugin.progress.event` 直接发送节点、评分、选择、产物和 MCTS 扩展事件。普通进度使用 `summary`，与 `event` 互斥。MCTS 在插件进程内按 [MCTS 事件 schema](resources/events-v1.schema.json) 校验事件后再发送。运行管理器核对运行和插件归属，保留普通进度为带命名空间的扩展，并负责发布生命周期和执行事件。

通用任务的求解者在 `host.snapshot` 中用 `candidate_id` 绑定候选。进入 `pending_score` 时，MCTS 随结构化事件提交同级的 `candidate` 对象，其中包含 `candidate_id`、快照标识 `state_ref` 和状态 `pending`。运行管理器保存候选补丁或记录无法保存的原因。求解者完成评分时，MCTS 随评测事件提交同一候选和快照，状态改为 `scored`，运行管理器据此删除待评分副本。

失败的求解者路径会被排除在扩展和最终选择之外，其他路径继续执行（包括宿主拒绝某次搜索分支分叉的情况）。如果发布初始 Oracle 失败，搜索会停止并取消所有活跃的求解者作业。

出题者从初始化、各轮修订到最终选择全程保持一条活跃分支。每次发布的 Oracle 都对应一个用于评分和恢复的快照。若修订无效或中断，受影响的会话会被丢弃，下一次修订或评审可从最近一次已发布的快照恢复。

进入最终选择前，协调器会取消待处理的记忆任务、等待活跃的出题者回合结束，并完成剩余的 `versioned` 重测。选择器会在隔离分支上将每个候选与干净的搜索根节点做对比，对生成的产品差异去重，仅将去重后的补丁和任务说明发给出题者会话评审。评审规则由选择器角色配置提供。运行结束时释放出题者分支。

当搜索结束且存在合格候选时，按常规流程执行导出与正式评测。若没有合格候选，运行以 `failed` 结束。若存在失败节点，失败信息会指出搜索中观测到的首个失败及其原因的首行。
