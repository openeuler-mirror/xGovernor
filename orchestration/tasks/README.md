# 编码任务

`xgovernor-tasks` 通过 Python 执行 SDK 提供任务加载、准备、评分、导出与正式评测能力。

```sh
python3 -m pip install ./orchestration/sdk ./orchestration/tasks
python3 -m unittest discover -s orchestration/tasks/tests -v
```

| 目录 | 模式 | 范围 |
| --- | --- | --- |
| `generic/` | `generic` | 由出题者生成的 `verify.sh` 及仓库产物 |
| `common/` | — | 任务注册与执行/评分辅助工具 |

任务操作定义在 `common/interface.py` 中，包括 `describe`、`prepare`、`evaluate`、`export` 和 `official_evaluate`。导出与正式评测使用候选 ID 和活跃分支。对于通用任务，`TaskPaths` 标识执行环境中的工作区和仓库路径。

执行幂等键由分支或不可变状态作用域与稳定的逻辑操作标识共同构成。评分与产物读取在专用分支上运行：同一分支上的重试复用原幂等键，新的评测则使用新分支。在同一作用域内，由命令载荷、路径和出题者请求区分不同操作，等待预算和墙钟时间戳不作为操作标识。正式评测使用稳定的分支和候选运行 ID，以确保重试时保持相同的评测命令；后端的参数冲突检查仍具有最终权威性。
