# 回放查看器

查看器用于展示一次运行的推进过程、哪些分支参与了评分以及最终选中了哪个补丁。它直接读取已保存的运行记录，无需重新执行任务。

## 打开查看器

操作指南见[回放和分享运行记录](../../docs/viewer.md)。

对于查看器所在主机上的运行，可在页面 URL 末尾追加 `#run=<id>&tab=result` 直接打开结果面板。其他标签页为 `events`、`node` 和 `run`。追加 `&node=<id>` 可直接选中指定节点。

## Run record

导出的运行记录是一个格式标识为 `urn:xgovernor:run-record:1` 的单个 JSON 文档；查看器也可以直接读取运行目录。[未评分补丁导出](../../docs/usage.md#取回未评分的候选)是供人工检查的独立 JSON 文件。

| 字段 | 运行目录中的来源 |
| --- | --- |
| `run`、`patch_view` | `state.json` 中的运行摘要与补丁状态 |
| `request` | `config.json` |
| `usage`、`result`、`failure` | 优先取 `state.json` 的 `record` 下对应字段，否则分别回退至 `usage.json`、`result.json` 和 `failure.json` |
| `events` | 按序号排列的 `events.jsonl`，截至已记录的最后序号 |
| `selection`、`cleanup` | `selection.json` 和 `cleanup.json` |
| `patch` | 当状态为 `delivered` 且字节数匹配时，取 `selected.patch` 的 UTF-8 文本 |
| `omitted` | 未包含在记录中的产物及其省略原因 |

运行目录必须包含带有 `patch_view` 的 `state.json`。查看器只读取普通文件。对于标记为已交付但缺失或损坏的补丁，查看器将其报为 `damaged`。导出超限或损坏详情可查看 `omitted`。

## 评分与选择

顶部摘要栏、搜索树图、事件列表和结果面板均由通用事件载荷构建：lifecycle、node、score、selection、artifact 和 execution。节点按首个已知父节点定位，其余父节点以虚线边绘制；选中的候选节点及其所有祖先节点会高亮显示。[实时跟随显示](../mcp/src/follow.rs)与[回放前端](static/replay.js)对 [MCTS 事件](../algorithms/mcts/resources/events-v1.schema.json)采用相同的解析规则：

| 事件 | 对节点当前评分的影响 |
| --- | --- |
| `score` | 使用 `score` 指标或按名称排序的首个指标，并附带 `evaluation_version`。指标为空时清空评分。 |
| `mcts.evaluation`（`solver`） | 仅展示详情，评分由独立的 `score` 事件提供。 |
| `mcts.evaluation`（`parent_retest`、`epoch_retest` 或 `challenge_retest`） | 当修订号为整数时，以上报的分数替换当前评分，版本记为 `oracle-v<revision>`。 |

当前评分最高者胜出，平局时取最小节点 ID。一旦出题者发布新修订版本，只有冒号分隔的最后一段版本号匹配该 `oracle-v<revision>` 的评分才计入最佳候选。

查看器与 OpenCode 均使用 `replay.js`。MCP 进度视图则基于同一组事件在 `Follow` 中绘制完整的文本搜索树。

| 规则 | 回放查看器与 OpenCode | MCP 进度视图 |
| --- | --- | --- |
| 来自 `node`、`expansion` 和 `node_stage` 的父节点（按首次出现去重排序） | 首个已知非出题者父节点决定节点位置，额外父边用虚线绘制 | 在该父节点下缩进展示，其余父节点用 ↖ 标出 |
| 最新 `node` 状态或 `node_stage` 阶段（包括完成后） | 节点标签 | 显示在 ID 旁的文本 |
| 出题者不纳入求解者树 | 独立轮次区域 | 顶部标题显示当前轮次与阶段 |
| 按上述规则计算的最新评分与版本 | 节点评分 | 显示在阶段旁的评分与版本 |
| 最新 `selection` 及沿所有父边回溯的全部祖先 | 高亮路径 | 候选节点标 ◆，祖先节点标 ◇ |

## 读取进行中的运行

使用相对于查看器页面的路径：`GET api/runs` 列出可用运行；`GET api/runs/<run_id>?after=N` 返回运行记录及序号大于 `N` 的事件；附加 `&patch=0` 可跳过补丁正文。

页面每两秒轮询一次未完成的运行，并在读者从结果面板点击查看完整补丁时才请求补丁正文。

## 测试

```bash
node --test orchestration/viewer/tests/test_replay.js
pip install orchestration/viewer
python -m unittest discover -s orchestration/viewer/tests
```
