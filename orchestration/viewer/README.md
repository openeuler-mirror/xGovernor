# Replay viewer

The viewer shows how a run progressed, which branches were scored and which
patch was selected. It reads saved records without running the task again.

## Open the viewer

See the [replay and sharing guide](../../docs/viewer.md).

For a run on the viewer host, append `#run=<id>&tab=result` to the page URL
to open the result panel. Other tabs are `events`, `node` and `run`.
Use `&node=<id>` to select a node.

## Run record

An exported record is a single JSON document with the format identifier
`urn:xgovernor:run-record:1`. The viewer can also read a run directory.
An [unscored patch export](../../docs/usage.md#取回未评分的候选) is a separate JSON file for manual review.

| Field | Source in a run directory |
| --- | --- |
| `run`, `patch_view` | Run summary and patch status in `state.json` |
| `request` | `config.json` |
| `usage`, `result`, `failure` | `state.json` under `record`, falling back to `usage.json`, `result.json` and `failure.json` respectively |
| `events` | `events.jsonl` in sequence order, up to the recorded last sequence |
| `selection`, `cleanup` | `selection.json` and `cleanup.json` |
| `patch` | UTF-8 text from `selected.patch` when its status is `delivered` and the byte count matches |
| `omitted` | Artifacts left out of the record and the reason for each omission |

A run directory must include `state.json` with `patch_view`. The viewer reads
regular files only. For a missing or invalid patch marked as delivered,
the viewer reports `damaged`. Check `omitted` for export limits or damage.

## Scores and selection

The summary bar, graph, events and result are built from the common event
payloads: lifecycle, node, score, selection, artifact and execution. Nodes are
placed by their first known parent; further parents are drawn as dashed
edges. The selected candidates and every ancestor are highlighted. The [follow display](../mcp/src/follow.rs) and [replay](static/replay.js)
use the same rules for [MCTS events](../algorithms/mcts/resources/events-v1.schema.json).

| Event | Effect on the node's current score |
| --- | --- |
| `score` | Use the `score` metric or the first metric by name, with `evaluation_version`. Empty metrics clear the score. |
| `mcts.evaluation` for `solver` | Show details only. The separate `score` event supplies the score. |
| `mcts.evaluation` for `parent_retest`, `epoch_retest` or `challenge_retest` | Replace the score with the reported value at `oracle-v<revision>` when the revision is an integer. |

The highest current score wins, with the smallest node ID breaking ties.
Once the author publishes a revision, only scores whose last colon-separated
version component matches that `oracle-v<revision>` count toward the best.

The viewer and OpenCode use `replay.js`. MCP progress uses the same events
to draw a complete text tree in `Follow`.

| Rule | Replay and OpenCode | MCP progress |
| --- | --- | --- |
| Parents from `node`, `expansion` and `node_stage`, in first-seen order without duplicates | First known non-author parent places the node, extra edges are dashed | Indent under that parent and mark other parents with ↖ |
| Latest `node` status or `node_stage` stage, even after completion | Node label | Text beside the ID |
| Author excluded from the solver tree | Separate rounds | Current round and phase in the header |
| Latest score and version per the rules above | Node score | Score and version beside the stage |
| Last `selection` and all ancestors across every parent | Highlighted path | ◆ for a candidate and ◇ for its ancestors |

## Read a live run

Use paths relative to the viewer page. `GET api/runs` lists available runs.
`GET api/runs/<run_id>?after=N` returns the record with events whose sequence
is greater than `N`. Add `&patch=0` to skip the patch text.

The page checks unfinished runs every two seconds. It requests patch text
when the reader opens the full patch from the result panel.

## Tests

```bash
node --test orchestration/viewer/tests/test_replay.js
pip install orchestration/viewer
python -m unittest discover -s orchestration/viewer/tests
```
