# Replay viewer

A read-only page that replays a run from its run record: the branch graph,
scores, selection and result, event by event. It needs no platform access.
The page uses built-in browser APIs and bundled assets.

For MCTS runs the author has its own lane, with one card per draft or
revision of the scoring script; the graph shows the root and solver branches.
The import buttons read exported records or run directories from the computer
that runs the browser; runs on the viewer host are listed in the run picker.

The address fragment `#run=<id>&tab=<events|node|result|run>&node=<id>`
selects a run, side panel and node.

## Open the viewer

See the [replay guide](../../docs/viewer.md) for loopback access, SSH forwarding
and authenticated listeners. `python -m xgovernor_viewer serve --runs-dir DIR`
uses the same listener and token options as `xg-go view`.

## Run record

The record format is `urn:xgovernor:run-record:1`: one JSON document with
`run` (`state.json`), `request` (`config.json`), `usage`, `result`,
`failure` (`failure.json`), `events` (all run events in sequence order),
`selection`, `patch` (the selected patch text), `cleanup` and `omitted`
(artifacts left out, such as the workspace archive). A run directory supplies
the same content as separate files. When reading one, the viewer shows a
selected patch of up to 8 MiB and lists a larger one as omitted; only regular
files are read, so symbolic links count as missing. Unknown top-level fields
are kept and shown under “其他字段”.

The service builds the record from the run directory. Relative to the signed-in
page, `GET api/runs` lists runs and `GET api/runs/<run_id>?after=N` returns the
record with only events after sequence `N`. The page polls this every two
seconds while a run is unfinished and, with 跟随 on, moves to each new event.

## What is shown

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

Extensions in the `mcts` namespace mark node expansion, test oracle revisions,
failed turns and the reason the search stopped. New runs also record author round
triggers, solver replies, checkpoints, parent visits and UCT, repair turns and
versioned feedback. The caption follows the latest business event at the cursor. Other namespaces and unknown
event types are listed with their namespace and name and shown as raw JSON.
Missing fields read “无数据” and unknown scores “—”; nothing is inferred from
Agent text. The result panel lists per-test harness outcomes when recorded. Older runs
retain the overall verdict from `official_report` evidence in `selection`.

## Tests

```sh
node --test orchestration/viewer/tests/test_replay.js
pip install orchestration/viewer
python -m unittest discover -s orchestration/viewer/tests
```
