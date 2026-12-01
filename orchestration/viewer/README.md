# Replay viewer

A read-only page that replays a run from its run record: the branch graph,
scores, selection and result, event by event. It needs no platform access.
The page uses built-in browser APIs and bundled assets.

For MCTS runs the author has its own lane, with one card per draft or
revision of the scoring script; the graph shows the root and solver branches.
The import buttons read exported records or run directories from the computer
that runs the browser; runs on the viewer host are listed in the run picker.

See the [usage guide](../../docs/usage.md#结果导出与回放) for opening a record.
The address fragment `#run=<id>&tab=<events|node|result|run>&node=<id>`
selects a run, side panel and node.

## Open the local viewer

Run `xg-go view` from a terminal you own, then open the printed URL once.
The viewer listens on `127.0.0.1` and requires its exact address and port.
The URL signs your browser in and redirects to a page you can refresh while
the viewer and browser session are active. Keep the launch URL private.
If you close the browser session, restart the viewer for a fresh link.

The direct `python -m xgovernor_viewer serve --runs-dir DIR` command uses
the same sign-in flow. Both commands require terminal output and exit before
listening if standard output is redirected. For SSH forwarding, allocate a
remote terminal and forward the same port locally, then open the printed
`127.0.0.1` URL in your local browser.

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
placed by their first recorded parent; further parents are drawn as dashed
edges. The selected candidates and every ancestor are highlighted. The primary
score is the `score` metric, otherwise the first metric by name.

Extensions in the `mcts` namespace mark node expansion, test oracle revisions,
failed turns and the reason the search stopped. New runs also record author round
triggers, solver replies, checkpoints, parent visits and UCT, repair turns and
versioned feedback. The caption follows the latest business event at the cursor. Other namespaces and unknown
event types are listed with their namespace and name and shown as raw JSON.
Missing fields read “无数据” and unknown scores “—”; nothing is inferred from
Agent text. The result panel lists per-test harness outcomes when recorded. Older runs
retain the overall verdict from `official_report` evidence in `selection`.

## Import archived supervisor progress

Convert a version-1 supervisor progress log with Python's standard library,
then open the generated JSON as an exported record.

```sh
python3 orchestration/viewer/tools/convert_progress.py progress.jsonl --output replay.json
```

The new record includes the input SHA-256 and counts of discarded
infrastructure events under `conversion`. Logs missing a terminal event show
the last observed status. The input is read-only, and the output path must be new.

## Tests

```sh
node --test orchestration/viewer/tests/test_replay.js
pip install orchestration/viewer
python -m unittest discover -s orchestration/viewer/tests
```
