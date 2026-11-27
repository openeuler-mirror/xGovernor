# Replay viewer

A read-only page that replays a run from its run record: the branch graph,
scores, selection and result, event by event. It needs no platform access and
holds no credentials. The page uses browser APIs only: no build step, CDN or
third-party script.

## Opening a record

- **Local service.** `xg-go view [--port N]` starts the viewer on the
  configured run directory. Equivalent:

  ```sh
  python -m xgovernor_viewer serve --runs-dir ~/.local/share/xg-go/runs --port 8765
  ```

  Open `http://127.0.0.1:8765/`. The service listens on 127.0.0.1 only, answers
  only requests addressed to a loopback host name, and serves nothing but the
  page and run records. For a run on another machine, forward the port with
  `ssh -L 8765:127.0.0.1:8765 host`, or export the record and open it locally.
- **Exported record.** Open `static/index.html` in a browser, or the page of a
  running service, and choose or drop a file produced by
  `xg-go export <run_id> --output run.json`. A bare `events.jsonl` also opens.
- **Run directory.** Choose a run directory, or a directory holding several
  runs, with “打开运行目录”.

Files opened in the page are read in the browser and are not uploaded.
`#run=<id>&tab=<events|node|result|run>&node=<id>` in the address selects a run,
a side panel and a node.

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

The service builds the record from the run directory; `GET /api/runs` lists runs
and `GET /api/runs/<run_id>?after=N` returns the record with only events after
sequence `N`. The page polls this every two seconds while a run is unfinished
and, with 跟随 on, moves to each new event.

## What is shown

The summary bar, graph, events and result are built from the common event
payloads: lifecycle, node, score, selection, artifact and execution. Nodes are
placed by their first recorded parent; further parents are drawn as dashed
edges. The selected candidates and every ancestor are highlighted. The primary
score is the `score` metric, otherwise the first metric by name.

Extensions in the `mcts` namespace mark node expansion, test oracle revisions,
failed turns and the reason the search stopped. Other namespaces and unknown
event types are listed with their namespace and name and shown as raw JSON.
Missing fields read “无数据” and unknown scores “—”; nothing is inferred from
Agent text. The official evaluation comes only from `official_report` evidence
in `selection`.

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
