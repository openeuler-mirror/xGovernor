# Run MCP adapter

`orchestration-mcp` exposes `run_status`, `run_cancel`, `run_result`,
`run_follow`, `xg_go_command` and `run_list` over classic MCP JSON-RPC stdio. It has no run engine or storage.
The CLI's `xg-go mcp` entry constructs `McpServer::new(client)` and calls
`serve` with buffered stdin and stdout. Diagnostic output belongs on stderr.

Use `xg_go_command` to start a run. Send the goal and options in `command`.
Starts also accept `start_key`, `content`, `code_source`, `config`,
`algorithm_parameters` and `source_session`.

Generic MCTS builds the combined goal in order from the goal inside `command`,
`config.algorithm.parameters.task.arguments.goal`, and `content`. It skips empty
sections and keeps only the first copy of any exact duplicate. Remaining
sections are joined with a blank line between them.

Choosing an MCTS preset does not authorize an upload. A local Git worktree
normally needs no workspace confirmation. On `confirmation_required`, show
the preview and keep `confirm_token` private.

- For uninitialized submodules, list the paths. The user can initialize them and
  retry, or approve skipping them.
- Before an upload, show the upload target (provider and non-sensitive
  configuration fingerprint), included files, exclusions, and warnings from
  `workspace.manifest`. Request a new preview if the workspace, target or
  credentials change.
  For uploads, show `workspace.patch` before requesting approval and explain
  whether approval also authorizes attempting to apply the selected patch to the
  local checkout on success or only saving it for manual application.

Only after approval, append `--confirm TOKEN` to the end of `command` using the
returned `confirm_token` for `TOKEN`. Repeat the request with all other fields
unchanged.

For `status`, `list`, `cancel` and `result`, send only `command`. Follow with `run_follow`.

`run_status` returns a snapshot with the algorithm and any recorded solver agent.
Pass `after_sequence` or `limit` to read events. Resume status and follow from `next_sequence`.
Status, follow and list default to 100 items per page (1–1000). Start `run_list` with no
arguments and pass `next_cursor` as `cursor` to continue. For `run_cancel`, omit `reason`
to record a user request and check `effective` to see whether it took effect.
Read the structured response in `structuredContent.result`. Invalid query arguments
set `isError` and return the error code `invalid_request` in the text content.

The application must enforce workspace confirmations and admission, deduplicate
start keys, persist acceptance before returning the run ID, own background
execution, confirm cancellation, and return summaries with controlled artifact
references. The local `xg-go mcp` entry cancels runs started on the connection
when the stdio transport closes. Callers supply the run client. The test
client records calls and returns receipts without executing a task.

See the [tool reference and examples](#mcp-tools) for local requests.

Stdio messages are newline delimited. Initialization
echoes a supported requested revision or offers 2025-11-25. Stdio supports
2024-11-05, 2025-03-26, 2025-06-18 and 2025-11-25.
Status without a cursor or limit returns a current snapshot. Event pages and lists accept limits from 1 to 1000.

`run_follow` reads the same authorized status stream as the CLI. Omit
`after_sequence` for a snapshot, or pass the returned `next_sequence` to
receive new lines. Start a newly accepted run at `after_sequence: 0`.
Each tool call returns at most one new page. When a cursor has caught up, the
call waits until visible events arrive, the run ends, or the caller ends the
request. Continue immediately on `has_more`.
Progress clients can repaint `frame`, while append-only clients can show
`text`. The text response includes the cursor and terminal flag even when
there are no new visible events. Stop calling when `terminal` is true or to detach.

Use `run_result` for patch metadata and artifact references. Obtain the full
patch from the local run directory or the [viewer](../../docs/viewer.md).

## MCP tools

Start the stdio server with `xg-go mcp`. Send a goal directly in `command`
without the CLI's `run` subcommand. Keep `--agent` and `--detach` out of
`command`. Use `--` before a goal that starts with a query verb such as
`status` or contains words that look like options.

For example, pass these arguments to `xg_go_command` to start MCTS in a local
repository. Replace the path and use a new start key for each new task.

```json
{
  "command": "--algorithm mcts -- Fix the punctuation in the greeting",
  "start_key": "greeting-1",
  "code_source": {
    "kind": "local_repository",
    "path": "/work/greeting"
  },
  "algorithm_parameters": {
    "branching": 1
  }
}
```

To check progress, replace `RUN_ID` with the accepted run ID and send only
the following argument to `xg_go_command`.

```json
{
  "command": "status RUN_ID"
}
```

| Tool | Arguments |
| --- | --- |
| `xg_go_command` | `command` with a goal and options or a query (`status`, `list`, `cancel`, `result`). Only starts accept additional fields. |
| `run_follow` | `run_id`, optional `after_sequence` and `limit`. Use `0` on acceptance or omit the cursor to reconnect. |
| `run_status` | `run_id`, optional `after_sequence` and `limit` for event pages. |
| `run_list` | Optional `limit`, `source_session_id` and `cursor`. |
| `run_result` | `run_id`. |
| `run_cancel` | `run_id` and an optional `reason`. Check `effective` in the response. |
