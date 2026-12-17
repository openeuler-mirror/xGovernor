# Run MCP adapter

`orchestration-mcp` exposes `run_status`, `run_cancel`, `run_result`,
`run_follow`, `xg_go_command` and `run_list` over classic MCP JSON-RPC stdio. It has no run engine or storage.
The CLI's `xg-go mcp` entry constructs `McpServer::new(client)` and calls
`serve` with buffered stdin and stdout. Diagnostic output belongs on stderr.

Use `xg_go_command` to start a run. Send the goal and options in `command`.
Starts also accept `start_key`, `content`, `code_source`, `config`,
`algorithm_parameters` and `source_session`. Bound sessions supply the source.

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
In a bound session, query `status` once to get the latest run ID and keep it for every page.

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

User-facing tools, algorithm selection and approval workflows are described
in the [MCP guide](../../docs/usage.md#mcp-工具).

Stdio messages are newline delimited. Initialization
echoes a supported requested revision or offers 2025-11-25. Stdio supports
2024-11-05, 2025-03-26, 2025-06-18 and 2025-11-25. Streamable HTTP supports the
last three revisions for both initialization and the MCP protocol header.
Status without a cursor or limit returns a current snapshot. Event pages and lists accept limits from 1 to 1000.

`run_follow` reads the same authorized status stream as the CLI. Omit
`after_sequence` for a snapshot, or pass the returned `next_sequence` to
receive new lines. Start a newly accepted run at `after_sequence: 0`.
Each tool call returns at most one new page. When a cursor has caught up, the
call waits until visible events arrive, the run ends, or the caller ends the
request. Continue immediately on `has_more`. The hosted session turn endpoint
streams follow updates over SSE when requested.
Progress clients can repaint `frame`, while append-only clients can show
`text`. The text response includes the cursor and terminal flag even when
there are no new visible events. Stop calling when `terminal` is true or to detach.

Use `run_result` for patch metadata and artifact references. Obtain the full
patch from the local run directory, the remote viewer’s authorized artifact
endpoint, or the source workspace path returned by a hosted session.
