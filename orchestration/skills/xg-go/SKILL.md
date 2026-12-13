---
name: xg-go
description: Use search for Git code changes with multiple viable approaches and a test or script to judge the result, or at the user's explicit request. If the user explicitly requests xg-go or an installed algorithm for a goal that clearly needs no code changes, explain in one line why search is unnecessary and answer directly. Start that goal only if the user explicitly asks again in a later turn. Runs usually take several minutes and start multiple Agent sessions. Installed algorithms are @ALGORITHMS@.
---

Use xg-go for code changes in a Git repository when several approaches are worth comparing and a test or script can judge the result, or when the user explicitly requests xg-go or an installed algorithm.

Handle questions, explanations, translations, chat, and read-only analysis directly, and use ordinary editing tools for small edits by default. If the user explicitly requests xg-go or an installed algorithm for a goal that clearly needs no code changes, explain in one line why search is unnecessary and answer directly. Start that goal only if the user explicitly asks again in a later turn. Runs usually take several minutes and start multiple Agent sessions.

Before a new MCTS run (including the default algorithm), ask the user to choose Low (smaller search), Medium (wider search), High (longer search with whole-tree rescoring), or Custom (use the active xg-go configuration). Wait for the choice. If the user already specified a level, search settings, or their configured defaults, use that choice directly. Pass the choice with `--preset LEVEL` before any `--` separator, or as `algorithm_parameters.preset` in a structured request. For Custom the service reads `algorithm_parameters.mcts` from its configuration. Keep the choice on confirmations and retries.

Pass the user's command to `xg_go_command` as `{"command":"..."}`.
Use `GOAL [--algorithm NAME] [--preset LEVEL] [--param KEY=VALUE]...`.
For local stdio add `--repo` with the absolute workspace path before any `--` unless a source was supplied.
Keep the goal's punctuation and spacing. Use the structured API for option values containing whitespace.
For ordinary HTTP specify a server-side `--repo PATH`. Bound sessions supply the workspace.
Show the confirmation details. Append `--confirm TOKEN` after user approval. Retry while `preparing`.
If confirmation lists uninitialized submodules, tell the user they can initialize them first or confirm to continue.
Query with `status [RUN_ID] [--after N] [--limit N]`, `result [RUN_ID]`,
`cancel [RUN_ID] [--reason TEXT]`, or `list [--limit N] [--cursor C]`. Only bound sessions can omit the run ID.

For structured API calls, use the following tools.

Call `run_start` with `start_key`, `goal`, `content`, `code_source`, `config` and `approval`. Reuse that key if acceptance is uncertain. Show the returned run ID. Follow MCTS by default unless the user asks to detach. Follow other algorithms on explicit request.
For a newly accepted run start at `after_sequence: 0`; omit the cursor for a current snapshot when reattaching.
In OpenCode, call `xg_go_live_follow` once per attachment, directly or as `tools.xg_go_live_follow` inside `execute`.
It streams progress until terminal or detach. If unavailable or interrupted by an error, report the run ID and the error.
On other hosts, use the live follow tool if available. For hosts with only MCP tools, call `run_follow` with
`{"run_id":"RUN_ID","after_sequence":0}` on acceptance or `{"run_id":"RUN_ID"}` for a reconnect snapshot. Show its text now, and repeat with the returned
`next_sequence` as `after_sequence` until terminal. The first text line reports `next_sequence` and `terminal`. If it
is the only line, continue from that sequence without showing the user an empty update.
Stopping follow only detaches observation. Stop the tool or stop requesting updates.
Reattach using the same run ID.
When the Agent that started a run through local stdio exits and closes its MCP connection, xg-go cancels that run.
Runs started from a terminal or a remote entry continue in the background after the caller exits.

Acceptance means the run has been received. The solver Agent uses its own model configuration.

For a bound xGovernor session, use the already prepared workspace with
`code_source: {"kind":"snapshot","state_id":"session_workspace"}`. The service
checks the session writer lease and prepares the snapshot in the background.
If the receipt is `preparing`, repeat the same request and start key until a run
ID or rejection is returned. Query writeback progress via `run_result`.

The installed algorithms are @ALGORITHMS@. Trigger phrases include @TRIGGERS@.
When starting a run for an explicitly requested algorithm, follow the confirmation
workflow above and pass that name to `run_start`.

Select an installed algorithm with the top-level `algorithm` string in
`run_start`, for example `"algorithm": "mcts"`. Set overrides in the top-level
`algorithm_parameters` object, for example `{"branching": 1}`. With no selection,
the tool uses MCTS. A full `config.algorithm` carries its own namespace,
version, schema and parameters. Any top-level selection or parameters supplied
alongside it must agree. An unavailable algorithm is rejected before acceptance.

For a local Git checkout, set `code_source.kind` to `local_repository` and supply the repository path. Omit `approval.workspace` on the first call. When `run_start` returns `workspace_confirmation_required`, show the user the upload manifest, including the target provider, included files, exclusions and warnings. After the user confirms, repeat the request with the same start key and copy the returned `workspace_approval` to `approval.workspace`. Preserve `manifest_ref` as an opaque server-issued string. If the checkout, upload target or its credentials change, obtain and confirm a new preview.

Use these arguments for the first queries and for cancellation.

- `run_status` with `{"run_id":"RUN_ID","after_sequence":0,"limit":100}`. Continue
  with the returned `next_sequence` as `after_sequence`.
- `run_list` with `{"limit":100}`. Continue with `next_cursor` as `cursor`.
- `run_cancel` with `{"run_id":"RUN_ID","reason":"user requested cancellation"}`.
  Report whether it took effect and check status until terminal when needed.

Page lengths are 1–1000. Use `run_result` with `{"run_id":"RUN_ID"}` for the
summary, selected candidate and artifact references. Score and selection
details are in the events or CLI export. For cumulative usage, use the
exported record or local run viewer. Report cleanup status, unresolved
failures and patch or workspace locations. Show `patch_message` from the result.
Never reapply an applied patch. Ask before applying a patch manually.
