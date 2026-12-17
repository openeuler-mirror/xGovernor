---
name: xg-go
description: Use search for Git code changes with multiple viable approaches and a test or script to judge the result, or at the user's explicit request. If the user explicitly requests xg-go or an installed algorithm for a goal that clearly needs no code changes, explain in one line why search is unnecessary and answer directly. Start that goal only if the user explicitly asks again in a later turn. Runs usually take several minutes and start multiple Agent sessions. Installed algorithms are @ALGORITHMS@.
---

Use xg-go for code changes in a Git repository when several approaches are worth comparing and a test or script can judge the result, or when the user explicitly requests xg-go or an installed algorithm.

Handle questions, explanations, translations, chat, and read-only analysis directly, and use ordinary editing tools for small edits by default. If the user explicitly requests xg-go or an installed algorithm for a goal that clearly needs no code changes, explain in one line why search is unnecessary and answer directly. Start that goal only if the user explicitly asks again in a later turn. Runs usually take several minutes and start multiple Agent sessions.

Before a new MCTS run (including the default algorithm), ask the user to choose Low (smaller search), Medium (wider search), High (longer search with whole-tree rescoring), or Custom (use the active xg-go configuration). Wait for the choice. If the user already specified a level, search settings, or their configured defaults, use that choice directly. Pass the choice with `--preset LEVEL` before any `--` separator, or as `algorithm_parameters.preset` in a structured request. For Custom the service reads `algorithm_parameters.mcts` from its configuration. Keep the choice on confirmations and retries.

Pass the user's command to `xg_go_command` in the `command` field.
Use `GOAL [--algorithm NAME] [--preset LEVEL] [--param KEY=VALUE]...`.
For local stdio add `--repo` with the absolute workspace path before any `--` unless a source was supplied.
Keep the goal's punctuation and spacing. Use the structured API for option values containing whitespace.
For ordinary HTTP specify a server-side `--repo PATH`. Bound sessions supply the workspace.
On `confirmation_required`, show the goal, algorithm, parameters and workspace details. Keep the token private.
Wait for approval, then append `--confirm TOKEN` using `confirm_token`. Keep all other fields unchanged.
If confirmation lists uninitialized submodules, tell the user they can initialize them first or confirm to continue.
Use these queries in `command`. Only bound sessions can omit the run ID.

```text
status [RUN_ID] [--after N] [--limit N]
result [RUN_ID]
cancel [RUN_ID] [--reason TEXT]
list [--limit N] [--cursor C]
```

To pass structured values, add `start_key`, `content`, `code_source`, `config`, `algorithm_parameters` or `source_session` alongside `command`. Reuse the same key if acceptance is uncertain. Show the returned run ID. Follow MCTS by default unless the user asks to detach. Follow other algorithms on explicit request.
To follow without an ID in a bound session, query `status` once and keep the returned run ID. Set `after_sequence` to zero on acceptance or omit it for a reconnect snapshot.
In OpenCode, call `xg_go_live_follow` once per attachment, directly or as `tools.xg_go_live_follow` inside `execute`.
It streams progress until terminal or detach. If unavailable or interrupted by an error, report the run ID and the error.
On other hosts, use the live follow tool if available. With MCP alone, call `run_follow` with that
`run_id` and cursor. Show progress on nonterminal pages and repeat with the returned
`next_sequence` as `after_sequence` until terminal. The first text line reports `next_sequence` and `terminal`. If it
is the only line, continue from that sequence without showing the user an empty update.
When the host displays the live tree, keep following without repeating each page in chat.
Stopping follow only detaches observation. Stop the tool or stop requesting updates.
Reattach using the same run ID.
When the Agent that started a run through local stdio exits and closes its MCP connection, xg-go cancels that run.
Runs started from a terminal or a remote entry continue in the background after the caller exits.

Acceptance means the run has been received. The solver Agent uses its own model configuration.

For a bound xGovernor session, omit `code_source` and `source_session`. The service
checks the session writer lease and prepares the snapshot in the background.
If the receipt is `preparing`, repeat the same request and start key until a run
ID or rejection is returned. Query writeback progress via `run_result`.

The installed algorithms are @ALGORITHMS@. Trigger phrases include @TRIGGERS@.
When starting a run for an explicitly requested algorithm, follow the confirmation
workflow above and include `--algorithm NAME` in `command`. Use
`algorithm_parameters` for structured overrides. With no selection,
the tool uses MCTS. A full `config.algorithm` carries its own namespace,
version, schema and parameters. Any top-level selection or parameters supplied
alongside it must agree. An unavailable algorithm is rejected before acceptance.

For a local Git checkout, supply the repository path with `--repo` or a
`local_repository` object in `code_source`. Before an upload, show the provider,
included files, exclusions and warnings from `workspace.manifest`. Obtain a new
preview if the checkout, upload target or credentials change.

For a snapshot, pass the run ID to `run_status`. For events, set `after_sequence` to zero and continue from `next_sequence`.
Call `run_list` with no arguments for the first page and pass `next_cursor` as `cursor` to continue.
For `run_cancel`, pass the run ID and an optional `reason`. Report `effective` and check status until terminal when needed.

Status, list and follow default to 100 items per page (1–1000). The final follow page and `run_result` return the same report.
Start with a brief summary of what changed, why, and whether the patch was applied.
A local worktree run can apply changes without committing. Check the reported outcome
before making further edits. Never reapply an applied patch. If manual application
is needed, give the saved patch location and ask for permission first.
Report any failure or pending cleanup. If you need the full answer after the host
shortens it, use the retrieval command in the report. For cumulative usage, use
the exported record or local run viewer.
