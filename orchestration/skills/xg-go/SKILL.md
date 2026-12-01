---
name: xg-go
description: Use xg-go to explore alternative solutions to a difficult coding task with executable scoring, then inspect progress and retrieve the selected patch.
---

Use xg-go when several solution paths are worth comparing and the task has executable tests or another explicit scoring method. For a small, direct edit, use ordinary editing tools.

Before starting, agree with the user on the task, code source, budget limits and expected duration. Explain that sandbox execution and model use consume the configured budget.

Call `run_start` with `start_key`, `goal`, `content`, `code_source`, `config` and `approval`. Put the agreed limits in both `config.budget` and `approval.budget`; they must match exactly. Reuse that key if acceptance is uncertain. Save the returned run ID. Acceptance means the background run was received; it does not mean the task is solved. The run uses its own model configuration and continues after the entry session closes.

For a bound xGovernor session, use the already prepared workspace with
`code_source: {"kind":"snapshot","state_id":"session_workspace"}`. The service
checks the session writer lease and prepares the snapshot in the background.
If the receipt is `preparing`, repeat the same request and start key until a run
ID or rejection is returned. Query writeback progress via `run_result`.

Select an installed algorithm with the top-level `algorithm` string in
`run_start`, for example `"algorithm": "mcts"`. Set overrides in the top-level
`algorithm_parameters` object, for example `{"branching": 1}`. With no selection,
the tool uses MCTS. A full `config.algorithm` carries its own namespace,
version, schema and parameters. Any top-level selection or parameters supplied
alongside it must agree. An unavailable algorithm is rejected before acceptance.

For a local Git checkout, set `code_source.kind` to `local_repository` and supply the repository path. Omit `approval.workspace` on the first call. When `run_start` returns `workspace_confirmation_required`, show the user the upload manifest, including the target provider, included files, exclusions and warnings. After the user confirms, repeat the request with the same start key and copy the returned `workspace_approval` to `approval.workspace`. Preserve `manifest_ref` as an opaque server-issued string. If the checkout, upload target or its credentials change, obtain and confirm a new preview.

Use `run_status` with the run ID to report progress, budget use, selected backend and any cleanup issues. Pass `next_sequence` as `after_sequence` with an explicit event `limit`; do not repeatedly fetch all logs. Use `run_list` to find previous runs. If the user asks to stop, call `run_cancel` with the run ID and a reason, and report whether cancellation has taken effect; continue checking until the run reaches a terminal state when needed.

Use `run_result` to retrieve the summary and artifact references. Report the selection reason, test or scoring evidence, unresolved failures, and the patch/workspace location. Distinguish completed, cancelled, interrupted and failed runs. If a selected Agent session can be continued, present its continuation instructions and retention choice.

Do not apply the patch automatically. Present it for user review and obtain confirmation before applying it with the entry Agent's editing tools. The entry platform may qualify MCP tool names with a server namespace.
