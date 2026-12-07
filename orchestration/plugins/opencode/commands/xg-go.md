---
description: Run or query xg-go
---

For a request to follow an existing run, use its run ID directly in the follow workflow below.
For a new goal or another query, call the xg-go MCP tool `xg_go_command` with the command text below as `command`.
For local starts, add `--repo <absolute workspace path>` before any `--` if no source was given.
For bound sessions the workspace is supplied by the service.

Command: $ARGUMENTS

Show the `confirmation_required` receipt verbatim. On approval, append
`--confirm <confirm_token>` to the same command and retry.
Repeat pending receipts according to the Skill. On acceptance, show the run ID and
immediately follow an accepted MCTS run unless the user requested detach. For another algorithm, follow only on explicit request.
For a newly accepted run start at `after_sequence: 0`; omit the cursor for a current snapshot when reattaching.
In OpenCode, call `xg_go_live_follow` through the available tool interface. When it is listed under `execute`, run `return await tools.xg_go_live_follow({ run_id, after_sequence })` there with the accepted ID and cursor. Otherwise call `run_follow` with the run ID,
show each new event once in the conversation with the single current status line, then repeat with the returned `next_sequence` as
`after_sequence` until terminal or the user detaches. Stop observing on detach.
Present the terminal summary, including the patch location and application outcome from xg-go. Ask before applying a delivered patch manually.
