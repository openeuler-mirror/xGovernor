---
description: Run or query xg-go
---

For `status`, `result`, `list`, and `cancel`, pass the query text directly to `xg_go_command`. To follow an existing run, use the follow workflow below. Apply the following check only to new goals.

Before starting a new run, decide whether the goal needs code changes. For a goal that clearly needs no code changes, such as a question, explanation, translation, casual chat, or read-only analysis, say "I can answer this directly because it needs no code changes." on one line, then answer directly. Do not call any xg-go tool on that turn, even for an explicit slash command.

If the user explicitly asks again in a later turn, start the run with the original goal and the same algorithm. For a goal that needs code changes or has this follow-up confirmation, use the command text below as `command` for `xg_go_command`.
Read the default and capabilities from the xg_go_command description. Only for preset=true on the selected algorithm, ask the user to choose Low (smaller search), Medium (wider search), High (longer search with whole-tree rescoring), or Custom (use the active xg-go configuration), and wait for the answer. If they already chose a level, supplied search settings, or requested their defaults, use that choice directly. Insert the chosen level as `--preset LEVEL` before any `--` separator. Keep it on confirmation and retries.

If prompt_profile=true and the user requests a profile, keep `--prompt-profile NAME` before any `--` separator or set the structured MCP field `prompt_profile` once. Keep the same algorithm, parameters, profile and start_key on confirmation and retries. Never inline templates. Omit the field for default prompts. The Custom search preset does not select a profile.
For local starts, add `--repo <absolute workspace path>` before any `--` if no source was given.

Command: $ARGUMENTS

On `confirmation_required`, show the goal, algorithm, parameters, workspace,
missing submodules and upload manifest as applicable. Keep the token private.
For uploads, show `workspace.patch` before requesting approval and explain whether approval also authorizes attempting to apply the selected patch to the local checkout on success or only saving it for manual application.
Wait for the user's approval, then append
`--confirm <confirm_token>` to the same command and retry.
On acceptance, show the run ID and
follow immediately if auto_follow=true unless the user requested detach. Otherwise follow on explicit request.
Set `after_sequence` to zero on acceptance. Omit it to reconnect at the current snapshot.
In OpenCode, call `xg_go_live_follow` once. If exposed through `execute`, await
`tools.xg_go_live_follow({ run_id, after_sequence })` there. The call displays progress until
the run ends or the user detaches. If the tool is unavailable or fails, report the error with the run ID.
On other hosts, follow the progress instructions in the xg-go Skill.

Only when the selected agent's final answer fails to explain the full selected patch, do the following before answering.
First inspect this run's `selected.patch` or a diff isolated to this run, and separate the user's pre-existing edits.
If needed, check the same run's records for the reason. Without enough evidence, state what remains unconfirmed and never guess.
When the run ends, use the final report to briefly explain what changed, why, and whether the patch was applied.
Report any failure and the saved patch location. Ask before applying a patch manually. Never reapply an applied patch.
If you need the full answer, use the retrieval command in the report.
