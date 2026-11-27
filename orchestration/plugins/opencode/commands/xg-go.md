---
description: Run or query xg-go
---

Call the xg-go MCP tool `xg_go_command` with the command text below as `command`.
For local starts, add `--repo <absolute workspace path>` before any `--` if no source was given.
For bound sessions the workspace is supplied by the service.

Command: $ARGUMENTS

Show the `confirmation_required` receipt verbatim. On approval, append
`--confirm <confirm_token>` to the same command and retry.
Report the run ID once the run is accepted. Follow the Skill for pending receipts
and report a rejection if the tool rejects the request.
