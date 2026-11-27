# xiaoO xg-go entry

Run `xg-go install --target xiaoo` with Python 3.11+ and `xg-go` on PATH.
The installer merges only `mcpServers["xg-go"]` into `~/.config/xiaoo/mcp.json`
and places the shared Skill at `~/.xiaoo/skills/xg-go/SKILL.md`.
`--config-dir DIR` selects the directory containing `mcp.json`; the Skill
remains in the current user's xiaoO Skill directory.

The MCP command is `xg-go mcp`. xiaoO exposes the tools as
`mcp__xg-go__run_start`, `mcp__xg-go__run_status`, `mcp__xg-go__run_cancel`,
`mcp__xg-go__run_result` and `mcp__xg-go__run_list`. Restart xiaoO after installation.
An explicit `--mcp-config`, `XIAOO_MCP_CONFIG` or workspace `.mcp.json` takes
precedence over the user MCP file; select the installed file explicitly when
using such a workspace. A TOML server also named `xg-go` conflicts and must be
resolved before installation. No hooker is required.

Pass an installed algorithm name in the start tool's top-level `algorithm`
string. Use `algorithm_parameters` for parameter overrides. With no selection,
the tool uses MCTS. The [Skill](../../skills/xg-go/SKILL.md) shows the request
fields.

Use `xg-go install --target xiaoo --uninstall` to remove this entry. Existing
servers and settings survive, and modified owned entries or Skills are
preserved with an error. An ownership manifest beside `mcp.json` supports
repeatable installation and removal. Keep it with the installation.
