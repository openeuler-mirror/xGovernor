# dsh xg-go entry

Run `xg-go install --target dsh` with Python 3.11+ and `xg-go` on PATH.
The installer appends its marked MCP insertion to `$DSH_HOME/cordis.patch.yml`
(default `~/.dsh`) and places the shared Skill at `$DSH_HOME/skills/xg-go/SKILL.md`.
`--config-dir DIR` selects this dsh home; launch dsh with `DSH_HOME=DIR` too.
The home patch applies over each profile's own layer.

The entry uses the shipped `@deepseek-ai/dsh-mcp-client` plugin with stdio
command `xg-go mcp`. Use a base-backed profile with MCP and filesystem Skill
support, such as `headless` or `sdk`. Tools are named
`mcp__xg-go__run_start`, `mcp__xg-go__run_status`, `mcp__xg-go__run_cancel`,
`mcp__xg-go__run_result` and `mcp__xg-go__run_list`. Restart dsh after installation.
No model credentials are stored in the entry.

Pass an installed algorithm name in the start tool's top-level `algorithm`
string. Use `algorithm_parameters` for parameter overrides. With no selection,
the tool uses MCTS. The [Skill](../../skills/xg-go/SKILL.md) shows the request
fields.

Use `xg-go install --target dsh --uninstall` to remove the marked insertion and
Skill. Unrelated patch bytes survive, including changes after installation.
A modified marked insertion or Skill is preserved with an error. Keep the
ownership manifest beside the patch. The patch must use dsh's documented
block sequence format; convert flow sequences before installing.
