# xiaoO ACP adapter

Install the host executable as `xiaoo` in an absolute directory on the service account's PATH or
set `XGOVERNOR_XIAOO_ACP` to its absolute path. The adapter checks ACP v1,
the xiaoO controlled mode and portable conversation state v1. It runs
`xiaoo acp --config <file>` with the launcher's HOME and environment. The
private file supplies role and delegation settings. xiaoO loads its own
default model and credentials. Workspace operations run in the branch.

| Setting | Support |
| --- | --- |
| Workspace tools | E2B and Docker with supervised branch operations and a writable workspace. File callbacks support full UTF-8 text up to 1 MiB, subject to the provider file limit. The branch needs Python 3 for descriptor-scoped file operations and terminal cwd selection. Symbolic links in callback paths are denied. Terminal output is combined and bounded. |
| Role policy | When opening a session, set the role instructions in `ext.xiaoo.system_prompt`. Use `ext.xiaoo.max_turns` to limit model turns. The default is unlimited. Use `ext.xiaoo.tool_policy.allow` or `ext.xiaoo.tool_policy.deny` to select tools by name. |
| Solver limits | xg-go applies the sandbox terminal deadline. Model limits and retries are managed by xiaoO. |
| Interaction | Set `ext.xiaoo.allow_interaction=true` for a coding session. Use the session lease to answer a `form` interaction with a `data` object keyed by the fields in `ext.xiaoo.form`, or decline it with `cancelled`. Unattended sessions end a turn that requires an answer with `interaction_required`. |
| State | Joint checkpoints save ACP portable state and the provider snapshot. Both are captured under the caller's session or branch guard. Restore imports a fresh Agent identity and requires the original logical workspace root. A coding checkpoint conflicts with an explicit text-only restore request. Pre-ACP xiaoO runtime state uses an unsupported schema. |

To turn off tools for just one message, include this in the turn request.
The next turn uses the session's tools again.

```json
{"ext":{"xiaoo":{"tool_policy":{"read":"deny","write":"deny","exec":"deny"}}}}
```

Checkpoint recovery verifies the deployment binding and imports the portable
conversation. xiaoO resolves the saved model profile. See the
[migration instructions](../../../docs/deploy.md#清查旧会话和-checkpoint).

A cancelled turn blocks new branch operations and waits for provider cleanup.
The operation interface exposes turn-scoped cancellation. If the Agent kills
a still-running terminal independently, the adapter cancels the affected
turn and reports a terminal interruption.
