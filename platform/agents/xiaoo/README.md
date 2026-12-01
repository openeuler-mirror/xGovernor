# xiaoO ACP adapter

Install the host executable as `xiaoo` in an absolute directory on the service account's PATH or
set `XGOVERNOR_XIAOO_ACP` to its absolute path. The adapter admits
`xiaoo` version `0.1.0-acp.preview`, ACP v1, and the xiaoO controlled
profile with portable conversation state v1. The preview build also requires
commit `9218f67e6bf83ddb30c49a2b5a88cb5f564c6969`. Prepare a build from that
checkout before installing the binary. The adapter runs `xiaoo acp --config <file>`.

```bash
test "$(git rev-parse HEAD)" = 9218f67e6bf83ddb30c49a2b5a88cb5f564c6969 &&
XIAOO_RELEASE_VERSION=0.1.0-acp.preview \
XIAOO_BUILD_COMMIT="$(git rev-parse HEAD)" \
cargo build --locked -p xiaoo-endside --bin xiaoo
```

Define models in the [deployment model manifest](../../../docs/configuration.md#会话模型清单).
Select a configured `llm.profile`. The ACP process starts in a private
directory with a cleared environment and receives the selected model
credential. On a model change, the adapter imports the conversation into a
new ACP process with the model for that turn. ACP configuration exposes one
model slot per process. Workspace operations run in the branch.

| Setting | Support |
| --- | --- |
| Workspace tools | E2B and Docker with supervised branch operations and a writable workspace. File callbacks support full UTF-8 text up to 1 MiB, subject to the provider file limit. The branch needs Python 3 for descriptor-scoped file operations and terminal cwd selection. Symbolic links in callback paths are denied. Terminal output is combined and bounded. |
| Models | Use `openai-completions` with `openai`, `openai-compatible`, or `deepseek`, or `anthropic-messages` with `anthropic`. The model entry can declare text input and a context window of at least 4,096 tokens. Set the model entry’s `capabilities.max_tokens` to limit each request. OpenAI-compatible requests omit the field by default. Anthropic Messages requires a value and xiaoO uses 16,384 by default. Hard run-level token enforcement and the model `reasoning` capability are unavailable. A turn can set an allowed `reasoning_effort`. |
| Role policy | Set `ext.xiaoo.system_prompt`, `max_turns`, and `tool_policy.allow` or `tool_policy.deny` when opening the session. The model turn count defaults to unlimited. xg-go’s `limits.agent_turn_requests` can further reduce it. Per-message policies can narrow the session tool set. A turn with `tools_enabled=false` runs without tools. Discovery remains disabled. |
| Solver limits | xg-go maps `limits.model_request_timeout_s` to each non-streaming model attempt, `limits.command_timeout_s` to the sandbox terminal deadline, and `limits.transient_retries` to ACP retries. Omitted deadlines are unlimited. ACP defaults to three retries. |
| Interaction | Set `ext.xiaoo.allow_interaction=true` for a coding session. Use the session lease to answer a `form` interaction with a `data` object keyed by the fields in `ext.xiaoo.form`, or decline it with `cancelled`. Unattended sessions end a turn that requires an answer with `interaction_required`. |
| State | Joint checkpoints save ACP portable state and the provider snapshot. Both are captured under the caller's session or branch guard. Restore imports a fresh Agent identity and requires the original logical workspace root. A coding checkpoint conflicts with an explicit text-only restore request. Pre-ACP xiaoO runtime state uses an unsupported schema. |

To select a deployment model named `review`, use this field in the session request:

```json
{
  "llm": {"profile": "review"}
}
```

Checkpoint recovery verifies the deployment binding and resolves its
model name against the current model manifest. The portable state supplies
the conversation. See the [migration instructions](../../../docs/deploy.md#清查旧会话和-checkpoint).

A cancelled turn blocks new branch operations and waits for provider cleanup.
The operation interface exposes turn-scoped cancellation. If the Agent kills
a still-running terminal independently, the adapter cancels the affected
turn and reports a terminal interruption.

Model admission submits one minimal prompt in a private, tool-free ACP session.
The pinned xiaoO version reports probe failures without a provider error
category. xGovernor rejects that probe without retrying. xiaoO controls
the number of model requests made within the prompt.
