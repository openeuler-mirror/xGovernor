# xiaoO ACP adapter

Install the host executable as `xiaoo` in an absolute directory on the service account's PATH or
set `XGOVERNOR_XIAOO_ACP` to its absolute path. The adapter admits
`xiaoo` version `0.1.0-acp.preview`, ACP v1, and the xiaoO controlled
profile with portable conversation state v1. The preview build also requires
commit `dfc6aa6b08f05fe30d7834a9fbf3cef662e79192`. Prepare a build from that
checkout before installing the binary. The adapter runs `xiaoo acp --config <file>`.

```bash
test "$(git rev-parse HEAD)" = dfc6aa6b08f05fe30d7834a9fbf3cef662e79192 &&
XIAOO_RELEASE_VERSION=0.1.0-acp.preview \
XIAOO_BUILD_COMMIT="$(git rev-parse HEAD)" \
cargo build --locked -p xiaoo-endside --bin xiaoo
```

Configure the model with the session `llm` settings or
`ext.xiaoo.{provider,model,api_base,api_key_env}`. Use a credential
environment reference on the trusted host. The adapter starts each Agent
in a private directory with its own launcher configuration, and sends the
credential only in that Agent's environment. Workspace operation requests run in the branch and carry only the operation inputs. Session open runs a bounded text prompt through ACP to check model connectivity and authentication before allocating a sandbox.

| Setting | Support |
| --- | --- |
| Workspace tools | E2B and Docker with supervised branch operations and a writable workspace. File callbacks support full UTF-8 text up to 1 MiB, subject to the provider file limit. The branch needs Python 3 for descriptor-scoped file operations and terminal cwd selection. Symbolic links in callback paths are denied. Terminal output is combined and bounded. |
| Local session | Set `ext.xiaoo.tools_enabled=false` to use the controlled text profile. Host exec and file operations are unavailable on this session. |
| Models | The Agent provides the model transport. Turn `llm` overrides can select a launcher-approved profile. A turn can set `reasoning_effort` to a value approved by its model profile. OpenAI Responses and request-level token budgets are unsupported. |
| Role policy | Set `ext.xiaoo.system_prompt`, `max_turns`, and `tool_policy.allow` or `tool_policy.deny` when opening the session. Per-message policies can narrow the session tool set. A turn with `tools_enabled=false` runs without tools. Discovery remains disabled. |
| Interaction | Set `ext.xiaoo.allow_interaction=true` for a coding session. Use the session lease to answer a `form` interaction with a `data` object keyed by the fields in `ext.xiaoo.form`, or decline it with `cancelled`. Unattended sessions end a turn that requires an answer with `interaction_required`. |
| State | Joint checkpoints save ACP portable state and the provider snapshot. Both are captured under the caller's session or branch guard. Restore imports a fresh Agent identity and requires the original logical workspace root. A coding checkpoint conflicts with an explicit text-only restore request. Pre-ACP xiaoO runtime state uses an unsupported schema. |

The following `ext.xiaoo` example adds a second approved model and allows two
reasoning levels on it. The default model can use the same `reasoning` object
directly in `ext.xiaoo`.

```json
{
  "model_profiles": {
    "review": {
      "llm": {"model": "review-model"},
      "reasoning": {"reasoning_efforts": ["default", "high"]}
    }
  }
}
```

A turn's `llm` fields resolve against the active model and must match an
approved configuration. A successful switch becomes the active model for
later turns and is restored with the checkpoint. Reasoning defaults to the
selected profile's `default_reasoning` (or `default`) on each turn. ACP
validates each profile's reasoning levels against the provider and model.

A cancelled turn blocks new branch operations and waits for provider cleanup.
The operation interface exposes turn-scoped cancellation. If the Agent kills
a still-running terminal independently, the adapter cancels the affected
turn and reports a terminal interruption.
