# xiaoO ACP adapter

For `xg-go`, install [xiaoO with ACP support](../../../docs/build.md#准备-xiaoo-acp)
and put `xiaoo` on your `PATH`. Both worktree and E2B runs use the
[shared ACP runtime](../../../orchestration/run-manager/src/entry/solver.rs).
The adapter checks ACP v1, xiaoO controlled mode and portable conversation
state v1. It runs
`xiaoo acp --config <file>` with the launcher's HOME and environment. The
private file supplies role and delegation settings. xiaoO loads its own
default model and credentials. Workspace operations run in the branch.

The solver applies the configured terminal deadline and output limit.
See the [configuration reference](../../../docs/configuration.md#限制与上限).

The adapter exports portable conversation state for branch snapshots.
Restoration verifies the deployment binding and requires the same logical
workspace root. xiaoO resolves the saved model profile.

A cancelled turn blocks new branch operations and waits for provider cleanup.
The operation interface exposes turn-scoped cancellation. If the Agent kills
a still-running terminal independently, the adapter cancels the affected
turn and reports a terminal interruption.
