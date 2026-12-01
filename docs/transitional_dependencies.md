# Transitional dependencies

The xiaoO adapter launches the external `xiaoo acp` subcommand and communicates
with it over ACP v1 on stdio. Deployments use a pinned preview build until a
compatible release is available. See the [xiaoO ACP adapter setup](../platform/agents/xiaoo/README.md).

The legacy OpenCode host stays within `orchestration/legacy`. Its algorithm
and task dependencies retire with that host.

The adapters use `platform/agents/support` for the host bridge and execution
context. Pi tests use test-only dependencies on `session/core` and
`session/contract` to exercise session integration with the Pi worker.
The xiaoO adapter's test-only dependencies are `platform/execution`,
`platform/sandbox`, and `platform/contracts/sandbox`. Its stdio tests use a
fixture process, and its Docker integration test requires a `xiaoo` build with the ACP subcommand. Adapter tests use
`platform/sandbox` to exercise backend integration.
