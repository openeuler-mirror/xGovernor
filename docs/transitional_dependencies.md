# Transitional dependencies

The workspace retains the following dependencies during migration.

| Dependency | Reason | Removal |
| --- | --- | --- |
| Root workspace → pinned xiaoO Git libraries | The existing xiaoO worker still links those libraries. | Versioned external xiaoO adapter. |

The legacy OpenCode host stays within `orchestration/legacy`. Its algorithm
and task dependencies retire with that host.

The adapters use `platform/agents/support` for the host bridge and execution
context. The Pi and xiaoO regression suites use test-only dependencies on
`session/core` and `session/contract` to exercise the session path with their
own worker binaries. Review the placement of the xiaoO tests when switching to
the versioned external adapter and the Pi tests when qualifying the Pi adapter.
Adapter tests also use `platform/sandbox` to exercise backend integration.
