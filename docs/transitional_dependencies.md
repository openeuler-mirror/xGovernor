# Transitional dependencies

The workspace keeps these dependencies while the execution and session APIs
are separated. They describe the current implementation, not additional public
interfaces.

| Dependency | Reason | Removal |
| --- | --- | --- |
| `orchestration/backends/own` → `session/core` | Execution coordination and joint checkpoints still use `SessionApplication`. | Shared execution layer extraction and own backend migration. |
| `platform/agents/pi`, `platform/agents/xiaoo` → `session/core` | Session environment normalization still lives in the adapters. | Shared execution layer extraction. |
| `platform/agents/*` → `platform/contracts/agent` → `session/contract` | Agent requests and events still reuse session vocabulary. | Separation of execution and session contracts. |
| `platform/agents/opencode`, `platform/agents/pi` → `platform/sandbox::execution` | Cancellation, in-flight operations and process supervision require the concrete operation context. | Public execution context binding. |
| `platform/agents/*` → `platform/sandbox` and its `quota` module | Existing session assembly supplies concrete providers and instance managers. | Shared execution layer extraction. |
| `platform/agents/xiaoo` → `platform/agents/pi` | The xiaoO adapter reuses Pi bridge support. | Versioned external xiaoO adapter. |
| Root workspace → pinned xiaoO Git libraries | The existing xiaoO worker still links those libraries. | Versioned external xiaoO adapter. |
| `session/server` → `session/legacy/mcts-host` → `session/legacy/mcts-plugin` | The session `/mcts` entry still uses the legacy manifest/profile contract. The in-tree algorithm uses a different manifest layout. | Session entry migration to run management. |

The legacy host and its protocol remain under `session/legacy/mcts-host`;
`orchestration/run-manager` is the independently evolved run authority. The
legacy OpenCode host stays within `orchestration/legacy`; its algorithm and task
dependencies retire with that host.
