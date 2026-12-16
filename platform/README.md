# Execution platform

`xg-go` uses the execution platform to run Agents and their tools in the
configured environment.

| Component | Responsibility |
| --- | --- |
| [Sandbox providers](sandbox/README.md) | Provision and reclaim execution environments and their snapshots. |
| [Execution](execution/README.md) | Bind Agents to their environments, manage execution leases and cancel turns. |
| [Agent runtime guide](docs/agent_runtime_guide.md) | Describe the Agent, sandbox and operation interfaces used by adapters. |

For solver setup, see [OpenCode](agents/opencode-acp/README.md) and
[xiaoO](agents/xiaoo/README.md).
