# Execution platform

xg-go and xg-server share the execution platform to run Agents and their
tools in the configured environment.

| Component | Responsibility |
| --- | --- |
| [Sandbox providers](sandbox/README.md) | Provision and reclaim execution environments and their snapshots. |
| [Execution](execution/README.md) | Bind Agents to their environments, manage execution leases and cancel turns. |
| [Agent runtime guide](docs/agent_runtime_guide.md) | Describe the Agent, sandbox and operation interfaces used by adapters. |

Adapter setup is covered in [OpenCode](agents/opencode-acp/README.md),
[Pi](docs/pi_walkthrough.md) and [xiaoO](agents/xiaoo/README.md).
