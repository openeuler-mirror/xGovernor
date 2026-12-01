# Orchestration

For installation and operation, see the [installation guide](../docs/install.md),
[command and MCP reference](../docs/usage.md), and
[configuration reference](../docs/configuration.md).

- [Run manager](run-manager/README.md) owns admission, budget, durable run state
  and worker lifecycle.
- [CLI](cli/README.md) and [MCP](mcp/README.md) adapt requests to the same
  application entry. Platform plugins register the MCP application and Skill.
- [Execution contract](contract/README.md) defines the algorithm-facing interface.
  [Own backend](backends/own/README.md) implements it using the platform.
- [Algorithms](algorithms/mcts/README.md), [tasks](tasks/README.md) and the Python
  SDK run in the installed Python environment. The algorithms communicate with
  the worker over stdio.
- The [viewer](viewer/README.md) reads portable run records without execution
  access. [Compatibility tests](tests/README.md) cover the backend interface.

```sh
cargo test --locked -p orchestration-cli -p orchestration-mcp -p orchestration-run-manager
```
