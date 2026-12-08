# xGovernor

[简体中文](README.zh-CN.md)

xGovernor's orchestration layer, xg-go, uses a selectable algorithm to
coordinate multiple Agents and branches on coding tasks in isolated
environments. It delivers a patch and run record for review. MCTS is the
algorithm included in the bundle.

## Components

| Module group | Role |
| --- | --- |
| [Execution platform](platform/README.md) | Execution environments, operations, checkpoints and Agent adapters shared by both products. |
| [Orchestration](orchestration/README.md) | Run management, algorithms, tasks, and the xg-go CLI, MCP server, plugins, Skill and [replay viewer](docs/viewer.md). |
| [Session service](session/server/README.md) | xg-server provides HTTP/SSE sessions and hosts xg-go runs using an installation on the same machine. |

```mermaid
flowchart TD
    Agent[OpenCode, xiaoO, dsh] --> Go[xg-go]
    Shell[Command line] --> Go
    Client[HTTP or MCP client] --> Server[xg-server]
    Server --> Go
    Server --> Platform[Shared execution platform]
    Go --> Platform
```

## Quick start

1. Install xg-go as described in the [installation guide](docs/install.md),
   configure the model and E2B credentials, and run the greeting example to
   verify the installation.
2. To host and manage multiple Agents centrally on a server, install and deploy
   xg-server as described in [deployment and operations](docs/deploy.md).

## Documentation

- [Installation guide](docs/install.md): install, configure, first run, agent plugins
- [Usage guide](docs/usage.md): commands, plugins, results and replay, known limitations
- [Configuration reference](docs/configuration.md)
- [Deployment and operations](docs/deploy.md): xg-server, uninstall checks, experimental backends
- [Building from source](docs/build.md)
- Developer documentation
  [protocols](docs/protocols.md), [protocol boundaries](docs/protocol_boundaries.md),
  [dependencies](docs/transitional_dependencies.md) and [session HTTP API](session/docs/http_api.md)

## License

[Mulan Permissive Software License, Version 2](License/LICENSE).
