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
| [Orchestration](orchestration/README.md) | Run management, algorithms, tasks, and the xg-go CLI, MCP server, plugins, Skill and replay viewer. |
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

The xg-go Linux bundle includes its private Python environment and plugin
assets. Build xg-server and its Pi worker separately. Docker images and E2B
templates are prepared separately for the tasks that need them.

## Status

- xGovernor is in preview and supports Linux on x86_64 and aarch64. Build
  from source to create an installable bundle. RPM packages will be available
  in a later release.
- The CLI, local MCP and the OpenCode, xiaoO and dsh entry integrations have
  been verified. xg-server serves HTTP MCP and runs the `/xg-go` command in
  a session. The session command has been verified with Pi on E2B. Session
  clients submit run settings in the `ext.xg_go` field.
- OpenCode execution with E2B and Docker has been verified. Worktree execution
  has also been verified with a host that provides an outer sandbox. The
  bundled xg-go CLI configures E2B and Docker, with OpenCode as the default
  solver and the xiaoO ACP preview as an option. xg-server can host xiaoO
  sessions alongside Pi.
- Use E2B in production. Docker and worktree are experimental and can require
  manual cleanup after an interruption. See the
  [experimental backends](docs/install.md#实验后端) for supported features,
  requirements and known issues.
- Task modes include generic coding tasks, SWE-bench and DeepSWE. The
  optional ZSoft mode requires externally supplied task bundles, as
  described in the [configuration guide](docs/configuration.md#任务和镜像).

## Quick start

Follow the [installation guide](docs/install.md) to build and install xg-go,
configure model and E2B credentials, then run the greeting example. Review the
result in the viewer before applying the patch.

## Documentation

- [Installation and server deployment](docs/install.md)
- [CLI, MCP, plugins and run results](docs/usage.md)
- [Configuration and credentials](docs/configuration.md)
- Developer documentation
  [protocols](docs/protocols.md), [protocol boundaries](docs/protocol_boundaries.md),
  [dependencies](docs/transitional_dependencies.md) and [session HTTP API](session/docs/http_api.md)

## License

[Mulan Permissive Software License, Version 2](License/LICENSE).
