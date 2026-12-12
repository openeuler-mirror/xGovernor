# xGovernor

[简体中文](README.zh-CN.md)

`xg-go` can have coding agents try several approaches to the same task in parallel.
It uses the bundled MCTS search algorithm to compare scores and pick a patch for you to review alongside the run record.

## Quick start

Only run `xg-go` on code you trust. The agent can run commands with your permissions and access the network.

1. [Install `xg-go`](docs/install.md) and select an agent you've set up with a model.
2. [Run the greeting example](docs/install.md#第一次运行) to have the agent add an exclamation point.

A successful check prints one line.

```text
ok
```

## Next steps

- [Run a task in your own repository](docs/usage.md) or [replay a run](docs/viewer.md)
- [Change your settings](docs/configuration.md)
- [Deploy `xg-server`](docs/deploy.md)
- [Build from source](docs/build.md)

## Project structure

- [Execution platform](platform/README.md) provides the environments where agents and their tools run.
- [Orchestration](orchestration/README.md) schedules work using search algorithms and records each run.
- [Session service](session/server/README.md) uses `xg-server` to manage sessions and host tasks.

## License

[Mulan Permissive Software License, Version 2](License/LICENSE)
