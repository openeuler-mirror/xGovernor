# xGovernor

[简体中文](README.zh-CN.md)

`xg-go` can have coding agents try several approaches to the same task in parallel.
It uses the bundled MCTS search algorithm to compare scores and pick a patch for you to review alongside the run record.

## Quick start

Linux worktree runs require `bubblewrap` and user namespaces by default. Run `xg-go check` to verify your setup.
Delegated commands share the host network. The agent itself runs on the host, so use a regular account and trusted code.
On macOS, worktree commands run without filesystem isolation. See [worktree settings](docs/configuration.md#worktree-命令隔离).

1. [Install `xg-go`](docs/install.md) and select an agent you've set up with a model.
2. [Run the greeting example](docs/install.md#第一次运行) to have the agent add an exclamation point.

A successful check prints one line.

```text
ok
```

## Next steps

- [Run a task in your own repository](docs/usage.md) or [replay a run](docs/viewer.md)
- [Change your settings](docs/configuration.md)
- [Build from source](docs/build.md)

## Project structure

- [Execution platform](platform/README.md) provides the environments where agents and their tools run.
- [Orchestration](orchestration/README.md) schedules work using search algorithms and records each run.

## License

[Mulan Permissive Software License, Version 2](License/LICENSE)
