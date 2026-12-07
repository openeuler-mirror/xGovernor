# xg-go CLI

See the [user command reference](../../docs/usage.md) and
[installation guide](../../docs/install.md).

`orchestration-cli` builds the `xg-go` native binary. The launcher in the
distribution sets PATH for its private Python environment. Shared admission
decodes CLI and MCP requests into the same run contract. `worker` is an internal
subcommand invoked through the accepted run's durable service record.

```sh
cargo test --locked -p orchestration-cli
```

## Export and view run records

Use `xg-go view` to open the configured runs directory in the browser. See the
[replay guide](../../docs/viewer.md) for access and deployment, and the
[usage guide](../../docs/usage.md#结果导出与回放) for exporting records.

## Schedule E2B expiry cleanup

See [cancellation and reclamation](../../docs/usage.md#取消与清理). The reaper opens
the run's resource journal under its execution lock and checks ownership and
lease expiry. Run it with the same configuration and data directory as the
worker.

The [distribution builder](distribution/build.py) defaults to the host
architecture. To cross-build, set up Cargo's linker and standard library for
the destination, then pass `--target aarch64-unknown-linux-gnu` or
`--target x86_64-unknown-linux-gnu`. The target determines the archive name,
manifest architecture and runtime dependency platform.
