# xgovernor-bridge-extension

A [Pi](https://github.com/badlogic/pi-mono) extension (`@earendil-works/pi-coding-agent`)
that overrides Pi's built-in tools (`read`, `write`, `edit`, `bash`, `ls`,
`find`, `grep`) so that every file/exec operation is proxied over a local
HTTP bridge instead of touching this `pi` process's own local filesystem.
See `CONTRACT.md` for the exact wire contract and the three required
environment variables.

## How it's loaded

This directory is part of `platform/agents/pi`, this repo's (`xGovernor`) Rust
crate that spawns and drives `pi --mode rpc` as a `RuntimeAdapter`
(`platform/agents/pi/src/lib.rs`). It is loaded as:

```
pi -e platform/agents/pi/extension --mode rpc
```

`platform/agents/pi::PiRuntime::start` sets `XGOVERNOR_BRIDGE_URL`,
`XGOVERNOR_BRIDGE_TOKEN`, and `XGOVERNOR_WORKSPACE_ROOT` on the spawned
process before this extension's default export runs.

**This extension is not meant to be used standalone.** Without those three
env vars (and a running `platform/agents/pi::Bridge` HTTP server on the other
end), it will throw immediately on load.
