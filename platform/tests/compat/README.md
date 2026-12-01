# Platform agent compatibility tests

The Linux matrix exercises the public execution startup functions with the
OpenCode, xiaoO, and Pi adapters. The model service listens only on loopback.
OpenCode uses an HTTP/SSE peer, xiaoO uses an ACP peer, and Pi model requests
run through the locked native Pi extension. Pi installation and startup
fault injection reuse the existing `fake_pi` binary.

The static and installation checks run with `cargo test --workspace` and
require Python 3.11 at `/usr/bin/python3`. The native matrix also needs
Node 22 and the locked Pi CLI. From the workspace root run

```sh
npm ci --prefix platform/agents/pi/extension
cargo test --locked --offline -p platform-compat --test matrix -- --include-ignored
```

Set `COMPAT_PI_EXTENSION` to an absolute extension directory if installing
the locked dependencies in a separate directory. Its `node_modules/.bin/pi`
must resolve to the locked executable.
