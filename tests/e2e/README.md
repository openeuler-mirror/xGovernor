# Installed OpenCode entry

This opt-in test requires a production bundle installed into a private
`XG_GO_E2E_HOME`, a configured E2B backend, OpenCode with ACP support, and model
credentials. Missing explicit inputs skip the test with a reason.

Use an offline generic request with a fresh `start_key` and a `local_repository`
source. Review the E2B upload preview and save the approved `workspace.manifest`
as `expected_manifest` at the top level of the request file.
Set `XG_GO_E2E_OPENCODE_REQUEST` to the path of this file and
`XG_GO_E2E_OPENCODE` to the absolute OpenCode executable. Set
`XG_GO_E2E_TIMEOUT` to the allowed monitor duration in seconds (default 3000).

```sh
python3 -m unittest discover -s tests/e2e -v
```

The test installs the plugin and starts OpenCode. The probe calls `xg_go_command`
and checks that the upload manifest matches `expected_manifest` exactly. Only then
does it append `--confirm TOKEN` using `confirm_token` and repeat the command with
the same start key. It uses the configured solver model and retrieves the result.

The host needs permission to create and stop systemd units. Hold the server's
heavy lock and limit the worker and monitoring units together. Keep the private
home and run records until resource identities and evidence have been collected.
