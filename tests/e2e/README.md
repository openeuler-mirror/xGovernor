# Installed OpenCode entry

This opt-in test requires a production bundle installed into a private
`XG_GO_E2E_HOME`, a configured E2B backend, OpenCode 2.2.6 or later, and model
credentials. Missing explicit inputs skip the test with a reason.

Set `XG_GO_E2E_OPENCODE_REQUEST` to an approved offline generic task request and
`XG_GO_E2E_OPENCODE` to the absolute OpenCode executable. Set
`XG_GO_E2E_TIMEOUT` to the allowed monitor duration in seconds (default 3000).

```sh
python3 -m unittest discover -s tests/e2e -v
```

The test installs the plugin, starts OpenCode and uses its MCP tools to start
the task and retrieve the completed result. The probe uses the configured solver
model through xg-go. Reuse the request's start key to inspect an existing run.

The host needs permission to create and stop systemd units. Hold the server's
heavy lock and limit the worker and monitoring units together. Keep the private
home and run records until resource identities and evidence have been collected.
