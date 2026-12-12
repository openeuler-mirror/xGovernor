# Own execution backend

`OwnBackend` implements `orchestration_contract::execution::ExecutionBackend`
through the shared execution layer and the selected provider's
`InstanceManager`. The caller supplies the Agent runtime and the admitted
host-only provider configuration.

Create one backend and SQLite store per run. Pass the authenticated platform
owner, persisted run/plugin identities, admitted grants and network policy,
model configuration and Agent bootstrap extensions to `open`. The root is
read-only to algorithm calls. Forks enforce the admitted network policy, and
the run supervisor renews them through the run lease. Use host environment
credentials (`api_key_env`). Strict E2B process cleanup is required.

The CLI opens the run's provider ledger in `platform.sqlite` and shares
deployment capacity with the session service through
`$XGOVERNOR_DATA_DIR/xgovernor.db` (default `~/.xgovernor/xgovernor.db`).
Use the same `XGOVERNOR_E2B_MAX_SANDBOXES_GLOBAL` across both entry points
(default 1024). SQLite serializes admission and retains uncertain reservations
until the owning process confirms cleanup.

Establish `renew_run_lease` before provisioning. The backend persists expiry and
runs its own reaper; the owning host must reopen durable runs after process
restart so expired resources and unresolved operations can be reclaimed.

Use `prepare_root` with an E2B template, exact Git commit, workspace directory
and admitted policy. Offline templates must already contain that commit and
task dependencies. OCI images require an explicit host-resolved mapping through
`register_image_template`; a local Docker image ID cannot be used by E2B.
A trusted host can open a run-owned root through `provision_root` and publish
its initial state with `register_root`. `fork` enforces
exactly the admitted network policy. `inherit_history=false` starts a fresh
Agent on the restored filesystem without inspecting opaque Agent state.
Snapshot metadata expires after 24 hours; call `cleanup` from run reclamation
to delete platform snapshots and stop execution instances. A process crash
requires reclamation, not resuming old jobs. Unresolved operations and resource
identities remain in SQLite; a deadline does not authorize a replacement key.

For Docker, assemble a local provider with snapshots enabled and supply its
manager and Agent runtime to `OwnBackend::open_docker`. Docker requires a preinstalled image reference for
a Git root. Root preparation verifies the requested commit and removes Git
metadata before publishing the snapshot. The host should run the provider's
maintenance and configure its independent expiry sweep.

Mutations are exclusive per branch. Jobs retain their guard until the runtime
and process supervisor report completion. Cancellation returns `Cancelling`
until the job publishes a terminal. Repeated mutation keys replay the original
result and job identity; changed payloads are rejected. Unknown token usage is
an empty usage map.

`diff` compares workspace manifests, reading only changed files. The run
store caches the immutable baseline manifest and tracks temporary branch
release. The provider lifecycle may continue release after the query returns.
See the [configuration reference](../../../docs/configuration.md#后端) for the
distribution's supported backend settings.

```sh
cargo test --locked -p orchestration-backend-own
```

`export_workspace` publishes a complete tar with a byte limit and SHA-256, using
descriptor-relative paths to reject traversal and symlink destinations. It
includes new files and symlinks and applies the same product path rules as
generic patch delivery. It omits the root `.xgovernor`, reserved scratch
directories, and cache directories such as `__pycache__`. It excludes `.git`
unless requested.
Special files are rejected. Over-limit exports never publish a partial
destination. Exported artifacts survive `reclaim_run`. Reclamation waits for
running work and retains unknown resource and operation identities.

Use `--agent opencode` or `--agent xiaoo` with `xg-go run` to choose the solver.
Sign in with that Agent before starting or resuming a run. Snapshots do not
include credentials.

To choose a model for a role, set `algorithm_parameters.mcts.roles` in the
[configuration file](../../../docs/configuration.md). The Agent switches
models before that role's turn. Without a selection, the role uses the message
model and variant from when the same Agent initiated the task, including after
snapshot recovery. If no applicable source is available, it falls back to the
Agent default.
