# Run management

`RunManager` implements the five typed `RunClient` actions used by the MCP
adapter. It provides durable admission, start-key deduplication, workspace approval,
capability admission, cancellation requests, event cursors and terminal records.
`service::Service` durably accepts a run and launches a detached worker using
the assembled executable. `worker::execute` claims it and runs the configured
algorithm over stdio. An unclaimed run is eligible for interruption
reconciliation after 30 seconds.
The backend is injected as an ExecutionBackend; the library does not implement
a production backend.

SQLite WAL with full synchronous commits is authoritative. Each run has a
directory containing `config.json`, `state.json`, `usage.json`, `events.jsonl`,
`result.json` and `failure.json`. The failure projection is `null` when no
failure is recorded. Admission and run updates refresh these projections from
committed records. Concurrent projections serialize with database writers.
Run IDs are generated locally and never used as caller-controlled filesystem
paths. The deployment is single-user and its run directory must be private.

The worker claims ownership with its PID, kernel boot ID and process start
ticks. Interruption reconciliation records a missing, reused or zombie worker
as `interrupted` with cleanup `unknown`. Cancellation first records `cancelling`
for a run that is still active.
Only the owner may confirm `cancelled` after stopping execution. The first
recorded terminal is immutable. Cleanup status describes actual knowledge and
is separate from execution status.

For a local Git repository, automatic selection prefers worktree when configured.
Use [E2B](../../docs/configuration.md#在-e2b-上运行) for workspace uploads.
The selected backend must declare `PrepareWorkspacePackage` for uploads.
Failed admission never falls through to another backend.

### Local workspace approval

See [upload setup and confirmation](../../docs/configuration.md#本机工作区上传).

The entry and worker need access to the same signing key. Keep the run directory
private so the worker can retrieve its signed preview records after restart.
The preview binds the manifest and the identities of the allowed root and
repository to the selected E2B destination, credential, patch handling and
start key.
Review `workspace.manifest` and the patch destination in `workspace.patch`
with the user. Once they approve, append
`--confirm TOKEN` to the original command using the returned `confirm_token`.
Keep the same start key and arguments. Request a new preview if the workspace,
destination, patch handling, E2B credential or signing key changes.

Forks inherit the recorded run policy.

Configuration is loaded by `Configuration::load`. Backend configuration
and model credentials are resolved on the host. See the
[configuration reference](../../docs/configuration.md#xg-go-配置).

## Execution

The worker establishes a backend lease before root provisioning, renews at one
third of `lease_ttl_ms`, and fails execution if renewal cannot be confirmed.
Backend-owned expiry handles orphan resources after worker disappearance.
A backend lacking leases must omit the capability; runs requiring
`renew_run_lease` are rejected at admission. Runs explicitly permitting such a
backend receive no orphan guarantee from the manager. Reclamation waits for
backend-confirmed job stop; unknown/failed cleanup retains `execution.json`
resource and operation identities plus `cleanup.json`. Cancellation becomes
effective only after the algorithm is stopped and backend cleanup is complete.

Algorithms run as `python3 -u <algorithms_dir>/<namespace>/__main__.py` with a
cleared environment and bounded newline JSON frames. The worker negotiates
`mcts.rpc.v1`, starts the algorithm, dispatches authorized run-owned host calls,
publishes job terminal notifications after receipts, and deduplicates job usage.
Internal lease, reconciliation and cleanup control calls retain bounded deadlines. Mutation intents are journaled before
dispatch; uncertain outcomes are reconciled with the same identity. Unresolved
operations stay journaled through cleanup. The algorithm process group is
stopped before recording a terminal. Linux parent-death signaling also stops
the algorithm leader when its worker is killed.

Completed job
usage is summed once; empty usage is unavailable rather than evidence of zero
model use. In-flight tail usage is retained when reported before cleanup.

Selection payloads are preserved in `selection.json`. A selected branch or
snapshot must be owned by this run; snapshots are forked using the recorded
network policy for diff/export. `workspace.tar`, `workspace-summary.json`,
`selected.patch` and event records remain in the run directory after backend
reclamation. Artifact IDs are relative names scoped to the returned run ID,
not arbitrary host paths. See [how to check local changes](../../docs/usage.md#结果导出与回放).

Lease renewal continues during selected-result diff, snapshot restoration and
workspace export. If delivery fails, the
run is failed with a delivery limitation, while its result retains the selected
candidate, algorithm stop reason, already published artifacts and `selection.json`
reference. That file preserves the original algorithm result, including official
evaluation evidence; delivery failure does not change the evaluation verdict.

For an E2B upload, the worker rebuilds the package from the host
checkout and checks its contents and target against the approval before root
preparation.

The worker runs the algorithm in its
private run directory, which contains the persisted startup configuration.

Plugins send either a text `summary` or a structured `event` in `plugin.progress`.
The `event` field holds a `type` and a `payload` for a node, score, selection,
artifact or plugin extension. The worker checks run and plugin ownership and
rejects extensions outside the plugin's namespace. Lifecycle and execution
events are reserved for the host. MCTS validates its events against its
installed schema inside the plugin process before sending them.

See [E2B settings](../../docs/configuration.md#e2b-配置) for image mappings.

CLI queries (`status`, `result`, `list`) open the run database read-only with a
10-second busy timeout. Writers use WAL and the same timeout. CLI and MCP
queries report the last committed status. Polling a run with a vanished worker
can continue to show it as active. Updates such as cancellation reconcile the
worker state before updating the run. See [scheduled cleanup](../../docs/configuration.md#定期回收).
`xg-go reconcile-usage RUN_ID` also checks for interruption, then reconciles
usage for an interrupted run under its run lock. Subsequent queries reflect the
committed interruption.

Workers disconnect stdio and start a new session. When launching inside a service
manager, place the launcher/worker in a persistent unit separate from polling or
monitoring units: a cgroup-wide stop also kills detached processes in that cgroup.

## Portable run records

`RunManager::export_run` exports a committed snapshot using
`urn:xgovernor:run-record:1`. It writes to a new path with mode `0600`.
The `omitted` array records artifacts excluded by format or size limits
and missing or damaged patches.
See the [viewer format](../viewer/README.md#run-record).

## Unscored candidates

To retain a candidate, supply `candidate_id` on `host.snapshot`. Send a
`candidate` object alongside `plugin.progress.event` with the same
`candidate_id`, the returned state ID as `state_ref`, and `status` set to
`pending`. The worker forks the snapshot to extract the cumulative product
patch. This takes extra backend time and branch capacity. SQLite commits the
patch or an omission reason with the event. To remove the copy after scoring,
send the same identity and snapshot with `status` set to `scored`.
Unscored copies survive cancellation, interruption and backend reclamation
until the run is deleted. Keep the database private.

After termination, `xg-go export RUN_ID --pending NODE_ID --output PATH`
checks the event, size, digest and credentials before writing a separate
JSON file for manual review. These copies are excluded from run artifacts,
automatic application and portable run records.

## Execution recordings

See [recording settings](../../docs/configuration.md#xg-go-配置) and [size limits](../../docs/configuration.md#限制与上限).

When enabled, the worker creates a private `execution-recording.raw.jsonl`
file in each run directory. The file uses
version 1 of the `urn:xgovernor:execution-recording:1` event extension. It
contains the backend capabilities, ordered calls with typed requests and
responses, elapsed microseconds and reported usage, and a terminal marker.
A call dropped by a deadline is marked as abandoned. Workspace upload bytes
are omitted, with their digest and manifest retained.

Recordings may contain private workspace data or execution output. Keep the
raw file in the run directory and use the [replay cleaner](../tests/replay/README.md)
to prepare a shareable fixture. A missing terminal marker indicates an
incomplete recording.
