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

Backend registrations contain actual capabilities supplied by each configured
backend. Auto selection uses worktree for local Git repositories when running
xg-go locally with worktree configured. For other runs it chooses the
first configured backend in ThinkProcess, E2B, Docker, worktree order
and then checks admission. Failed admission never
falls through to another backend. Local workspace uploads require the selected
backend to declare `PrepareWorkspacePackage`.

### Local workspace approval

The installer creates a private signing key and adds
`workspace_approval_key_ref` to the configuration. For a manual deployment,
generate 32 random bytes in a service-owned `0600` file and configure
`"workspace_approval_key_ref": "file:/absolute/path/to/workspace-approval.key"`.
The entry and worker need access to the same key. Keep the run directory
private so the worker can retrieve its signed preview records after restart.

The preview binds the manifest and the identities of the allowed root and
repository to the selected E2B destination, credential and start key.
Review `workspace.manifest` with the user. Once they approve, append
`--confirm TOKEN` to the original command using the returned `confirm_token`.
Keep the same start key and arguments. Request a new preview if the workspace,
destination, E2B credential or signing key changes.


Runs default to internet access. An explicit network
policy overrides the default. Forks inherit the recorded run policy.

Configuration is loaded by `Configuration::load`. See the
[configuration reference](../../docs/configuration.md). Backend configuration
and model credentials are resolved on the host.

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
reclamation. Files are never applied to a caller workspace. Artifact IDs are
relative names scoped to the returned run ID, not arbitrary host paths.

Lease renewal continues during selected-result diff, snapshot restoration and
workspace export. If delivery fails, the
run is failed with a delivery limitation, while its result retains the selected
candidate, algorithm stop reason, already published artifacts and `selection.json`
reference. That file preserves the original algorithm result, including official
evaluation evidence; delivery failure does not change the evaluation verdict.

For a `local_repository` source, the worker rebuilds the package from the host
checkout and checks its contents and target against the approval before root
preparation. Snapshot sources retain the backend's snapshot identity.
See the [upload flow](../../docs/usage.md#本机工作区上传).

The worker runs the algorithm in its
private run directory, which contains the persisted startup configuration.

MCTS structured events use the first-version `plugin.progress.summary` carrier:
`mcts.event.v1 ` followed by a JSON event envelope. Before recording it, a
run-owned validator process in the installed algorithm package strictly checks
`resources/events-v1.schema.json`, including public payloads and MCTS extensions.
Invalid envelopes fail execution before event persistence; they do not fall back
to public events. Ordinary MCTS notifications are validated as extensions too.
A dedicated event transport requires a future RPC protocol version.

For prepared E2B roots, `backends[].e2b.image_templates` maps task image names to E2B template IDs.

CLI queries (`status`, `result`, `list`) open the run database read-only with a
10-second busy timeout. Writers use WAL and the same timeout. CLI and MCP
queries report the last committed status. Polling a run with a vanished worker
can continue to show it as active. Updates such as cancellation reconcile the
worker state before updating the run. On the host, `xg-go reap` reconciles
worker state for the configured E2B deployment and attempts resource cleanup.
`xg-go reconcile-usage RUN_ID` also checks for interruption, then reconciles
usage for an interrupted run under its run lock. Subsequent queries reflect the
committed interruption.

Workers disconnect stdio and start a new session. When launching inside a service
manager, place the launcher/worker in a persistent unit separate from polling or
monitoring units: a cgroup-wide stop also kills detached processes in that cgroup.

## Portable run records

`RunManager::export_run` exports a committed snapshot using
`urn:xgovernor:run-record:1`. It writes to a new path with mode `0600`.
The `omitted` array records artifacts excluded by format or size limits.
See the [viewer format](../viewer/README.md#run-record).

## Unscored candidates

For managed generic MCTS runs, the worker forks each pending solver snapshot
to extract the cumulative product patch. This takes extra backend time and
branch capacity. SQLite commits the patch or an omission reason with the
`pending_score` event. A solver evaluation or score deletes the copy.
Unscored copies survive cancellation, interruption and backend reclamation
until the run is deleted. Keep the database private.

After termination, `xg-go export RUN_ID --pending NODE_ID --output PATH`
checks the event, size, digest and credentials before writing a separate
JSON file for manual review. These copies are excluded from run artifacts,
automatic application and portable run records.

## Execution recordings

Set `"record_execution": true` in the configuration to record execution
backend activity for newly started runs. The worker creates a private
`execution-recording.raw.jsonl` file in each run directory. The file uses
version 1 of the `urn:xgovernor:execution-recording:1` event extension. It
contains the backend capabilities, ordered calls with typed requests and
responses, elapsed microseconds and reported usage, and a terminal marker.
A call dropped by a deadline is marked as abandoned. Workspace upload bytes
are omitted, with their digest and manifest retained.

Recordings may contain private workspace data or execution output. Keep the
raw file in the run directory and use the [replay cleaner](../tests/replay/README.md)
to prepare a shareable fixture. The recording is capped at 16 MiB. A missing
terminal marker indicates an incomplete recording.
