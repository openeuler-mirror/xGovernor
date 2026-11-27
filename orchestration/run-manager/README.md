# Run management

`RunManager` implements the five typed `RunClient` actions used by the MCP
adapter. It provides durable admission, start-key deduplication, budget approval,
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
backend. Auto selection uses ThinkProcess, E2B, Docker, worktree order, chooses
the first configured backend and then checks admission. Failed admission never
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
repository to the selected E2B destination, credential and start key. Return
the approval fields unchanged, including the service-issued `manifest_ref`.
Changes to the workspace, destination, E2B credential or signing key require a
fresh preview.


`network_policy(source, override)` resolves SWE-bench to offline and DeepSWE to
allow internet; unknown task defaults require an explicit policy. The common
start request already contains the required effective policy and a supplied
value is an explicit override. Persist it before creating any branch. Execution
callers must load that record and use the contract's RPC fork mapping.

Budget approval must match the exact requested limits. Omission and `null`
both mean unlimited. Zero is zero allowance.
`account_usage` accepts cumulative monotonic token and cost usage, records tail
usage and returns whether new work may be admitted. Replayed job usage must be
deduplicated by the worker before computing cumulative totals. Budget exhaustion
does not fabricate a successful execution or an evaluation score.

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
RPC deadlines are clamped to remaining run time and an operation ceiling:
120 seconds for root preparation, fork and snapshot; configured `job_timeout_ms`
(default 1800000, 30 minutes) for agent turns and exec jobs; 30 seconds for other calls. Run reclamation has a separate bounded
120-second deadline so an exhausted search budget does not prevent cleanup.
Internal lease, reconciliation and cleanup control calls retain bounded deadlines. Mutation intents are journaled before
dispatch; uncertain outcomes are reconciled with the same identity. Unresolved
operations stay journaled through cleanup. The algorithm process group is
stopped before recording a terminal. Linux parent-death signaling also stops
the algorithm leader when its worker is killed.

An approved time budget starts at worker claim. Time/cost limits stop new execution admission
and request algorithm cancellation; the worker allows a bounded two-second stop
window and records budget exhaustion without inventing scores. The token limit
rejects new model turns while allowing selection and export operations. Completed job
usage is summed once; empty usage is unavailable rather than evidence of zero
model use. In-flight tail usage is retained when reported before cleanup.

Selection payloads are preserved in `selection.json`. A selected branch or
snapshot must be owned by this run; snapshots are forked using the recorded
network policy for diff/export. `workspace.tar`, `workspace-summary.json`,
`selected.patch` and event records remain in the run directory after backend
reclamation. Files are never applied to a caller workspace. Artifact IDs are
relative names scoped to the returned run ID, not arbitrary host paths.

Selected-result diff, snapshot restoration and workspace export each use
`job_timeout_ms` (default 30 minutes), clamped to the remaining run time.
Delivery shares the configurable long-operation ceiling.
Lease renewal continues while these delivery calls wait. They do not extend the
approved run budget. If delivery fails or times out, the
run is failed with a delivery limitation, while its result retains the selected
candidate, algorithm stop reason, already published artifacts and `selection.json`
reference. That file preserves the original algorithm result, including official
evaluation evidence; delivery failure does not change the evaluation verdict.

For a `local_repository` source, the worker rebuilds the package from the host
checkout and checks its contents and target against the approval before root
preparation. Snapshot sources retain the backend's snapshot identity.
See the [upload flow](../../docs/usage.md#本机工作区上传).

For MCTS finishing, token exhaustion alone does not cancel the algorithm.
After recording all reported usage, the worker rejects new `agent_turn` calls
at the hard token limit; commands, files, forks, snapshots and export remain
available for selection and evaluation. Time/cost exhaustion and user
cancellation retain the bounded cancellation window. MCTS reserves a configured
fraction of each configured limit before stopping expansion, using the same terminal
job usage notifications as the manager. The time limit includes root preparation and startup. The worker passes only
the remaining time in `plugin.start` when there is a limit. MCTS stops expansion when remaining time
reaches its finishing reserve (the same configurable ratio as the token reserve,
default 10% of the starting remaining time). The manager's hard time deadline
still cancels the algorithm, with the existing two-second stop window; finishing
must fit inside the approved time, and already admitted work may spend the reserve.
The worker runs the algorithm in its
private run directory, which contains the persisted startup configuration.

MCTS structured events use the first-version `plugin.progress.summary` carrier:
`mcts.event.v1 ` followed by a JSON event envelope. Before recording it, a
run-owned validator process in the installed algorithm package strictly checks
`resources/events-v1.schema.json`, including public payloads and MCTS extensions.
Invalid envelopes fail execution before event persistence; they do not fall back
to public events. Ordinary MCTS notifications are validated as extensions too.
A dedicated event transport requires a future RPC protocol version.

For prepared SWE-bench E2B roots, `backends[].e2b.image_templates` explicitly
maps configured task image names to administrator-built E2B template IDs. The
host registers these mappings before root preparation. Optional `swebench_python`
selects the host Python containing the SWE-bench harness; absent prerequisites
produce an official-evaluation `not_run` record, independent of search success.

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
