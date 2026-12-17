# Orchestration contract

This crate contains shared types and the `execution::ExecutionBackend` trait.
It does not implement execution or run management. `run` defines the five shared
entry actions: start, status, cancel, result and list. `event` defines durable,
cursor-addressable run events and namespaced algorithm extensions.

`rpc` maps execution requests and job notifications to the existing
`mcts-rpc-v1` JSON-RPC shape. `plugin.*` remains the algorithm lifecycle wire
spelling. Algorithm-specific configuration belongs in
`config.algorithm.parameters`, under a versioned namespace and schema.
The backend's `execution::ForkRequest.network_policy` is a required
`NetworkPolicy` with no default. Run management loads the effective policy from
the persisted run record (resolved task default or user override).
Algorithm plugins cannot pass `offline` to `host.fork`. Run management
authorizes the run ID and applies the persisted policy to every branch.
Host-initiated branches, including scoring and official evaluation, use
`RunConfig::fork_request` with that same recorded configuration, regardless of
whether conversation history is inherited. There is no evaluation exception.

On the wire, `Unsupported` is classified as `INCOMPATIBLE_PROTOCOL` (-32008):
the existing vocabulary includes required capability unavailable in this class.
It does not redefine -32008 as a new error. `data.kind = "rejected"` and
`data.code = "unsupported"` identify the backend capability rejection, while
protocol/version incompatibility retains the existing class meaning.

Mutation keys are scoped by run and method, survive uncertain results, and are
retained until run reclamation. Same key with changed arguments conflicts.
An unknown outcome carries its operation identity; the host uses `reconcile`
with that identity before retry or cleanup. `Pending` and `Unknown` are not
success or evidence of absence. `wait_job` and `reconcile` are backend-side
queries, not additional algorithm RPCs.

Agent turns and commands return receipts, followed by ordered `host.job.*`
notifications. Nonzero command exit is completed execution; execution timeout,
transport failure and cancellation cannot be converted into a zero score.
Cancellation acceptance is distinct from confirmed stop. Cleanup waits for
confirmed stop, retains unresolved resource identities, and preserves selected
snapshots and artifacts for their recorded lifetime.

Implementations enforce ownership, capability admission, branch exclusivity,
finite deadlines, snapshot consistency and the requested network policy. A
capability declaration describes actual guarantees, including deployment
isolation. Unsupported requirements are rejected without fallback. Model
credentials belong to the host/Agent adapter and must not enter branch files,
conversation state, event payloads or logs.

Run management also uses four host-only operations; they are not algorithm
RPC methods. `PrepareRoot` accepts an image/template reference, Git repository
and immutable commit or existing snapshot, working directory, and the recorded
network policy. It returns an immutable snapshot owned by this run. Workspace
packages carry `content_base64`, the complete structured `manifest`, and
`confirmation` (SHA-256 of that manifest). `PrepareWorkspacePackage` explicitly
advertises this source in addition to `PrepareRoot`; backends omitting it must
reject it as Unsupported. Validate bounded archive bytes, archive digest, every
manifest file and the confirmation binding before provisioning. The manifest
contains the selected provider and non-secret configuration fingerprint; the
entry must revalidate both against current configuration and recheck source
contents before acceptance. A confirmed package is immutable input, not permission
to read arbitrary host paths. Upload into operation-owned sandbox staging, use
the safe extractor to atomically publish a fresh workspace, remove staging on
success or failure, and return a run-owned immutable snapshot. Never return a
partial root. Package bytes must not enter durable mutation arguments, logs or
run records; persist only their digest and manifest/confirmation identity. The
worker prepares the approved snapshot again from the local repository before
upload. Archive bytes are held in memory for the operation and discarded when
consumed. The run-manager configuration provides the initial task root description.

`RenewRunLease` establishes the lease before root provisioning and renews it
periodically with positive `ttl_ms`. Each renewal uses a new idempotency key;
retrying an old key returns its original expiry. The backend independently stops
jobs and reclaims all run resources after expiry. `ReclaimRun` waits for in-flight
jobs to stop before release, returning complete, unknown or failed. Unknown and
failed results retain resource identities; a complete result has none. Artifacts
already exported to the run directory survive reclamation. A backend without
leases omits `RenewRunLease`; admission checks the run requirements and never
silently ignores a required lease. Default trait implementations explicitly
reject these added capabilities as Unsupported.

`ExportWorkspace` takes a run-owned snapshot or branch and a manager-authorized
run directory, relative destination and byte limit. It writes a consistent,
complete tar archive containing tracked and new files, excluding `.git` by
default; `include_vcs_metadata` explicitly includes repository metadata. Paths
must stay within the run directory without symlink escape. Publish atomically;
never overwrite another operation's destination. Return archive size, regular
file count and lowercase SHA-256. Exceeding the archive limit returns
`ExportTooLarge` (wire invalid params, `data.code=export_too_large`) without a
partial destination. The existing `diff` continues to supply patches.

All four entries use mutation contexts and the existing idempotency, timeout,
ownership and outcome-unknown reconciliation rules. Their method identities are
`host.prepare_root`, `host.renew_run_lease`, `host.reclaim_run` and
`host.export_workspace`; typed successful reconciliation results are included in
`MutationResult`. They do not change existing methods' behavior.

The algorithm wire uses `rpc::WireCapability`, including `job_progress`, while
backend declarations use `execution::Capability`. Host-only root, lease, reclaim
and export capabilities never enter algorithm handshakes. `job_progress` is only
advertised by a host that actually delivers progress; its payload matches the
algorithm registry's usage and batch accounting. Output deltas require a nonempty
stream name. Backend cancellation distinguishes cancelling, stopped, completed
and failed; the wire maps stopped to failed (confirmed cancellation), preserves
completed for a job that already finished, and never sends `stopped`.

Algorithm lifecycle response types retain their existing status vocabulary;
`AlgorithmRunStatus` excludes the manager-only interrupted state. Wait results
preserve optional reason, findings and required_input.

An uncertain mutation is reconciled under its original identity within bounded
backend-call deadlines. If still unresolved, the worker terminates the algorithm
and records a failed run and the unresolved operation/resource identities before
cleanup. It sends no ordinary RPC error that could encourage a new-key retry.
`RpcError::try_from` rejects OutcomeUnknown so callers must handle this explicitly.

Run admission rejects with `run::RunError` (`code`, `message`) and no run ID.
CLI emits that JSON; MCP and session adapters carry the same JSON rejection.
Backend selection, capability mismatch, workspace approval mismatch and
start-key conflicts have stable codes. Isolation satisfaction is ordered none,
workspace, container, sandbox: bare worktrees have no security isolation, Docker
shares the host kernel (container), E2B supplies the sandbox boundary. Declarations
must reflect deployment guarantees. Requirements include `can_reset_history`;
false-history scoring must be rejected at admission if the backend lacks it.

Completed jobs carry optional `outcome`. A missing
outcome means natural completion. `max_turns` means that the adapter denied
another model step. `model_output_limit` means the final response reached the
model output limit and carries `truncated: true`. Both preserve `output` and
`usage`. An incomplete turn can contribute an immutable workspace deliverable
that passes independent scoring. Final selection records the stop reason.
A failed job keeps the failure and usage and may include `partial_output`
with text received before failure.

Host requests can omit `timeout_ms` when no workload deadline is required.
An explicit value is a positive number of milliseconds. Timeout and uncertain
mutation handling do not replace explicit cancellation confirmation.
`ExportWorkspaceRequest.max_bytes` is optional. A configured limit rejects
oversized archives without publishing partial output.

## Control workspace tools for one turn

Add `tool_policy` to the parameters of `host.agent_turn`. This example
allows reads, asks before writing and blocks shell commands.

```json
{"tool_policy": {"read": "allow", "write": "ask", "exec": "deny"}}
```

Each omitted category defaults to `allow`. Set `exec` to `deny` if you need
to prevent writes through shell commands.

With `ask`, the host sends your algorithm a `plugin.permission` request.
It includes the run, branch and job IDs, the tool category, a title and
the affected paths. Reply with the same JSON-RPC ID and either `allow`
or `reject`. For example, to reject request `manager-permission-0`, send

```json
{"jsonrpc":"2.0","id":"manager-permission-0","result":{"decision":"reject"}}
```

The host waits indefinitely by default. Set `limits.permission_timeout_ms`
to reject unanswered requests after that many milliseconds.

A rejected tool does not run. The turn ends with `policy_rejected`
in `host.job.completed`.

ACP searches count as reads. Edits, moves and deletions count as writes.
The policy leaves `think`, `switch_mode` and `fetch` available.
The host rejects requests with a missing or unknown kind, including `other`.
