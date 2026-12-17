# MCTS algorithm

Python 3.11+ package `xgovernor-mcts`. Search scheduling is in `engine/`, shared memory in `memory/`, algorithm lifecycle assembly in `bridge/`, and offline drivers in `benchmarks/`.

Run these commands from the repository root.

```sh
python3 -m pip install ./orchestration/sdk ./orchestration/tasks \
    ./orchestration/algorithms/mcts ./orchestration/legacy/opencode-host
python3 -m unittest discover -s orchestration/algorithms/mcts/tests -v
```

The host starts `python3 -m xgovernor_mcts.engine.main --mode generic --task-id <id> --goal <goal>` over stdio. The algorithm uses host capabilities for execution and does not hold model or sandbox credentials. The SDK provides the execution client and stdio transport. The task package provides task operations. MCTS role profiles are in `roles/tasks/`.

For durable runs, set `algorithms_dir` to `orchestration/algorithms` and install
the four packages in the `python3` environment used by run management. The
manager invokes `mcts/__main__.py` in the private run directory. It reads that
run's persisted `config.json`.
Use `config.algorithm.namespace: "mcts"`, `version: "1"`,
`schema: "urn:xgovernor:mcts:run-config:1"` and parameters such as:

```json
{
  "max_iters": 1,
  "branching": 1,
  "max_concurrent": 1,
  "task": {"mode": "generic", "arguments": {"task_id": "repair"}}
}
```

The parameter schema is [run-config-v1.schema.json](resources/run-config-v1.schema.json).
Task arguments go to the task loader. The generic task uses the run goal.

## MCTS run parameters

The xg-go entry point accepts `--preset Low|Medium|High|Custom` (case-insensitive) or
`algorithm_parameters.preset` in a start request. It expands the selected preset
before sending the run to MCTS. Custom uses the active xg-go configuration. See the [preset table](../../../docs/usage.md).

Search behavior is controlled by run parameters; the authoritative schema is
[run-config-v1.schema.json](resources/run-config-v1.schema.json), which rejects
unknown fields. Beyond the `task` object, the search-related parameters are:

| Parameter | Type / default | Values | Meaning |
| --- | --- | --- | --- |
| `max_iters` | int, required | `>= 1` | Search iteration limit. Expansion stops when `expansion_count` reaches `max_iters + 1`. |
| `branching` | int, required | `>= 1` | Number of children frozen per expansion batch. |
| `max_concurrent` | int, default `3` | `>= 1` | Maximum concurrently running solver jobs. |
| `scheduling_policy` | string, default `auto` | `auto`, `async`, `batch` | Pipeline fixed-width expansions when compatible, or force the original batch scheduler with `batch`. |
| `search_policy` | string, default `default` | `default`, `versioned` | `versioned` rescores the whole tree with the newest oracle after each Author/oracle revision and rebuilds UCT; `default` keeps the legacy per-node evaluation without a global rebuild. |
| `fork_policy` | string, default `fixed` | `fixed`, `dynamic`, `pre_write` | `fixed` schedules `branching` siblings per batch. `dynamic` lets the fork judge decide whether to keep exploring and falls back to `fixed` without host `job_progress`. `pre_write` starts one solver at the root and schedules siblings on a recognized write-tool event. |
| `challenge` | bool, default `false` | `true`, `false` | When an entire batch of `branching` leaves is already 1.0, force an Author revision and rescore the whole tree. |
| `challenge_mode` | string, default `any_pass` | `any_pass`, `all_pass` | After a challenge revision, `any_pass` succeeds when any rescored node is 1.0; `all_pass` succeeds only when every candidate node is 1.0. |
| `early_stop` | boolean, `true` in new xg-go installations, `false` when omitted | `true`, `false` | Stop when the full-score threshold is met and the Author is idle. |
| `early_stop_patience` | integer, default `3` | `>= 1` | A threshold of N requires one full-score Solver and at least N − 1 of its direct children scoring 1.0. |

### Scheduling and early stopping

`auto` and `async` pipeline fixed branching with multiple solver slots across
Low, Medium, High and Custom runs. Single concurrency, Challenge, dynamic and
pre-write forks keep their previous schedulers. Explicit `async` reports the
reason for falling back. Use `--param scheduling_policy=batch` to wait for
all siblings before expanding another parent.

Each reservation spends one expansion and queues all siblings in FIFO order.
When a slot opens, completed nodes can expand while siblings are still running.
The scheduler prefers shallower candidates, then UCT path order with node ID
as the tie breaker. It protects one expansion per shallower in-flight node
before going deeper. A new `versioned` Oracle pauses dispatch, drains running
work and rescores the tree before resuming the reserved queue.

In a pipeline, `batch_id` and `round` denote logical expansion groups that
can overlap. The `scheduler` extension records reservations, dispatches,
wait reasons, queue and slot counts, early stopping and cleanup. Compare
`parent_choice`, `scheduler` and `node_stage` (forking) timestamps for dispatch
latency.

New xg-go installations enable early stopping for Agent and CLI runs across
all presets. Upgrades preserve the existing configuration. Pass
`--param early_stop=false` to disable it for one run.
By default, one Solver and two of its direct children must each score 1.0
under the latest Oracle. This can happen in two batches. The initial root
does not count. A chain of three nodes does not qualify. A threshold of 1
requires only one eligible full-score Solver.
Challenge runs first. In `versioned` mode, the
coordinator checks the tree after rescoring. In `default` mode it uses existing
evaluations for the latest revision only.

While memory merges, unread findings or an Author turn are pending, search
continues. A failed Author update disables early stopping for
the rest of the run. On early stop, the usual selector considers eligible full
scores across the entire tree at that revision. The `search_stopped` event
records `early_stop_satisfied`, the triggering nodes (parent first, then its
direct children in `consecutive_nodes`), patience, Oracle version, and used
and remaining expansion counts. Pipeline checks also run during active work.
Once confirmed, early stopping discards queued work and requests cancellation
of outstanding Solver turns and evaluations. It waits for terminal notifications
before releasing branches, even when cancellation is unavailable. Late results
are excluded. Remaining expansions may be zero if the last group was reserved
but still running. Exhausting both work and budget yields `node_budget`.

Combination rules:

- `challenge=true` is honored only with `fork_policy=fixed` or
  `fork_policy=pre_write`; otherwise it is disabled with a progress note.
- `fork_policy=dynamic` downgrades to `fixed` when the host does not grant
  `job_progress`.

**Known read-prefix limitation.** A live `pre_write` fork requires solver tool events
from the host. The worktree backend did not grant `job_progress` in run
`6229a867-bbe6-45b2-8569-19ee1cb4712a`. Shell writes also escape detection because
the coordinator matches tool names such as `edit`, `write`, and `apply_patch`.
Without a matching event, it schedules the remaining siblings from the root once
the first solver finishes successfully, provided the search is still active.

The first stdio version transports structured events in the existing progress
summary with the prefix
`mcts.event.v1 ` followed by a JSON contract event payload. A dedicated event
transport awaits a future protocol version. Before persistence the manager
strictly validates the entire envelope against the installed events schema;
invalid or unknown payloads fail the run and are never written as public events.
The manager persists
node, score, selection and artifact events using the common contract types;
MCTS expansion, oracle revisions and stop details use version 1 of the
[MCTS event extension schema](resources/events-v1.schema.json). Legacy progress
notifications remain namespaced extensions. Lifecycle events belong to the
manager. Artifact references are published by the manager after export.

Failed Solver paths are excluded from expansion and selection. Other paths
continue, including when the host rejects a search branch fork. Failure to
publish the initial oracle stops the search and cancels active Solver jobs.

The Author keeps one live branch from initialization through revisions and
final selection. Each published oracle has a snapshot for scoring and recovery.
An invalid or interrupted revision discards the affected session. The next
revision or review can resume from the last published snapshot.

Before selection, the coordinator cancels pending memory work, waits for
active Author turns, and handles any remaining `versioned` retests.
The selector compares each
candidate against the clean search root on an isolated branch. It deduplicates
the resulting product diffs and sends only distinct patches and the task to
the Author session for review. The selector profile supplies the review rules.
The run releases the Author branch at shutdown.

When the search finishes with an eligible candidate, it uses the usual export
and official evaluation steps. If no candidate is eligible, the run ends in
`failed`. When a node failed, the failure message identifies the first failure
observed by the search and includes the first line of its cause.
