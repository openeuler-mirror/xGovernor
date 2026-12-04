# MCTS algorithm

Python 3.11+ package `xgovernor-mcts`. Search scheduling is in `engine/`, shared memory in `memory/`, algorithm lifecycle assembly in `bridge/`, and offline drivers in `benchmarks/`.

Run these commands from the repository root.

```sh
python3 -m pip install ./orchestration/sdk ./orchestration/tasks \
    ./orchestration/algorithms/mcts ./orchestration/legacy/opencode-host
python3 -m unittest discover -s orchestration/algorithms/mcts/tests -v
```

The host starts `python3 -m xgovernor_mcts.engine.main --mode sweverified --instance-id <id>` over stdio. SWE dataset loading additionally requires `datasets`. The algorithm uses host capabilities for execution and does not hold model or sandbox credentials. The SDK provides the execution client and stdio transport. The task package provides task operations. MCTS role profiles are in `roles/tasks/`.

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

Search behavior is controlled by run parameters; the authoritative schema is
[run-config-v1.schema.json](resources/run-config-v1.schema.json), which rejects
unknown fields. Beyond the `task` object, the search-related parameters are:

| Parameter | Type / default | Values | Meaning |
| --- | --- | --- | --- |
| `max_iters` | int, required | `>= 1` | Search iteration limit. Expansion stops when `expansion_count` reaches `max_iters + 1`. |
| `branching` | int, required | `>= 1` | Number of children frozen per expansion batch. |
| `max_concurrent` | int, default `3` | `>= 1` | Maximum concurrently running solver jobs. |
| `search_policy` | string, default `default` | `default`, `versioned` | `versioned` rescores the whole tree with the newest oracle after each Author/oracle revision and rebuilds UCT; `default` keeps the legacy per-node evaluation without a global rebuild. |
| `fork_policy` | string, default `fixed` | `fixed`, `dynamic`, `pre_write` | `fixed` forks `branching` siblings statically. `dynamic` lets the fork judge decide whether to keep exploring; it requires the host `job_progress` capability, otherwise it falls back to `fixed`. `pre_write` forks first-depth siblings from the state captured just before the first write (read-prefix fork). |
| `challenge` | bool, default `false` | `true`, `false` | When an entire batch of `branching` leaves is already 1.0, force an Author revision and rescore the whole tree. |
| `challenge_mode` | string, default `any_pass` | `any_pass`, `all_pass` | After a challenge revision, `any_pass` succeeds when any rescored node is 1.0; `all_pass` succeeds only when every candidate node is 1.0. |

Combination rules:

- `challenge=true` is honored only with `fork_policy=fixed` or
  `fork_policy=pre_write`; otherwise it is disabled with a progress note.
- `fork_policy=dynamic` downgrades to `fixed` when the host does not grant
  `job_progress`.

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

A failed host job during an Author or Solver turn is recorded as a failed node
with a `turn_failed` extension event. Failed expansion paths have no candidate
state or score and are not expanded again; other paths continue. A failed Author
revision retains the previous oracle. If the initial Author cannot produce an
oracle, Solver paths cannot be evaluated. Finishing selects only evaluated
candidates and uses the usual export and official evaluation steps. With none,
the result completes with `stop_reason=no_candidates`, an empty candidate list,
and the failure reasons; it does not invent a solution or test score.
