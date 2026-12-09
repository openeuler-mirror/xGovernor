# Coding tasks

`xgovernor-tasks` provides task loading, preparation, scoring, export and official evaluation through the Python execution SDK.

```sh
python3 -m pip install ./orchestration/sdk ./orchestration/tasks
python3 -m unittest discover -s orchestration/tasks/tests -v
```

| Directory | Mode | Scope |
| --- | --- | --- |
| `generic/` | `generic` | Author-generated verify.sh and repository artifacts |
| `common/` | — | Registration and execution/scoring helpers |

Task operations are `describe`, `prepare`, `evaluate`, `export` and `official_evaluate` in `common/interface.py`. Export and official evaluation use a candidate ID and a live branch. For generic tasks, `TaskPaths` identifies the workspace and repository in the execution environment.

Execution idempotency keys use a branch or immutable-state scope and a stable
logical operation identity. Scoring and artifact reads run on dedicated forks;
retries on the same fork reuse their keys, while a new evaluation uses a new
fork. Command payloads, paths and Author requests distinguish operations within
one scope; wait budgets and wall-clock timestamps do not identify an operation.
Official evaluation uses a stable branch and candidate run ID so retrying it preserves
the harness command. Backend argument-conflict checks remain authoritative.
