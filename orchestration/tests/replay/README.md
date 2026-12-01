# Offline execution replay

Run the replay gate from the repository root with:

```bash
cargo test --locked -p orchestration-run-manager --test execution_replay
```

The tests start a real algorithm process and run the normal durable worker with
an injected replay backend. The backend compares each business request to its
recorded counterpart and uses the recorded response. The first mismatch
includes the call, execution method and JSON Pointer to the differing field.
An unread suffix also fails the test. The gate checks fixture contents before
replay and uses no credentials, model access or cloud SDK.

The sample algorithm waits for a plain-text reply to one Agent turn, then
writes and reads back one file in a tiny uploaded Git workspace. The worker
verifies selection, patch delivery, archive export and cleanup
through its usual entry points. A temporary copy of the algorithm changes
its Agent input to exercise the mismatch detector. Repeated capability reads
must agree with the recording header. Run-local IDs, delivery deadlines,
lease timestamps and worker-generated counters are normalized. Polling and
repeat renewals can vary with scheduling. Requests for unissued jobs, terminal
results, and lease settings still have to match.

To regenerate the normal fixture, use `scenario.json` and the algorithm under
`algorithms/` with recording enabled. Initialize a Git repository containing
a staged `answer.txt` with the bytes `0\n`, and point the request at that
workspace. Set `job_timeout_ms` to 200000, `limits.host_operation_timeout_ms` to 120000, and `export_max_bytes` to 268435456. After the recorded run completes, pass the sealed recording and
its workspace archive to the cleaner:

```bash
python3 orchestration/tests/replay/clean.py \
    --recording "$run_dir/execution-recording.raw.jsonl" \
    --archive "$run_dir/workspace.tar" \
    --output normal.json
python3 orchestration/tests/replay/clean.py --check normal.json
```

Keep the raw file and export private. The cleaner replaces run and resource
identifiers and local paths, keeps only the expected short reply, and verifies
the synthetic workspace payload before rebuilding a reproducible archive.

For the other fixtures, set the start request's `content` to the scenario
below. When cleaning, pass the same value as `--scenario` and provide the
archive only for the cases that export one.

| Scenario | Recording input |
| --- | --- |
| `turn_failure` | Refuse the Agent's model request at the local provider boundary. The run must receive a failed job. |
| `budget` | Approve a one-token budget. A real turn accounts for usage, the next turn is refused, and the selected workspace is exported. |
| `no_candidate` | Allow the algorithm to complete without choosing a branch. |
| `cancelled` | Cancel the running request after the algorithm reports `Waiting for cancellation`. |

## Historical selection baseline

With the SDK, tasks and MCTS packages from this checkout importable, run:

```bash
python3 orchestration/tests/replay/selection_baseline.py
```

Use `--from-progress` with read-only archived progress JSONL files to convert
a single-patch selection or a recorded selector failure with a confirmed
fallback. The baseline uses the archived shortlist, scores and artifact
equality, with local aliases for candidates and artifacts. Replay runs the
current selector over those candidates and reproduces the archived failure
at the selector boundary for the fallback case.
