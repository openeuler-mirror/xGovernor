# SWE-bench tasks

| Variant | Task argument | Dataset | Official harness |
| --- | --- | --- | --- |
| Verified | `--mode sweverified` (default `--testbench sweverified`) | `SWE-bench/SWE-bench_Verified` | Supported |
| Lite | `--mode sweverified --testbench swelite` | `princeton-nlp/SWE-bench_Lite` | Supported |
| Pro | `--mode sweverified --testbench swepro` | `ScaleAI/SWE-bench_Pro` | Unavailable |

An offline root with `/testbed` requires pytest in
`/opt/miniconda3/envs/testbed`. Install the dependency while building the
template. The build preserves pytest when the image already provides it.
At runtime, `prepare` verifies the dependency and configures the task's
repository and command runner. Roots without Git metadata use `/testbed`
directly and run pytest through `$HOME/.swe-bench/run_in_instance.sh`.
They require a full `base_commit` in the task definition. The managed
backend verifies the checkout during root preparation, and the task
exports a unified patch against that root snapshot using the backend diff.
The patch excludes the generated oracle and Python test caches. Roots with
Git use the existing `/home/user/workspace/repo` and
`/home/user/workspace/run_in_instance.sh`.

For E2B roots, use [the template builder](../../../tools/swebench/README.md#e2b-root-templates).
The run configuration specifies the instance's immutable Git commit,
its offline network policy and the resulting template ID.

For a managed run, official evaluation uses the selected patch, a SWE-bench
harness installed on the host, and the host's existing instance image.
The output includes the patch and the official verdict or a reason the
harness could not run. The official verdict is separate from the search
score from Author-generated tests.
