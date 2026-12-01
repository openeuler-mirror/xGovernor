"""Official SWE-bench evaluation on the host with the selected patch."""
from __future__ import annotations

import json
import shlex
import uuid
from xgovernor_tasks.common.benchmark_util import operation_key
from pathlib import Path

MODEL = "xiaoo-mcts"


_EVALUATE_VERIFIED_INSTANCE = """
import json
from pathlib import Path
import runpy
import sys
import tempfile
from swebench.harness.utils import load_swebench_dataset

repo, commit, *args = sys.argv[1:]
dataset = args.index("--dataset_name") + 1
split = args[args.index("--split") + 1]
instance = args[args.index("--instance_ids") + 1]
rows = [row for row in load_swebench_dataset(args[dataset], split)
        if row["instance_id"] == instance]
if (len(rows) != 1 or rows[0]["instance_id"] != instance
        or rows[0]["repo"].lower() != repo.lower()
        or rows[0]["base_commit"].lower() != commit.lower()):
    print("official SWE-bench instance differs from the verified solve source", file=sys.stderr)
    raise SystemExit(66)
with tempfile.TemporaryDirectory(prefix="swebench-instance-") as directory:
    source = Path(directory) / "instance.json"
    source.write_text(json.dumps(rows))
    args[dataset] = str(source)
    sys.argv = ["swebench.harness.run_evaluation", *args]
    runpy.run_module(sys.argv[0], run_name="__main__", alter_sys=True)
"""


def _run_id(node_id: str, branch_id: str) -> str:
    safe = node_id.replace("/", "__").replace(":", "_")
    return f"{safe}-{operation_key(branch_id, 'official', node_id).split(':')[-1]}"


def _host_evaluate(candidate_id, task, out, *, host, branch_id, wait_job):
    import shutil
    import subprocess

    status, patch = task.spec.artifact_reader_fn()(candidate_id, task, host=host, branch_id=branch_id, wait_job=wait_job)
    patch_file = out / "artifact.patch"
    patch_file.write_text(patch, encoding="utf-8")
    (out / "status.txt").write_text(status, encoding="utf-8")
    report = {"status": "not_run", "passed": None, "reason": ""}

    def finish(reason=""):
        report["reason"] = reason
        task.official_status = report["status"]
        task.official_reason = reason
        (out / "official_result.json").write_text(json.dumps(report), encoding="utf-8")
        return report["passed"], patch_file

    if task.testbench not in {"sweverified", "swelite"}:
        return finish(f"host harness is unavailable for {task.testbench}")
    python = getattr(task, "official_python", None)
    if not python:
        return finish("swebench_python is not configured")
    if not shutil.which("docker"):
        return finish("host Docker is unavailable")
    image = f"swebench/sweb.eval.x86_64.{task.instance_id.replace('__', '_1776_')}:latest"
    check = subprocess.run(["docker", "image", "inspect", image], capture_output=True)
    if check.returncode:
        return finish(f"host task image is unavailable: {image}")
    try:
        check = subprocess.run([python, "-c", "import swebench.harness.run_evaluation"], capture_output=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return finish("configured SWE-bench Python is unavailable")
    if check.returncode:
        return finish("configured Python has no SWE-bench harness")
    predictions = out / "predictions.jsonl"
    predictions.write_text(json.dumps({"instance_id": task.instance_id, "model_name_or_path": MODEL,
                                       "model_patch": patch}) + "\n", encoding="utf-8")
    command = [python, "-m", "swebench.harness.run_evaluation", "--dataset_name", task.dataset_name,
               "--split", task.split, "--predictions_path", str(predictions.resolve()),
               "--instance_ids", task.instance_id, "--max_workers", "1", "--run_id", _run_id(candidate_id, branch_id),
               "--namespace", "swebench", "--cache_level", "instance", "--clean", "False",
               "--timeout", "600"]
    if getattr(task, "verified_instance", False):
        # The official dataset still owns the evaluation patch. Take its row
        # only after matching the instance used to prepare the solve root.
        command = [python, "-I", "-B", "-c", _EVALUATE_VERIFIED_INSTANCE,
                   task.row["repo"], task.row["base_commit"], *command[3:]]
    with (out / "official.stdout.log").open("wb") as stdout, (out / "official.stderr.log").open("wb") as stderr:
        try:
            result = subprocess.run(command, cwd=out, stdout=stdout, stderr=stderr,
                                    timeout=660, env={**__import__("os").environ,
                                                     "HF_HUB_OFFLINE": "1", "HF_DATASETS_OFFLINE": "1"})
        except (OSError, subprocess.TimeoutExpired) as exc:
            return finish(f"host harness did not finish: {type(exc).__name__}")
    (out / "official.exit_code.txt").write_text(str(result.returncode))
    if getattr(task, "verified_instance", False) and result.returncode == 66:
        return finish("official SWE-bench instance differs from the verified solve source")
    passed = False
    found = False
    for path in out.rglob("*.json"):
        if path.name in {"instance.json", "official_result.json"}:
            continue
        try:
            value = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if isinstance(value, dict) and task.instance_id in value.get("resolved_ids", []):
            passed, found = True, True
        if isinstance(value, dict) and isinstance(value.get(task.instance_id), dict):
            verdict = value[task.instance_id].get("resolved")
            if isinstance(verdict, bool):
                passed, found = verdict, True
        if isinstance(value, dict) and task.instance_id in value.get("unresolved_ids", []):
            found = True
    if not found:
        return finish("host harness produced no verdict; inspect official stdout/stderr")
    report.update(status="passed" if passed else "failed", passed=passed)
    return finish()


def evaluate(candidate_id, task, output_root: Path, *, host, branch_id, wait_job):
    """Run the official harness once and persist patch, logs and verdict."""
    out = output_root / task.spec.id / task.instance_id if output_root.name == "output" else output_root
    out.mkdir(parents=True, exist_ok=True)
    return _host_evaluate(candidate_id, task, out.resolve(), host=host, branch_id=branch_id, wait_job=wait_job)


def evaluate_instance(spec, row, prediction, folder, *, docker, cpus, memory_mb, timeout, save):
    """Grade on the host with an existing immutable image and no container network."""
    from swebench.harness.grading import get_eval_report
    evaluation = folder / "evaluation"
    evaluation.mkdir()
    check = docker("image", "inspect", spec.instance_image_key, check=False)
    if check.returncode:
        raise RuntimeError(f"host task image is unavailable: {spec.instance_image_key}")
    image = json.loads(check.stdout)[0]["Id"]
    name = "swe-eval-" + uuid.uuid4().hex[:24]
    (evaluation / "eval.sh").write_text(spec.eval_script)
    (evaluation / "model.patch").write_text(prediction["model_patch"] or "")
    save(evaluation / "image.json", {"name": spec.instance_image_key, "digest": image})
    created = False
    try:
        docker("create", "--name", name, "--network", "none",
            "--cpus", str(cpus), "--memory", f"{memory_mb}m", "--pids-limit", "512",
            "--entrypoint", "/usr/bin/sleep", image, "infinity")
        created = True
        docker("start", name)
        docker("exec", "-w", "/testbed", name, "git", "reset", "--hard", row["base_commit"])
        docker("exec", "-w", "/testbed", name, "git", "clean", "-fd")
        for filename in ("eval.sh", "model.patch"):
            docker("cp", evaluation / filename, f"{name}:/tmp/{filename}")
        if prediction["model_patch"]:
            docker("exec", "-w", "/testbed", name, "git", "apply", "--verbose", "/tmp/model.patch",
                            log_path=evaluation / "apply-patch.log")
        result = docker("exec", name, "bash", "/tmp/eval.sh",
            log_path=evaluation / "test-output.log", timeout=timeout, check=False)
        report = get_eval_report(spec, prediction, str(evaluation / "test-output.log"), include_tests_status=True)
        save(evaluation / "report.json", report)
        detail = report[row["instance_id"]]
        status = detail.get("tests_status", {})
        baseline_valid = (len(status.get("FAIL_TO_PASS", {}).get("failure", [])) == len(spec.FAIL_TO_PASS)
            and not status.get("PASS_TO_PASS", {}).get("failure", [])
            and detail.get("patch_successfully_applied", False))
        output = {"resolved": bool(detail.get("resolved")), "eval_exit_code": result.returncode,
                  "tests_status": status, "baseline_valid": baseline_valid}
        save(folder / "result.json", output)
        return output
    finally:
        if created:
            docker("rm", "-f", name, timeout=60)
