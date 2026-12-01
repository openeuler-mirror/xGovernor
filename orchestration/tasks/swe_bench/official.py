"""Official SWE-bench evaluation on the host with the selected patch."""
from __future__ import annotations

from xgovernor_tasks import limits
import json
import os
from pathlib import Path
import shutil
import subprocess
import uuid

from xgovernor_tasks.common.benchmark_util import operation_key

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


def official_image_key(instance_id: str, arch: str = "x86_64") -> str:
    instance_key = instance_id.lower().replace("__", "_1776_")
    return f"swebench/sweb.eval.{arch}.{instance_key}:latest"


def official_outcome(status, *, resolved=None, reason=""):
    return {"status": status, "resolved": resolved, "reason": reason}


def inspect_image(instance_id, arch, inspect):
    image = official_image_key(instance_id, arch)
    try:
        result = inspect(image)
    except FileNotFoundError:
        return None, official_outcome("not_run", reason="host Docker is unavailable")
    if result.returncode:
        detail = getattr(result, "stderr", None)
        if isinstance(detail, bytes):
            detail = detail.decode("utf-8", errors="replace")
        if detail and not any(message in detail.lower() for message in ("no such image", "no such object")):
            return result, official_outcome("error", reason=f"could not inspect host task image: {image}")
        return result, official_outcome("not_run", reason=f"host task image is unavailable: {image}")
    return result, None


def _run_id(node_id: str, branch_id: str) -> str:
    safe = node_id.replace("/", "__").replace(":", "_")
    return f"{safe}-{operation_key(branch_id, 'official', node_id).split(':')[-1]}"


def _host_evaluate(candidate_id, task, out, *, host, branch_id, wait_job):
    status, patch = task.spec.artifact_reader_fn()(candidate_id, task, host=host, branch_id=branch_id, wait_job=wait_job)
    patch_file = out / "artifact.patch"
    patch_file.write_bytes(patch.encode("utf-8"))
    (out / "status.txt").write_text(status, encoding="utf-8")

    def finish(evaluation):
        # Preserve the task adapter verdict and the existing report fields.
        verdict = evaluation["resolved"]
        status = evaluation["status"]
        if status == "evaluated":
            status = "passed" if verdict else "failed"
        task.official_status = status
        task.official_reason = evaluation["reason"]
        task.official_tests = evaluation.get("tests_status")
        report = {"status": status, "passed": verdict, "reason": task.official_reason,
                  "evaluation": evaluation}
        (out / "official_result.json").write_text(json.dumps(report), encoding="utf-8")
        return verdict, patch_file

    def not_run(reason):
        return finish(official_outcome("not_run", reason=reason))

    def error(reason):
        return finish(official_outcome("error", reason=reason))

    if task.testbench not in {"sweverified", "swelite"}:
        return not_run(f"host harness is unavailable for {task.testbench}")
    python = getattr(task, "official_python", None)
    if not python:
        return not_run("swebench_python is not configured")
    if not shutil.which("docker"):
        return not_run("host Docker is unavailable")
    try:
        _, unavailable = inspect_image(
            task.instance_id, "x86_64",
            lambda image: subprocess.run(["docker", "image", "inspect", image],
                                         capture_output=True, timeout=30),
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return error(f"host Docker image inspection failed: {type(exc).__name__}")
    if unavailable:
        return finish(unavailable)
    try:
        check = subprocess.run([python, "-c", "import swebench.harness.run_evaluation"], capture_output=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return not_run("configured SWE-bench Python is unavailable")
    if check.returncode:
        return not_run("configured Python has no SWE-bench harness")
    predictions = out / "predictions.jsonl"
    predictions.write_text(json.dumps({"instance_id": task.instance_id, "model_name_or_path": MODEL,
                                       "model_patch": patch}) + "\n", encoding="utf-8")
    evaluation_timeout = limits.evaluation_seconds(swebench=True)
    command = [python, "-m", "swebench.harness.run_evaluation", "--dataset_name", task.dataset_name,
               "--split", task.split, "--predictions_path", str(predictions.resolve()),
               "--instance_ids", task.instance_id, "--max_workers", "1", "--run_id", _run_id(candidate_id, branch_id),
               "--namespace", "swebench", "--cache_level", "instance", "--clean", "False",
               "--timeout", str(evaluation_timeout)]
    if getattr(task, "verified_instance", False):
        # The official dataset still owns the evaluation patch. Take its row
        # only after matching the instance used to prepare the solve root.
        command = [python, "-I", "-B", "-c", _EVALUATE_VERIFIED_INSTANCE,
                   task.row["repo"], task.row["base_commit"], *command[3:]]
    with (out / "official.stdout.log").open("wb") as stdout, (out / "official.stderr.log").open("wb") as stderr:
        try:
            result = subprocess.run(command, cwd=out, stdout=stdout, stderr=stderr,
                                    timeout=limits.evaluation_wrapper_seconds(evaluation_timeout), env={**os.environ,
                                                     "HF_HUB_OFFLINE": "1", "HF_DATASETS_OFFLINE": "1"})
        except (OSError, subprocess.TimeoutExpired) as exc:
            return error(f"host harness did not finish: {type(exc).__name__}")
    (out / "official.exit_code.txt").write_text(str(result.returncode))
    if getattr(task, "verified_instance", False) and result.returncode == 66:
        return not_run("official SWE-bench instance differs from the verified solve source")
    if result.returncode:
        return error(f"host harness exited with status {result.returncode}")
    passed = False
    found = False
    tests = None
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
            detail = value[task.instance_id]
            if isinstance(detail.get("tests_status"), dict):
                tests = detail["tests_status"]
            verdict = detail.get("resolved")
            if isinstance(verdict, bool):
                passed, found = verdict, True
        if isinstance(value, dict) and task.instance_id in value.get("unresolved_ids", []):
            found = True
    if not found:
        return error("host harness produced no verdict; inspect official stdout/stderr")
    outcome = official_outcome("evaluated", resolved=passed)
    if tests is not None:
        outcome["tests_status"] = tests
    return finish(outcome)


def evaluate(candidate_id, task, output_root: Path, *, host, branch_id, wait_job):
    """Run the official harness once and persist patch, logs and verdict."""
    out = output_root / task.spec.id / task.instance_id if output_root.name == "output" else output_root
    out.mkdir(parents=True, exist_ok=True)
    return _host_evaluate(candidate_id, task, out.resolve(), host=host, branch_id=branch_id, wait_job=wait_job)


def evaluate_instance(spec, row, prediction, folder, *, docker, arch, cpus, memory_mb, timeout, save):
    """Grade on the host with an existing immutable image and no container network."""
    check, unavailable = inspect_image(
        row["instance_id"], arch, lambda image: docker("image", "inspect", image, check=False),
    )
    if unavailable:
        return unavailable
    from swebench.harness.grading import get_eval_report

    evaluation = folder / "evaluation"
    evaluation.mkdir()
    image = json.loads(check.stdout)[0]["Id"]
    name = "swe-eval-" + uuid.uuid4().hex[:24]
    (evaluation / "eval.sh").write_text(spec.eval_script)
    (evaluation / "model.patch").write_bytes((prediction["model_patch"] or "").encode("utf-8"))
    save(evaluation / "image.json", {"name": official_image_key(row["instance_id"], arch), "digest": image})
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
        output = official_outcome("evaluated", resolved=bool(detail.get("resolved")))
        output.update(eval_exit_code=result.returncode, tests_status=status, baseline_valid=baseline_valid)
        save(folder / "result.json", output)
        return output
    finally:
        if created:
            docker("rm", "-f", name, timeout=60)
