"""Run one paired comparison in private worktree copies using an installed xg-go."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time


def wrappers(pair, index):
    order = ("mcts", "bon") if index % 2 == 0 else ("bon", "mcts")
    for name in order:
        directory = pair / "algorithms" / name
        directory.mkdir(parents=True)
        module = "xgovernor_mcts.bridge" if name == "mcts" else "xgovernor_bon"
        (directory / "__main__.py").write_text(
            f"from {module}.managed import runtime\nimport sys\n"
            f"sys.path.insert(0, {str(Path(__file__).resolve().parent)!r})\n"
            f"from entry import launch\nlaunch(runtime, {str(pair)!r}, {name == order[0]})\n")
    return order


def snapshot(source, dest):
    dest.mkdir()
    names = subprocess.check_output(["git", "ls-files", "-co", "--exclude-standard", "-z"], cwd=source)
    for name in names.split(b"\0")[:-1]:
        path = Path(os.fsdecode(name))
        if (source / path).is_symlink() or (source / path).exists():
            (dest / path).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source / path, dest / path, follow_symlinks=False)
    for args in (["init", "-q"], ["add", "-f", "."],
                 ["-c", "user.name=paired", "-c", "user.email=paired@localhost",
                  "commit", "-qm", "Input", "--allow-empty"]):
        subprocess.run(["git", *args], cwd=dest, check=True)


def paired_parameters(defaults):
    shared = {k: v for k, v in defaults.get("mcts", {}).items() if k in {"roles", "selection_max_candidates"}}
    bon = {**shared, "n": 6, "max_concurrent": 3}
    if "roles" in shared:
        shared["roles"] = {k: v for k, v in shared["roles"].items() if k not in {"memory-merge", "fork-judge"}}
        bon["roles"] = {k: v for k, v in shared["roles"].items() if k not in {"author-step", "solver-step"}}
    return {"bon": bon, "mcts": {**shared, "preset": "low", "early_stop": False, "challenge": False}}


def run(args):
    source = args.repo.resolve()
    config = json.loads(args.config.read_text())
    if not Path(args.python).is_absolute() or not (source / ".git").exists():
        raise ValueError("expected absolute interpreter and repository root")
    if not config.get("candidate_archive_max_bytes") or not any(b["kind"] == "worktree" for b in config["backends"]):
        raise ValueError("use a worktree test deployment with an explicit scored archive budget")
    if Path(tempfile.gettempdir()).resolve().is_relative_to(source):
        raise ValueError("set TMPDIR outside the input repository")
    pair = Path(tempfile.mkdtemp(prefix="paired-")).resolve()
    print(pair, flush=True)
    settings = pair / "config.json"
    for profile in config.get("prompt_profiles", {}).values():
        profile["directory"] = str(args.config.resolve().parent / profile["directory"])
    config.update(algorithms_dir=str(pair / "algorithms"), runs_dir=str(pair / "runs"),
                  python_executable=args.python,
                  algorithm_parameters=paired_parameters(config.get("algorithm_parameters", {})))
    settings.write_text(json.dumps(config))
    order = wrappers(pair, args.index)
    report = dict(pair_id=pair.name, comparable=False, arms={name: {} for name in order})
    output = pair / "pair.json"
    output.write_text(json.dumps(report))
    try:
        snapshot(source, pair / order[0])
        shutil.copytree(pair / order[0], pair / order[1], symlinks=True)
    except (OSError, subprocess.CalledProcessError) as error:
        report["error"] = type(error).__name__
        output.write_text(json.dumps(report))
        return report
    for name in order:
        arm = report["arms"][name]

        def cli(*args):
            return json.loads(subprocess.check_output(["xg-go", "--config", settings, "--json", *args],
                                                     cwd=pair / name, stdin=subprocess.DEVNULL))
        try:
            command = ["run", "--detach", "-a", name]
            preview = cli(*command, "--", args.goal)
            if preview["candidate_archive_max_bytes"] != config["candidate_archive_max_bytes"]:
                raise ValueError("unexpected archive budget")
            run_id = cli(*command, "--confirm", preview["confirm_token"], "--", args.goal)["run_id"]
            arm["run_id"] = run_id
            output.write_text(json.dumps(report))
            while True:
                status = cli("result", run_id)["run"]["status"]
                if status in {"completed", "failed", "interrupted", "cancelled"}:
                    break
                time.sleep(1)
            arm["status"] = status
            for line in (pair / "runs" / run_id / "events.jsonl").read_text().splitlines():
                event = json.loads(line)["payload"]
                if event.get("namespace") == name and event.get("name") == "paired":
                    arm["oracle_sha256"] = event["data"]["oracle_sha256"]
                    arm["input_sha256"] = event["data"]["input_sha256"]
                if event.get("namespace") == "run-manager" and event.get("name") == "selected_artifact":
                    arm["product_verified"] = event["data"]["comparable"]
        except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as error:
            arm["error"] = type(error).__name__
        output.write_text(json.dumps(report))
    arms = report["arms"].values()
    report["comparable"] = (
        all(a.get("status") == "completed" and a.get("product_verified") and a.get("oracle_sha256") for a in arms)
        and len({(a["input_sha256"], a["oracle_sha256"]) for a in arms}) == 1
    )
    output.write_text(json.dumps(report, indent=2))
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("repo", type=Path)
    parser.add_argument("goal")
    parser.add_argument("--python", required=True, help="absolute interpreter path with both algorithm wheels")
    parser.add_argument("--index", type=int, required=True, help="zero-based pair index")
    print(json.dumps(run(parser.parse_args())))
