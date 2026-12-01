"""Unit tests for batch isolation, failure status, input validation, and patch export."""
import contextlib
import io
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).parent))
import run_swebench as runner

FIRST = "astropy__astropy-12907"
SECOND = "astropy__astropy-14995"
MODEL_OPTIONS = ["--api-base", "https://models.example.invalid/v1", "--model", "example-model"]


class InputTests(unittest.TestCase):
    def test_multiple_sources_are_ordered_and_deduplicated(self):
        with tempfile.TemporaryDirectory() as directory:
            ids = Path(directory) / "ids.txt"
            ids.write_text(f"# selection\n{SECOND}, {FIRST}\n")
            self.assertEqual(runner.parse_instance_ids([FIRST], ids), [FIRST, SECOND])

    def test_all_selects_every_dataset_record(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            dataset = root / "dataset.json"
            dataset.write_text(json.dumps([{"instance_id": iid, "base_commit": "a" * 40}
                                           for iid in (FIRST, SECOND)]))
            args = runner.parser().parse_args(["--all", "--dataset-file", str(dataset)])
            rows = runner.load_instances(args, None)
            self.assertEqual(list(rows), [FIRST, SECOND])

    def test_all_cannot_be_combined_with_instance_ids(self):
        # This is a semantic validation performed by main(), rather than an
        # argparse syntax error (both options are individually valid).
        with patch.object(runner.sys, "version_info", (3, 11)), \
             self.assertRaisesRegex(ValueError, "--all cannot be combined"):
            runner.main(["--mode", "baseline", "--all", "--instance-ids", FIRST])

    def test_paths_and_shell_fragments_are_not_instance_ids(self):
        for value in ["../astropy__astropy-12907", "$(touch /tmp/no)", "a__b-1;rm", "a__b"]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                runner.parse_instance_ids([value])

    def test_predictions_accept_single_json_and_jsonl(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "predictions.json"
            prediction = {"instance_id": FIRST, "model_patch": "diff"}
            path.write_text(json.dumps(prediction))
            self.assertEqual(runner.read_records(path), [prediction])
            path.write_text(json.dumps(prediction) + "\n" + json.dumps({**prediction, "instance_id": SECOND}))
            self.assertEqual(len(runner.read_records(path)), 2)

    def test_missing_endpoint_precedes_key_loading_and_network(self):
        with patch.object(runner, "read_key") as read_key, patch.object(runner, "load_instances") as dataset, \
             patch.object(runner, "http_json") as request, contextlib.redirect_stderr(io.StringIO()) as error:
            with self.assertRaises(SystemExit) as result:
                runner.main([FIRST, "--api-key-file", "unread-key", "--model", "example-model"])
            self.assertEqual(result.exception.code, 2)
            self.assertIn("requires --api-base", error.getvalue())
            read_key.assert_not_called()
            dataset.assert_not_called()
            request.assert_not_called()

    def test_key_must_come_from_the_explicit_source(self):
        with contextlib.redirect_stderr(io.StringIO()) as error, self.assertRaises(SystemExit):
            runner.parse_args([FIRST, *MODEL_OPTIONS])
        self.assertIn("requires --api-key-env or --api-key-file", error.getvalue())
        args = runner.parse_args([FIRST, *MODEL_OPTIONS, "--api-key-env", "EXPLICIT_KEY"])
        with patch.dict(os.environ, {"MODEL_API_KEY": "ambient-key"}, clear=True), \
             patch.object(runner, "SECRETS", []):
            with self.assertRaisesRegex(ValueError, "EXPLICIT_KEY"):
                runner.read_key(args)
            os.environ["EXPLICIT_KEY"] = "explicit-key"
            self.assertEqual(runner.read_key(args), "explicit-key")

    def test_key_redaction_in_artifacts(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(runner, "SECRETS", ["private-key"]):
            path = Path(directory) / "result.json"
            runner.save(path, {"error": "server echoed private-key"})
            self.assertNotIn("private-key", path.read_text())
            self.assertIn("[REDACTED]", path.read_text())


class ImageTests(unittest.TestCase):
    def test_official_image_is_pinned_to_its_local_content_id(self):
        instance = runner.Runner.__new__(runner.Runner)
        instance.docker_cmd = Mock(return_value=types.SimpleNamespace(
            returncode=0, stdout='[{"Id":"sha256:official"}]'))
        image = "swebench/official:latest"
        self.assertEqual(instance.ensure_image(image, Path(".")), "sha256:official")
        self.assertEqual([call.args for call in instance.docker_cmd.call_args_list],
                         [("image", "inspect", image), ("image", "inspect", image)])


class BatchTests(unittest.TestCase):
    def batch(self, root, outcomes, mode="baseline", run_id="test", jobs=1, docker_available=True):
        dataset = root / "dataset.json"
        dataset.write_text(json.dumps([{"instance_id": iid, "base_commit": "a" * 40,
            "problem_statement": "issue", "patch": "DO NOT EXPOSE", "test_patch": "HELD OUT"}
            for iid in (FIRST, SECOND)]))
        workspaces = []
        active = 0
        max_active = 0
        active_lock = threading.Lock()

        evaluate = runner.Runner.evaluate

        class FakeRunner:
            def __init__(self, *args):
                pass

            def docker_cmd(self, *args, **kwargs):
                if not docker_available:
                    raise FileNotFoundError("docker")

            def ensure_image(self, image, folder):
                (folder / "image-pull.log").write_text("pull output")
                return "image"

            def run_agent(self, row, image, folder):
                (folder / "trace.jsonl").write_text('{"message":{"role":"user","content":"issue"}}\n')
                (folder / "server.log").write_text("server output")
                (folder / "private").mkdir()
                (folder / "private/state.json").write_text("{}")
                return {"instance_id": row["instance_id"], "model_patch": "diff"}

            def evaluate(self, spec, row, prediction, folder):
                nonlocal active, max_active
                workspaces.append(folder)
                (folder / "result.json").write_text("{}")
                with active_lock:
                    active += 1
                    max_active = max(max_active, active)
                time.sleep(0.02)
                with active_lock:
                    active -= 1
                value = outcomes[row["instance_id"]]
                if isinstance(value, BaseException):
                    raise value
                if value is None:
                    self.args = types.SimpleNamespace(arch="x86_64", cpus=1, memory_mb=128, test_timeout=1)
                    self.docker_cmd = Mock(return_value=types.SimpleNamespace(returncode=1))
                    return evaluate(self, spec, row, prediction, folder)
                return {"status": "evaluated", "resolved": value, "baseline_valid": not value}

        module = types.ModuleType("swebench.harness.test_spec.test_spec")
        module.make_test_spec = lambda row, **kwargs: types.SimpleNamespace(instance_image_key=f"fixture:{row['instance_id']}")
        arguments = ["--mode", mode, "--dataset-file", str(dataset), "--output-dir", str(root),
                     "--run-id", run_id, "--jobs", str(jobs), "--instance-ids", FIRST, SECOND, "--skip-model-check"]
        if mode == "run":
            arguments.extend([*MODEL_OPTIONS, "--api-key-env", "EXPLICIT_KEY"])
        if mode == "evaluate":
            predictions = root / "predictions.jsonl"
            predictions.write_text("\n".join(json.dumps({"instance_id": iid, "model_patch": "diff"})
                                              for iid in (FIRST, SECOND)))
            arguments.extend(["--predictions", str(predictions)])
        output = io.StringIO()
        with patch.dict(sys.modules, {module.__name__: module}), \
             patch.object(runner.importlib.metadata, "version", return_value=runner.HARNESS_VERSION), \
             patch.object(runner, "Runner", FakeRunner), \
             patch.object(runner, "read_key", return_value="fake-key") as read_key, \
             patch.object(runner.sys, "version_info", (3, 11)), \
             contextlib.redirect_stdout(output):
            code = runner.main(arguments)
            if mode != "run":
                read_key.assert_not_called()
        self.assertTrue(all(not path.exists() for path in workspaces))
        return code, output.getvalue(), max_active

    def test_failure_does_not_prevent_the_next_instance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code, output, _ = self.batch(root, {FIRST: RuntimeError("cannot apply patch"), SECOND: False})
            self.assertEqual(code, 1)
            self.assertIn("baseline_verified", output)
            self.assertIn("Summary: 1/2 passed", output)
            summary = json.loads((root / "test/summary.json").read_text())
            self.assertEqual(summary["failed"], 1)
            self.assertTrue((root / "test/summary.md").is_file())

    def test_unresolved_evaluation_returns_nonzero_without_artifacts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code, output, _ = self.batch(root, {FIRST: True, SECOND: False}, mode="evaluate")
            self.assertEqual(code, 1)
            self.assertIn("Summary: 1/2 passed", output)
            self.assertTrue((root / "test/summary.json").is_file())

    def test_missing_official_image_is_not_run_in_batch_and_managed(self):
        from xgovernor_tasks.swe_bench.official import evaluate

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code, _, _ = self.batch(root, {FIRST: None, SECOND: True}, mode="evaluate")
            self.assertEqual(code, 1)
            summary = json.loads((root / "test/summary.json").read_bytes())
            self.assertEqual((summary["failed"], summary["not_run"]), (0, 1))
            case = summary["cases"][0]
            self.assertEqual(case["status"], "not_run")
            self.assertIsNone(case["resolved"])
            task = types.SimpleNamespace(
                spec=types.SimpleNamespace(artifact_reader_fn=lambda: lambda *args, **kwargs: ("", "")),
                testbench="sweverified", instance_id=FIRST, official_python="/fake/python",
            )
            with patch("shutil.which", return_value="/usr/bin/docker"), \
                 patch("subprocess.run", return_value=subprocess.CompletedProcess([], 1)) as inspect:
                verdict, artifact = evaluate("selected", task, root / "managed",
                                              host=None, branch_id="branch", wait_job=None)
            self.assertIsNone(verdict)
            self.assertEqual(task.official_status, "not_run")
            self.assertEqual(inspect.call_args.args[0][-1], "swebench/sweb.eval.x86_64.astropy_1776_astropy-12907:latest")
            result = json.loads(artifact.with_name("official_result.json").read_bytes())
            self.assertEqual(result["evaluation"], case["evaluation"])

    def test_missing_docker_records_not_run_for_each_instance(self):
        from xgovernor_tasks.swe_bench.official import evaluate

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code, _, _ = self.batch(root, {}, mode="evaluate", docker_available=False)
            self.assertEqual(code, 1)
            summary = json.loads((root / "test/summary.json").read_bytes())
            self.assertEqual((summary["failed"], summary["not_run"]), (0, 2))
            task = types.SimpleNamespace(
                spec=types.SimpleNamespace(artifact_reader_fn=lambda: lambda *args, **kwargs: ("", "")),
                testbench="sweverified", instance_id=FIRST, official_python="/fake/python",
            )
            with patch("shutil.which", return_value=None):
                _, artifact = evaluate("selected", task, root / "managed",
                                       host=None, branch_id="branch", wait_job=None)
            managed = json.loads(artifact.with_name("official_result.json").read_bytes())
            self.assertEqual([case["instance_id"] for case in summary["cases"]], [FIRST, SECOND])
            for case in summary["cases"]:
                self.assertEqual(case["status"], "not_run")
                self.assertIsNone(case["resolved"])
                self.assertEqual(case["evaluation"], managed["evaluation"])

    def test_baseline_failure_is_the_expected_success_condition(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(self.batch(Path(directory), {FIRST: False, SECOND: False})[0], 0)

    def test_jobs_two_runs_at_most_two_cases_concurrently(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code, _, max_active = self.batch(root, {FIRST: False, SECOND: False}, jobs=2)
            self.assertEqual(code, 0)
            self.assertEqual(max_active, 2)
            summary = json.loads((root / "test/summary.json").read_text())
            self.assertEqual(summary["jobs"], 2)
            self.assertEqual(summary["total"], 2)
            self.assertIn("Wall time", (root / "test/summary.md").read_text())

    def test_success_keeps_only_pi_context(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code, _, _ = self.batch(root, {FIRST: True, SECOND: True}, mode="run")
            self.assertEqual(code, 0)
            files = sorted(str(path.relative_to(root / "test")) for path in (root / "test").rglob("*") if path.is_file())
            self.assertEqual(files, [f"{FIRST}/trace.jsonl", f"{SECOND}/trace.jsonl", "summary.json", "summary.md"])

    def test_interruption_preserves_context_and_removes_work_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code, output, _ = self.batch(root, {FIRST: KeyboardInterrupt(), SECOND: True}, mode="run")
            self.assertEqual(code, 130)
            self.assertIn("1 not run", output)
            files = [path for path in (root / "test").rglob("*") if path.is_file()]
            self.assertIn(root / "test/summary.json", files)
            self.assertIn(root / "test/summary.md", files)

    def test_grading_error_still_preserves_context(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code, _, _ = self.batch(root, {FIRST: RuntimeError("grading failed"), SECOND: True}, mode="run")
            self.assertEqual(code, 1)
            files = sorted(str(path.relative_to(root / "test")) for path in (root / "test").rglob("*") if path.is_file())
            self.assertEqual(files, [f"{FIRST}/trace.jsonl", f"{SECOND}/trace.jsonl", "summary.json", "summary.md"])

    def test_existing_run_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.batch(root, {FIRST: True, SECOND: True}, mode="run")
            with self.assertRaises(FileExistsError):
                self.batch(root, {FIRST: True, SECOND: True}, mode="run")


class PatchTests(unittest.TestCase):
    def test_patch_includes_new_staged_modified_and_deleted_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def git(*args):
                return subprocess.check_output(["git", "-C", str(root), *args], stderr=subprocess.DEVNULL)

            git("init")
            git("config", "user.email", "test@example.invalid")
            git("config", "user.name", "Test")
            (root / "modified.txt").write_text("before\n")
            (root / "deleted.txt").write_text("before\n")
            git("add", ".")
            git("commit", "-m", "base")
            (root / "modified.txt").write_text("after\n")
            git("add", "modified.txt")
            (root / "new.txt").write_text("new\n")
            (root / "deleted.txt").unlink()
            from xgovernor_tasks.swe_bench.artifact import git_patch_script

            diff = subprocess.check_output(["bash", "-c", git_patch_script()], cwd=root)
            git("reset", "--hard", "HEAD")
            git("clean", "-fd")
            subprocess.run(["git", "-C", str(root), "apply"], input=diff, check=True)
            self.assertEqual((root / "modified.txt").read_text(), "after\n")
            self.assertEqual((root / "new.txt").read_text(), "new\n")
            self.assertFalse((root / "deleted.txt").exists())


class AgentLifecycleTests(unittest.TestCase):
    def exercise(self, root, network="none", stream_error=None, workspace="/testbed"):
        args = runner.parse_args([FIRST, *MODEL_OPTIONS, "--api-key-env", "EXPLICIT_KEY"])
        instance = object.__new__(runner.Runner)
        instance.args, instance.key = args, "test-private-key"
        instance.server = root / "server"
        instance.worker = root / "pi-worker"
        instance.pi = root / "pi"
        process = Mock(pid=12345)
        process.poll.return_value = None
        calls = []
        requests = []
        spawned = {}

        def spawn(*args, **kwargs):
            spawned.update(kwargs)
            env = kwargs["env"]
            for variable in ("XGOVERNOR_DOCKER_TEMPLATES", "XGOVERNOR_SESSION_MODELS"):
                path = Path(env[variable])
                self.assertTrue(path.is_absolute())
                self.assertEqual(path.parent, root / "private")
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
                spawned[variable] = json.loads(path.read_text())
            return process

        def api(url, token, payload, timeout):
            self.assertEqual(token, spawned["env"]["XGOVERNOR_BEARER_TOKEN"])
            path = url.split("/api/v1", 1)[1]
            calls.append(path)
            requests.append(payload)
            if path == "/health":
                return {"status": "ok"}
            if path == "/sessions/open":
                return {"runtime_id": "runtime-test"}
            if path == "/sessions/exec":
                shell = payload["command"][-1]
                if shell == "id -u; id -g":
                    stdout = "10001\n10001\n"
                else:
                    stdout = "a" * 40 + "\n" if "rev-parse" in shell else "diff --git a/new b/new\n"
                return {"stdout": stdout, "exit_code": 0, "timed_out": False}
            if path == "/sessions/turns":
                return {"turn_id": "turn-test"}
            return {}

        def docker(*args, **kwargs):
            if args[0] == "inspect":
                mounts = [
                    {"Type": "bind", "RW": False, "Propagation": "rprivate",
                     "Source": f"/deployment/share/docker-bootstrap/{name}", "Destination": f"/opt/xgovernor-bootstrap/{name}"}
                    for name in ("bootstrap.py", "helper.py", "command_tree.py")
                ]
                return types.SimpleNamespace(stdout=json.dumps([{"HostConfig": {"NetworkMode": network},
                    "Config": {"User": "0:0", "WorkingDir": workspace}, "Mounts": mounts}]))
            return types.SimpleNamespace(stdout="container-test\n" if "-q" in args else "")

        def export(*args):
            calls.append("trace-export")
            return True

        instance.docker_cmd = docker
        instance.export_trace = export
        instance.stream = Mock(side_effect=stream_error,
            return_value={"kind": "turn_completed", "outcome": "complete"})
        with patch.dict(os.environ, {"XGOVERNOR_DOCKER_IMAGE": "unrelated-image",
                                    "XGOVERNOR_E2B_TEMPLATES": "unrelated-e2b",
                                    "XGOVERNOR_DEFAULT_WORKSPACE_ROOT": "/unrelated",
                                    "XGOVERNOR_PI_EXTENSION_DIR": "/unrelated"}), \
             patch.object(runner, "http_json", side_effect=api), \
             patch.object(runner.subprocess, "Popen", side_effect=spawn) as popen, \
             patch.object(runner, "free_port", return_value=1234), \
             patch.object(runner.os, "killpg") as kill, patch.object(runner, "SECRETS", []):
            try:
                result = instance.run_agent({"instance_id": FIRST, "base_commit": "a" * 40,
                    "problem_statement": "Fix the bug"}, "test-image", root)
            except (RuntimeError, TimeoutError) as exc:
                result = exc
            self.assertEqual(popen.call_count, 1)
            self.assertTrue(kill.called)
            self.assertTrue(process.wait.called)
        return result, calls, requests, spawned, instance

    def test_success_exports_before_close_and_keeps_key_out_of_requests(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result, calls, requests, spawned, _ = self.exercise(root)
            self.assertIsInstance(result, dict)
            self.assertLess(calls.index("trace-export"), calls.index("/sessions/close"))
            self.assertEqual(spawned["env"]["XGOV_SWE_LLM_KEY"], "test-private-key")
            self.assertNotIn("test-private-key", json.dumps(requests))
            self.assertFalse((root / "private/tenants.toml").exists())
            token = spawned["env"]["XGOVERNOR_BEARER_TOKEN"]
            for path in root.rglob("*"):
                if path.is_file():
                    content = path.read_text()
                    self.assertNotIn("test-private-key", content)
                    self.assertNotIn(token, content)

    def test_deployment_files_drive_a_name_only_session_request(self):
        with tempfile.TemporaryDirectory() as directory:
            result, calls, requests, spawned, instance = self.exercise(Path(directory))
            self.assertIsInstance(result, dict)
            env = spawned["env"]
            self.assertEqual(calls[:2], ["/health", "/sessions/open"])
            request = requests[calls.index("/sessions/open")]
            name = env["XGOVERNOR_DOCKER_DEPLOYMENT"]
            self.assertRegex(name, r"^swe-[0-9a-f]{20}$")
            self.assertEqual(spawned["XGOVERNOR_DOCKER_TEMPLATES"], {
                "schema": 1, "templates": {name: {
                    "image": "test-image", "network_mode": "none",
                    "workspace_root": "/testbed", "bootstrap": True,
                }},
            })
            self.assertEqual(spawned["XGOVERNOR_SESSION_MODELS"], {
                "schema": 1, "models": {"solver": {
                    "revision": 1, "provider": "openai", "model": "example-model",
                    "api": "openai-completions", "api_base": "https://models.example.invalid/v1",
                    "credential_ref": "env:XGOV_SWE_LLM_KEY", "capabilities": {"input": ["text"]},
                }},
            })
            self.assertEqual(set(request), {
                "runtime_kind", "conversation_id", "sender_id", "template", "llm", "ext",
            })
            self.assertEqual(request["template"], name)
            self.assertEqual(request["llm"], {"profile": "solver"})
            self.assertEqual(set(request["ext"]), {"runtime_pi"})
            self.assertEqual(set(request["ext"]["runtime_pi"]), {
                "backend_id", "system_prompt", "max_turns", "tools_enabled",
            })
            self.assertEqual(request["ext"]["runtime_pi"]["backend_id"], "docker")
            self.assertEqual(env["XGOVERNOR_PI_EXTENSION_DIR"], str(instance.args.extension_dir.resolve()))
            for variable in ("XGOVERNOR_DOCKER_IMAGE", "XGOVERNOR_E2B_TEMPLATES",
                             "XGOVERNOR_DEFAULT_WORKSPACE_ROOT"):
                self.assertNotIn(variable, env)

    @unittest.skipUnless(os.environ.get("XGOVERNOR_SWEBENCH_TEST_SERVER"), "requires a built xg-server")
    def test_current_server_accepts_the_runner_token(self):
        class HealthChecked(Exception):
            pass

        args = runner.parse_args([FIRST, *MODEL_OPTIONS, "--api-key-env", "EXPLICIT_KEY"])
        instance = object.__new__(runner.Runner)
        instance.args, instance.key = args, "test-model-key"
        instance.server = Path(os.environ["XGOVERNOR_SWEBENCH_TEST_SERVER"]).resolve()
        instance.worker = instance.pi = Path("/bin/false")
        instance.docker_cmd = Mock(return_value=types.SimpleNamespace(stdout=""))
        real_request = runner.http_json

        def request(url, token, payload, timeout):
            if url.endswith("/health"):
                reply = real_request(url, token, payload, timeout)
                with self.assertRaisesRegex(RuntimeError, "HTTP 401"):
                    real_request(url, "parent-token", timeout=2)
                return reply
            self.assertTrue(url.endswith("/sessions/open"))
            raise HealthChecked()

        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, {"XGOVERNOR_BEARER_TOKEN": "parent-token"}, clear=True), \
             patch.object(runner, "SECRETS", []), patch.object(runner, "http_json", side_effect=request):
            with self.assertRaises(HealthChecked):
                instance.run_agent({"instance_id": FIRST, "base_commit": "a" * 40,
                                    "problem_statement": "Test"}, "unused-image", Path(directory))

    def test_networked_container_never_receives_prompt(self):
        with tempfile.TemporaryDirectory() as directory:
            result, calls, _, spawned, instance = self.exercise(Path(directory), network="bridge")
            self.assertIsInstance(result, RuntimeError)
            self.assertIn("Container isolation verification failed", str(result))
            name = spawned["env"]["XGOVERNOR_DOCKER_DEPLOYMENT"]
            self.assertEqual(spawned["XGOVERNOR_DOCKER_TEMPLATES"]["templates"][name]["network_mode"], "none")
            self.assertEqual(calls, [
                "/health", "/sessions/open", "/sessions/cancel", "trace-export", "/sessions/close",
            ])
            instance.stream.assert_not_called()

    def test_wrong_workspace_never_receives_prompt(self):
        with tempfile.TemporaryDirectory() as directory:
            result, calls, _, _, instance = self.exercise(Path(directory), workspace="/workspace")
            self.assertIsInstance(result, RuntimeError)
            self.assertNotIn("/sessions/turns", calls)
            instance.stream.assert_not_called()

    def test_stream_failure_cancels_exports_and_closes_session(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result, calls, _, _, _ = self.exercise(root, stream_error=TimeoutError("stream interrupted"))
            self.assertIsInstance(result, TimeoutError)
            self.assertIn("/sessions/cancel", calls)
            self.assertIn("trace-export", calls)
            self.assertIn("/sessions/close", calls)
            self.assertFalse((root / "model.patch").exists())


if __name__ == "__main__":
    unittest.main()
