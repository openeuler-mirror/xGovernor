"""OpenCode harness tests: agent_turn, exec, path mapping, dual-tower expand."""
from __future__ import annotations

from base64 import b64encode
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from xgovernor_mcts.roles.task_prompts import prompts_for
from xgovernor_mcts.engine.mcts_coordinator import Node
from xgovernor_sdk.host_api import RunContext
from xgovernor_opencode_host.opencode_adapter import (
    FakeSessionApi, OpenCodeAdapter, compose_profile_prompt, load_agent_profiles,
)
from xgovernor_mcts.engine.submission_selector import collect_candidates, select_node
from xgovernor_opencode_host.run_opencode_mcts import (
    OpenCodeGenericTask,
    build_parser,
    opencode_generic_test,
)
from xgovernor_mcts.engine.executor import BenchmarkStrategy, RunExecutor
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.patch_export import task_patch
from xgovernor_tasks.generic.task import ORACLE_DIRECTORY, ORACLE_PATH
from test_benchmark_strategy import ScriptedHost


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def _init_repo(root: Path) -> Path:
    source = root / "source"
    source.mkdir()
    _git(source, "init")
    _git(source, "config", "user.name", "tester")
    _git(source, "config", "user.email", "tester@example.com")
    (source / "app.py").write_text("print('hi')\n", encoding="utf-8")
    (source / "test_ok.sh").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    (source / "test_ok.sh").chmod(0o755)
    _git(source, "add", ".")
    _git(source, "commit", "-m", "initial")
    return source


class _WaitHost:
    """Tiny stand-in for RunExecutor.wait_job using adapter job events."""

    def __init__(self, adapter: OpenCodeAdapter) -> None:
        self.adapter = adapter
        self.events: dict[str, list[dict]] = {}
        self.cond = threading.Condition()

        def emit(method: str, params: dict) -> None:
            job_id = params["job_id"]
            with self.cond:
                self.events.setdefault(job_id, []).append({"method": method, "params": params})
                self.cond.notify_all()

        adapter.job_emitter = emit

    def wait_job(self, receipt: dict):
        job_id = receipt["job_id"]
        deadline = time.monotonic() + 5
        with self.cond:
            while True:
                events = self.events.get(job_id, [])
                for event in events:
                    if event["method"] in {"host.job.completed", "host.job.failed"}:
                        params = event["params"]
                        if event["method"] == "host.job.failed":
                            raise RuntimeError(params["failure"])
                        return type(
                            "Job",
                            (),
                            {
                                "status": "completed",
                                "output": params.get("output", ""),
                                "exit_code": params.get("exit_code"),
                                "usage": params.get("usage", {}),
                            },
                        )()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(job_id)
                self.cond.wait(remaining)


class AgentTurnExecTests(unittest.TestCase):
    def test_memory_merge_disables_session_tools(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sessions = FakeSessionApi()
            adapter = OpenCodeAdapter(session_api=sessions, profiles=load_agent_profiles("generic"))
            waiter = _WaitHost(adapter)
            state = adapter.create_root_snapshot(repo=str(_init_repo(root)), output_dir=str(root / "out"))
            branch = adapter.fork(state, timeout_ms=1000, idempotency_key="fork")["branch_id"]
            receipt = adapter.agent_turn(
                branch, "Merge findings", timeout_ms=1000, idempotency_key="merge", profile="memory-merge",
            )
            waiter.wait_job(receipt)
            permissions = sessions.sessions[adapter.branches[branch].session_id].permissions
            self.assertIn({"action": "*", "resource": "*", "effect": "deny"}, permissions)
            self.assertTrue(all(rule["effect"] == "deny" for rule in permissions))

    def test_selector_reads_latest_text_from_current_turn(self) -> None:
        final = '{"evaluations": []}'
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = _init_repo(root)
            sessions = FakeSessionApi(assistant_reply="Interim reply")
            adapter = OpenCodeAdapter(session_api=sessions, profiles=load_agent_profiles("generic"))
            waiter = _WaitHost(adapter)
            state = adapter.create_root_snapshot(repo=str(source), output_dir=str(root / "out"))
            solver = adapter.fork(state, timeout_ms=1000, idempotency_key="solver")["branch_id"]
            session_id = adapter.branches[solver].session_id
            sessions.sessions[session_id].messages.extend(
                {"id": f"old-{i}", "type": "assistant", "text": "Old Solver reply"}
                for i in range(125)
            )
            candidate = adapter.snapshot(solver, timeout_ms=1000, idempotency_key="candidate")
            selector = adapter.fork(candidate["state_id"], timeout_ms=1000, idempotency_key="selector")

            def finish(session_id):
                sessions.sessions[session_id].messages.extend([
                    {"id": "final", "type": "assistant", "content": [{"type": "text", "text": final}]},
                    {"id": "reasoning", "type": "assistant", "content": [{"type": "reasoning", "text": "Thinking"}]},
                ])

            sessions.on_wait = finish
            receipt = adapter.agent_turn(
                selector["branch_id"], "Choose a submission", timeout_ms=1000,
                idempotency_key="select", profile="submission-selector",
            )
            self.assertEqual(waiter.wait_job(receipt).output, final)

            sessions.on_wait = None
            sessions.assistant_reply = ""
            receipt = adapter.agent_turn(
                selector["branch_id"], "Choose again", timeout_ms=1000,
                idempotency_key="select-again", profile="submission-selector",
            )
            self.assertEqual(waiter.wait_job(receipt).output, "")

    def test_agent_turn_receipt_then_completion_and_exec_scores(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = _init_repo(root)
            sessions = FakeSessionApi(assistant_reply="patched")
            adapter = OpenCodeAdapter(session_api=sessions, model="opencode/big-pickle")
            waiter = _WaitHost(adapter)
            state = adapter.create_root_snapshot(repo=str(source), output_dir=str(root / "out"))
            branch = adapter.fork(state, timeout_ms=1000, idempotency_key="f1", run_id="run")
            bid = branch["branch_id"]

            receipt = adapter.agent_turn(
                bid,
                "fix the bug",
                timeout_ms=1000,
                idempotency_key="turn-1",
                run_id="run",
            )
            self.assertEqual(receipt["status"], "accepted")
            job = waiter.wait_job(receipt)
            self.assertEqual(job.output, "patched")
            self.assertTrue(
                any(c[0] == "set_permissions" for c in sessions.calls),
                sessions.calls,
            )

            # Candidate snapshot then local-subprocess score on the same worktree.
            snap = adapter.snapshot(bid, timeout_ms=1000, idempotency_key="s1", run_id="run")
            self.assertTrue(snap["state_id"])
            exec_receipt = adapter.exec(
                bid,
                ["/bin/sh", "-c", "exit 0"],
                cwd=".",
                timeout_ms=1000,
                idempotency_key="e0",
                run_id="run",
            )
            exec_job = waiter.wait_job(exec_receipt)
            self.assertEqual(exec_job.exit_code, 0)

            fail_receipt = adapter.exec(
                bid,
                ["/bin/sh", "-c", "exit 7"],
                cwd=".",
                timeout_ms=1000,
                idempotency_key="e7",
                run_id="run",
            )
            fail_job = waiter.wait_job(fail_receipt)
            self.assertEqual(fail_job.exit_code, 7)

            # wait() should receive timeout_ms from agent_turn
            wait_calls = [c for c in sessions.calls if c[0] == "wait"]
            self.assertTrue(
                any(c[1].get("timeout_ms") == 1000 for c in wait_calls),
                wait_calls,
            )

            adapter.release(bid, timeout_ms=1000, idempotency_key="rb", run_id="run")

    def test_sandbox_paths_map_into_worktree(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = _init_repo(root)
            adapter = OpenCodeAdapter(session_api=FakeSessionApi())
            state = adapter.create_root_snapshot(repo=str(source), output_dir=str(root / "out"))
            branch = adapter.fork(state, timeout_ms=1000, idempotency_key="f", run_id="run")
            bid = branch["branch_id"]
            written = adapter.file_write(
                bid,
                "/home/user/workspace/repo/testcases.py",
                b"def test_ok():\n    assert True\n",
                timeout_ms=1000,
                idempotency_key="w",
                run_id="run",
            )
            self.assertGreater(written, 0)
            data = adapter.file_read(
                bid,
                "/home/user/workspace/repo/testcases.py",
                timeout_ms=1000,
                run_id="run",
            )
            self.assertIn(b"assert True", data)
            # Relative path should see the same file.
            self.assertEqual(
                adapter.file_read(bid, "testcases.py", timeout_ms=1000, run_id="run"),
                data,
            )
            adapter.release(bid, timeout_ms=1000, idempotency_key="r", run_id="run")

    def test_benchmark_strategy_expand_uses_generic_verify_oracle(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = _init_repo(root)
            root_check = b"echo 'FAIL unrelated check'\n"
            (source / "verify.sh").write_bytes(root_check)
            stale = source / ORACLE_PATH
            stale.parent.mkdir()
            stale.write_text("echo 'FAIL previous goal'\n")
            _git(source, "add", ".")
            _git(source, "commit", "-m", "Add existing checks")
            sessions = FakeSessionApi(assistant_reply="solver: patch applied")
            adapter = OpenCodeAdapter(session_api=sessions, profiles=load_agent_profiles("generic"))
            waiter = _WaitHost(adapter)
            state = adapter.create_root_snapshot(repo=str(source), output_dir=str(root / "out"))

            task = OpenCodeGenericTask(
                goal="make tests pass",
                oracle_dir=root / "oracles",
                task_id="expand-case",
            )
            generated = b"#!/bin/sh\necho 'PASS current goal'\n"

            def author_write(session_id):
                worktree = Path(sessions.sessions[session_id].directory)
                self.assertEqual((worktree / "verify.sh").read_bytes(), root_check)
                self.assertFalse((worktree / ORACLE_PATH).parent.exists())
                (worktree / ORACLE_PATH).parent.mkdir()
                (worktree / ORACLE_PATH).write_bytes(generated)

            sessions.on_wait = author_write
            strategy = BenchmarkStrategy(
                task,
                opencode_generic_test,
                oracle=task.oracle_host_path,
                evaluation_version="opencode-local:generic_test:v1",
                inherit_scoring_history=False,
            )
            class _Exec:
                def extension(self, name, **data):
                    self.emit("plugin.progress", {"summary": name, "detail": data})

                def __init__(self) -> None:
                    self.host = adapter
                    self.params = {
                        "goal": "make tests pass",
                        "content": "",
                        "plugin_id": "mcts",
                        "run_id": "run",
                        "root_state_id": state,
                        "granted_capabilities": [
                            "snapshot",
                            "fork",
                            "agent_turn",
                            "exec",
                            "file_read",
                            "file_write",
                            "release",
                        ],
                        "search": {
                            "max_iters": 1,
                            "branching": 2,
                        },
                    }
                    self.context = RunContext(
                        "mcts",
                        "run",
                        state,
                        set(self.params["granted_capabilities"]),
                    )
                    self.events = []

                def check(self) -> None:
                    return None

                def operation_timeout_ms(self) -> int:
                    return 30_000

                def wait_job(self, receipt):
                    return waiter.wait_job(receipt)

                def emit(self, method, payload):
                    self.events.append((method, payload))

            with patch("xgovernor_mcts.engine.executor.memory_pool_enabled", return_value=False):
                strategy.initialize(_Exec())
            solver_worktrees = []

            def check_solver_workspace(session_id):
                worktree = Path(sessions.sessions[session_id].directory)
                solver_worktrees.append(worktree)
                self.assertFalse((worktree / ORACLE_PATH).exists())

            sessions.on_wait = check_solver_workspace
            self.assertIn(generated.splitlines()[1], strategy.oracle_bytes)
            self.assertEqual(strategy.oracle_version, 0)

            parent = Node("root", state_id=strategy.search_root_state_id)
            child = Node("root/c0", parent=parent, depth=1)
            child.branch_id = adapter.fork(
                parent.state_id, timeout_ms=1000, idempotency_key="f", run_id="run",
            )["branch_id"]
            with patch.object(adapter, "fork", wraps=adapter.fork) as fork:
                expansion = strategy.expand(_Exec(), parent, child, adapter)
            self.assertFalse(fork.call_args.kwargs["inherit_history"])
            self.assertEqual(expansion.score, 1.0)
            self.assertTrue(expansion.state_id)
            # Dual-tower Expansion.output is harvested <solution> text; FakeSession
            # replies are plain assistant prose, so the solution slot stays empty.
            self.assertEqual(expansion.output, "")
            self.assertEqual(prompts_for(task).init_author(), f"Task: “{task.issue_text()}”")
            self.assertIn(task.issue_text(), prompts_for(task).init_solver())
            # Follow-up expand should include oracle feedback from the parent.
            child.score = expansion.score
            child.feedback = expansion.feedback
            child.pytest_output = expansion.feedback
            child.state_id = expansion.state_id
            child.oracle_version = expansion.oracle_version
            strategy._published_oracle = (strategy.oracle_version + 1, strategy.oracle_bytes, strategy.author_state_id)
            child2 = Node("root/c0/c0", parent=child, depth=2)
            child2.branch_id = adapter.fork(
                expansion.state_id, timeout_ms=1000, idempotency_key="f2", run_id="run"
            )["branch_id"]
            changes = {
                "app.py": b"print('fixed')\n",
                str(Path(ORACLE_PATH).with_name("helper.txt")): b"internal\n",
            }
            for path, data in changes.items():
                adapter.file_write(
                    child2.branch_id, path, data, timeout_ms=1000, idempotency_key=f"write:{path}",
                )
            with patch.object(adapter, "fork", wraps=adapter.fork) as fork:
                expansion2 = strategy.expand(_Exec(), child, child2, adapter)
            self.assertEqual(
                [call.kwargs["idempotency_key"].rsplit(":", 1)[-1] for call in fork.call_args_list],
                ["parent-retest-fork", "score-fork"],
            )
            self.assertTrue(all(not call.kwargs["inherit_history"] for call in fork.call_args_list))
            self.assertEqual(expansion2.score, 1.0)
            self.assertEqual(len(solver_worktrees), 2)
            for worktree, result in zip(solver_worktrees, (expansion, expansion2)):
                self.assertFalse((worktree / ORACLE_PATH).exists())
                self.assertFalse(_git(adapter.private_repo, "ls-tree", "--name-only",
                                      adapter.states[result.state_id].commit, "--", ORACLE_PATH))
            diff = _git(
                adapter.private_repo, "diff", "--binary",
                adapter.states[state].commit, adapter.states[expansion2.state_id].commit,
            )
            self.assertIn(ORACLE_PATH, diff)
            self.assertIn("helper.txt", diff)
            product = task_patch(MODES.get("generic"), diff)
            self.assertNotIn(ORACLE_DIRECTORY, product)
            self.assertEqual(product, adapter.diff(child2.branch_id, state))
            subprocess.run(["git", "apply", "-"], cwd=source, input=product, text=True, check=True)
            self.assertEqual((source / "app.py").read_bytes(), changes["app.py"])
            self.assertEqual((source / "verify.sh").read_bytes(), root_check)
            self.assertEqual(stale.read_text(), "echo 'FAIL previous goal'\n")
            prompt_calls = [c for c in sessions.calls if c[0] == "prompt"]
            self.assertTrue(prompt_calls[-1][1]["text"].startswith(
                "Continue the previous attempt based on the verification results below.\n\n"
            ))
            self.assertIn("PASS current goal", prompt_calls[-1][1]["text"])
            self.assertNotIn(task.issue_text(), prompt_calls[-1][1]["text"])

    def test_spec_exposes_selector_and_search_trace_fields(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            task = OpenCodeGenericTask(
                goal="fix greet prefix",
                oracle_dir=Path(tmp) / "oracles",
                task_id="demo-case",
            )
            self.assertEqual(task.spec.id, "opencode-generic")
            self.assertEqual(task.instance_id, "demo-case")
            self.assertTrue(callable(task.spec.artifact_reader_fn))
            reader = task.spec.artifact_reader_fn()
            self.assertTrue(callable(reader))
            self.assertIsNone(task.spec.official_fn())
            # Same attribute path RunExecutor._write_search_trace uses.
            out_dir = Path("output") / task.spec.id / task.instance_id
            self.assertEqual(out_dir, Path("output/opencode-generic/demo-case"))

    def test_opencode_task_and_profiles_reference_the_worktree(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            task = OpenCodeGenericTask(goal="Fix the issue", oracle_dir=Path(tmp))
            profiles = load_agent_profiles("generic", prompt_repo=task.prompt_repo)
            initial = compose_profile_prompt(prompts_for(task).init_solver(), profiles["solver-init"])
            self.assertTrue(initial.startswith("Repository: .\n\nTask: finish requirement below."))
            self.assertTrue(initial.endswith(
                "\n\nFix the issue\n\nWork inside the repository with the tools available to you."
            ))
            followup = prompts_for(task).step_solver({
                "feedback": "0.5",
                "pytest_output": "PASS build\nFAIL example expected 42, got 0\n",
            })
            self.assertEqual(compose_profile_prompt(followup, profiles["solver-step"]), (
                "Continue the previous attempt based on the verification results below.\n\n"
                "score=0.5\n\nPASS build\nFAIL example expected 42, got 0\n\n"
                "Fix the product code if necessary.\n"
                "If you identify a checker defect, report it to the Author using <query>.\n\n"
                "Keep the original task requirements."
            ))
            author = compose_profile_prompt(prompts_for(task).init_author(), profiles["author-init"])
            self.assertIn(f"./{ORACLE_PATH}", author)
            self.assertTrue(author.endswith("\n\nTask: “Fix the issue”"))
            revision = prompts_for(task).step_author({"memory": "missing check"})
            self.assertEqual(compose_profile_prompt(revision, profiles["author-step"]), (
                "Review the following solver findings and revise\n"
                "./.xgovernor/verify.sh if necessary.\n\n"
                "missing check\n\n"
                "Keep the original verification requirements.\n"
                "Reply with only DONE."
            ))
            for name in ("author-init", "author-step", "solver-init"):
                self.assertNotIn("/home/user/workspace/repo", profiles[name].prompt)

    def test_selector_reads_cumulative_diff_and_delivery_keeps_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = _init_repo(root)
            adapter = OpenCodeAdapter(session_api=FakeSessionApi())
            waiter = _WaitHost(adapter)
            state = adapter.create_root_snapshot(
                repo=str(source), output_dir=str(root / "out")
            )
            branch = adapter.fork(state, timeout_ms=1000, idempotency_key="f", run_id="run")
            bid = branch["branch_id"]
            wt = adapter.branches[bid].worktree
            (wt / "app.py").write_text("print('fixed')\n", encoding="utf-8")
            (wt / "remove.py").write_text("placeholder\n", encoding="utf-8")
            parent = adapter.snapshot(bid, timeout_ms=1000, idempotency_key="parent", run_id="run")
            (wt / "remove.py").unlink()
            (wt / "new.py").write_text("added = True\n", encoding="utf-8")
            (wt / "test_ok.sh").unlink()
            (wt / ORACLE_DIRECTORY).mkdir(exist_ok=True)
            (wt / ORACLE_PATH).write_text("echo PASS\n", encoding="utf-8")
            snap = adapter.snapshot(bid, timeout_ms=1000, idempotency_key="s", run_id="run")
            adapter.release(bid, timeout_ms=1000, idempotency_key="r", run_id="run")

            task = OpenCodeGenericTask(
                goal="fix app",
                oracle_dir=root / "oracles",
                task_id="selector-case",
            )
            tree = Node("root", state_id=state)
            first = Node("root/c0", state_id=parent["state_id"], parent=tree)
            tree.children.append(first)
            node = Node("root/c0/c0", state_id=snap["state_id"], parent=first, score=1.0)
            first.children.append(node)

            candidates = collect_candidates(
                tree, task, min_score=1.0, host=adapter, wait_job=waiter.wait_job
            )
            self.assertEqual(len(candidates), 1, candidates)
            self.assertIs(candidates[0].node, node)
            diff = candidates[0].artifact
            self.assertIn("-print('hi')", diff)
            self.assertIn("+print('fixed')", diff)
            self.assertIn("+++ b/new.py", diff)
            self.assertIn("--- a/test_ok.sh", diff)
            self.assertNotIn("remove.py", diff)
            self.assertNotIn(ORACLE_DIRECTORY, diff)

            executor = RunExecutor(
                {"plugin_id": "mcts", "run_id": "run", "root_state_id": state,
                 "granted_capabilities": []},
                None, lambda *_: None, strategy=BenchmarkStrategy(task), legacy_host_timeouts=True,
            )
            with patch.object(executor, "host", adapter), patch.object(executor, "wait_job", waiter.wait_job):
                self.assertEqual(executor._export_final_files(node)["app.py"], "print('fixed')\n")

    def test_selector_excludes_the_root_when_the_solver_candidate_scores_zero(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = _init_repo(root)
            host = ScriptedHost()
            host.files["branch-root", "./app.py"] = (source / "app.py").read_bytes()
            state = "state-root"
            branch = host.fork(state, timeout_ms=1000, idempotency_key="fork")
            snap = host.snapshot(branch["branch_id"], timeout_ms=1000, idempotency_key="snapshot")

            tree = Node("root", state_id=state)
            candidate = Node("root/c0", state_id=snap["state_id"], parent=tree, score=0.0)
            tree.children.append(candidate)
            task = OpenCodeGenericTask(goal="fix app", oracle_dir=root / "oracles")
            selected = select_node(
                tree, task, candidate, min_score=0.0, host=host,
                wait_job=lambda _: {"exit_code": 0, "output": b64encode(b"./app.py\0").decode()},
            )
            self.assertEqual(selected.node_id, "root/c0")


class RunParserDefaultsTests(unittest.TestCase):
    def test_run_defaults_to_full_search(self) -> None:
        parser = build_parser()
        args = parser.parse_args(
            [
                "run",
                "--repo",
                "/tmp/repo",
                "--goal-file",
                "/tmp/goal.md",
                "--output-dir",
                "/tmp/out",
                "--model",
                "deepseek/deepseek-flash",
            ]
        )
        self.assertFalse(args.handshake_only)

    def test_handshake_only_opt_in(self) -> None:
        parser = build_parser()
        args = parser.parse_args(
            [
                "run",
                "--repo",
                "/tmp/repo",
                "--goal-file",
                "/tmp/goal.md",
                "--output-dir",
                "/tmp/out",
                "--model",
                "deepseek/deepseek-flash",
                "--handshake-only",
            ]
        )
        self.assertTrue(args.handshake_only)

    def test_full_scaffold_start_keeps_full_search(self) -> None:
        parser = build_parser()
        args = parser.parse_args(
            [
                "run",
                "--repo",
                "/tmp/repo",
                "--goal-file",
                "/tmp/goal.md",
                "--output-dir",
                "/tmp/out",
                "--model",
                "deepseek/deepseek-flash",
                "--full-scaffold-start",
            ]
        )
        self.assertFalse(args.handshake_only)


if __name__ == "__main__":
    unittest.main()
