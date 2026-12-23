"""Solver isolation and selection across successive turns in Git worktrees."""

import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from xgovernor_mcts.bridge.launch_spec import configure_profiles
from xgovernor_mcts.engine.executor import BenchmarkStrategy
from xgovernor_mcts.engine.mcts_coordinator import Node
from xgovernor_algorithm_common.engine.submission_selector import collect_candidates, select_node
from xgovernor_algorithm_common.roles.task_prompts import prompts_for
from xgovernor_sdk.host_client import RpcHostCapabilities
from xgovernor_sdk.rpc_transport import MockTransport
from xgovernor_tasks.common.mode import MODES
from xgovernor_tasks.common.patch_export import task_patch
from xgovernor_tasks.common.paths import WORKTREE_PATHS
from xgovernor_tasks.generic.task import GenericTask, ORACLE_DIRECTORY, ORACLE_PATH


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
    (source / "app.py").write_text("print('hi')\n", encoding="utf-8")
    (source / "test_ok.sh").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    (source / "test_ok.sh").chmod(0o755)
    _git(source, "add", ".")
    return source


class SolverWorkspaceTests(unittest.TestCase):
    def test_checker_stays_on_scoring_forks_across_solver_turns(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = _init_repo(Path(tmp))
            _git(repo, "config", "user.name", "Tester")
            _git(repo, "config", "user.email", "tester@example.org")
            root_check = b"echo 'FAIL unrelated check'\n"
            (repo / "verify.sh").write_bytes(root_check)
            stale = repo / ORACLE_PATH
            stale.parent.mkdir()
            stale.write_text("echo 'FAIL previous goal'\n")
            _git(repo, "add", ".")
            _git(repo, "commit", "-qm", "initial")
            task = GenericTask(MODES.get("generic"), task_id="repair", goal="Fix app.py", paths=WORKTREE_PATHS)
            strategy = BenchmarkStrategy(task, inherit_scoring_history=False)
            checker = b"echo 'PASS build'\necho 'FAIL example expected 42, got 0'\nexit 1\n"
            prompts = []

            def fork(state, **kwargs):
                path = tempfile.mkdtemp(dir=tmp)
                _git(repo, "worktree", "add", "-q", "--detach", path, state)
                return {"branch_id": path}

            def snapshot(branch, **kwargs):
                _git(branch, "add", "-A")
                _git(branch, "commit", "--allow-empty", "-qm", "solution")
                return {"state_id": _git(branch, "rev-parse", "HEAD").strip()}

            def turn(branch, text, *, profile, **kwargs):
                worktree = Path(branch)
                if profile == "author-init":
                    self.assertEqual((worktree / "verify.sh").read_bytes(), root_check)
                    self.assertFalse((worktree / ORACLE_DIRECTORY).exists())
                    write(branch, ORACLE_PATH, checker)
                else:
                    self.assertFalse((worktree / ORACLE_PATH).exists())
                    prompts.append((profile, text))
                    if profile == "solver-step":
                        write(branch, "app.py", b"print('fixed')\n")
                        write(branch, f"{ORACLE_DIRECTORY}/helper.txt", b"internal\n")
                return {"job_id": branch, "output": "done"}

            def write(branch, path, data, **kwargs):
                dest = Path(branch) / path
                dest.parent.mkdir(parents=True, exist_ok=True)
                return dest.write_bytes(data)

            def execute(branch, argv, **kwargs):
                if ORACLE_PATH in argv:
                    self.assertEqual((Path(branch) / ORACLE_PATH).read_bytes(), strategy.oracle_bytes)
                result = subprocess.run(argv, cwd=branch, capture_output=True, text=True)
                return {"job_id": branch, "output": result.stdout, "exit_code": result.returncode}

            host = Mock(snapshot=snapshot, agent_turn=turn, file_write=write, exec=execute)
            host.fork.side_effect = fork
            host.file_read.side_effect = lambda branch, path, **kw: (Path(branch) / path).read_bytes()
            executor = Mock(host=host, coordinator=None, managed_parameters=None)
            executor.context.run_id = "run"
            executor.context.root_state_id = "HEAD"
            executor.operation_timeout_ms.return_value = 1000
            executor.wait_job.side_effect = lambda receipt: receipt
            with patch.dict("os.environ", TMPDIR=tmp), patch(
                "xgovernor_mcts.engine.executor.BenchmarkStrategy.start_author_worker"
            ):
                strategy.initialize(executor)
            self.assertIn(checker, strategy.oracle_bytes)
            self.assertEqual(strategy.oracle_version, 0)
            parent = Node("root", state_id=strategy.search_root_state_id)
            self.assertFalse(_git(repo, "ls-tree", "--name-only", parent.state_id, "--", ORACLE_PATH))
            for revision, expected in enumerate([["score-fork"], ["parent-retest-fork", "score-fork"]]):
                if revision:
                    strategy._published_oracle = (revision, strategy.oracle_bytes, strategy.author_state_id)
                host.fork.reset_mock()
                branch = fork(parent.state_id)["branch_id"]
                child = Node(parent.node_id + "/c0", parent=parent, branch_id=branch)
                result = strategy.expand(executor, parent, child, host)
                calls = [call.kwargs for call in host.fork.call_args_list]
                self.assertEqual([c["idempotency_key"].rsplit(":", 1)[-1] for c in calls], expected)
                for call in calls:
                    self.assertIs(call["inherit_history"], False)
                self.assertEqual(result.score, 0.5)
                self.assertFalse((Path(branch) / ORACLE_PATH).exists())
                self.assertFalse(_git(repo, "ls-tree", "--name-only", result.state_id, "--", ORACLE_PATH))
                child.state_id, child.oracle_version = result.state_id, result.oracle_version
                parent = child

            self.assertEqual([role for role, _ in prompts], ["solver-init", "solver-step"])
            self.assertIn(task.issue_text(), prompts[0][1])
            followup = prompts[1][1]
            self.assertIn("score=0.5\n\nPASS build\nFAIL example expected 42, got 0", followup)
            self.assertNotIn(task.issue_text(), followup)

            diff = _git(repo, "diff", "--binary", "HEAD", parent.state_id)
            self.assertIn(ORACLE_PATH, diff)
            self.assertIn(f"{ORACLE_DIRECTORY}/helper.txt", diff)
            product = task_patch(task.spec, diff)
            self.assertNotIn(ORACLE_DIRECTORY, product)
            subprocess.run(["git", "apply", "-"], cwd=repo, input=product, text=True, check=True)
            self.assertEqual((repo / "app.py").read_bytes(), b"print('fixed')\n")
            self.assertEqual((repo / "verify.sh").read_bytes(), root_check)
            self.assertEqual(stale.read_text(), "echo 'FAIL previous goal'\n")

    def test_generic_profiles_use_worktree_paths(self):
        task = GenericTask(MODES.get("generic"), task_id="repair", goal="Fix app.py", paths=WORKTREE_PATHS)
        prompts = prompts_for(task)
        wire = MockTransport()
        host = RpcHostCapabilities(wire, plugin_id="mcts", run_id="run", granted={"agent_turn"})
        configure_profiles(host, "generic")
        wire.recv = lambda timeout: {"id": wire.sent[-1]["id"],
                                     "result": {"job_id": str(len(wire.sent)), "status": "accepted"}}

        def render(role, text):
            host.agent_turn("branch", text, timeout_ms=None, idempotency_key=role, profile=role)
            prompt = wire.sent[-1]["params"]["input"]
            self.assertNotIn("/home/user/workspace/repo", prompt)
            return prompt

        author = render("author-init", prompts.init_author())
        revision = render("author-step", prompts.step_author({"memory": "missing check"}))
        solver = render("solver-init", prompts.init_solver())
        self.assertIn(f"./{ORACLE_PATH}", author)
        self.assertIn(task.issue_text(), author)
        self.assertIn(f"./{ORACLE_PATH}", revision)
        self.assertIn("missing check", revision)
        self.assertIn("Repository: .", solver)
        self.assertIn(task.issue_text(), solver)


class SubmissionSelectorTests(unittest.TestCase):
    def test_selector_excludes_the_root_when_the_solver_candidate_scores_zero(self):
        task = GenericTask(MODES.get("generic"), task_id="repair", goal="Fix app.py", paths=WORKTREE_PATHS)
        root = Node("root", state_id="base")
        child = Node("root/c0", state_id="solution", parent=root, score=0.0)
        root.children.append(child)
        host = Mock()
        host.fork.return_value = {"branch_id": "branch"}
        host.diff.return_value = ""
        selected = select_node(root.children, task, root, base_state_id=root.state_id, min_score=0.0, host=host, wait_job=Mock())
        self.assertIs(selected, child)
        host.fork.assert_called_once()
        self.assertEqual(host.fork.call_args.args[0], child.state_id)

    def test_selector_reads_cumulative_product_diff(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wt = _init_repo(Path(tmp))
            tree = Node("root", state_id=_git(wt, "write-tree").strip())
            (wt / "app.py").write_text("print('fixed')\n", encoding="utf-8")
            (wt / "remove.py").write_text("placeholder\n", encoding="utf-8")
            _git(wt, "add", ".")
            first = Node("root/c0", state_id=_git(wt, "write-tree").strip(), parent=tree)
            tree.children.append(first)
            (wt / "remove.py").unlink()
            (wt / "new.py").write_text("added = True\n", encoding="utf-8")
            (wt / "test_ok.sh").unlink()
            (wt / ORACLE_DIRECTORY).mkdir(exist_ok=True)
            (wt / ORACLE_PATH).write_text("echo PASS\n", encoding="utf-8")
            _git(wt, "add", "-A")
            node = Node("root/c0/c0", state_id=_git(wt, "write-tree").strip(), parent=first, score=1.0)
            first.children.append(node)

            host = Mock()
            host.fork.side_effect = lambda state, **kw: {"branch_id": state}
            host.diff.side_effect = lambda branch, base, **kw: _git(wt, "diff", base, branch)
            task = GenericTask(MODES.get("generic"), task_id="selector-case", goal="fix app")
            candidates = collect_candidates([first, node], task, base_state_id=tree.state_id, min_score=1.0, host=host)
            self.assertEqual(len(candidates), 1, candidates)
            self.assertIs(candidates[0].node, node)
            diff = candidates[0].artifact
            self.assertIn("-print('hi')", diff)
            self.assertIn("+print('fixed')", diff)
            self.assertIn("+++ b/new.py", diff)
            self.assertIn("--- a/test_ok.sh", diff)
            self.assertNotIn("remove.py", diff)
            self.assertNotIn(ORACLE_DIRECTORY, diff)
