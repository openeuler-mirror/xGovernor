"""Task preparation, initial Author publication and solver evaluation."""
from __future__ import annotations

from contextlib import contextmanager
import difflib
import hashlib
import time
import os
import re
import subprocess
import tempfile
import threading
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any, Callable, TYPE_CHECKING

from xgovernor_sdk.protocol import ProtocolError, file_not_found, host_rpc_rejected
from xgovernor_tasks.common import interface as task_ops
from xgovernor_tasks.common.benchmark_util import harvest_triplet, operation_key, stamp_testcases_version
from xgovernor_tasks.common.patch_export import excluded_oracle, filter_workspace_patch
from xgovernor_tasks.common.paths import paths_for

from ..roles.task_prompts import prompts_for
from .branch_release import original_error, release_branch
from .candidate import Candidate, Expansion, ExpansionFailed, ExpansionStopped, candidate_rpc
from .turn import job_field, turn_stop

if TYPE_CHECKING:
    from .executor import RunExecutor


class HostJobFailed(ExpansionFailed):
    """A terminal failed host job."""
    def __init__(self, job):
        self.partial_output = job_field(job, "partial_output")
        self.failure = job_field(job, "failure")
        super().__init__(f"host job failed: {self.failure}")


class InitialAuthorFailed(ExpansionStopped):
    """Search stopped because the initial oracle could not be published."""


class AuthorWorkerFailed(ExpansionStopped):
    """Search stopped because the background Author worker failed."""


class SearchAborted(ExpansionStopped):
    """A sibling or the coordinator failed at the run level."""


class NoCandidates(RuntimeError):
    """Search finished without an eligible candidate."""


def _failure_output(error):
    output = getattr(error, "partial_output", None)
    return {"partial_output": output} if output is not None else {}


def _first_failure_line(error: BaseException) -> str:
    error = original_error(error)
    message = (error.failure or {}).get("message") if isinstance(error, HostJobFailed) else None
    lines = (message or str(error)).strip().splitlines()
    return lines[0] if lines else type(error).__name__


class RunCancelled(Exception):
    pass


def _turn_binding(executor, receipt, node_id, *, attempt=0, author_round=None):
    executor.extension("turn_binding", job_id=receipt["job_id"],
                       node_id=node_id, attempt=attempt,
                       **({"round": author_round} if author_round is not None else {}))


def _branch_message(executor, job, node_id, *, reason, query="", attempt=0, author_round=None):
    visible = job_field(job, "output", "") or ""
    tools = [tool["name"] for batch in job_field(job, "progress", [])
             for tool in batch.get("tools", []) if isinstance(tool.get("name"), str)]
    executor.extension("branch_message", node_id=node_id,
                       summary=visible, tools=tools, attempt=attempt,
                       **({"query": query} if query else {}),
                       **({"round": author_round} if author_round is not None else {}),
                       **({"stop_reason": reason} if reason else {}))


def _read_oracle(executor, branch_id, path) -> bytes | None:
    """Only confirmed absence permits creating a missing oracle."""
    try:
        return executor.host.file_read(branch_id, path, timeout_ms=executor.operation_timeout_ms())
    except (OSError, ProtocolError) as exc:
        if isinstance(exc, (ConnectionError, TimeoutError)):
            raise
        if isinstance(exc, FileNotFoundError) or file_not_found(exc):
            return None
        if isinstance(exc, ProtocolError) and not host_rpc_rejected(exc, "host.file_read"):
            raise
        raise ExpansionFailed(f"Could not read oracle: {path}") from exc


def digest(data):
    return hashlib.sha256(data).hexdigest() if isinstance(data, bytes) else None


def _oracle_kind(task) -> str:
    """Return the generic oracle kind: python source vs. plain script.

    Modes whose oracle file ends in ``.py`` keep the strict Python syntax gate;
    generic modes can use a language-neutral ``verify.sh`` entrypoint instead.
    """
    path = getattr(getattr(task, "spec", None), "oracle_rel_path", "testcases.py")
    return "python" if str(path).endswith(".py") else "script"


def _oracle_is_valid(task, data: bytes) -> bool:
    if not data.strip():
        return False
    if _oracle_kind(task) == "python":
        try:
            compile(data, "<oracle>", "exec")
        except SyntaxError:
            return False
        return True
    env = os.environ.copy()
    env.pop("BASH_ENV", None)
    return subprocess.run(
        ["bash", "--noprofile", "--norc", "-n"], input=data, env=env,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False,
    ).returncode == 0


def _extract_python_source(text: str) -> str | None:
    """Extract a Python file body from an Author response that chose prose
    instead of using the file-write tool.

    Prefer markdown fences; fall back to a raw source candidate. The detector is
    intentionally conservative because later byte-for-byte writes become the
    benchmark oracle.
    """
    if not text:
        return None
    fence = re.search(r"```(?:python|py)?[ \t]*\n(.*?)```", text, re.S)
    if fence:
        body = fence.group(1).strip("\n")
        if body:
            return body + "\n"

    marker = re.search(r"<<<VERIFY_PY_BEGIN>>>\s*\n(.*?)\n<<<VERIFY_PY_END>>>", text, re.S)
    if marker:
        body = marker.group(1).strip("\n")
        if body:
            return body + "\n"
    return None


@dataclass
class BenchmarkStrategy:
    """Task-specific expansion and scoring."""
    rescue_attempts = 3

    task: Any
    scorer: Callable[..., tuple[float, str]] | None = None
    oracle: Any = None
    evaluation_version: str = "benchmark-v1"
    solver_init_profile: str = "solver-init"
    solver_profile: str = "solver-step"
    author_round: int = 0
    _published_oracle: tuple[int, bytes, str | None] = (0, b"", None)
    author_branch_id: str | None = field(default=None, init=False)
    search_root_state_id: str | None = None
    inherit_scoring_history: bool = True
    _oracle_lock: threading.RLock = field(default_factory=threading.RLock, init=False, repr=False)
    oracle_ready: threading.Event = field(default_factory=threading.Event, init=False, repr=False)
    author_error: BaseException | None = field(default=None, init=False, repr=False)
    _initial_author: tuple[str, dict | None] | None = field(default=None, init=False, repr=False)
    _initial_author_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    initial_policy: Any = field(default=None, repr=False, kw_only=True)
    renderer: Any = field(default=None, repr=False, kw_only=True)
    _prompts: Any = field(init=False, repr=False)

    def __post_init__(self):
        self._prompts = self.renderer or prompts_for(self.task)

    def prepare(self, executor: "RunExecutor") -> None:
        """Materialize the task root and snapshot a clean search root (no oracle)."""
        self.search_root_state_id = task_ops.prepare(
            self.task, executor.host, executor.context.root_state_id, executor.context.run_id,
            remaining_ms=executor.operation_timeout_ms, wait_job=executor.wait_job,
        )

    @property
    def oracle_version(self) -> int:
        return self._published_oracle[0]

    @property
    def oracle_bytes(self) -> bytes:
        return self._published_oracle[1]

    @property
    def author_state_id(self) -> str | None:
        return self._published_oracle[2]

    def _author_init(self, executor: "RunExecutor") -> None:
        """Background entry point for the author oracle.

        Success and failure are both published through ``oracle_ready``; a
        failure is retained in ``author_error`` so the scoring path can fail
        fast instead of hanging.
        """
        try:
            with self._round(executor, (), initial=True) as number:
                self._author_init_once(executor, number)
        except BaseException as exc:
            self.author_error = exc
        finally:
            self.oracle_ready.set()

    def _author_init_once(self, executor: "RunExecutor", number: int) -> None:
        """Create the author oracle on an isolated fork of the clean search root."""
        host = executor.host
        branch = host.fork(self.search_root_state_id, timeout_ms=executor.operation_timeout_ms(), idempotency_key=f"{executor.context.run_id}:author:init:fork")
        branch_id = branch["branch_id"]
        with self._initial_author_lock:
            self._initial_author = (branch_id, None)
        with release_branch(
            host, branch_id, timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=f"{executor.context.run_id}:author:init:release",
            emit=executor.emit, check=executor.check,
            claim=lambda: self._take_initial_author() is not None,
        ):
            if self.initial_policy is not None:
                self.initial_policy(self, executor, host, branch_id, number)
            else:
                self._prepare_initial_oracle(executor, host, branch_id, number)
            # Transfer ownership only after v0 is published. A concurrent stop
            # may already have claimed the initial job for cancellation.
            with self._initial_author_lock:
                if self._initial_author is None:
                    return
                self._initial_author = None
                self.author_branch_id = branch_id
                if self.initial_policy is None:
                    self.start_author_worker(executor)

    def _prepare_initial_oracle(self, executor, host, branch_id, number):
        script = _oracle_kind(self.task) == "script"

        def observe(stage, **fields):
            if script:
                executor.extension("node_stage", node_id="author", round=number,
                                   attempt=attempt, stage=stage, **fields)

        try:
            executor.check()
            oracle_rel_path = self.task.spec.oracle_rel_path
            paths = paths_for(self.task)
            repo_path = paths.repo_file(oracle_rel_path)
            prompt_path = f"{getattr(self.task, 'prompt_repo', paths.repository)}/{oracle_rel_path}"
            prompt = self._prompts.init_author()
            author_output = ""
            attempts = self.rescue_attempts
            for attempt in range(attempts + 1):
                key = f"{executor.context.run_id}:author:init"
                if attempt:
                    key += f":rescue:{attempt}"
                # Cancellation must claim the current job, including a repair turn.
                with self._initial_author_lock:
                    if self._initial_author is None:
                        raise SearchAborted("Initial Author branch released")
                    executor.check()
                    receipt = host.agent_turn(
                        branch_id, prompt, timeout_ms=executor.operation_timeout_ms(),
                        idempotency_key=key, profile="author-init",
                    )
                    self._initial_author = (branch_id, receipt)
                _turn_binding(executor, receipt, "author", attempt=attempt, author_round=number)
                job = executor.wait_job(receipt)
                reason = turn_stop(job)
                _branch_message(executor, job, "author", reason=reason, attempt=attempt, author_round=number)
                if reason:
                    if not script or reason != "model_output_limit":
                        phase = "repair" if attempt else "initialization"
                        raise ExpansionStopped(f"Author {phase} stopped: {reason}")
                    observe("model_output_limit")
                if not script:
                    author_output = job_field(job, "output", "") or author_output
                executor.check()
                try:
                    data = _read_oracle(executor, branch_id, repo_path)
                except ExpansionFailed:
                    observe("oracle_unavailable", reason="read_failed")
                    author_output = ""
                    problem = "could not be read"
                    action = "Check the path and inspect any existing content before writing"
                else:
                    if data is None:
                        observe("oracle_missing", exists=False)
                        problem = "does not exist"
                        action = "Create the file"
                    elif _oracle_is_valid(self.task, data):
                        observe("oracle_valid", exists=True, bytes=len(data))
                        break
                    else:
                        observe("oracle_incomplete", exists=True, bytes=len(data))
                        if data.strip():
                            language = "Bash" if script else "Python"
                            problem = f"is not valid {language}"
                            action = "Inspect and repair the existing script in place"
                        else:
                            problem = "is empty"
                            action = "Fill the empty file"
                if attempt == attempts:
                    continue
                check = "bash -n" if script else "python3 -m py_compile"
                if reason == "model_output_limit":
                    instruction = (
                        f"Your response hit the output limit. {action}. Use a file-writing tool only on this file. "
                        "Skip repeated analysis. Shorten the script to core executable PASS/FAIL checks. "
                        "Trim comments and redundant logic. Avoid a single large write. "
                        "Save a minimal runnable checker with real checks first, then add any remaining "
                        "required checks in small edits."
                    )
                else:
                    instruction = "Check the path and write or repair only this file using a file-writing tool."
                prompt = (
                    f"{prompt_path} {problem}. {instruction} "
                    f"Run `{check} {prompt_path}` if shell access is available. "
                    "Keep the original verification requirements. Do not return code only in chat."
                )
                if script:
                    prompt += " Do not fix the product. Finish once the checker reports meaningful PASS/FAIL results."
                executor.extension("retry", node_id="author", round=number, attempt=attempt + 1, reason=problem)
            else:
                generated = None if script else _extract_python_source(author_output)
                if generated and _oracle_is_valid(self.task, generated.encode("utf-8")):
                    data = generated.encode("utf-8")
                    host.file_write(
                        branch_id,
                        repo_path,
                        data,
                        timeout_ms=executor.operation_timeout_ms(),
                        idempotency_key=f"{executor.context.run_id}:author:init:materialize",
                    )
                    executor.emit("plugin.progress", {"summary": "Materialized Author-generated oracle from response text"})
                else:
                    executor.emit("plugin.progress", {"summary": "Author produced no valid oracle."})
                    stop = f" ({reason})" if reason else ""
                    raise RuntimeError(f"author did not create valid oracle: {repo_path} {problem}{stop}")
            executor.check()
            try:
                self.publish_initial(executor, host, branch_id, data)
            except Exception:
                observe("oracle_publish_failed")
                raise
        except Exception as exc:
            note_failure = getattr(executor, "_note_initial_author_failure", None)
            if note_failure is not None:
                note_failure(exc)
            raise

    def publish_initial(self, executor, host, branch_id, data):
        if not _oracle_is_valid(self.task, data):
            raise ValueError("invalid initial oracle")
        oracle_path = self.task.oracle_host_path
        repo_path = paths_for(self.task).repo_file(self.task.spec.oracle_rel_path)
        oracle_path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=oracle_path.parent) as staging:
            staged = Path(staging) / oracle_path.name
            staged.write_bytes(data)
            stamp_testcases_version(staged, 0)
            oracle_bytes = staged.read_bytes()
            host.file_write(branch_id, repo_path, oracle_bytes, timeout_ms=executor.operation_timeout_ms(),
                            idempotency_key=f"{executor.context.run_id}:oracle:v0")
            state = host.snapshot(branch_id, timeout_ms=executor.operation_timeout_ms(),
                                  idempotency_key=f"{executor.context.run_id}:author:v0:snapshot")["state_id"]
            staged.replace(oracle_path)
        self._published_oracle = (0, oracle_bytes, state)

    def _take_initial_author(self, *, require_job=False):
        with self._initial_author_lock:
            initial = self._initial_author
            if initial is None or (require_job and initial[1] is None):
                return None
            self._initial_author = None
            return initial

    def initialize(self, executor: "RunExecutor") -> None:
        """Prepare the clean search root, then create the author oracle."""
        self.prepare(executor)
        self._author_init(executor)
        if self.author_error is not None:
            raise self.author_error

    @contextmanager
    def _round(self, executor, triggers, *, initial=False, reason=""):
        number = self.author_round
        self.author_round += 1
        fields = {"node_id": "author", "round": number, "trigger_nodes": list(triggers)}
        base, previous, _ = self._published_oracle
        if not initial:
            fields["base_revision"] = base
        executor.extension("author_round", phase="started", **fields,
                           **({"reason": reason} if reason else {}))
        try:
            yield number
        except BaseException as exc:
            if initial:
                executor.extension("author_round", phase="failed", reason=str(exc), **fields)
            else:
                executor.extension("author_round", phase="failed", reason=_first_failure_line(exc),
                                   revision=self.oracle_version, **fields)
            raise
        else:
            revision, published, state = self._published_oracle
            if not initial and revision == base:
                executor.extension("author_round", phase="unchanged", revision=revision, **fields)
                return
            diff = "\n".join(difflib.unified_diff(
                previous.decode(errors="replace").splitlines(),
                published.decode(errors="replace").splitlines(),
                fromfile="/dev/null" if initial else f"v{base}", tofile=f"v{revision}", lineterm=""))
            executor.extension("author_round", phase="completed", revision=revision,
                               state_ref=state, revision_diff=diff, oracle_sha256=digest(published),
                               scorer_version=self.evaluation_version, **fields)

    def _release_author(self, executor: "RunExecutor") -> None:
        branch_id = self.author_branch_id
        if branch_id is None:
            return
        self.author_branch_id = None
        with release_branch(
            executor.host, branch_id, timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=operation_key(branch_id, "author:release"),
            emit=executor.emit, check=executor.check,
        ):
            pass

    def start_author_worker(self, executor):
        """Start optional background feedback processing after publication."""

    def stop_feedback(self):
        """Drain any feedback work before releasing the Author session."""

    def stop_author_worker(self, executor: "RunExecutor", *, keep_session: bool = False) -> None:
        # Take ownership before release so a concurrent Author exit cannot
        # dispatch a second release on the same branch.
        initial_author = self._take_initial_author(require_job=True)
        self.stop_feedback()
        if initial_author is not None:
            branch_id, receipt = initial_author
            with release_branch(
                executor.host, branch_id, timeout_ms=executor.operation_timeout_ms(),
                idempotency_key=f"{executor.context.run_id}:author:init:release",
                emit=executor.emit, check=executor.check,
            ):
                executor.host.cancel_job(
                    receipt["job_id"], reason="run stopped before initial scoring",
                    timeout_ms=executor.operation_timeout_ms(),
                    idempotency_key=f"{executor.context.run_id}:author:init:cancel",
                )

        if not keep_session:
            with self._oracle_lock:
                self._release_author(executor)

    def solver_prompt(self, parent: Candidate, *, initial: bool) -> str:
        if initial:
            return self._prompts.init_solver()
        prior = {
            "feedback": str(parent.score),
            "pytest_output": parent.pytest_output or parent.feedback,
            "solution": parent.solution,
            "reflection": parent.reflection,
            "query": parent.query,
        }
        return self._prompts.step_solver(prior)

    def _fork_for_scoring(self, executor: "RunExecutor", host: Any, state_id: str, key: str) -> dict[str, Any]:
        options = {} if self.inherit_scoring_history else {"inherit_history": False}
        return host.fork(
            state_id,
            timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=key,
            **options,
        )

    def _score_candidate(self, executor, host, state_id, scope, oracle, *, solver=None):
        if solver is not None:
            executor.check_solver_stop()
        with candidate_rpc("host.fork"):
            branch_id = self._fork_for_scoring(executor, host, state_id, f"{scope}-fork")["branch_id"]
        with candidate_rpc("host.exec", "host.file_write"), release_branch(
            host, branch_id, timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=f"{scope}-release", emit=executor.emit, check=executor.check,
            discard_on_busy=True,
        ):
            wait_job = executor.wait_job
            if solver is not None:
                executor.check_solver_stop()
                wait_job = partial(wait_job, solver=solver)
            def timed_wait(receipt):
                started = time.monotonic_ns()
                try:
                    return wait_job(receipt)
                finally:
                    executor.extension("scoring_exec", state_ref=state_id, job_id=receipt["job_id"],
                                       elapsed_ms=(time.monotonic_ns() - started) // 1_000_000)

            return task_ops.evaluate(self.task, host, branch_id, oracle,
                                     wait_job=timed_wait, scorer=self.scorer)

    def measure(self, executor, host, node, state, scope, oracle, purpose, revision, *, solver=None, candidate=None):
        key = dict(node_id=node.node_id, state_ref=state, purpose=purpose, revision=revision,
                   scorer_version=self.evaluation_version, oracle_sha256=digest(oracle))
        start = time.monotonic_ns()
        try:
            result = self._score_candidate(executor, host, state, scope, oracle, solver=solver)
            score, feedback = result[:2]
            if isinstance(score, bool) or not isinstance(score, (int, float)) or not 0 <= score <= 1:
                raise ValueError("benchmark scorer must return score in [0, 1]")
        except Exception as exc:
            if isinstance(exc, ExpansionFailed):
                exc.evaluation_reported = True
            executor.extension("evaluation_failed", **key, reason=_first_failure_line(exc),
                               elapsed_ms=(time.monotonic_ns() - start) // 1_000_000)
            raise
        checks = getattr(getattr(self.task, "spec", None), "evaluation_checks", None)
        node.measurements[revision] = key
        executor.extension("evaluation", **key, score=float(score), feedback=str(feedback),
                           passed=getattr(result, "passed", None),
                           elapsed_ms=(time.monotonic_ns() - start) // 1_000_000,
                           **({"candidate": {**candidate, "status": "scored"}} if candidate else {}),
                           **({"checks": checks(str(feedback))} if checks else {}))
        return result

    def expand(self, executor, parent: Candidate, child: Candidate, host) -> Expansion:
        """Run an independent attempt from the prepared root."""
        revision = self.oracle_version
        prompt = self.solver_prompt(parent, initial=True)
        executor.extension("solver_input", node_id=child.node_id, parent_revision=None, feedback_sha256=None)
        receipt = self.start_solver(executor, child, host, prompt, self.solver_init_profile)
        job = executor.wait_job(receipt)
        return self.finish_solver(executor, child, host, job, revision)

    def start_solver(self, executor, child, host, prompt, solver_profile, *, tool_policy=None):
        child.stage = "solving"
        executor.extension("node_stage", node_id=child.node_id, stage="solving")
        remaining = executor.operation_timeout_ms()
        with candidate_rpc("host.agent_turn"):
            receipt = host.agent_turn(
                child.branch_id, prompt, timeout_ms=remaining,
                idempotency_key=f"{executor.context.run_id}:{child.node_id}:solve",
                profile=solver_profile,
                **({"tool_policy": tool_policy} if tool_policy else {}),
            )
        child.job_id = receipt["job_id"]
        _turn_binding(executor, receipt, child.node_id)
        return receipt

    def finish_solver(self, executor, child, host, job, current_version, *, solver=None, feedback=None):
        child.stop_reason = turn_stop(job)
        harvested = {} if child.stop_reason else harvest_triplet(job)
        _branch_message(executor, job, child.node_id, reason=child.stop_reason, query=harvested.get("query", ""))
        executor.check()
        # Snapshot the product immediately after the solver turn.  Destructive
        # benchmark evaluation happens on a fork of this immutable snapshot.
        child.stage = "snapshotting"
        managed = getattr(executor, "managed_parameters", None) or {}
        binding = {"candidate_id": child.node_id} if managed.get("task", {}).get("mode") == "generic" else {}
        with candidate_rpc("host.snapshot"):
            solution_snapshot = host.snapshot(
                child.branch_id, timeout_ms=executor.operation_timeout_ms(),
                idempotency_key=f"{executor.context.run_id}:{child.node_id}:solution", **binding,
            )
        candidate = {**binding, "state_ref": solution_snapshot["state_id"]} if binding else None
        child.stage = "pending_score"
        executor.extension("node_stage", node_id=child.node_id, stage="pending_score",
                           state_ref=solution_snapshot["state_id"],
                           **({"candidate": {**candidate, "status": "pending"}} if candidate else {}))
        if child.stop_reason:
            with candidate_rpc("host.diff"):
                patch = host.diff(
                    child.branch_id, self.search_root_state_id, timeout_ms=executor.operation_timeout_ms(),
                )
            oracle = excluded_oracle(self.task.spec) or self.task.spec.oracle_rel_path
            if not filter_workspace_patch(patch, oracle=oracle):
                raise ExpansionFailed(f"Solver stopped with {child.stop_reason} without a product change")
        remaining = executor.operation_timeout_ms()
        if not self.oracle_ready.wait(timeout=None if remaining is None else remaining / 1000):
            raise TimeoutError("timed out waiting for author oracle")
        if self.author_error is not None:
            raise self.author_error
        child.stage = "scoring"
        executor.extension("node_stage", node_id=child.node_id, stage="scoring")
        scoring_oracle = self.oracle
        if getattr(self.task.spec, "snapshot_scoring_oracle", False):
            current_version, scoring_oracle, _ = self._published_oracle
        evaluation = self.measure(
            executor, host, child, solution_snapshot["state_id"],
            f"{executor.context.run_id}:{child.node_id}:score", scoring_oracle,
            "solver", current_version, solver=solver, candidate=candidate,
        )
        score, evidence = evaluation[:2]
        executor.emit("plugin.progress", {"summary": f"Evaluated {child.node_id}: {score}"})
        passed = getattr(evaluation, "passed", None)
        if child.stop_reason and passed is not True:
            raise ExpansionFailed(f"Solver stopped with {child.stop_reason} and its deliverable did not pass evaluation")
        if not child.stop_reason and feedback is not None:
            child.stage = "author_revision"
            feedback(executor, harvested.get("query", ""), child.node_id)
        visible = job_field(job, "output", "") if not child.stop_reason else ""
        return Expansion(
            float(score), str(evidence), visible if getattr(executor, "managed_parameters", None) is not None else harvested.get("solution", ""),
            harvested.get("query", ""), state_id=solution_snapshot["state_id"],
            oracle_version=current_version, passed=passed,
        )
