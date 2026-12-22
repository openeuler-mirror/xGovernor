"""Run orchestration: branch/job lifecycle around an injected benchmark strategy."""
from __future__ import annotations

import ast
from contextlib import contextmanager
import difflib
import json
import os
import re
import subprocess
import tempfile
import threading
import time
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any, Callable, Protocol

from xgovernor_sdk.host_api import RunContext
from xgovernor_mcts.engine.branch_release import BranchReleaseFailed, original_error, release_branch
from xgovernor_mcts.engine.fork_judge import LLMForkPolicy
from xgovernor_mcts.engine.fork_policy import DEFAULT_FORK_THRESHOLD, token_hesitation_policy
from xgovernor_mcts import limits
from xgovernor_mcts.engine.mcts_coordinator import (
    Coordinator,
    Expansion,
    ExpansionFailed,
    ExpansionStopped,
    Node,
    SolverInput,
    candidate_rpc,
    iter_tree,
    max_concurrent_from_env,
    recompute_values,
)
from xgovernor_mcts.engine.result_builder import ResultBuilder
from xgovernor_mcts.engine.mcts_protocol import host_rpc_rejected
from xgovernor_mcts.engine.retest_gate import RetestGate, retest_gate_enabled
from xgovernor_mcts.engine.submission_selector import candidate_eligible, candidate_rank, select_node
from xgovernor_tasks.common.patch_export import excluded_oracle, filter_workspace_patch
from xgovernor_mcts.memory import MemoryPool
from xgovernor_mcts.roles.task_prompts import prompts_for
from xgovernor_mcts.memory.merger import SemanticMerger
from xgovernor_tasks.common.benchmark_util import harvest_triplet, operation_key, stamp_testcases_version, strip_testcases_version
from xgovernor_tasks.common import interface as task_ops
from xgovernor_tasks.common.paths import paths_for
from xgovernor_mcts.bridge.launch_spec import configure_profiles
from xgovernor_mcts.bridge.managed import DEFAULTS
from xgovernor_mcts.bridge.memory_host import AuthorWorker, HostMergeClient
from xgovernor_sdk.host_client import RpcHostCapabilities
from xgovernor_sdk.job_registry import INCOMPLETE_TURN_OUTCOMES
from xgovernor_sdk.protocol import ProtocolError


class HostJobFailed(ExpansionFailed):
    """A terminal failed host job."""
    def __init__(self, job):
        self.partial_output = _job_field(job, "partial_output")
        self.failure = _job_field(job, "failure")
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


def _job_field(job, name, default=None):
    return job.get(name, default) if isinstance(job, dict) else getattr(job, name, default)


def _turn_stop(job):
    outcome = _job_field(job, "outcome")
    return outcome if outcome in INCOMPLETE_TURN_OUTCOMES else None


def _turn_binding(executor, receipt, node_id, *, attempt=0, author_round=None):
    executor.extension("turn_binding", job_id=receipt["job_id"],
                       node_id=node_id, attempt=attempt,
                       **({"round": author_round} if author_round is not None else {}))


def _branch_message(executor, job, node_id, *, query="", attempt=0, author_round=None):
    visible = _job_field(job, "output", "") or ""
    tools = [tool["name"] for batch in _job_field(job, "progress", [])
             for tool in batch.get("tools", []) if isinstance(tool.get("name"), str)]
    executor.extension("branch_message", node_id=node_id,
                       summary=visible, tools=tools, attempt=attempt,
                       **({"query": query} if query else {}),
                       **({"round": author_round} if author_round is not None else {}),
                       **({"stop_reason": reason} if (reason := _turn_stop(job)) else {}))


def _evaluation(executor, task, node_id, purpose, revision, score, feedback, *, candidate=None):
    checks = getattr(getattr(task, "spec", None), "evaluation_checks", None)
    executor.extension("evaluation", node_id=node_id, purpose=purpose, revision=revision,
                       score=score, feedback=feedback,
                       **({"candidate": {**candidate, "status": "scored"}} if candidate else {}),
                       **({"checks": checks(feedback)} if checks else {}))


def _is_valid_python_source(data: bytes) -> bool:
    """Return true when bytes are a non-trivial, syntactically valid Python file."""
    if not data.strip():
        return False
    try:
        source = data.decode("utf-8")
    except UnicodeDecodeError:
        return False
    try:
        ast.parse(source)
    except SyntaxError:
        return False
    return True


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


def _oracle_missing(error):
    # The SDK flattens file errors into ProtocolError. Only a specific
    # not-found diagnostic establishes absence. Both cases still need repair.
    return isinstance(error, FileNotFoundError) or (
        isinstance(error, ProtocolError)
        and str(error).startswith("host RPC host.file_read failed: -32603 Internal: not found: ")
    )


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


def author_materialize_attempts() -> int:
    """Maximum Author rescue turns before the run fails hard.

    Mirrors the legacy ``author_init`` contract: if the Author replies with
    code in chat instead of writing ``repo/verify.py`` through a tool, ask it
    again with an explicit hard-failure instruction before giving up.
    """
    raw = os.environ.get("XIAOO_AUTHOR_MATERIALIZE_ATTEMPTS", "3")
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(
            "XIAOO_AUTHOR_MATERIALIZE_ATTEMPTS must be a positive integer, "
            f"got {raw!r}"
        ) from exc
    if value <= 0:
        raise RuntimeError(
            "XIAOO_AUTHOR_MATERIALIZE_ATTEMPTS must be a positive integer, "
            f"got {raw!r}"
        )
    return value


def memory_pool_enabled() -> bool:
    """Whether Solver findings go through MemoryPool instead of sync Author turns."""
    raw = os.environ.get("XIAOO_MCTS_MEMORY_POOL", "1")
    return raw.strip().lower() not in {"0", "false", "off", "no"}


class SearchStrategy(Protocol):
    evaluation_version: str
    def expand(self, executor: "RunExecutor", parent: Node, child: Node, host: Any) -> Expansion: ...


@dataclass
class BenchmarkStrategy:
    """Task-specific expansion and scoring.

    Compose MCTS role requests with task scoring over the host branch/job boundary.
    """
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
    _parent_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    oracle_ready: threading.Event = field(default_factory=threading.Event, init=False, repr=False)
    author_error: BaseException | None = field(default=None, init=False, repr=False)
    _memory: MemoryPool | None = field(default=None, init=False, repr=False)
    _author_worker: AuthorWorker | None = field(default=None, init=False, repr=False)
    _retest_gate: RetestGate | None = field(default=None, init=False, repr=False)
    _last_memory_json: str = field(default="{}", init=False, repr=False)
    _author_update_failed: bool = field(default=False, init=False, repr=False)
    _initial_author: tuple[str, dict | None] | None = field(default=None, init=False, repr=False)
    _initial_author_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    renderer: Any = field(default=None, repr=False, kw_only=True)
    _prompts: Any = field(init=False, repr=False)

    def __post_init__(self):
        self._prompts = self.renderer or prompts_for(self.task)

    def prepare(self, executor: "RunExecutor") -> None:
        """Materialize the task root and snapshot a clean search root (no oracle)."""
        self._retest_gate = RetestGate() if retest_gate_enabled() else None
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
            self._prepare_initial_oracle(executor, host, branch_id, number)
            # Transfer ownership only after v0 is published. A concurrent stop
            # may already have claimed the initial job for cancellation.
            with self._initial_author_lock:
                if self._initial_author is None:
                    return
                self._initial_author = None
                self.author_branch_id = branch_id
                self.start_author_worker(executor)

    def _prepare_initial_oracle(self, executor, host, branch_id, number):
        script = _oracle_kind(self.task) == "script"

        def observe(stage, **fields):
            if script:
                executor.extension("node_stage", node_id="author", round=number,
                                   attempt=attempt, stage=stage, **fields)

        try:
            executor.check()
            oracle_path = self.task.oracle_host_path
            oracle_rel_path = self.task.spec.oracle_rel_path
            paths = paths_for(self.task)
            repo_path = paths.repo_file(oracle_rel_path)
            prompt_path = f"{getattr(self.task, 'prompt_repo', paths.repository)}/{oracle_rel_path}"
            prompt = self._prompts.init_author()
            author_output = ""
            attempts = author_materialize_attempts()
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
                _branch_message(executor, job, "author", attempt=attempt, author_round=number)
                reason = _turn_stop(job)
                if reason:
                    if not script or reason != "model_output_limit":
                        phase = "repair" if attempt else "initialization"
                        raise ExpansionStopped(f"Author {phase} stopped: {reason}")
                    observe("model_output_limit")
                if not script:
                    author_output = _job_field(job, "output", "") or author_output
                executor.check()
                try:
                    data = host.file_read(branch_id, repo_path, timeout_ms=executor.operation_timeout_ms())
                except (OSError, ProtocolError) as exc:
                    if _oracle_missing(exc):
                        observe("oracle_missing", exists=False)
                        problem = "does not exist"
                        action = "Create the file"
                    else:
                        observe("oracle_unavailable", reason="read_failed")
                        problem = "could not be read"
                        action = "Check the path and inspect any existing content before writing"
                else:
                    if _oracle_is_valid(self.task, data):
                        observe("oracle_valid", exists=True, bytes=len(data))
                        break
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
            except Exception:
                observe("oracle_publish_failed")
                raise
            self._published_oracle = (0, oracle_bytes, state)
        except Exception as exc:
            note_failure = getattr(executor, "_note_initial_author_failure", None)
            if note_failure is not None:
                note_failure(exc)
            raise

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
                               state_ref=state, revision_diff=diff, **fields)

    def _sync_author(self, executor: "RunExecutor", query: str, triggers=(), *, reason=None) -> bool:
        try:
            self._sync_author_once(executor, query, triggers, reason=reason)
        except (ExpansionFailed, ExpansionStopped):
            pass
        except Exception as exc:
            if not any(host_rpc_rejected(exc, method) for method in (
                "host.fork", "host.agent_turn", "host.file_read", "host.file_write", "host.snapshot",
            )):
                raise
        else:
            return True
        # A fetched finding is not retried, so subsequent idle rounds cannot
        # establish that all findings were successfully reviewed.
        self._author_update_failed = True
        return False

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

    @contextmanager
    def _revision_branch(self, executor: "RunExecutor", state: str, scope: str):
        # Only a discarded session needs to be restored from the last good snapshot.
        if self.author_branch_id is None:
            branch = executor.host.fork(state, timeout_ms=executor.operation_timeout_ms(),
                                        idempotency_key=f"{scope}:fork")
            self.author_branch_id = branch["branch_id"]
        try:
            yield self.author_branch_id
        except BaseException:
            # Never let an invalid or interrupted revision leak into a later turn.
            self._release_author(executor)
            raise

    def _sync_author_once(self, executor: "RunExecutor", query: str, triggers=(), *, reason=None) -> None:
        if not query.strip() or not self.author_state_id:
            return
        with self._oracle_lock, self._round(executor, triggers, reason=reason or query) as number:
            version, original, state = self._published_oracle
            host = executor.host
            scope = operation_key(state, "author-revision", [number, query])
            repo_path = paths_for(self.task).repo_file(self.task.spec.oracle_rel_path)
            with self._revision_branch(executor, state, scope) as branch_id:
                prompt = self._prompts.step_author({"memory": query}, node_id="solver-query")
                receipt = host.agent_turn(branch_id, prompt, timeout_ms=executor.operation_timeout_ms(), idempotency_key=f"{scope}:step", profile="author-step")
                _turn_binding(executor, receipt, "author", author_round=number)
                job = executor.wait_job(receipt)
                _branch_message(executor, job, "author", author_round=number)
                if reason := _turn_stop(job):
                    raise ExpansionStopped(f"Author revision stopped: {reason}")
                updated = host.file_read(branch_id, repo_path, timeout_ms=executor.operation_timeout_ms())
                if not _oracle_is_valid(self.task, updated):
                    raise ExpansionFailed(f"Author revision produced an invalid oracle: {repo_path}")
                if strip_testcases_version(updated) != strip_testcases_version(original):
                    revision = version + 1
                    path = self.task.oracle_host_path
                    # Keep the scorer's file unchanged until the new snapshot exists.
                    with tempfile.TemporaryDirectory(dir=path.parent) as staging:
                        staged = Path(staging) / path.name
                        staged.write_bytes(updated)
                        stamp_testcases_version(staged, revision)
                        published = staged.read_bytes()
                        host.file_write(branch_id, repo_path, published, timeout_ms=executor.operation_timeout_ms(),
                                        idempotency_key=f"{scope}:oracle:v{revision}")
                        next_state = host.snapshot(branch_id, timeout_ms=executor.operation_timeout_ms(),
                                                   idempotency_key=f"{scope}:snapshot")["state_id"]
                        staged.replace(path)
                    coordinator = getattr(executor, "coordinator", None)
                    if coordinator is not None:
                        coordinator.note_revision(revision)
                    self._published_oracle = (revision, published, next_state)
                    executor.emit("plugin.progress", {"summary": f"Author updated benchmark oracle to v{revision}"})
                    executor.extension("oracle", node_id="author", revision=revision)

    def start_author_worker(self, executor: "RunExecutor") -> None:
        """Start asynchronous MemoryPool consumption, falling back to sync Author."""
        if not memory_pool_enabled():
            return
        try:
            client = HostMergeClient(
                host=executor.host,
                wait_job=executor.wait_job,
                run_id=executor.context.run_id,
                author_state_id=lambda: self.author_state_id,
                profile="memory-merge",
                timeout_ms=executor.operation_timeout_ms,
                emit=executor.emit,
                check=executor.check,
                on_release_failure=getattr(executor, "_record_release_failure", None),
            )
            self._memory = MemoryPool(_merger=SemanticMerger(client.complete))
            self._author_worker = AuthorWorker(self, executor)
            self._author_worker.start()
        except Exception as exc:
            self._memory = None
            self._author_worker = None
            executor.emit(
                "plugin.progress",
                {"summary": f"MemoryPool disabled, falling back to sync Author turns: {exc}"},
            )

    def stop_author_worker(self, executor: "RunExecutor", *, keep_session: bool = False) -> None:
        # Take ownership before release so a concurrent Author exit cannot
        # dispatch a second release on the same branch.
        initial_author = self._take_initial_author(require_job=True)
        worker = self._author_worker
        if worker is not None:
            worker.request_stop()
        try:
            if self._memory is not None:
                self._memory.close(cancel_pending=True)
        finally:
            if worker is not None:
                worker.join()
        self._author_worker = None
        self._memory = None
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

    def ingest_memory(self, executor: "RunExecutor", query: str, node_id: str) -> None:
        """Route a Solver ``<query>`` through MemoryPool or sync Author."""
        if not query or not query.strip():
            return
        if self._memory is None:
            self._sync_author(executor, query, [node_id])
            return
        self._memory.add(query, node_id=node_id)
        if self._author_worker is not None:
            self._author_worker.wake()

    @staticmethod
    def _memory_delta(snapshot: str, previous: str) -> str:
        """Return only versions added since the previous fetched snapshot."""
        try:
            current = json.loads(snapshot or "{}")
        except Exception:
            return snapshot
        try:
            prior = json.loads(previous or "{}")
        except Exception:
            prior = {}
        if not isinstance(current, dict):
            return snapshot
        delta = {key: value for key, value in current.items() if key not in prior}
        return json.dumps(delta, ensure_ascii=False)

    def settled_oracle_version(self) -> int | None:
        """Check at scheduling boundaries without waiting for an active Author."""
        if not self._oracle_lock.acquire(blocking=False):
            return None
        try:
            if (not self.oracle_ready.is_set() or self.author_error is not None
                    or not self.author_state_id or self._author_update_failed):
                return None
            if self._memory is not None:
                worker = self._author_worker
                if worker is None or worker.error is not None or not self._memory.is_settled():
                    return None
            return self.oracle_version
        finally:
            self._oracle_lock.release()

    def _consume_memory(self, executor: "RunExecutor") -> None:
        # Fetch marks findings as consumed before the Author starts its turn.
        # Cover that gap with the same lock as the Oracle publication.
        with self._oracle_lock:
            self._consume_memory_locked(executor)

    def _consume_memory_locked(self, executor: "RunExecutor") -> None:
        if self._memory is None:
            return
        snapshot = self._memory.fetch()
        if snapshot == self._last_memory_json:
            return
        delta = self._memory_delta(snapshot, self._last_memory_json)
        self._last_memory_json = snapshot
        if delta and delta != "{}":
            versions = json.loads(delta)
            sources = set()
            for items in versions.values():
                for item in items:
                    sources.update(item.pop("_source_nodes", []))
            self._sync_author(executor, json.dumps(versions, ensure_ascii=False), sorted(sources))

    def _prompt(self, parent: Node) -> str:
        prior = {
            "feedback": str(parent.score),
            "pytest_output": parent.pytest_output or parent.feedback,
            "solution": parent.solution,
            "reflection": parent.reflection,
            "query": parent.query,
        }
        if parent.parent is None and not parent.solution:
            return self._prompts.init_solver()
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
            executor.coordinator.check_solver_stop()
        with candidate_rpc("host.fork"):
            branch_id = self._fork_for_scoring(executor, host, state_id, f"{scope}-fork")["branch_id"]
        with candidate_rpc("host.exec", "host.file_write"), release_branch(
            host, branch_id, timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=f"{scope}-release", emit=executor.emit, check=executor.check,
            discard_on_busy=True,
        ):
            wait_job = executor.wait_job
            if solver is not None:
                executor.coordinator.check_solver_stop()
                wait_job = partial(wait_job, solver=solver)
            return task_ops.evaluate(self.task, host, branch_id, oracle,
                                     wait_job=wait_job, scorer=self.scorer)

    def rescore_node(self, executor: "RunExecutor", node: Node, revision: int, *, purpose="epoch_retest"):
        """Re-evaluate a completed node and return the version actually scored."""
        with self._oracle_lock:
            if getattr(self.task.spec, "snapshot_scoring_oracle", False):
                revision, scoring_oracle, _ = self._published_oracle
            else:
                if self.author_state_id is not None:
                    revision = self.oracle_version
                scoring_oracle = self.oracle
            result = self._score_candidate(
                executor, executor.host, node.state_id,
                f"{executor.context.run_id}:{node.node_id}:v{revision}:epoch-rescore", scoring_oracle,
            )
        score, feedback = float(result[0]), str(result[1])
        _evaluation(executor, self.task, node.node_id, purpose, revision, score, feedback)
        return score, feedback, getattr(result, "passed", None), revision

    def _challenge_evidence(self, executor: "RunExecutor", root: Node) -> str:
        """Collect every completed leaf's diff so the author can hunt blind spots."""
        host = executor.host
        base = self.search_root_state_id or executor.context.root_state_id
        leaves = [
            node for node in iter_tree(root)
            if node is not root and not node.children and node.state_id and not node.failed
        ]
        per_candidate = min(24000, 64000 // max(1, len(leaves)))
        blocks = [
            "CHALLENGE: all current leaves passed. Independently seek task-grounded "
            "counterexamples and shared blind spots."
        ]
        for node in leaves:
            branch = self._fork_for_scoring(
                executor, host, node.state_id,
                f"{executor.context.run_id}:{node.node_id}:challenge-evidence-fork",
            )
            try:
                with release_branch(
                    host, branch["branch_id"], timeout_ms=executor.operation_timeout_ms(),
                    idempotency_key=f"{executor.context.run_id}:{node.node_id}:challenge-evidence-release",
                    emit=executor.emit, check=executor.check,
                ):
                    patch = host.diff(
                        branch["branch_id"], base, timeout_ms=executor.operation_timeout_ms(),
                    )
            except BranchReleaseFailed:
                raise
            except Exception:
                patch = ""
            artifact = (patch or "").strip()[:per_candidate] or "(no product change)"
            blocks.append(f"Candidate {node.node_id}, evaluation {node.feedback}\n{artifact}")
        return "\n".join(blocks)

    def _rescore_all(self, executor: "RunExecutor", root: Node, revision: int) -> list[str]:
        """Re-score the whole tree with the current oracle; return passing node ids."""
        nodes = [
            node for node in iter_tree(root)
            if node is not root and not node.failed and node.state_id
        ]
        passed_nodes: list[str] = []
        for node in nodes:
            try:
                score, feedback, passed, scored_revision = self.rescore_node(
                    executor, node, revision, purpose="challenge_retest",
                )
            except ExpansionFailed as exc:
                node.record_retest_failure(revision, exc, "challenge_retest", executor.extension)
                continue
            node.record_evaluation(scored_revision, score, feedback, passed)
            if scored_revision == revision and score >= 1.0:
                passed_nodes.append(node.node_id)
        recompute_values(root)
        return passed_nodes

    def run_challenge(self, executor: "RunExecutor", batch_id: int):
        """Saturation challenge: force author revision, rescore the whole tree, judge."""
        coordinator = getattr(executor, "coordinator", None)
        if coordinator is None:
            return False, []
        parent, children = coordinator.batch_nodes(batch_id)
        if not children or parent is None:
            return False, []
        previous = self.oracle_version
        executor.extension("challenge_started", parent_id=parent.node_id, revision=previous)
        evidence = self._challenge_evidence(executor, coordinator.root)
        if not self._sync_author(executor, evidence, [child.node_id for child in children], reason="Full-score challenge"):
            executor.extension("challenge_result", parent_id=parent.node_id, success=False,
                               mode=executor.challenge_mode, passed_nodes=[], reason="author_revision_failed")
            return False, []
        new_revision = self.oracle_version
        if new_revision == previous:
            return False, []
        passed_nodes = self._rescore_all(executor, coordinator.root, new_revision)
        coordinator.consume_revision(new_revision)
        nodes = [
            node for node in iter_tree(coordinator.root)
            if node is not coordinator.root and not node.failed and node.state_id
        ]
        if executor.challenge_mode == "any_pass":
            success = bool(passed_nodes)
        else:
            success = bool(nodes) and len(passed_nodes) == len(nodes)
        executor.extension("challenge_result", parent_id=parent.node_id, success=success,
                           mode=executor.challenge_mode, passed_nodes=passed_nodes)
        coordinator.finish_challenge(success)
        return success, passed_nodes

    def expand(self, executor: "RunExecutor", parent: Node, child: Node, host: Any) -> Expansion | SolverInput:
        executor.check()
        coordinator = getattr(executor, "coordinator", None)
        solver = child if coordinator is not None and coordinator.pipelined else None
        pre_write_root = (
            coordinator is not None
            and coordinator.fork_policy == "pre_write"
            and parent.parent is None and child.fork_source is None
        )
        event_driven = coordinator is not None and coordinator.should_fork is not None
        snapshot_oracle = getattr(self.task.spec, "snapshot_scoring_oracle", False)
        replay = child.solver_input
        if replay is None:
            current_version, oracle_bytes, _ = self._published_oracle
            with self._parent_lock:
                needs_retest = parent.parent is not None and parent.state_id and parent.oracle_version != current_version
                if not needs_retest:
                    prompt = self._prompt(parent)
            if needs_retest:
                child.stage = "parent_retest"

                def retest_parent():
                    result = self._score_candidate(
                        executor, host, parent.state_id,
                        f"{executor.context.run_id}:{child.node_id}:parent-retest",
                        oracle_bytes if snapshot_oracle else self.task.oracle_host_path,
                        solver=solver,
                    )
                    _evaluation(executor, self.task, parent.node_id, "parent_retest", current_version,
                                float(result[0]), str(result[1]))
                    return result

                gate = self._retest_gate
                try:
                    result = gate.run(parent.state_id, current_version, retest_parent) if gate is not None else retest_parent()
                except ExpansionFailed as exc:
                    with self._parent_lock:
                        parent.record_retest_failure(current_version, exc, "parent_retest", executor.extension)
                    raise
                score, evidence = result[:2]
                with self._parent_lock:
                    parent.record_evaluation(current_version, float(score), str(evidence), getattr(result, "passed", None))
                    prompt = self._prompt(parent)
            # Keep the checker out of Solver worktrees and replay snapshots.
            # The scorer installs it on a separate fork of the solution.
            solver_profile = (
                self.solver_init_profile
                if parent.parent is None and not parent.solution
                else self.solver_profile
            )
            if event_driven:
                child.stage = "snapshotting"
                with candidate_rpc("host.snapshot"):
                    head = host.snapshot(child.branch_id, timeout_ms=executor.operation_timeout_ms(),
                                         idempotency_key=f"{executor.context.run_id}:{child.node_id}:solver-head")
                child.solver_input = SolverInput(head["state_id"], prompt, solver_profile, current_version)
        else:
            prompt, solver_profile, current_version = replay.text, replay.profile, replay.oracle_version
        executor.check()
        if solver is not None:
            coordinator.check_solver_stop()
        child.stage = "solving"
        executor.extension("node_stage", node_id=child.node_id, stage="solving")
        remaining = executor.operation_timeout_ms()
        with candidate_rpc("host.agent_turn"):
            receipt = host.agent_turn(
                child.branch_id, prompt, timeout_ms=remaining,
                idempotency_key=f"{executor.context.run_id}:{child.node_id}:solve",
                profile=solver_profile,
                **({"tool_policy": {"write": "ask"}} if pre_write_root else {}),
            )
        child.job_id = receipt["job_id"]
        _turn_binding(executor, receipt, child.node_id)
        if event_driven:
            child.solver_running = True
            try:
                job = executor.wait_job(receipt, on_progress=lambda event: coordinator.on_progress(child, event))
            finally:
                child.solver_running = False
        elif solver is not None:
            job = executor.wait_job(receipt, solver=solver)
        else:
            job = executor.wait_job(receipt)
        if (pre_write_root and _job_field(job, "outcome") == "policy_rejected"
                and child.job_id in executor.rejected_writes):
            executor.check()
            child.stage = "snapshotting"
            with candidate_rpc("host.snapshot"):
                head = host.snapshot(child.branch_id, timeout_ms=executor.operation_timeout_ms(),
                                     idempotency_key=f"{executor.context.run_id}:{child.node_id}:pre-write")
            child.stage = "stopped"
            executor.extension("node_stage", node_id=child.node_id, stage=child.stage,
                               reason="policy_rejected", state_ref=head["state_id"])
            executor.event("node", node_id=child.node_id, parents=[parent.node_id],
                           role="solver", status=child.stage)
            return SolverInput(head["state_id"], "Continue from the previous reads. Writes are now allowed.",
                               solver_profile, current_version)
        harvested = harvest_triplet(job)
        child.stop_reason = _turn_stop(job)
        _branch_message(executor, job, child.node_id, query=harvested["query"])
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
        if snapshot_oracle:
            current_version, scoring_oracle, _ = self._published_oracle
        evaluation = self._score_candidate(
            executor, host, solution_snapshot["state_id"],
            f"{executor.context.run_id}:{child.node_id}:score", scoring_oracle, solver=solver,
        )
        score, evidence = evaluation[:2]
        if isinstance(score, bool) or not isinstance(score, (int, float)) or not 0 <= score <= 1:
            raise ValueError("benchmark scorer must return score in [0, 1]")
        executor.emit("plugin.progress", {"summary": f"Evaluated {child.node_id}: {score}"})
        passed = getattr(evaluation, "passed", None)
        _evaluation(executor, self.task, child.node_id, "solver", current_version, float(score), str(evidence),
                    candidate=candidate)
        if child.stop_reason and passed is not True:
            raise ExpansionFailed(f"Solver stopped with {child.stop_reason} and its deliverable did not pass evaluation")
        if not child.stop_reason and solver is None:
            child.stage = "author_revision"
            self.ingest_memory(executor, harvested.get("query", ""), child.node_id)
        visible = _job_field(job, "output", "") if not child.stop_reason else ""
        return Expansion(
            float(score), str(evidence), visible if getattr(executor, "managed_parameters", None) is not None else harvested.get("solution", ""),
            harvested.get("query", ""), state_id=solution_snapshot["state_id"],
            oracle_version=current_version, passed=passed,
        )


class RunExecutor:
    def __init__(self, params, transport, emit, *, strategy: SearchStrategy | None = None, should_fork=None, managed_parameters=None):
        self.params = params
        self.transport = transport
        self._emit = emit
        self.managed_parameters = managed_parameters
        self.run_directory = Path.cwd()
        self.context = RunContext(params["plugin_id"], params["run_id"], params["root_state_id"], set(params["granted_capabilities"]))
        renderer = getattr(strategy, "renderer", None)
        self.host = RpcHostCapabilities(
            transport, plugin_id=params["plugin_id"], run_id=params["run_id"],
            granted=self.context.granted_capabilities, external_dispatch=True,
            profile_prompt=renderer.role_prompt if renderer is not None else None,
        )
        self.strategy = strategy
        mp = DEFAULTS | (self.managed_parameters or {})
        self.max_iters = mp["max_iters"]
        self.branching = mp["branching"]
        self.max_concurrent = mp["max_concurrent"]
        self.search_policy = mp["search_policy"]
        self.scheduling_policy = str(mp.get("scheduling_policy", "auto"))
        self.fork_policy = mp["fork_policy"]
        self.challenge = mp["challenge"]
        self.challenge_mode = mp["challenge_mode"]
        self.early_stop = mp["early_stop"]
        self.early_stop_patience = mp["early_stop_patience"]

        self.should_fork = should_fork
        self._fork_disabled_reason = None
        if self.should_fork is not None:
            self.fork_policy = "dynamic"
        if self.challenge and self.fork_policy not in ("fixed", "pre_write"):
            self.emit("plugin.progress", {
                "summary": "challenge requires fork_policy=fixed or pre_write; challenge disabled"})
            self.challenge = False
        if self.fork_policy == "dynamic":
            if "job_progress" in self.context.granted_capabilities:
                if self.should_fork is None:
                    threshold = float(os.environ.get("XIAOO_MCTS_FORK_SCORE_THRESHOLD", str(DEFAULT_FORK_THRESHOLD)))
                    self.should_fork = LLMForkPolicy(token_hesitation_policy(threshold), self._complete_fork_judge, self.emit)
            else:
                self._fork_disabled_reason = "fork_policy=dynamic but host did not grant job_progress"
                self.fork_policy = "fixed"
                self.scheduling_policy = "batch"
                self._fork_disabled_reason += "; using batch scheduling"
        self.rejected_writes = set()
        if self.fork_policy == "pre_write":
            self.host.peer.permission = self._permission
        self.coordinator = None
        self.thread = threading.Thread(target=self.run, name=f"mcts-{params['run_id']}", daemon=True)
        self.reason = "cancelled by host"
        self._initial_author_failure: str | None = None
        self.tokens = 0
        self._accounted_jobs: set[str | tuple[str, int]] = set()
        self._usage_lock = threading.Lock()
        self._search_lock = threading.Lock()
        self._search_events: list[tuple[str, str, float, int | None]] = []
        self.official_started = False
        self.official_done = False
        if self.managed_parameters is not None:
            managed_host = self.host
            previous = managed_host.peer.on_notification

            def on_notification(message):
                previous(message)
                if message["method"] in {"host.job.completed", "host.job.failed"}:
                    payload = message["params"]
                    self._record_job_usage(payload["job_id"], managed_host.jobs.get(
                        self.context.run_id, payload["job_id"]))

            self.host.peer.on_notification = on_notification

    def _complete_fork_judge(self, context, prompt):
        # One tools-disabled model request on an isolated head copy. It never
        # enters the search queue or consumes a candidate slot.
        client = HostMergeClient(
            host=self.host, wait_job=self.wait_job, run_id=self.context.run_id,
            author_state_id=lambda: context.head_state_id,
            profile="fork-judge", timeout_ms=self.operation_timeout_ms,
            emit=self.emit, check=self.check, on_release_failure=self._record_release_failure,
        )
        return client.complete([{"role": "user", "content": prompt}])

    def _record_release_failure(self, error):
        # Merge and fork-judge callbacks can otherwise absorb failures.
        if self.coordinator is not None:
            self.coordinator.record_error(error)

    def _note_initial_author_failure(self, error):
        if (self._initial_author_failure is None and not self.context.cancelled
                and not isinstance(original_error(error), SearchAborted)
                and (self.coordinator is None or self.coordinator.first_error is None)):
            self._initial_author_failure = f"Initial Author failed: {_first_failure_line(error)}"

    def cancel(self, reason):
        self.reason = reason
        self.context.cancelled = True

    def _background_author_error(self) -> Exception | None:
        worker = getattr(self.strategy, "_author_worker", None)
        if isinstance(worker, AuthorWorker) and not isinstance(worker.error, SearchAborted):
            return worker.error
        return None

    def check(self):
        if self.context.cancelled:
            raise RunCancelled(self.reason)
        if self._initial_author_failure is not None:
            raise InitialAuthorFailed(self._initial_author_failure)
        if error := self._background_author_error():
            raise AuthorWorkerFailed(_first_failure_line(error)) from error
        if self.coordinator is not None and self.coordinator.first_error is not None:
            raise SearchAborted("Search failed")

    def operation_timeout_ms(self) -> int | None:
        if self.managed_parameters is not None:
            return None
        return limits.host_operation_ms()

    def _permission(self, request):
        if request["category"] == "write":
            self.rejected_writes.add(request["job_id"])
        return "reject"

    def wait_job(self, receipt, *, on_progress=None, solver=None):
        job_id = receipt["job_id"]
        progress_sequence = 0
        cancelling = False
        while True:
            try:
                self.check()
            except (InitialAuthorFailed, AuthorWorkerFailed, SearchAborted) as exc:
                if isinstance(exc, InitialAuthorFailed):
                    self._cancel_interrupted_job(job_id, "Initial Author failed", "initial-author-failed")
                elif isinstance(exc, AuthorWorkerFailed):
                    self._cancel_interrupted_job(job_id, "Author worker failed", "author-worker-failed")
                else:
                    self._cancel_interrupted_job(job_id, "Search failed", "search-failed")
                raise
            if on_progress is not None:
                for event in self.host.jobs.progress_since(self.context.run_id, job_id, progress_sequence):
                    on_progress(event)
                    progress_sequence = event["sequence"]
            job = self.host.jobs.get(self.context.run_id, job_id)
            if solver is not None and self.coordinator.solver_stop.is_set():
                # A cancel receipt only acknowledges the request. The terminal
                # notification permits release, even if cancellation was rejected.
                if job.status in {"completed", "failed"}:
                    self._record_job_usage(job_id, job)
                    self.extension("node_stage", node_id=solver.node_id, stage="discarded",
                                   reason="early_stop", job_id=job_id)
                    raise ExpansionStopped("early_stop")
                if not cancelling:
                    cancelling = True
                    self._cancel_interrupted_job(job_id, "MCTS early stop", "early-stop")
                time.sleep(.01)
                continue
            if job.status == "failed":
                self._record_job_usage(job_id, job)
                raise HostJobFailed(job)
            if job.status == "completed":
                self._record_job_usage(job_id, job)
                return job
            time.sleep(.01)

    def _cancel_interrupted_job(self, job_id: str, reason: str, operation: str) -> None:
        if "cancel_job" not in self.context.granted_capabilities:
            return
        job = self.host.jobs.get(self.context.run_id, job_id)
        if job.status in {"completed", "failed"}:
            return
        try:
            self.host.cancel_job(
                job_id, reason=reason, timeout_ms=self.operation_timeout_ms(),
                idempotency_key=f"{self.context.run_id}:{job_id}:{operation}:cancel",
            )
        except Exception as exc:
            self.emit("plugin.progress", {"summary": f"Could not cancel job {job_id}: {exc}"})

    def _record_job_usage(self, job_id: str, job) -> None:
        """Count one terminal host job's usage exactly once per run.

        Managed jobs have one immutable terminal usage record, deduplicated by
        job ID. Legacy hosts retain their sequence-based accounting convention.
        """
        key = job_id if self.managed_parameters is not None else (job_id, getattr(job, "sequence", 0))
        usage = job.usage or {}
        fallback = usage.get("input_tokens", 0) + usage.get("output_tokens", 0)
        if self.managed_parameters is not None:
            fallback = usage.get("tokens", usage.get("observed_total_tokens", fallback))
        delta = int(usage.get("total_tokens", fallback))
        with self._usage_lock:
            if key in self._accounted_jobs:
                return
            self._accounted_jobs.add(key)
            self.tokens += delta

    def emit(self, method, payload):
        self._emit(method, payload)

    def event(self, kind, *, candidate=None, **payload):
        if self.managed_parameters is not None:
            progress = {"event": {"type": kind, "payload": payload}}
            if candidate is not None:
                progress["candidate"] = candidate
            self._emit("plugin.progress", progress)

    def extension(self, name, *, candidate=None, **data):
        if name == "official_evaluation":
            data["tokens"] = self.tokens
        self.event("extension", candidate=candidate, namespace=self.context.plugin_id, version="1",
                   schema="urn:xgovernor:mcts:events:1", name=name, data=data)

    def _official_target(self):
        return task_ops.official_evaluator(getattr(self.strategy, "task", None))

    def _run_official(self, selected):
        """Run the official evaluation at most once per run_id.

        ``official_started`` is set only immediately before entering the
        official function, so a fork failure does not count as an official
        attempt, while a cancelled/failed attempt is never retried.
        """
        official = self._official_target()
        if selected is None or official is None or self.official_started:
            return None
        official_branch = self.host.fork(
            selected.state_id, timeout_ms=self.operation_timeout_ms(),
            idempotency_key=f"{self.context.run_id}:{selected.node_id}:official-fork",
        )
        with release_branch(
            self.host, official_branch["branch_id"], timeout_ms=self.operation_timeout_ms(),
            idempotency_key=f"{self.context.run_id}:{selected.node_id}:official-release",
            emit=self.emit, check=self.check,
        ):
            self.official_started = True
            result = task_ops.official_evaluate(
                self.strategy.task, selected.node_id, Path("output"),
                host=self.host, branch_id=official_branch["branch_id"], wait_job=self.wait_job,
            )
            self.official_done = True
            return result

    def _write_output(self, name: str, text: str) -> Path:
        task = getattr(self.strategy, "task", None)
        mode = getattr(getattr(task, "spec", None), "id", None)
        if mode == "generic":
            # The worker starts the algorithm in its allocated run directory.
            # A temporary file and replacement also avoid following an old link.
            target = self.run_directory / name
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self.run_directory, delete=False
            ) as file:
                temporary = Path(file.name)
                try:
                    file.write(text)
                    file.close()
                    temporary.replace(target)
                finally:
                    temporary.unlink(missing_ok=True)
            return target
        output = self.run_directory / "output"
        if mode is not None:
            output = output / mode / task.instance_id
        output.mkdir(parents=True, exist_ok=True)
        target = output / name
        target.write_text(text, encoding="utf-8")
        return target

    def _export_final_artifact(self, selected):
        """Fork the selected candidate and export its artifact to the output dir.

        Modes without an official evaluator (generic) need this so the final
        product code is persisted instead of only living inside the sandbox.
        Returns the artifact text (may be empty on failure).
        """
        task = getattr(self.strategy, "task", None)
        if selected is None or task is None:
            return ""
        if task_ops.artifact_reader(task) is None or not selected.state_id:
            return ""
        export_timeout_ms = self.operation_timeout_ms()
        branch = self.host.fork(
            selected.state_id, timeout_ms=export_timeout_ms,
            idempotency_key=f"{self.context.run_id}:{selected.node_id}:artifact-export-fork",
        )
        try:
            with release_branch(
                self.host, branch["branch_id"], timeout_ms=export_timeout_ms,
                idempotency_key=f"{self.context.run_id}:{selected.node_id}:artifact-export-release",
                emit=self.emit, check=self.check,
            ):
                _, artifact = task_ops.export(
                    task, selected.node_id, host=self.host,
                    branch_id=branch["branch_id"], wait_job=self.wait_job,
                )
        except BranchReleaseFailed:
            raise
        except Exception as exc:
            self.emit("plugin.progress", {"summary": f"Final artifact export failed: {exc}"})
            return ""
        artifact = (artifact or "").strip()
        if not artifact:
            return ""
        out_file = self._write_output("artifact.txt", artifact + "\n")
        self.emit("plugin.progress", {"summary": f"Final artifact exported to {out_file}"})
        return artifact

    def _export_final_files(self, selected):
        """Fork the selected candidate and read its deliverable files.

        ``artifact_files_fn`` returns ``{workspace-relative path: content}`` on
        modes that produce live code (generic). The host then writes these back
        into the originating session before reporting completion.
        """
        task = getattr(self.strategy, "task", None)
        if selected is None or task is None or not selected.state_id:
            return {}
        if task_ops.artifact_reader(task, files=True) is None:
            return {}
        export_timeout_ms = self.operation_timeout_ms()
        if self.managed_parameters is None and export_timeout_ms is not None:
            export_timeout_ms = max(60_000, export_timeout_ms)
        branch = self.host.fork(
            selected.state_id,
            timeout_ms=export_timeout_ms,
            idempotency_key=f"{self.context.run_id}:{selected.node_id}:artifact-files-export-fork",
        )
        try:
            with release_branch(
                self.host, branch["branch_id"], timeout_ms=self.operation_timeout_ms(),
                idempotency_key=f"{self.context.run_id}:{selected.node_id}:artifact-files-export-release",
                emit=self.emit, check=self.check,
            ):
                files = task_ops.export(
                    task, selected.node_id, host=self.host,
                    branch_id=branch["branch_id"], wait_job=self.wait_job, files=True,
                ) or {}
        except BranchReleaseFailed:
            raise
        except Exception as exc:
            self.emit("plugin.progress", {"summary": f"Final artifact files export failed: {exc}"})
            return {}
        return files if isinstance(files, dict) else {}

    def step(self, parent, child, host):
        if self.strategy is None:
            raise RuntimeError("no benchmark strategy configured; start the plugin with a task mode")
        self.check()
        self.event("node", node_id=child.node_id, parents=[parent.node_id], role="solver", status="running")
        self.extension("expansion", node_id=child.node_id, parent_id=parent.node_id)
        try:
            expansion = self.strategy.expand(self, parent, child, host)
        except ExpansionStopped as exc:
            self.extension("node_stage", node_id=child.node_id, stage="stopped",
                           failed_stage=child.stage, reason=_first_failure_line(exc),
                           error_class=type(exc).__name__)
            self.event("node", node_id=child.node_id, parents=[parent.node_id], role="solver", status="stopped")
            raise
        except RunCancelled:
            raise
        except Exception as exc:
            if self.coordinator is not None and isinstance(exc, ExpansionFailed):
                self.coordinator.record_node_failure(child, exc)
            self.extension("node_stage", node_id=child.node_id, stage="failed",
                           failed_stage=child.stage, reason=_first_failure_line(exc),
                           error_class=type(exc).__name__)
            if isinstance(exc, ExpansionFailed):
                self.event("node", node_id=child.node_id, parents=[parent.node_id], role="solver", status="failed")
            if isinstance(exc, HostJobFailed) and child.stage in {"solving", "materializing"}:
                self.extension("turn_failed", node_id=child.node_id, reason=str(exc), **_failure_output(exc))
            raise
        return expansion

    def record_discarded(self, parent, child):
        self.extension("node_stage", node_id=child.node_id, stage="discarded", reason="early_stop")
        self.event("node", node_id=child.node_id, parents=[parent.node_id], role="solver", status="stopped")

    def record_completed(self, parent, child, expansion):
        # In the pipeline only committed results may contribute Author findings.
        if (self.coordinator.pipelined and not child.stop_reason and expansion.query
                and isinstance(self.strategy, BenchmarkStrategy)):
            self.strategy.ingest_memory(self, expansion.query, child.node_id)
        self.event("node", node_id=child.node_id, parents=[parent.node_id], role="solver", status="completed")
        self.event("score", node_id=child.node_id, metrics={"score": expansion.score},
                   evaluation_version=f"{getattr(self.strategy, 'evaluation_version', 'benchmark-v1')}:oracle-v{expansion.oracle_version}")
        self.extension("oracle", node_id=child.node_id, revision=expansion.oracle_version)
        if self.managed_parameters is None:
            with self._search_lock:
                self._search_events.append(
                    (parent.node_id, child.node_id, expansion.score, expansion.oracle_version)
                )

    def _write_search_trace(self, root: Node, selected: Node | None) -> None:
        """Persist a human-readable MCTS search tree next to official output."""

        task = getattr(self.strategy, "task", None)
        mode = getattr(getattr(task, "spec", None), "id", "unknown")
        task_id = (
            getattr(task, "instance_id", "")
            or getattr(task, "task_id", "")
            or ""
        )
        lines = [
            f"▶ task  mode={mode}  task_id={task_id}",
            f"▶ startup  mode={mode}",
        ]

        grouped: dict[str, list[tuple[str, float, int | None]]] = {}
        parent_order: list[str] = []
        with self._search_lock:
            for parent_id, child_id, score, oracle_version in self._search_events:
                if parent_id not in grouped:
                    grouped[parent_id] = []
                    parent_order.append(parent_id)
                grouped[parent_id].append((child_id, score, oracle_version))
        for iteration, parent_id in enumerate(parent_order):
            lines.append(f"▶ choose  iter={iteration}  node={parent_id}")
            for child_id, score, oracle_version in grouped[parent_id]:
                suffix = (
                    f"  oracle_v={oracle_version}"
                    if oracle_version is not None
                    else ""
                )
                lines.append(f"    {child_id} score={score:.3f}{suffix}")

        lines.extend(["", "▶ tree"])
        for node in iter_tree(root):
            indent = "  " * node.depth
            if node is root:
                lines.append(
                    f"{indent}root  visits={node.visits}  value={node.value:.3f}"
                )
                continue
            lines.append(
                f"{indent}{node.node_id}"
                f"    score={node.score:.3f}  visits={node.visits}  value={node.value:.3f}"
            )

        lines.extend(
            [
                "",
                "▶ first_layer  "
                + "  ".join(f"{c.node_id}={c.score:.3f}" for c in root.children),
                "▶ selected  "
                + (
                    f"node={selected.node_id} score={selected.score:.3f}"
                    if selected
                    else "none"
                ),
            ]
        )

        try:
            self._write_output("search.log", "\n".join(lines) + "\n")
        except Exception as exc:
            self.emit(
                "plugin.progress",
                {"summary": f"Failed to write search trace: {exc}"},
            )

    def run(self):
        try:
            self.check()
            if self.strategy is None:
                raise RuntimeError("no benchmark strategy configured; plugin.start has no task mode")
            self.emit("plugin.started", {"summary": "MCTS search started"})
            if task := (self.managed_parameters or {}).get("task"):
                configure_profiles(self.host, task["mode"], self.managed_parameters.get("roles", {}))
            if self.should_fork is not None and "job_progress" not in self.context.granted_capabilities:
                raise RuntimeError("dynamic siblings require host job_progress")
            if self._fork_disabled_reason:
                self.emit("plugin.progress", {"summary": f"Dynamic fork disabled: {self._fork_disabled_reason}; using fixed branching"})
            strategy = self.strategy
            prepare = getattr(strategy, "prepare", None)
            author_init = getattr(strategy, "_author_init", None)
            if prepare is None or author_init is None:
                raise RuntimeError("benchmark strategy must expose prepare() and _author_init()")
            strategy.oracle_ready.clear()
            strategy.author_error = None
            prepare(self)
            def initialize_author():
                self.event("node", node_id="author", parents=["root"], role="author", status="running")
                author_init(self)
                stopped = isinstance(strategy.author_error, ExpansionStopped)
                self.event("node", node_id="author", parents=["root"], role="author",
                           status="stopped" if stopped else "failed" if strategy.author_error else "completed")
                error = original_error(strategy.author_error)
                if isinstance(error, HostJobFailed):
                    self.extension("turn_failed", node_id="author", reason=str(error), **_failure_output(error))
                if strategy.author_error is None:
                    self.extension("oracle", node_id="author", revision=getattr(strategy, "oracle_version", None))
                elif getattr(strategy, "author_state_id", None) is None:
                    self._note_initial_author_failure(strategy.author_error)

            author_thread = threading.Thread(
                target=initialize_author,
                name=f"mcts-author-init-{self.context.run_id}", daemon=True,
            )
            root = Node("root", state_id=getattr(strategy, "search_root_state_id", None) or self.context.root_state_id)
            self.event("node", node_id="root", parents=[], role="root", status="prepared")
            self.coordinator = Coordinator(
                root, host=self.host, run_context=self.context, step=self.step,
                max_expansions=self.max_iters + 1,
                branching=self.branching,
                max_concurrent=(self.max_concurrent
                                if self.managed_parameters is not None else max_concurrent_from_env()),
                timeout_ms=self.operation_timeout_ms(),
                should_fork=self.should_fork,
                search_policy=self.search_policy,
                scheduling_policy=self.scheduling_policy,
                fork_policy=self.fork_policy,
                challenge=self.challenge,
                challenge_mode=self.challenge_mode,
                early_stop_revision=strategy.settled_oracle_version if self.early_stop else None,
                early_stop_patience=self.early_stop_patience,
                observe=self.extension if self.managed_parameters is not None else None,
                abort_requested=lambda: (self._initial_author_failure is not None
                                         or self._background_author_error() is not None),
                emit=self.emit, check=self.check, on_completed=self.record_completed,
                on_discarded=self.record_discarded,
            )
            if self.search_policy == "versioned":
                self.coordinator.set_rescore_fn(
                    lambda node, rev: self.strategy.rescore_node(self, node, rev)
                )
                self.coordinator.note_revision(getattr(self.strategy, "oracle_version", None))
            if self.challenge:
                self.coordinator.set_challenge_fn(
                    lambda batch_id: self.strategy.run_challenge(self, batch_id))
            author_thread.start()
            try:
                self.coordinator.run()
            except Exception:
                if self.coordinator.first_error is not None and not self.context.cancelled:
                    # The initial Author also observes the search abort in wait_job.
                    author_thread.join()
                raise
            if self._initial_author_failure is not None and not self.context.cancelled:
                author_thread.join()
            while author_thread.is_alive():
                self.check()
                author_thread.join(timeout=0.1)
            worker = getattr(strategy, "_author_worker", None)
            if isinstance(worker, AuthorWorker):
                strategy.stop_author_worker(self, keep_session=True)
                if worker.error is not None:
                    raise worker.error
            self.check()
            # A revision can be published after the last expansion finishes.
            self.coordinator._drain_epoch_if_ready((), {})
            self.check()
            nodes = []
            selection_notes = []
            required_revision = self.coordinator.required_revision
            if self.search_policy == "versioned":
                required_revision = self.coordinator.latest_revision
            for node in iter_tree(root):
                if node is root or not node.state_id:
                    continue
                node.use_latest_evaluation()
                if candidate_eligible(node, required_revision):
                    node.use_latest_evaluation(required_revision)
                    nodes.append(node)
                elif required_revision is not None and (required_revision not in node.evaluations
                                                        or required_revision in node.retest_failures):
                    reason = node.retest_failures.get(required_revision, "not evaluated")
                    selection_notes.append(f"Candidate {node.node_id} excluded at oracle v{required_revision}: {reason}")
                elif node.retest_failures and (node.oracle_version is None or max(node.retest_failures) >= node.oracle_version):
                    revision = max(node.retest_failures)
                    selection_notes.append(f"Candidate {node.node_id} excluded at oracle v{revision}: {node.retest_failures[revision]}")
                elif node.stop_reason:
                    selection_notes.append(
                        f"Candidate {node.node_id} excluded: {node.stop_reason} "
                        f"without a passing evaluation for oracle v{node.oracle_version}"
                    )
            stopped_author = isinstance(strategy.author_error, ExpansionStopped)
            if strategy.author_error is not None and not (stopped_author or isinstance(strategy.author_error, HostJobFailed)):
                raise strategy.author_error
            if not nodes:
                self.extension("search_stopped", reason="no_candidates", tokens=self.tokens)
                first_failure = self.coordinator.first_node_failure
                if first_failure is not None:
                    node_id, error = first_failure
                    detail = f"First failed node {node_id}: {_first_failure_line(error)}"
                else:
                    detail = next(iter(selection_notes), "No Solver path completed with a valid evaluation")
                raise NoCandidates(f"No evaluated candidates. {detail}")
            best_score = max(n.score for n in nodes)
            tied = [n for n in nodes if n.score == best_score]
            # Deterministic tie-break: prefer the deepest frontier candidate
            # (depth, then leaves, then latest progress) before any LLM review.
            fallback = max(tied, key=candidate_rank)
            task = getattr(self.strategy, "task", None)
            selected = fallback
            selection_reason = "highest score; stable tie-break"
            if task is not None:
                selector_parent_state_id = (
                    getattr(self.strategy, "author_state_id", None)
                    or getattr(self.strategy, "search_root_state_id", None)
                    or self.context.root_state_id
                )
                selected = select_node(
                    root, task, fallback,
                    min_score=best_score,
                    host=self.host, wait_job=self.wait_job,
                    on_event=self.emit, on_exclusion=selection_notes.append,
                    selector_parent_state_id=selector_parent_state_id,
                    selector_inherit_history=True,
                    selector_branch_id=getattr(strategy, "author_branch_id", None),
                    required_revision=required_revision,
                    check=self.check,
                )
                selection_reason = "highest score; submission selector with stable fallback"
            if selected is not None and selected.stop_reason:
                selection_reason += f"; {selected.stop_reason}, workspace deliverable passed independent evaluation at oracle v{selected.oracle_version}"
            if selection_notes:
                selection_reason += "; " + "; ".join(selection_notes)
            self.event("selection", candidate_ids=[selected.node_id] if selected else [],
                       reason=selection_reason)
            stop_details = {}
            if getattr(self.coordinator, "challenge_satisfied", False):
                stop_reason = "challenge_satisfied"
            elif self.coordinator.early_stop_nodes:
                stop_reason = "early_stop_satisfied"
                stop_details = {
                    "patience": self.early_stop_patience,
                    "consecutive_nodes": self.coordinator.early_stop_nodes,
                    "oracle_version": required_revision,
                    "expansion_count": self.coordinator.expansion_count,
                    "remaining_expansions": self.coordinator.max_expansions - self.coordinator.expansion_count,
                }
            else:
                stop_reason = "node_budget"
            self.extension("search_stopped", reason=stop_reason, tokens=self.tokens, **stop_details)
            managed = self.managed_parameters is not None
            final_artifact = ""
            final_files = None if managed else {}
            if not managed and selected is not None and self._official_target() is None:
                final_artifact = self._export_final_artifact(selected)
                final_files = self._export_final_files(selected)
            official_result = None
            if selected is not None:
                official_result = self._run_official(selected)
                if official_result is not None:
                    status = getattr(strategy.task, "official_status", None) or ("passed" if official_result[0] else "failed")
                    tests = getattr(strategy.task, "official_tests", None)
                    self.extension("official_evaluation", node_id=selected.node_id, status=status,
                                   reason=getattr(strategy.task, "official_reason", "") or "",
                                   **({"tests": tests} if tests is not None else {}))
                    self.emit("plugin.progress", {"summary": f"Official evaluation: {status}"})
            version = getattr(self.strategy, "evaluation_version", "benchmark-v1")
            result_nodes = ([selected] if selected is not None else []) if managed else nodes
            evidence = [{"evidence_id": n.node_id, "kind": "test_report", "content": n.feedback} for n in result_nodes]
            if official_result is not None:
                evidence.append({
                    "evidence_id": f"official:{selected.node_id if selected else 'none'}",
                    "kind": "official_report",
                    "content": f"status={getattr(strategy.task, 'official_status', None) or ('passed' if official_result[0] else 'failed')}; {getattr(strategy.task, 'official_reason', '')}",
                })
            candidates = [{"candidate_id": n.node_id, "state_id": n.state_id, "score": n.score, "evaluation_version": f"{version}:oracle-v{n.oracle_version}" if n.oracle_version is not None else version, "summary": n.feedback, "evidence_refs": [n.node_id], **({"stop_reason": n.stop_reason} if n.stop_reason else {})} for n in result_nodes]
            limitations = list(selection_notes)
            for node in iter_tree(root):
                if node.failed:
                    limitations.append(f"Failed node {node.node_id}: {node.feedback}")
            if strategy.author_error is not None and not stopped_author:
                limitations.append(f"Author failed: {strategy.author_error}")
            if self._official_target() is not None and official_result is None:
                limitations.append("official evaluation was not configured")
            elif official_result is not None and official_result[0] is None:
                limitations.append("official evaluation not run: " + getattr(strategy.task, "official_reason", "unavailable"))
            elif official_result is not None and not official_result[0]:
                limitations.append("official evaluation completed with a failing verdict")
            retest_gate = getattr(self.strategy, "_retest_gate", None)
            if retest_gate is not None:
                self.emit("plugin.progress", {"summary": f"RetestGate stats: {retest_gate.stats()}"})
            if not managed:
                self._write_search_trace(root, selected)
            answer = final_artifact or (selected.solution if selected else "")
            result = ResultBuilder(root_state_id=self.context.root_state_id).build(
                answer=answer,
                summary=f"Evaluated {len(nodes)} candidates",
                stop_reason=stop_reason,
                candidates=candidates, evidence=evidence,
                selected_candidate_id=selected.node_id if selected else None,
                apply_plan={"kind": "continue_from_state", "state_id": selected.state_id, "base_state_id": root.state_id} if selected else None,
                limitations=limitations,
                files=final_files,
            )
            if isinstance(strategy, BenchmarkStrategy):
                strategy.stop_author_worker(self)
            self.check()
            self.emit("plugin.completed", {"result": result})
        except RunCancelled as exc:
            self.emit("plugin.cancelled", {"reason": str(exc), "summary": str(exc)})
        except Exception as exc:
            if self.context.cancelled:
                self.emit("plugin.cancelled", {"reason": self.reason, "summary": self.reason})
            else:
                if self._initial_author_failure is not None:
                    exc = InitialAuthorFailed(self._initial_author_failure)
                elif self.coordinator is not None and self.coordinator.first_error is not None:
                    exc = self.coordinator.first_error
                elif error := self._background_author_error():
                    exc = error
                exc = original_error(exc)
                message = str(exc) or type(exc).__name__
                self.emit("plugin.failed", {"failure": {"code": type(exc).__name__, "message": message}, "summary": message})
        finally:
            stop_author_worker = getattr(self.strategy, "stop_author_worker", None)
            if stop_author_worker is not None:
                try:
                    stop_author_worker(self)
                except Exception:
                    pass

