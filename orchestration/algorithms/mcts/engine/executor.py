"""MCTS feedback, re-evaluation, branching and scheduler integration."""
from __future__ import annotations

from contextlib import contextmanager
import json
import tempfile
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from xgovernor_algorithm_common.engine.branch_release import BranchReleaseFailed, release_branch
from xgovernor_algorithm_common.engine.candidate import Expansion, ExpansionFailed, ExpansionStopped, candidate_rpc
from xgovernor_algorithm_common.engine.executor import RunExecutor as BaseExecutor, SearchOutcome
from xgovernor_algorithm_common.engine.strategy import (
    BenchmarkStrategy as BaseStrategy, RunCancelled, SearchAborted, _branch_message, digest,
    _oracle_is_valid, _read_oracle, _turn_binding,
)
from xgovernor_algorithm_common.engine.turn import job_field, turn_stop
from xgovernor_sdk.protocol import ProtocolError, host_rpc_rejected
from xgovernor_tasks.common import interface as task_ops
from xgovernor_tasks.common.benchmark_util import operation_key, stamp_testcases_version, strip_testcases_version
from xgovernor_tasks.common.paths import paths_for

from ..bridge.launch_spec import configure_profiles
from ..bridge.event_validator import load_validator
from ..bridge.managed import DEFAULTS, VERSION
from ..bridge.memory_host import AuthorWorker, HostMergeClient
from ..memory import MemoryPool
from ..memory.merger import SemanticMerger
from .fork_judge import LLMForkPolicy
from .fork_policy import token_hesitation_policy
from .mcts_coordinator import Coordinator, Node, SolverInput, iter_tree, recompute_values
from .retest_gate import RetestGate


@dataclass
class BenchmarkStrategy(BaseStrategy):
    note_revision: Callable[[int], None] | None = field(default=None, init=False, repr=False)
    _parent_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _memory: MemoryPool | None = field(default=None, init=False, repr=False)
    _author_worker: AuthorWorker | None = field(default=None, init=False, repr=False)
    _retest_gate: RetestGate | None = field(default=None, init=False, repr=False)
    _last_memory_json: str = field(default="{}", init=False, repr=False)
    _author_update_failed: bool = field(default=False, init=False, repr=False)

    def prepare(self, executor):
        self._retest_gate = RetestGate()
        super().prepare(executor)

    def _prompt(self, parent):
        return self.solver_prompt(parent, initial=parent.parent is None and not parent.solution)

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

    @contextmanager
    def _revision_branch(self, executor: "RunExecutor", scope: str, repo_path: str):
        try:
            if self.author_branch_id is None:
                branch = executor.host.fork(self.author_state_id, timeout_ms=executor.operation_timeout_ms(),
                                            idempotency_key=f"{scope}:fork")
                self.author_branch_id = branch["branch_id"]
                # A snapshot can omit ignored files or retain an older tracked copy.
                if _read_oracle(executor, self.author_branch_id, repo_path) != self.oracle_bytes:
                    written = executor.host.file_write(
                        self.author_branch_id, repo_path, self.oracle_bytes,
                        timeout_ms=executor.operation_timeout_ms(), idempotency_key=f"{scope}:restore",
                    )
                    if written != len(self.oracle_bytes):
                        raise ExpansionFailed(f"Incomplete oracle restore: {repo_path}")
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
            with self._revision_branch(executor, scope, repo_path) as branch_id:
                prompt = self._prompts.step_author({"memory": query}, node_id="solver-query")
                receipt = host.agent_turn(branch_id, prompt, timeout_ms=executor.operation_timeout_ms(), idempotency_key=f"{scope}:step", profile="author-step")
                _turn_binding(executor, receipt, "author", author_round=number)
                job = executor.wait_job(receipt)
                stop = turn_stop(job)
                _branch_message(executor, job, "author", reason=stop, author_round=number)
                if stop:
                    raise ExpansionStopped(f"Author revision stopped: {stop}")
                updated = _read_oracle(executor, branch_id, repo_path)
                if updated is None:
                    raise ExpansionFailed(f"Author revision left no oracle: {repo_path}")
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
                    if self.note_revision is not None:
                        self.note_revision(revision)
                    self._published_oracle = (revision, published, next_state)
                    executor.emit("plugin.progress", {"summary": f"Author updated benchmark oracle to v{revision}"})
                    executor.extension("oracle", node_id="author", revision=revision)

    def start_author_worker(self, executor: "RunExecutor") -> None:
        """Start asynchronous MemoryPool consumption, falling back to sync Author."""
        try:
            client = HostMergeClient(
                host=executor.host,
                wait_job=executor.wait_job,
                run_id=executor.context.run_id,
                author_state_id=lambda: self.author_state_id,
                profile="memory-merge", observe=executor.extension,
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

    def stop_feedback(self):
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

    def rescore_node(self, executor: "RunExecutor", node: Node, revision: int, *, purpose="epoch_retest"):
        """Re-evaluate a completed node and return the version actually scored."""
        with self._oracle_lock:
            if getattr(self.task.spec, "snapshot_scoring_oracle", False):
                revision, scoring_oracle, _ = self._published_oracle
            else:
                if self.author_state_id is not None:
                    revision = self.oracle_version
                scoring_oracle = self.oracle
            result = self.measure(
                executor, executor.host, node, node.state_id,
                f"{executor.context.run_id}:{node.node_id}:v{revision}:epoch-rescore", scoring_oracle, purpose, revision,
            )
        score, feedback = float(result[0]), str(result[1])
        return score, feedback, getattr(result, "passed", None), revision

    def _challenge_evidence(self, executor: "RunExecutor", root: Node, batch_id: int, revision: int) -> str:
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
            executor.check()
            scope = f"{executor.context.run_id}:{node.node_id}:batch{batch_id}:v{revision}:challenge-evidence"
            stage = "fork"
            try:
                branch = self._fork_for_scoring(executor, host, node.state_id, f"{scope}-fork")
                stage = "diff"
                with release_branch(
                    host, branch["branch_id"], timeout_ms=executor.operation_timeout_ms(),
                    idempotency_key=f"{scope}-release",
                    emit=executor.emit, check=executor.check,
                ):
                    patch = host.diff(
                        branch["branch_id"], base, timeout_ms=executor.operation_timeout_ms(),
                    ).strip()
            except (BranchReleaseFailed, RunCancelled, ExpansionStopped, ConnectionError, TimeoutError):
                raise
            except Exception as exc:
                if isinstance(exc, ProtocolError) and not host_rpc_rejected(exc, f"host.{stage}"):
                    raise
                executor.emit("plugin.progress", {
                    "summary": f"Challenge {batch_id} evidence unavailable for {node.node_id}: "
                               f"{stage} failed ({type(exc).__name__})",
                })
                artifact = f"(evidence unavailable: {stage} failed)"
            else:
                artifact = patch[:per_candidate] if patch else "(no product change)"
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
        evidence = self._challenge_evidence(executor, coordinator.root, batch_id, previous)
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
        def build_prompt():
            blind = parent.parent is None and not parent.solution
            return (self._prompt(parent), None if blind else parent.oracle_version,
                    None if blind else digest((parent.pytest_output or parent.feedback).encode()))

        replay = child.solver_input
        if replay is None:
            current_version, oracle_bytes, _ = self._published_oracle
            with self._parent_lock:
                needs_retest = parent.parent is not None and parent.state_id and parent.oracle_version != current_version
                if not needs_retest:
                    prompt, parent_revision, feedback_hash = build_prompt()
            if needs_retest:
                child.stage = "parent_retest"

                def retest_parent():
                    return self.measure(
                        executor, host, parent, parent.state_id,
                        f"{executor.context.run_id}:{child.node_id}:parent-retest",
                        oracle_bytes if snapshot_oracle else self.task.oracle_host_path,
                        "parent_retest", current_version, solver=solver,
                    )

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
                    prompt, parent_revision, feedback_hash = build_prompt()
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
                child.solver_input = SolverInput(head["state_id"], prompt, solver_profile, current_version, parent_revision, feedback_hash)
        else:
            prompt, solver_profile, current_version = replay.text, replay.profile, replay.oracle_version
            parent_revision, feedback_hash = replay.parent_revision, replay.feedback_sha256
        executor.extension("solver_input", node_id=child.node_id, parent_revision=parent_revision,
                           feedback_sha256=feedback_hash)
        executor.check()
        if solver is not None:
            executor.check_solver_stop()
        receipt = self.start_solver(executor, child, host, prompt, solver_profile,
                                    tool_policy={"write": "ask"} if pre_write_root else None)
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
        if (pre_write_root and job_field(job, "outcome") == "policy_rejected"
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
        return self.finish_solver(executor, child, host, job, current_version, solver=solver,
                                  feedback=self.ingest_memory if solver is None and self.initial_policy is None else None)


class RunExecutor(BaseExecutor):
    def __init__(self, params, transport, emit, *, strategy=None, should_fork=None, managed_parameters=None):
        super().__init__(params, transport, emit, strategy=strategy, managed_parameters=managed_parameters,
                         event_schema=load_validator().schema["$id"], version=VERSION, algorithm_name="MCTS")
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
                    self.should_fork = LLMForkPolicy(token_hesitation_policy(), self._complete_fork_judge, self.emit)
            else:
                self._fork_disabled_reason = "fork_policy=dynamic but host did not grant job_progress"
                self.fork_policy = "fixed"
                self.scheduling_policy = "batch"
                self._fork_disabled_reason += "; using batch scheduling"
        self.rejected_writes = set()
        if self.fork_policy == "pre_write":
            self.host.peer.permission = self._permission
        self.coordinator = None
        self._search_lock = threading.Lock()
        self._search_events: list[tuple[str, str, float, int | None]] = []

    def _complete_fork_judge(self, context, prompt):
        # One tools-disabled model request on an isolated head copy. It never
        # enters the search queue or consumes a candidate slot.
        client = HostMergeClient(
            host=self.host, wait_job=self.wait_job, run_id=self.context.run_id,
            author_state_id=lambda: context.head_state_id,
            profile="fork-judge", observe=self.extension, timeout_ms=self.operation_timeout_ms,
            emit=self.emit, check=self.check, on_release_failure=self._record_release_failure,
        )
        return client.complete([{"role": "user", "content": prompt}])

    def _record_release_failure(self, error):
        # Merge and fork-judge callbacks can otherwise absorb failures.
        if self.coordinator is not None:
            self.coordinator.record_error(error)

    def _background_author_error(self) -> Exception | None:
        worker = getattr(self.strategy, "_author_worker", None)
        if isinstance(worker, AuthorWorker) and not isinstance(worker.error, SearchAborted):
            return worker.error
        return None

    def _permission(self, request):
        if request["category"] == "write":
            self.rejected_writes.add(request["job_id"])
        return "reject"

    def search_error(self):
        return self.coordinator.first_error if self.coordinator is not None else None

    def solver_stop_requested(self):
        return self.coordinator is not None and self.coordinator.solver_stop.is_set()

    def record_node_failure(self, child, error):
        if self.coordinator is not None:
            self.coordinator.record_node_failure(child, error)

    def record_discarded(self, parent, child):
        self.extension("node_stage", node_id=child.node_id, stage="discarded", reason="early_stop")
        self.event("node", node_id=child.node_id, parents=[parent.node_id], role="solver", status="stopped")

    def record_completed(self, parent, child, expansion):
        # In the pipeline only committed results may contribute Author findings.
        if (self.coordinator.pipelined and not child.stop_reason and expansion.query
                and isinstance(self.strategy, BenchmarkStrategy) and self.strategy.initial_policy is None):
            self.strategy.ingest_memory(self, expansion.query, child.node_id)
        super().record_completed(parent, child, expansion)
        if self.managed_parameters is None:
            with self._search_lock:
                self._search_events.append(
                    (parent.node_id, child.node_id, expansion.score, expansion.oracle_version)
                )

    def configure(self):
        if task := (self.managed_parameters or {}).get("task"):
            configure_profiles(self.host, task["mode"], self.managed_parameters.get("roles", {}))
        if self.should_fork is not None and "job_progress" not in self.context.granted_capabilities:
            raise RuntimeError("dynamic siblings require host job_progress")
        if self._fork_disabled_reason:
            self.emit("plugin.progress", {"summary": f"Dynamic fork disabled: {self._fork_disabled_reason}; using fixed branching"})

    def create_scheduler(self, base_state_id):
        strategy = self.strategy
        root = Node("root", state_id=base_state_id)
        self.coordinator = Coordinator(
            root, host=self.host, run_context=self.context, step=self.run_attempt,
            max_expansions=self.max_iters + 1,
            branching=self.branching,
            max_concurrent=self.max_concurrent,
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
        if isinstance(strategy, BenchmarkStrategy):
            strategy.note_revision = self.coordinator.note_revision
        if self.search_policy == "versioned":
            self.coordinator.set_rescore_fn(
                lambda node, rev: self.strategy.rescore_node(self, node, rev)
            )
            self.coordinator.note_revision(getattr(self.strategy, "oracle_version", None))
        if self.challenge:
            self.coordinator.set_challenge_fn(
                lambda batch_id: self.strategy.run_challenge(self, batch_id))
        return self.coordinator.run

    def finish_search(self):
        strategy = self.strategy
        root = self.coordinator.root
        worker = getattr(strategy, "_author_worker", None)
        if isinstance(worker, AuthorWorker):
            strategy.stop_author_worker(self, keep_session=True)
            if worker.error is not None:
                raise worker.error
        self.check()
        # A revision can be published after the last expansion finishes.
        self.coordinator._drain_epoch_if_ready((), {})
        required_revision = self.coordinator.required_revision
        if self.search_policy == "versioned":
            required_revision = self.coordinator.latest_revision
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
        return SearchOutcome(
            [node for node in iter_tree(root) if node is not root], required_revision,
            stop_reason, self.coordinator.first_node_failure, stop_details,
        )

    def report_search(self, selected):
        retest_gate = getattr(self.strategy, "_retest_gate", None)
        if retest_gate is not None:
            self.emit("plugin.progress", {"summary": f"RetestGate stats: {retest_gate.stats()}"})
        if self.managed_parameters is None:
            self._write_search_trace(self.coordinator.root, selected)

    def export_local(self, selected):
        return self._export_final_artifact(selected), self._export_final_files(selected)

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
