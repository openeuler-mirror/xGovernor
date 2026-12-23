"""Shared run lifecycle, host jobs and final candidate selection."""
from __future__ import annotations

import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path

from xgovernor_sdk.host_api import RunContext
from xgovernor_sdk.host_client import RpcHostCapabilities
from xgovernor_tasks.common import interface as task_ops

from .. import limits
from .branch_release import original_error, release_branch
from .candidate import Candidate, ExpansionFailed, ExpansionStopped
from .result_builder import ResultBuilder
from .strategy import (
    AuthorWorkerFailed, BenchmarkStrategy, HostJobFailed, InitialAuthorFailed,
    NoCandidates, RunCancelled, SearchAborted, _failure_output, _first_failure_line,
)
from .submission_selector import candidate_eligible, candidate_rank, select_node


@dataclass(frozen=True)
class SearchOutcome:
    candidates: list[Candidate]
    required_revision: int | None
    stop_reason: str
    first_failure: tuple[str, Exception] | None = None
    stop_details: dict = field(default_factory=dict)


class RunExecutor(ABC):
    @abstractmethod
    def create_scheduler(self, base_state_id):
        """Return the scheduling function to run alongside the initial Author."""

    @abstractmethod
    def finish_search(self) -> SearchOutcome:
        """Settle evaluations after the Author and return candidates in selection order."""

    def configure(self):
        """Validate algorithm options and configure host profiles before task preparation."""

    def search_error(self):
        return None

    def _background_author_error(self):
        return None

    def solver_stop_requested(self):
        return False

    def check_solver_stop(self):
        if self.solver_stop_requested():
            raise ExpansionStopped("early_stop")

    def record_node_failure(self, child, error):
        """Observe a failed attempt before private branch cleanup."""

    def export_local(self, selected):
        return "", {}

    def report_search(self, selected):
        """Emit algorithm-specific diagnostics after selection."""

    def __init__(self, params, transport, emit, *, strategy, managed_parameters, event_schema, version, algorithm_name):
        self.algorithm_name = algorithm_name
        self.event_schema = event_schema
        self.version = version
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
        self.thread = threading.Thread(target=self.run, name=f"{self.context.plugin_id}-{params['run_id']}", daemon=True)
        self.reason = "cancelled by host"
        self._initial_author_failure: str | None = None
        self.tokens = 0
        self._dispatched = {}
        self._accounted_jobs: set[str | tuple[str, int]] = set()
        self._usage_lock = threading.Lock()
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

    def _note_initial_author_failure(self, error):
        if (self._initial_author_failure is None and not self.context.cancelled
                and not isinstance(original_error(error), SearchAborted)
                and self.search_error() is None):
            self._initial_author_failure = f"Initial Author failed: {_first_failure_line(error)}"

    def cancel(self, reason):
        self.reason = reason
        self.context.cancelled = True

    def check(self):
        if self.context.cancelled:
            raise RunCancelled(self.reason)
        if self._initial_author_failure is not None:
            raise InitialAuthorFailed(self._initial_author_failure)
        if error := self._background_author_error():
            raise AuthorWorkerFailed(_first_failure_line(error)) from error
        if self.search_error() is not None:
            raise SearchAborted("Search failed")

    def operation_timeout_ms(self) -> int | None:
        if self.managed_parameters is not None:
            return None
        return limits.host_operation_ms()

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
            if solver is not None and self.solver_stop_requested():
                # A cancel receipt only acknowledges the request. The terminal
                # notification permits release, even if cancellation was rejected.
                if job.status in {"completed", "failed"}:
                    self._record_job_usage(job_id, job)
                    self.extension("node_stage", node_id=solver.node_id, stage="discarded",
                                   reason="early_stop", job_id=job_id)
                    raise ExpansionStopped("early_stop")
                if not cancelling:
                    cancelling = True
                    self._cancel_interrupted_job(job_id, f"{self.algorithm_name} early stop", "early-stop")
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
        if name == "dispatch" and data["action"] == "submitted":
            self._dispatched[data["node_id"]] = data["depth"]
        if name == "official_evaluation":
            data["tokens"] = self.tokens
        self.event("extension", candidate=candidate, namespace=self.context.plugin_id, version=self.version,
                   schema=self.event_schema, name=name, data=data)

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

    def run_attempt(self, parent, child, host):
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
            if isinstance(exc, ExpansionFailed):
                self.record_node_failure(child, exc)
            self.extension("node_stage", node_id=child.node_id, stage="failed",
                           failed_stage=child.stage, reason=_first_failure_line(exc),
                           error_class=type(exc).__name__)
            if isinstance(exc, ExpansionFailed):
                self.event("node", node_id=child.node_id, parents=[parent.node_id], role="solver", status="failed")
            if isinstance(exc, HostJobFailed) and child.stage in {"solving", "materializing"}:
                self.extension("turn_failed", node_id=child.node_id, reason=str(exc), **_failure_output(exc))
            raise
        return expansion

    def record_completed(self, parent, child, expansion):
        self.event("node", node_id=child.node_id, parents=[parent.node_id], role="solver", status="completed")
        self.event("score", node_id=child.node_id, metrics={"score": expansion.score},
                   evaluation_version=f"{getattr(self.strategy, 'evaluation_version', 'benchmark-v1')}:oracle-v{expansion.oracle_version}")
        self.extension("oracle", node_id=child.node_id, revision=expansion.oracle_version)

    def run(self):
        try:
            self.check()
            if self.strategy is None:
                raise RuntimeError("no benchmark strategy configured; plugin.start has no task mode")
            self.emit("plugin.started", {"summary": f"{self.algorithm_name} search started"})
            self.configure()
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
                name=f"{self.context.plugin_id}-author-init-{self.context.run_id}", daemon=True,
            )
            base_state_id = getattr(strategy, "search_root_state_id", None) or self.context.root_state_id
            self.event("node", node_id="root", parents=[], role="root", status="prepared")
            schedule = self.create_scheduler(base_state_id)
            fixed = getattr(strategy, "initial_policy", None) is not None
            author_thread.start()
            if fixed:
                author_thread.join()
                if strategy.author_error:
                    raise strategy.author_error
            try:
                schedule()
            except Exception:
                if self.search_error() is not None and not self.context.cancelled:
                    # The initial Author also observes the search abort in wait_job.
                    author_thread.join()
                raise
            if self._initial_author_failure is not None and not self.context.cancelled:
                author_thread.join()
            while author_thread.is_alive():
                self.check()
                author_thread.join(timeout=0.1)
            outcome = self.finish_search()
            self.check()
            required_revision = outcome.required_revision
            nodes = []
            selection_notes = []
            for node in outcome.candidates:
                if not node.state_id:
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
            decisions = {
                n.node_id: dict(node_id=n.node_id, depth=n.depth, eligible=False,
                                reason="retest_failed" if n.retest_failures else "no_measurement",
                                submitted_chars=0, label=None, group=None, representative=None)
                for n in outcome.candidates
            }
            for node_id, depth in self._dispatched.items():
                if node_id not in decisions:
                    decisions[node_id] = dict(node_id=node_id, depth=depth, eligible=False, reason="discarded",
                                              submitted_chars=0, label=None, group=None, representative=None)
            for n in nodes:
                decisions[n.node_id].update(eligible=True, reason="lower_score",
                                            measurement=n.measurements.get(n.oracle_version))
            if not nodes:
                for row in decisions.values():
                    self.extension("selection_decision", **row)
                self.extension("search_stopped", reason="no_candidates", tokens=self.tokens)
                first_failure = outcome.first_failure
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
            review = dict(method="rank", shortlisted=0, repair=False)
            try:
                if task is not None:
                    selector_parent_state_id = getattr(strategy, "author_state_id", None) or base_state_id
                    selected = select_node(
                        tied, task, fallback, base_state_id=base_state_id,
                        max_candidates=(self.managed_parameters or {}).get("selection_max_candidates"),
                        min_score=best_score,
                        host=self.host, wait_job=self.wait_job,
                        on_event=self.emit, on_exclusion=selection_notes.append,
                        selector_parent_state_id=base_state_id if fixed else selector_parent_state_id,
                        selector_inherit_history=True,
                        selector_branch_id=None if fixed else getattr(strategy, "author_branch_id", None),
                        required_revision=required_revision,
                        check=self.check, decisions=decisions, review=review, observe=self.extension,
                    )
                    selection_reason = "highest score; submission selector with stable fallback"
            finally:
                for row in decisions.values():
                    self.extension("selection_decision", **row)
            self.extension("selection_review", winner=selected.node_id, **review)
            if selected is not None and selected.stop_reason:
                selection_reason += f"; {selected.stop_reason}, workspace deliverable passed independent evaluation at oracle v{selected.oracle_version}"
            if selection_notes:
                selection_reason += "; " + "; ".join(selection_notes)
            self.event("selection", candidate_ids=[selected.node_id] if selected else [],
                       reason=selection_reason)
            self.extension("search_stopped", reason=outcome.stop_reason, tokens=self.tokens, **outcome.stop_details)
            managed = self.managed_parameters is not None
            final_artifact = ""
            final_files = None if managed else {}
            if not managed and selected is not None and self._official_target() is None:
                final_artifact, final_files = self.export_local(selected)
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
            for node in outcome.candidates:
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
            self.report_search(selected)
            answer = final_artifact or (selected.solution if selected else "")
            result = ResultBuilder.build(
                answer=answer,
                summary=f"Evaluated {len(nodes)} candidates",
                stop_reason=outcome.stop_reason,
                candidates=candidates, evidence=evidence,
                selected_candidate_id=selected.node_id if selected else None,
                apply_plan={"kind": "continue_from_state", "state_id": selected.state_id, "base_state_id": base_state_id} if selected else None,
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
                elif self.search_error() is not None:
                    exc = self.search_error()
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
