"""Host-backed semantic merge and asynchronous Author worker for plugin runs."""

from __future__ import annotations

from xgovernor_algorithm_common import limits
from xgovernor_algorithm_common.engine.branch_release import release_branch

import threading
from typing import Any, Callable
from xgovernor_tasks.common.benchmark_util import operation_key


def _job_output(job: Any) -> str:
    if isinstance(job, dict):
        return str(job.get("output", "") or "")
    return str(getattr(job, "output", "") or "")


class HostMergeClient:
    """Adapts ``SemanticMerger.complete`` to the plugin host's ``agent_turn``."""

    def __init__(
        self,
        *,
        host: Any,
        wait_job: Callable[[Any], Any],
        run_id: str,
        author_state_id: Callable[[], str | None],
        profile: str = "memory-merge",
        timeout_ms: Callable[[], int | None] | None = None,
        emit=None,
        check=None,
        on_release_failure=None, observe=None,
    ) -> None:
        self.observe = observe
        self.host = host
        self.wait_job = wait_job
        self.run_id = run_id
        self.author_state_id = author_state_id
        self.profile = profile
        self.timeout_ms = timeout_ms or limits.host_operation_ms
        self.emit = emit
        self.check = check
        self.on_release_failure = on_release_failure

    def complete(self, messages: list[dict[str, str]]) -> str:
        if self.check is not None:
            self.check()
        state_id = self.author_state_id()
        if not state_id:
            raise RuntimeError("memory merge requires an author state")
        user = messages[-1]["content"] if messages else ""
        timeout = self.timeout_ms()
        branch = self.host.fork(
            state_id,
            timeout_ms=timeout,
            idempotency_key=operation_key(state_id, f"{self.run_id}:{self.profile}:fork", messages),
        )
        branch_id = branch["branch_id"]
        with release_branch(
            self.host, branch_id, timeout_ms=timeout,
            idempotency_key=operation_key(branch_id, f"{self.run_id}:{self.profile}:release"),
            emit=self.emit, check=self.check, on_failure=self.on_release_failure,
        ):
            receipt = self.host.agent_turn(
                branch_id,
                user,
                timeout_ms=timeout,
                idempotency_key=operation_key(branch_id, f"{self.run_id}:{self.profile}:turn", user),
                profile=self.profile,
            )
            if self.observe:
                self.observe("turn_binding", job_id=receipt["job_id"], node_id=self.profile, attempt=0)
            job = self.wait_job(receipt)
            return _job_output(job)


class AuthorWorker:
    """Consumes settled memory snapshots on a dedicated daemon thread."""

    def __init__(
        self,
        strategy: Any,
        executor: Any,
        *,
        poll_interval: float = 0.05,
    ) -> None:
        self.strategy = strategy
        self.executor = executor
        self.poll_interval = poll_interval
        self._stop = threading.Event()
        self._wake = threading.Event()
        self.error: Exception | None = None
        self._thread = threading.Thread(
            target=self._run,
            name=f"mcts-author-{executor.context.run_id}",
            daemon=True,
        )

    def start(self) -> None:
        self._thread.start()

    def wake(self) -> None:
        self._wake.set()

    def request_stop(self) -> None:
        self._stop.set()
        self._wake.set()

    def join(self) -> None:
        self._thread.join()

    def _has_pending(self) -> bool:
        memory = getattr(self.strategy, "_memory", None)
        if memory is None:
            return False
        try:
            return memory.has_unfetched() and not memory.is_merge_pending()
        except Exception:
            return False

    def _run(self) -> None:
        while True:
            pending = self._has_pending()
            if self._stop.is_set():
                return
            if pending:
                try:
                    self.strategy._consume_memory(self.executor)
                except Exception as exc:
                    self.error = exc
                    return
            else:
                self._wake.wait(self.poll_interval)
                self._wake.clear()
