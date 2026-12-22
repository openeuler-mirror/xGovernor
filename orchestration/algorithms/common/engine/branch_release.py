"""Release private branches before using their results or isolating their failures."""

from contextlib import contextmanager
from math import ceil

from xgovernor_sdk.host_api import SystemClock

from xgovernor_algorithm_common import limits
from xgovernor_sdk.protocol import RpcErrorCode, host_rpc_rejected


class BranchReleaseFailed(RuntimeError):
    """A private branch could not be confirmed released."""

    def __init__(self, original):
        self.original = original_error(original)
        super().__init__(str(self.original))


class RecoveredBranchBusy(RuntimeError):
    """A private candidate is excluded after confirmed release of its busy branch."""


def original_error(error):
    return error.original if isinstance(error, BranchReleaseFailed) else error


@contextmanager
def release_branch(host, branch_id, *, timeout_ms, idempotency_key,
                   emit=None, check=None, on_failure=None, claim=None, clock=None,
                   discard_on_busy=False):
    original = None
    try:
        yield
    except BaseException as exc:
        original = exc
        raise
    finally:
        if claim is None or claim():
            try:
                busy = _release(host, branch_id, timeout_ms, idempotency_key,
                                emit, check, clock or SystemClock())
            except Exception as cleanup:
                if emit:
                    emit("plugin.progress", {"summary": f"Branch {branch_id} release unconfirmed: {cleanup}"})
                failure = BranchReleaseFailed(original if original is not None else cleanup)
                if on_failure:
                    on_failure(failure)
                raise failure from cleanup
            if discard_on_busy and original is None and busy is not None:
                raise RecoveredBranchBusy(str(busy)) from busy


def _release(host, branch_id, timeout_ms, key, emit, check, clock):
    if timeout_ms is None:
        timeout_ms = limits.host_operation_ms()
    deadline = None if timeout_ms is None else clock.monotonic() + timeout_ms / 1000
    attempt = 0
    release_key = key
    first_busy = None
    while True:
        try:
            host.release(branch_id, timeout_ms=timeout_ms, idempotency_key=release_key)
        except Exception as exc:
            if not host_rpc_rejected(exc, "host.release", code=RpcErrorCode.BRANCH_BUSY):
                raise
            if first_busy is None:
                first_busy = exc
                if emit:
                    emit("plugin.progress", {"summary": f"Branch {branch_id} release busy: {exc}"})
        else:
            if attempt and emit:
                emit("plugin.progress", {"summary": f"Branch {branch_id} release confirmed"})
            return first_busy

        if check is not None:
            check()
        delay = limits.RETRY_BACKOFF_SECS
        if deadline is not None:
            delay = min(delay, max(0, deadline - clock.monotonic()))
        clock.sleep(delay)
        if deadline is not None:
            timeout_ms = ceil((deadline - clock.monotonic()) * 1000)
            if timeout_ms <= 0:
                raise TimeoutError("host.release remained busy until the operation deadline")
        if check is not None:
            check()
        # The previous operation was definitively rejected. Reusing its key
        # would replay the rejection without testing whether the branch is idle.
        attempt += 1
        release_key = f"{key}:after-busy:{attempt}"
