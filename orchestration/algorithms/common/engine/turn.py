"""Interpret model completion metadata before consuming the reply."""

from xgovernor_sdk.job_registry import INCOMPLETE_TURN_OUTCOMES

from .candidate import ExpansionStopped


def job_field(job, name, default=None):
    return job.get(name, default) if isinstance(job, dict) else getattr(job, name, default)


def turn_stop(job) -> str | None:
    """Normalize incomplete model turns to the reasons used by search events."""
    outcome = job_field(job, "outcome")
    if outcome in INCOMPLETE_TURN_OUTCOMES:
        return outcome
    if job_field(job, "truncated") is True:
        return "model_output_limit"
    return None


def decision_output(job, role: str) -> str:
    if reason := turn_stop(job):
        raise ExpansionStopped(f"{role} stopped with {reason}")
    return str(job_field(job, "output", "") or "")
