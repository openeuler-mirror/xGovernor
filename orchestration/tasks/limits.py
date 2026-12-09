"""Work limits for task materialization, evaluation, and candidate material."""

import os

from xgovernor_sdk.limits import transient_retries as transient_retries

DEFAULT_EVALUATION_SECONDS = 180


def _integer(name: str, default: int | None = None, *, minimum: int = 1) -> int | None:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} must be an integer") from None
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return value


def evaluation_seconds() -> int:
    return _integer("XGOVERNOR_EVALUATION_TIMEOUT_SECS", DEFAULT_EVALUATION_SECONDS)


def evaluation_ms() -> int:
    return evaluation_seconds() * 1000


def operation_ms() -> int | None:
    return _integer("XGOVERNOR_TASK_OPERATION_TIMEOUT_MS")


def candidate_file_bytes() -> int | None:
    return _integer("XGOVERNOR_CANDIDATE_FILE_MAX_BYTES")


def candidate_file_chars() -> int | None:
    return _integer("XGOVERNOR_CANDIDATE_FILE_MAX_CHARS")


def candidate_total_chars() -> int | None:
    return _integer("XGOVERNOR_CANDIDATE_MAX_CHARS")
