"""Host-operation and material limits used by the MCTS runtime."""

import os

from xgovernor_sdk.limits import transient_retries as transient_retries

LEGACY_HOST_TIMEOUT_MS = 1_800_000


def _optional_positive(name: str) -> int | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    value = int(raw)
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


def host_operation_ms() -> int | None:
    return _optional_positive("XGOVERNOR_HOST_OPERATION_TIMEOUT_MS")


def selection_model_ms() -> int | None:
    return _optional_positive("XGOVERNOR_SELECTION_MODEL_TIMEOUT_MS")


def selection_material_chars() -> int | None:
    return _optional_positive("XGOVERNOR_SELECTION_MAX_CHARS")


def token_fuse_limit_from_env() -> int:
    raw = os.getenv("XIAOO_MCTS_TOKEN_FUSE_LIMIT")
    if not raw:
        return 0
    try:
        return int(raw)
    except ValueError:
        raise RuntimeError("XIAOO_MCTS_TOKEN_FUSE_LIMIT must be an integer token count") from None
