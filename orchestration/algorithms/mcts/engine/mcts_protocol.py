"""Wire helpers retained for the legacy OpenCode host."""
from xgovernor_sdk.protocol import *  # noqa: F401,F403
from xgovernor_sdk.protocol import ProtocolError as _ProtocolError


def host_rpc_rejected(error: BaseException, method: str, *, code: int | None = None) -> bool:
    # The SDK also uses ProtocolError for invalid messages and results.
    prefix = f"host RPC {method} failed: "
    if code is not None:
        prefix += f"{code} "
    return isinstance(error, _ProtocolError) and str(error).startswith(prefix)
