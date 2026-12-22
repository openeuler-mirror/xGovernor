"""RPC backed implementation of the Core ``HostCapabilities`` boundary."""

from __future__ import annotations

import base64
from typing import Any, Callable

from xgovernor_sdk.protocol import (
    ProtocolError,
    require_capability, validate_result,
)
from xgovernor_sdk.job_registry import JobRegistry
from xgovernor_sdk.rpc_transport import MessageTransport, RpcPeer


class RenderedPrompt(str):
    """A complete role + turn input, kept intact when replaying a turn."""


class RpcHostCapabilities:
    def __init__(self, transport: MessageTransport, *, plugin_id: str, run_id: str, granted: set[str], jobs: JobRegistry | None = None, external_dispatch: bool = False, default_timeout_ms: Callable[[], int | None] | None = None, profile_prompt: Callable[[str], str] | None = None) -> None:
        self.profile_prompt = profile_prompt
        self.plugin_id = plugin_id
        self.run_id = run_id
        self.granted = set(granted)
        self.jobs = jobs or JobRegistry()
        self.jobs.register_run(self.run_id)
        self.peer = RpcPeer(transport, external_dispatch=external_dispatch, on_notification=self._on_notification)
        self.default_timeout_ms = default_timeout_ms
        self.profile_policies: dict[str, dict[str, str]] = {}

    def _on_notification(self, message: dict[str, Any]) -> None:
        if message["method"].startswith("host.job."):
            self.jobs.apply(message["method"], message["params"])

    def _call(self, capability: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        require_capability(self.granted, capability)
        common = {"plugin_id": self.plugin_id, "run_id": self.run_id}
        timeout_ms = params.get("timeout_ms") or None
        if timeout_ms is None and self.default_timeout_ms is not None:
            timeout_ms = self.default_timeout_ms()
        params = dict(params)
        if timeout_ms is None:
            params.pop("timeout_ms", None)
        else:
            params["timeout_ms"] = timeout_ms
        response = self.peer.call(method, {**common, **params}, timeout=None if timeout_ms is None else timeout_ms / 1000)
        if "error" in response:
            error = response["error"]
            message = f"host RPC {method} failed: {error['code']} {error['message']}"
            raise ProtocolError(message)
        validate_result(method, response["result"])
        return response["result"]

    def snapshot(self, branch_id: str, *, timeout_ms: int | None, idempotency_key: str,
                 candidate_id: str | None = None) -> dict[str, Any]:
        params = {"timeout_ms": timeout_ms, "branch_id": branch_id, "idempotency_key": idempotency_key}
        if candidate_id is not None:
            params["candidate_id"] = candidate_id
        return self._call("snapshot", "host.snapshot", params)

    def fork(
        self, parent_state_id: str, *, timeout_ms: int | None, idempotency_key: str,
        inherit_history: bool = True,
    ) -> dict[str, Any]:
        params = {
            "timeout_ms": timeout_ms,
            "parent_state_id": parent_state_id,
            "idempotency_key": idempotency_key,
        }
        if not inherit_history:
            params["inherit_history"] = False
        return self._call("fork", "host.fork", params)

    def agent_turn(self, branch_id: str, text: str, *, timeout_ms: int | None, idempotency_key: str, profile: str | None = None, tool_policy: dict[str, str] | None = None) -> dict[str, Any]:
        if profile is not None and not isinstance(text, RenderedPrompt) and getattr(self, "profile_prompt", None) is not None:
            text = self.profile_prompt(profile) + "\n\n" + text
        if profile in self.profile_policies:
            tool_policy = {**(tool_policy or {}), **self.profile_policies[profile]}
        params: dict[str, Any] = {"timeout_ms": timeout_ms, "branch_id": branch_id, "input": text, "idempotency_key": idempotency_key}
        if profile is not None: params["profile"] = profile
        if tool_policy is not None:
            params["tool_policy"] = tool_policy
        receipt = self._call("agent_turn", "host.agent_turn", params)
        self.jobs.accept(self.run_id, receipt["job_id"])
        return receipt

    def cancel_job(self, job_id: str, *, reason: str, timeout_ms: int | None, idempotency_key: str) -> dict[str, Any]:
        return self._call(
            "cancel_job",
            "host.cancel_job",
            {
                "job_id": job_id,
                "reason": reason,
                "timeout_ms": timeout_ms,
                "idempotency_key": idempotency_key,
            },
        )

    def inspect(self, branch_id: str, *, view: str, timeout_ms: int | None) -> str:
        return self._call("inspect", "host.inspect", {"timeout_ms": timeout_ms, "branch_id": branch_id, "view": view})["content"]

    def exec(self, branch_id: str, argv: list[str], *, cwd: str, timeout_ms: int | None, idempotency_key: str) -> dict[str, Any]:
        receipt = self._call("exec", "host.exec", {"timeout_ms": timeout_ms, "branch_id": branch_id, "argv": argv, "cwd": cwd, "idempotency_key": idempotency_key})
        self.jobs.accept(self.run_id, receipt["job_id"])
        return receipt

    def file_read(self, branch_id: str, path: str, *, timeout_ms: int | None) -> bytes:
        value = self._call("file_read", "host.file_read", {"timeout_ms": timeout_ms, "branch_id": branch_id, "path": path})
        try:
            return base64.b64decode(value["content_base64"], validate=True)
        except Exception as exc:
            raise ProtocolError("host.file_read returned invalid base64") from exc

    def file_write(self, branch_id: str, path: str, data: bytes, *, timeout_ms: int | None, idempotency_key: str) -> int:
        value = self._call("file_write", "host.file_write", {
            "timeout_ms": timeout_ms,
            "branch_id": branch_id,
            "path": path,
            "content_base64": base64.b64encode(data).decode("ascii"),
            "idempotency_key": idempotency_key,
        })
        return value["written_bytes"]

    def diff(self, branch_id: str, base_state_id: str, *, timeout_ms: int | None) -> str:
        return self._call("diff", "host.diff", {"timeout_ms": timeout_ms, "branch_id": branch_id, "base_state_id": base_state_id})["content"]

    def release(self, branch_id: str, *, timeout_ms: int | None, idempotency_key: str) -> None:
        self._call("release", "host.release", {"timeout_ms": timeout_ms, "branch_id": branch_id, "idempotency_key": idempotency_key})
