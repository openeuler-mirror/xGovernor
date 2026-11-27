#!/usr/bin/env python3
"""Run the installed greeting example through xg-server."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import sys
from threading import Event, Thread
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4


TERMINAL = {"completed", "cancelled", "failed", "interrupted"}


def error_details(payload):
    if not isinstance(payload, dict):
        return ""
    return ": ".join(
        value for value in (payload.get("code"), payload.get("reason") or payload.get("message"))
        if isinstance(value, str) and value
    )


class NoRedirect(HTTPRedirectHandler):
    # Keep the service token on the configured origin.
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Server:
    def __init__(self, url, token):
        self.url = url.rstrip("/")
        self.token = token
        self.opener = build_opener(NoRedirect())

    def post(self, path, body, headers=None, timeout=60):
        request = Request(
            self.url + "/api/v1" + path,
            data=json.dumps(body).encode(),
            headers={
                "Authorization": "Bearer " + self.token,
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
                **(headers or {}),
            },
            method="POST",
        )
        try:
            with self.opener.open(request, timeout=timeout) as response:
                body = response.read()
                return json.loads(body) if body else None
        except HTTPError as error:
            with error:
                try:
                    details = error_details(json.load(error))
                except ValueError:
                    details = ""
            message = f"POST {path}: HTTP {error.code}"
            raise RuntimeError(f"{message}: {details}" if details else message) from None

    def mcp(self, path, client_id=None):
        headers = {"X-XGovernor-Client-Id": client_id} if client_id else {}

        def rpc(method, params=None, notification=False):
            body = {"jsonrpc": "2.0", "method": method}
            if params is not None:
                body["params"] = params
            if not notification:
                body["id"] = uuid4().hex
            response = self.post(path, body, headers)
            if notification:
                return None
            if "error" in response:
                error = response["error"]
                raise RuntimeError(error_details(error.get("data")) or error["message"])
            return response["result"]

        version = rpc("initialize", {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": {"name": "xg-go-greeting", "version": "1"},
        })
        headers["MCP-Protocol-Version"] = version["protocolVersion"]
        rpc("notifications/initialized", notification=True)

        def call(name, **arguments):
            reply = rpc("tools/call", {"name": name, "arguments": arguments})
            if reply.get("isError"):
                raise RuntimeError(reply["content"][0]["text"])
            return reply["structuredContent"]["result"]

        return call


def confirm(prompt, details):
    print(json.dumps(details, indent=2, ensure_ascii=False))
    if input(prompt + " Type yes to proceed: ").strip() != "yes":
        raise RuntimeError("Example declined.")


def wait_for_result(call, receipt, deadline, heartbeat=lambda: None, session=False):
    run_id = receipt.get("run_id")
    if not isinstance(run_id, str) or not run_id.strip():
        details = error_details(receipt) or f"status={receipt['status']}"
        raise RuntimeError(f"Run start did not return a run ID: {details}.")
    print(f"run_id={run_id}", flush=True)
    previous_status = None
    status = receipt["status"]
    while True:
        heartbeat()
        if status in TERMINAL:
            result = call("run_result", run_id=run_id)
            delivery_pending = (
                session and status == "completed"
                and result["writeback"]["delivery"]["status"] not in {"delivered", "undelivered"}
            )
            if not delivery_pending:
                print(json.dumps(result, indent=2, ensure_ascii=False))
                print(f"status={status}", flush=True)
                if status != "completed":
                    raise RuntimeError(f"Run {run_id} ended with status={status}.")
                return
        elif status != previous_status:
            print(f"status={status}", flush=True)
            previous_status = status
        if monotonic() >= deadline:
            break
        sleep(2)
        if status not in TERMINAL:
            status = call("run_status", run_id=run_id, after_sequence=0, limit=1)["run"]["status"]
    raise RuntimeError(f"Timed out waiting for run {run_id}.")


def run_mcp(server, request, wait_seconds):
    call = server.mcp("/mcp")
    request["approval"].pop("workspace", None)
    preview = call("run_start", **request)
    if preview["status"] != "workspace_confirmation_required":
        raise RuntimeError(f"Expected an upload preview, received {preview['status']}.")
    confirm("Approve this workspace upload and budget?", {
        "manifest": preview["manifest"],
        "workspace_approval": preview["workspace_approval"],
        "budget": preview["budget"],
    })
    request["approval"]["workspace"] = preview["workspace_approval"]
    receipt = call("run_start", **request)
    wait_for_result(call, receipt, monotonic() + wait_seconds)


@contextmanager
def keep_lease(server, claim):
    stop = Event()
    errors = []

    def heartbeat():
        response = server.post("/sessions/heartbeat", claim, timeout=10)
        if not response["accepted"]:
            raise RuntimeError("The session heartbeat was declined.")

    def refresh():
        while not stop.wait(10):
            try:
                heartbeat()
            except (RuntimeError, OSError, ValueError, KeyError) as error:
                errors.append(error)
                return

    def check():
        if errors:
            raise errors[0]

    heartbeat()
    thread = Thread(target=refresh)
    thread.start()
    try:
        yield check
    finally:
        stop.set()
        thread.join()


def run_session(server, request, model_profile, template, wait_seconds):
    client_id = request["start_key"]
    lease = {"client_id": client_id}
    opened = server.post("/sessions/open", {
        "conversation_id": client_id,
        "sender_id": "greeting-example",
        "runtime_kind": "pi",
        "lease": lease,
        "template": template,
        "ext": {"runtime_pi": {"backend_id": "e2b", "tools_enabled": False}},
        "llm": {"profile": model_profile},
    }, timeout=910)
    runtime_id = opened["runtime_id"]
    claim = {"runtime_id": runtime_id, "lease": lease}
    print(f"runtime_id={runtime_id}", flush=True)
    try:
        with keep_lease(server, claim) as heartbeat:
            turn = {
                **claim, "text": "/xg-go " + request["goal"], "client_request_id": client_id,
                "ext": {"xg_go": {"config": request["config"]}},
            }
            preview = server.post("/sessions/turns", turn)
            if preview["status"] != "confirmation_required" or not preview.get("confirm_token"):
                raise RuntimeError(f"Expected a budget preview, received {preview['status']}.")
            confirm("Approve this run budget?", preview)
            heartbeat()
            turn["ext"]["xg_go"]["approval"] = {"budget": preview["budget"]}
            deadline = monotonic() + wait_seconds
            receipt = server.post("/sessions/turns", turn)
            if receipt["status"] == "preparing" and not receipt.get("run_id"):
                print("status=preparing", flush=True)
            while (
                receipt["status"] == "preparing"
                and not receipt.get("run_id")
                and monotonic() < deadline
            ):
                sleep(2)
                heartbeat()
                receipt = server.post("/sessions/turns", turn)
            call = server.mcp(f"/sessions/{runtime_id}/mcp", client_id)
            wait_for_result(call, receipt, deadline, heartbeat, session=True)
    finally:
        closed = server.post("/sessions/close", claim)
        print(f"session_status={closed['status']}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("entry", choices=("mcp", "session"))
    parser.add_argument("--request", type=Path, required=True, help="Prepared greeting-request.json")
    parser.add_argument("--model-profile", default="solver", help="Session deployment model profile")
    parser.add_argument("--template", default="greeting", help="Session deployment E2B template")
    args = parser.parse_args()
    token = os.environ.get("XGOVERNOR_BEARER_TOKEN", "")
    if not token or any(character.isspace() for character in token):
        parser.error("Set XGOVERNOR_BEARER_TOKEN to the service token.")
    url = os.environ.get("XG_SERVER_URL", "http://127.0.0.1:8787")
    address = urlsplit(url)
    loopback = address.hostname in {"127.0.0.1", "::1", "localhost"}
    if address.username or address.password or address.query or address.fragment or address.path not in {"", "/"}:
        parser.error("XG_SERVER_URL must be an origin without credentials.")
    if not address.hostname or not (address.scheme == "https" or (address.scheme == "http" and loopback)):
        parser.error("Use HTTP on loopback or HTTPS for XG_SERVER_URL.")
    request = json.loads(args.request.read_text())
    request["start_key"] = "greeting-" + uuid4().hex
    max_time_ms = request["config"].get("budget", {}).get("max_time_ms")
    wait_seconds = max_time_ms / 1000 + 300 if max_time_ms is not None else float("inf")
    server = Server(url, token)
    if args.entry == "mcp":
        run_mcp(server, request, wait_seconds)
    else:
        run_session(server, request, args.model_profile, args.template, wait_seconds)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, ValueError, KeyError, EOFError) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)
