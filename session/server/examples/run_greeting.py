#!/usr/bin/env python3
"""Run the installed greeting example through xg-server."""

import argparse
from contextlib import contextmanager
from http.client import IncompleteRead
import json
import os
import select
import termios
import tty
from pathlib import Path
import sys
from threading import Event, Thread
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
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

    def post(self, path, body, headers=None, timeout=60, on_progress=None, on_receipt=None):
        request = Request(
            self.url + "/api/v1" + path,
            data=json.dumps(body).encode(),
            headers={
                "Authorization": "Bearer " + self.token,
                "Content-Type": "application/json",
                "Accept": "text/event-stream" if on_progress else "application/json, text/event-stream",
                **(headers or {}),
            },
            method="POST",
        )
        try:
            with self.opener.open(request, timeout=timeout) as response:
                if on_progress and response.headers.get_content_type() == "text/event-stream":
                    receipt = None
                    event = ""
                    for raw in response:
                        line = raw.decode().rstrip("\r\n")
                        if line.startswith("event:"):
                            event = line[6:].strip()
                        elif line.startswith("data:"):
                            data = line[5:].lstrip()
                            if event == "receipt":
                                receipt = json.loads(data)
                                if on_receipt:
                                    on_receipt(receipt)
                            elif event == "progress":
                                on_progress(json.loads(data))
                            elif event == "error":
                                raise RuntimeError(data)
                    if receipt is None:
                        raise ConnectionError("Session stream closed before its receipt.")
                    return receipt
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


@contextmanager
def live_display():
    last = None
    terminal = sys.stdout.isatty()
    keyboard = sys.stdin.fileno() if terminal and sys.stdin.isatty() else None
    original = termios.tcgetattr(keyboard) if keyboard is not None else None
    rows = []
    offset = 0

    def show(page):
        nonlocal last, offset
        if terminal:
            if last is None:
                print("\033[?1049h", end="")
            if last is None or page["next_sequence"] != last["next_sequence"]:
                new = page["rows"]
                rows.extend(new)
                if offset:
                    offset += len(new)
            height = page["height"]
            if keyboard is not None and select.select([keyboard], [], [], 0)[0]:
                key = os.read(keyboard, len(b"\x1b[5~"))
                step = {b"\x1b[A": 1, b"\x1b[B": -1, b"\x1b[5~": height, b"\x1b[6~": -height}
                offset = 0 if key == b"\x1b[F" else offset + step.get(key, 0)
            offset = max(0, min(offset, len(rows) - height))
            end = len(rows) - offset
            view = [page["state"], *rows[max(0, end - height):end]]
            print("\033[H\033[2J" + "\n".join(view), end="", flush=True)
        elif page["text"]:
            print(page["text"], flush=True)
        last = page

    try:
        if keyboard is not None:
            tty.setcbreak(keyboard)
        yield show
    finally:
        if original is not None:
            termios.tcsetattr(keyboard, termios.TCSADRAIN, original)
        if terminal and last is not None:
            print("\033[?1049l" + last["frame"], flush=True)
            if last.get("finished"):
                print(last["finished"], flush=True)


def wait_for_result(call, receipt, deadline, heartbeat=lambda: None, session=False, cursor=0):
    run_id = receipt.get("run_id")
    if not isinstance(run_id, str) or not run_id.strip():
        details = error_details(receipt) or f"status={receipt['status']}"
        raise RuntimeError(f"Run start did not return a run ID: {details}.")
    if not session:
        print(f"run_id={run_id}", flush=True)
    status = receipt["status"]
    while True:
        heartbeat()
        if status in TERMINAL:
            result = call("run_result", run_id=run_id)
            pending = (session and
                       result["writeback"]["delivery"]["status"] not in {"delivered", "undelivered"})
            if not pending:
                print(json.dumps(result, indent=2, ensure_ascii=False))
                print(f"status={status}", flush=True)
                return status
            sleep(2)
            continue
        with live_display() as show:
            while session or monotonic() < deadline:
                heartbeat()
                try:
                    page = call("run_follow", run_id=run_id, after_sequence=cursor)
                except (OSError, URLError, IncompleteRead, ValueError):
                    if not session:
                        raise
                    sleep(2)
                    continue
                show(page)
                cursor = page["next_sequence"]
                if page["terminal"]:
                    break
            else:
                break
        status = call("run_result", run_id=run_id)["run"]["status"]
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
    status = wait_for_result(call, receipt, monotonic() + wait_seconds)
    if status != "completed":
        raise RuntimeError(f"Run {receipt['run_id']} ended with status={status}.")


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


def run_session(server, request, model_profile, template, wait_seconds, runtime="pi"):
    client_id = request["start_key"]
    lease = {"client_id": client_id}
    opened = server.post("/sessions/open", {
        "conversation_id": client_id,
        "sender_id": "greeting-example",
        "runtime_kind": runtime,
        "lease": lease,
        "template": template,
        "ext": {"runtime_pi": {"backend_id": "e2b", "tools_enabled": False}} if runtime == "pi" else {"xiaoo": {"backend_id": "e2b"}},
        "llm": {"profile": model_profile},
    }, timeout=910)
    runtime_id = opened["runtime_id"]
    claim = {"runtime_id": runtime_id, "lease": lease}
    print(f"runtime_id={runtime_id}", flush=True)
    should_close = True
    try:
        with keep_lease(server, claim) as heartbeat:
            turn = {
                **claim, "text": "/xg-go " + request["goal"], "client_request_id": client_id,
                "ext": {"xg_go": {"config": request["config"]}},
            }
            preview = server.post("/sessions/turns", turn)
            if preview["status"] != "confirmation_required" or not preview.get("confirm_token"):
                raise RuntimeError(f"Expected a budget preview, received {preview['status']}.")
            confirm("Approve this run budget?", preview["budget"])
            heartbeat()
            turn["ext"]["xg_go"]["approval"] = {"budget": preview["budget"]}
            deadline = monotonic() + wait_seconds
            receipt = None
            cursor = 0
            terminal = False
            should_close = False

            def received(value):
                nonlocal receipt
                receipt = value
                if value.get("run_id"):
                    print(f"run_id={value['run_id']}", flush=True)

            with live_display() as show:
                def progress(page):
                    nonlocal terminal, cursor
                    heartbeat()
                    if monotonic() >= deadline:
                        raise TimeoutError("Session follow timed out.")
                    show(page)
                    cursor = page["next_sequence"]
                    terminal = page["terminal"]

                while not (receipt and receipt.get("run_id")) and monotonic() < deadline:
                    heartbeat()
                    try:
                        value = server.post("/sessions/turns", turn, on_progress=progress, on_receipt=received)
                        if value is not receipt:
                            received(value)
                    except (OSError, URLError, IncompleteRead, RuntimeError, ValueError):
                        if receipt and receipt.get("run_id"):
                            break
                        if monotonic() >= deadline:
                            raise
                    if not (receipt and receipt.get("run_id")):
                        sleep(2)
            if not (receipt and receipt.get("run_id")):
                raise RuntimeError("Timed out waiting for the original run receipt.")
            call = server.mcp(f"/sessions/{runtime_id}/mcp", client_id)
            if terminal:
                receipt["status"] = call("run_result", run_id=receipt["run_id"])["run"]["status"]
            status = wait_for_result(call, receipt, deadline, heartbeat, session=True, cursor=cursor)
            should_close = True
            if status != "completed":
                raise RuntimeError(f"Run {receipt['run_id']} ended with status={status}.")
    finally:
        if should_close:
            closed = server.post("/sessions/close", claim)
            print(f"session_status={closed['status']}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("entry", choices=("mcp", "session"))
    parser.add_argument("--runtime", choices=("pi", "xiaoo"), default="pi", help="Hosted session runtime")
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
        run_session(server, request, args.model_profile, args.template, wait_seconds, args.runtime)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, ValueError, KeyError, EOFError) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)
