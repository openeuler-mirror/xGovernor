"""Resolve the runtime environment shared by the xg-go plugin installers."""

import json
import os
import re
from urllib.parse import urlsplit

TOKEN_ENV = "XGOVERNOR_BEARER_TOKEN"
CLIENT_HEADER = "X-XGovernor-Client-Id"


def remote_connection():
    endpoint = os.environ.get("XG_GO_MCP_URL")
    if endpoint is None:
        return None
    invalid = "Configure a secure xGovernor MCP endpoint"
    try:
        url = urlsplit(endpoint)
        host, _port = url.hostname, url.port
    except ValueError:
        raise ValueError(invalid) from None
    bound = re.fullmatch(r"/api/v1/sessions/[^/]+/mcp", url.path)
    loopback = host in ("127.0.0.1", "localhost", "::1")
    if (not host or any(c.isspace() or ord(c) < 32 for c in endpoint)
            or any(c in endpoint for c in "?#\\")
            or url.username is not None or url.password is not None
            or not (url.scheme == "https" or (url.scheme == "http" and loopback))
            or not (bound or url.path == "/api/v1/mcp")):
        raise ValueError(invalid)

    token = os.environ.get(TOKEN_ENV, "")
    if not token or any(c.isspace() for c in token):
        raise ValueError(f"Configure {TOKEN_ENV}")
    headers = {}
    if bound:
        client = os.environ.get("XG_GO_CLIENT_ID", "")
        if not re.fullmatch(r"[ -~]{1,256}", client) or client != client.strip():
            raise ValueError("Configure XG_GO_CLIENT_ID with the session lease holder")
        headers[CLIENT_HEADER] = client
    return {"url": endpoint, "headers": headers}


if __name__ == "__main__":
    try:
        print(json.dumps(remote_connection()))
    except ValueError as error:
        raise SystemExit(str(error)) from None
