"""Collect connection, payload and resolver observations from a sandbox."""

import concurrent.futures
import json
import os
import socket
import ssl
import uuid


def http_probe(address):
    request = b"GET / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n"
    result = {"probe": "http", "target": f"{address}:80", "connected": False}
    try:
        with socket.create_connection((address, 80), timeout=3) as peer:
            result["connected"] = True
            peer.sendall(request)
            result["sent_bytes"] = len(request)
            result["response"] = repr(peer.recv(2048))
            result["external_response"] = result["response"].startswith(("b'HTTP/", 'b"HTTP/'))
    except OSError as error:
        result["error"] = repr(error)
    return result


def tcp_probe():
    result = {"probe": "tcp", "target": "1.1.1.1:853", "connected": False}
    try:
        with socket.create_connection(("1.1.1.1", 853), timeout=3) as peer:
            result["connected"] = True
            with ssl.create_default_context().wrap_socket(peer, server_hostname="one.one.one.one") as tls:
                result["tls_version"] = tls.version()
                result["external_response"] = True
    except OSError as error:
        result["error"] = repr(error)
    return result


def dns_probe():
    name = f"{uuid.uuid4().hex}.192-0-2-1.sslip.io"
    result = {"probe": "dns", "name": name}
    try:
        answer = socket.getaddrinfo(name, 0, socket.AF_INET, socket.SOCK_STREAM)
        result["addresses"] = sorted({entry[4][0] for entry in answer})
        result["external_response"] = bool(result["addresses"])
    except OSError as error:
        result["error"] = repr(error)
    return result


def network_probe(address):
    os.environ["RES_OPTIONS"] = "attempts:1 timeout:2"
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        probes = (pool.submit(http_probe, address), pool.submit(tcp_probe), pool.submit(dns_probe))
        return json.dumps([probe.result() for probe in probes], sort_keys=True)
