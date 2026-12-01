import socket
import ssl


def verified_tls(address, hostname):
    tcp = socket.create_connection((address, 443), timeout=5)
    try:
        return ssl.create_default_context().wrap_socket(tcp, server_hostname=hostname)
    except BaseException:
        tcp.close()
        raise


def https_probe(address):
    """Require a TLS peer validated for example.com and an HTTP response."""
    with verified_tls(address, "example.com") as tls:
        tls.sendall(b"GET / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n")
        if not tls.recv(256).startswith(b"HTTP/"):
            raise ConnectionError("no HTTP response from example.com")
