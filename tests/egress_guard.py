"""Keep the fast lane (no ``network`` or ``slow`` mark) off the internet; loopback stays open.
An attempt is recorded too, so a test fails even when the code under test swallows the refusal.
"""

from __future__ import annotations

import contextlib
import ipaddress
import os
import socket
import socketserver
import sys
import threading
from http.server import ThreadingHTTPServer
from unittest import mock
from urllib.parse import urlsplit

_LOOPBACK_NAMES = {"", "localhost", "127.0.0.1", "::1"}
_ADDRESS_EVENTS = {"socket.connect", "socket.sendto", "socket.sendmsg"}
_LOOKUP_EVENTS = {"socket.getaddrinfo", "socket.gethostbyname", "socket.gethostbyaddr"}
# Forwarded: a missing extension still installs, and an unpublished one still gets its 404 and skip.
EXTENSION_HOSTS = {
    "extensions.duckdb.org",
    "community-extensions.duckdb.org",
    "duckdb-extensions.query.farm",
}

attempts: list[str] = []
_armed = False
_proxy_env: dict[str, str] = {}
_forwarding = threading.local()


class EgressBlocked(RuntimeError):
    """A fast test tried to leave the machine."""


def _is_loopback(host) -> bool:
    host = host.decode() if isinstance(host, bytes) else str(host or "")
    if host in _LOOPBACK_NAMES:
        return True
    try:
        address = ipaddress.ip_address(host.split("%")[0])
    except ValueError:
        return False
    return address.is_loopback or address.is_unspecified


def _audit(event: str, args: tuple) -> None:
    """Refuse a connect, a send or a name lookup made through Python's ``socket``."""
    if not _armed or getattr(_forwarding, "on", False):
        return
    if event in _ADDRESS_EVENTS:
        address = args[1]
        # AF_UNIX addresses are not tuples, and a connected sendmsg has None.
        if not isinstance(address, tuple) or _is_loopback(address[0]):
            return
        target = f"{address[0]}:{address[1]}"
    elif event in _LOOKUP_EVENTS and not _is_loopback(args[0]):
        target = str(args[0])
    else:
        return
    attempts.append(f"{event} {target}")
    raise EgressBlocked(f"{event} {target}: mark the test `network`, or serve it from loopback")


# shortcut: pyarrow's S3 client (``gpio.read("s3://...")``) ignores the proxy variables, and a subprocess
# can be started without them; neither is seen. Run the lane under ``unshare --net`` to find one.
class _Proxy(socketserver.StreamRequestHandler):
    """Refuse the clients that own their sockets: DuckDB, obstore and subprocesses."""

    def handle(self) -> None:
        head = self.rfile.readline(65536)
        method, _, rest = head.decode("latin-1").partition(" ")
        target = rest.split(" ")[0].split("?")[0]  # a query can hold a token
        url = urlsplit(target if method != "CONNECT" else f"//{target}")
        # DuckDB keeps the proxy it read at LOAD, so a later network test in the process still asks here.
        if not _armed or url.hostname in EXTENSION_HOSTS:
            self._forward(head, method, url.hostname, url.port or 80)
            return
        attempts.append(f"proxied {method} {target}")
        self.wfile.write(b"HTTP/1.1 403 Egress blocked\r\nContent-Length: 0\r\n\r\n")

    def _forward(self, head: bytes, method: str, host: str, port: int) -> None:
        while (line := self.rfile.readline(65536)) not in (b"\r\n", b""):
            if not line.lower().startswith((b"connection:", b"proxy-")):
                head += line
        _forwarding.on = True
        try:
            with socket.create_connection((host, port), timeout=30) as upstream:
                if method == "CONNECT":
                    self.wfile.write(b"HTTP/1.1 200 OK\r\n\r\n")
                else:
                    # An origin server accepts a proxy's absolute-form request line (RFC 9112, 3.2.2).
                    upstream.sendall(head + b"Connection: close\r\n\r\n")
                threading.Thread(target=_pump, args=(self.rfile, upstream), daemon=True).start()
                while chunk := upstream.recv(65536):
                    self.wfile.write(chunk)
        finally:
            with contextlib.suppress(OSError):  # a reply without a length ends here
                self.connection.shutdown(socket.SHUT_RDWR)


def _pump(source, upstream: socket.socket) -> None:
    with contextlib.suppress(OSError, ValueError):  # either side may hang up first
        while chunk := source.read1(65536):
            upstream.sendall(chunk)


def install() -> None:
    """Add the audit hook and start the proxy, once per process. Nothing is refused until armed."""
    sys.addaudithook(_audit)
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Proxy)
    threading.Thread(target=server.serve_forever, name="egress-guard", daemon=True).start()
    url = f"http://127.0.0.1:{server.server_address[1]}"
    _proxy_env["NO_PROXY"] = "localhost,127.0.0.1,::1"
    # Without keys in the environment, AWS clients would ask the EC2 address for some.
    _proxy_env["AWS_EC2_METADATA_DISABLED"] = "true"
    _proxy_env.update(dict.fromkeys(("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"), url))
    _proxy_env.update({name.lower(): value for name, value in _proxy_env.items()})


@contextlib.contextmanager
def armed():
    """Refuse egress for the body."""
    global _armed
    with mock.patch.dict(os.environ, _proxy_env):
        _armed = True
        try:
            yield
        finally:
            _armed = False


def drain() -> list[str]:
    """The distinct attempts since the last call."""
    seen = attempts[:]
    del attempts[: len(seen)]
    return list(dict.fromkeys(seen))
