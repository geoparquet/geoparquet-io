"""The fast lane is offline: every way out of the process is refused, recorded and fails the test."""

from __future__ import annotations

import socket
import subprocess
import sys
from threading import Thread
from types import SimpleNamespace

import duckdb
import httpx
import obstore
import pytest
import requests

from geoparquet_io.core.duckdb_utils import get_duckdb_connection
from tests import conftest, egress_guard

HOST = "egress.example.com"


def _duckdb(sql: str) -> None:
    con = get_duckdb_connection(load_spatial=False, load_httpfs=True)
    con.execute("SET http_retries = 0")
    con.execute(sql).fetchall()


def _obstore() -> None:
    store = obstore.store.HTTPStore(f"https://{HOST}", retry_config={"max_retries": 0})
    obstore.get(store, "a.parquet")


def _subprocess() -> None:
    code = f"import urllib.request; urllib.request.urlopen('https://{HOST}/')"
    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True)


def _answer_once(server: socket.socket) -> None:
    connection, _ = server.accept()
    with connection:
        request = b""
        while not request.endswith(b"body"):
            request += connection.recv(65536)
        connection.sendall(b"HTTP/1.1 200 OK\r\n\r\nbody")


ROUTES = {
    "socket": (lambda: socket.socket().connect(("192.0.2.1", 80)), "socket.connect 192.0.2.1:80"),
    "udp": (
        lambda: socket.socket(type=socket.SOCK_DGRAM).sendto(b"x", ("192.0.2.1", 53)),
        "socket.sendto 192.0.2.1:53",
    ),
    "dns": (lambda: socket.getaddrinfo(HOST, 443), f"socket.getaddrinfo {HOST}"),
    "httpx": (lambda: httpx.get(f"https://{HOST}/?token=s"), f"proxied CONNECT {HOST}:443"),
    # OWSLib's client.
    "requests": (lambda: requests.get(f"http://{HOST}/a?token=s"), f"proxied GET http://{HOST}/a"),
    "duckdb httpfs": (
        lambda: _duckdb(f"FROM read_csv('https://{HOST}/a.csv')"),
        f"proxied CONNECT {HOST}:443",
    ),
    "duckdb s3": (
        lambda: _duckdb("FROM read_csv('s3://egress/a.csv')"),
        "proxied CONNECT egress.s3",
    ),
    "duckdb install": (
        lambda: _duckdb(f"INSTALL nothing FROM 'http://{HOST}'"),
        HOST,
    ),
    "obstore": (_obstore, f"proxied CONNECT {HOST}:443"),
    "subprocess": (_subprocess, f"proxied CONNECT {HOST}:443"),
}


@pytest.mark.parametrize("route", ROUTES)
def test_every_way_out_is_refused_and_recorded(route):
    attempt, expected = ROUTES[route]
    refusal = (
        egress_guard.EgressBlocked,
        duckdb.Error,
        httpx.HTTPError,
        obstore.exceptions.BaseError,
        requests.RequestException,
        subprocess.CalledProcessError,
    )
    try:
        # A plain-http client gets the proxy's 403 as an ordinary response.
        response = attempt()
        assert response.status_code == 403
    except refusal:
        pass
    seen = egress_guard.drain()
    assert len(seen) == 1, seen
    assert expected in seen[0]


def test_an_unarmed_proxy_forwards_for_a_database_that_kept_it(monkeypatch):
    """A network test can meet a DuckDB that loaded httpfs in an earlier, guarded test."""
    monkeypatch.setattr(egress_guard, "_armed", False)
    with socket.create_server(("127.0.0.1", 0)) as upstream:
        Thread(target=_answer_once, args=(upstream,), daemon=True).start()
        url = f"http://127.0.0.1:{upstream.getsockname()[1]}/a"
        proxy = egress_guard._proxy_env["HTTP_PROXY"]
        response = httpx.post(url, content=b"body", proxy=proxy)
    assert (response.status_code, response.text) == (200, "body")
    assert egress_guard.drain() == []


def test_a_swallowed_attempt_still_fails_the_test():
    teardown = conftest.pytest_runtest_teardown(None)
    next(teardown)
    with pytest.raises(egress_guard.EgressBlocked):
        socket.getaddrinfo(HOST, 443)
    with pytest.raises(pytest.fail.Exception, match=f"socket.getaddrinfo {HOST}"):
        teardown.send(None)


@pytest.mark.parametrize("mark", ["network", "slow", "integration"])
def test_only_the_network_and_slow_marks_open_the_guard(monkeypatch, mark):
    monkeypatch.setattr(egress_guard, "_armed", False)
    item = SimpleNamespace(get_closest_marker=lambda name: name == mark)
    protocol = conftest.pytest_runtest_protocol(item)
    next(protocol)
    assert egress_guard._armed is (mark == "integration")
    protocol.close()
