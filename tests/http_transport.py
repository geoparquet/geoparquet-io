"""An offline ``httpx.MockTransport`` for the WFS and ArcGIS extractors that records every request.
Replies are served by route, sleeps are captured by value, and an unrouted request raises.
"""

from __future__ import annotations

import json
import threading
import time as _real_time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

# Modules whose ``time`` name is replaced so their sleeps are recorded and instant.
_TIME_PATCHED_MODULES = (
    "geoparquet_io.core.http_retry",
    "geoparquet_io.core.wfs",
)

# The seams that hand out the shared client. Each entry is
# (module, getter attribute, reset attribute).
_CLIENT_SEAMS = (
    ("geoparquet_io.core.http_retry", "get_shared_http_client", "reset_http_client"),
    ("geoparquet_io.core.wfs", "get_shared_http_client", None),
)


@dataclass(frozen=True)
class RecordedRequest:
    """One request as the transport actually saw it."""

    method: str
    url: str
    path: str
    multi_params: dict[str, list[str]]
    headers: dict[str, str]
    content: bytes
    timeout: float | None

    @property
    def params(self) -> dict[str, str]:
        """The query string as a single-valued dict (last value wins)."""
        return {key: values[-1] for key, values in self.multi_params.items()}

    @property
    def form(self) -> dict[str, str]:
        """A ``application/x-www-form-urlencoded`` body as a dict."""
        parsed = parse_qs(self.content.decode("utf-8"), keep_blank_values=True)
        return {key: values[-1] for key, values in parsed.items()}

    def __str__(self) -> str:  # pragma: no cover - debugging aid
        return f"{self.method} {self.url}"


#: A reply is a callable ``(RecordedRequest) -> httpx.Response`` -- so a reply
#: can read the query the extractor sent -- or an exception instance to raise.
ReplyBuilder = Callable[["RecordedRequest"], httpx.Response]
Reply = ReplyBuilder | BaseException


def reply(
    status: int = 200,
    *,
    content: bytes = b"",
    content_type: str | None = None,
    headers: dict[str, str] | None = None,
) -> ReplyBuilder:
    """A reply factory. Every helper below is a thin wrapper over this one."""
    merged = dict(headers or {})
    if content_type is not None:
        merged.setdefault("content-type", content_type)

    def _build(_request: RecordedRequest) -> httpx.Response:
        return httpx.Response(status, content=content, headers=merged)

    return _build


def json_reply(payload: Any, status: int = 200, **kwargs: Any) -> ReplyBuilder:
    """An ``application/json`` reply carrying ``payload``."""
    return reply(
        status,
        content=json.dumps(payload).encode("utf-8"),
        content_type="application/json",
        **kwargs,
    )


def geojson_reply(payload: Any, status: int = 200, **kwargs: Any) -> ReplyBuilder:
    """A reply with the ``application/geo+json`` content type WFS dispatches on."""
    return reply(
        status,
        content=json.dumps(payload).encode("utf-8"),
        content_type="application/geo+json",
        **kwargs,
    )


def xml_reply(body: bytes, status: int = 200, **kwargs: Any) -> ReplyBuilder:
    """A ``text/xml`` reply -- WFS ``resultType=hits`` and GML both arrive this way."""
    return reply(status, content=body, content_type="text/xml", **kwargs)


def html_reply(
    body: bytes = b"<html>blocked</html>", status: int = 200, **kwargs: Any
) -> ReplyBuilder:
    """An HTML error/block page returned with a 200, as WAFs and proxies do."""
    return reply(status, content=body, content_type="text/html", **kwargs)


def bytes_reply(
    body: bytes, status: int = 200, content_type: str = "application/octet-stream"
) -> ReplyBuilder:
    """An opaque body with an explicit content type."""
    return reply(status, content=body, content_type=content_type)


def error_reply(
    status: int,
    *,
    retry_after: str | int | None = None,
    body: bytes = b"upstream error",
    content_type: str = "text/plain",
) -> ReplyBuilder:
    """An error status, optionally carrying ``Retry-After``.
    ``retry_after`` is passed through verbatim, as seconds (``"120"``) or an HTTP-date.
    """
    headers = {} if retry_after is None else {"Retry-After": str(retry_after)}
    return reply(status, content=body, content_type=content_type, headers=headers)


def timeout_error(message: str = "read timed out") -> httpx.TimeoutException:
    """A transport timeout, as httpx raises it."""
    return httpx.ReadTimeout(message)


def connect_error(message: str = "connection refused") -> httpx.ConnectError:
    """A connection failure (an ``httpx.NetworkError`` subclass)."""
    return httpx.ConnectError(message)


def protocol_error(message: str = "server disconnected") -> httpx.RemoteProtocolError:
    """A mid-response disconnect — the error that resets the connection pool."""
    return httpx.RemoteProtocolError(message)


#: A route matcher: a substring of the URL, or a predicate over the request.
Matcher = str | Callable[[RecordedRequest], bool]


@dataclass
class _Route:
    matcher: Matcher
    replies: list[Reply]
    calls: int = 0

    def matches(self, recorded: RecordedRequest) -> bool:
        if callable(self.matcher):
            return bool(self.matcher(recorded))
        return self.matcher in recorded.url

    def next_reply(self) -> Reply:
        """The next reply in sequence; the last one repeats. Call under the lock."""
        chosen = self.replies[min(self.calls, len(self.replies) - 1)]
        self.calls += 1
        return chosen


class _TimeShim:
    """``time`` with a recording, instant ``sleep``. Everything else is real."""

    def __init__(self, sink: list[float]) -> None:
        self._sink = sink

    def sleep(self, seconds: float) -> None:
        self._sink.append(seconds)

    def __getattr__(self, name: str) -> Any:
        return getattr(_real_time, name)


@dataclass
class FakeTransport:
    """Records every request the extractors issue and answers them by route."""

    routes: list[_Route] = field(default_factory=list)
    requests: list[RecordedRequest] = field(default_factory=list)
    sleeps: list[float] = field(default_factory=list)
    client_timeouts: list[float] = field(default_factory=list)
    resets: int = 0
    #: A cap, so an extractor that stops advancing its offset fails instead of hanging.
    max_requests: int = 500
    # The parallel ArcGIS path issues requests from a thread pool; the lock
    # makes "the first two requests get the failure" mean exactly that.
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    # -- setup ------------------------------------------------------------
    @classmethod
    def install(cls, monkeypatch: pytest.MonkeyPatch) -> FakeTransport:
        """Redirect the shared HTTP client and the retry sleeps at this test."""
        fake = cls()
        # Like the real singleton, the client keeps the first caller's timeout until a reset, so the
        # recorded ``timeout`` is what production would apply.
        pool: dict[str, httpx.Client] = {}

        def _get_client(timeout: float = 60.0, **_kwargs: Any) -> httpx.Client:
            fake.client_timeouts.append(timeout)
            if "client" not in pool:
                pool["client"] = httpx.Client(
                    transport=httpx.MockTransport(fake._handle),
                    follow_redirects=True,
                    timeout=timeout,
                )
            return pool["client"]

        def _reset() -> None:
            fake.resets += 1
            pool.pop("client", None)

        for module_name, getter, resetter in _CLIENT_SEAMS:
            monkeypatch.setattr(f"{module_name}.{getter}", _get_client)
            if resetter is not None:
                monkeypatch.setattr(f"{module_name}.{resetter}", _reset)

        shim = _TimeShim(fake.sleeps)
        for module_name in _TIME_PATCHED_MODULES:
            monkeypatch.setattr(f"{module_name}.time", shim)

        return fake

    def respond(self, matcher: Matcher, *replies: Reply) -> FakeTransport:
        """Answer requests matching ``matcher`` with ``replies``, in order; the last reply repeats.
        Routes are tried in registration order. A callable gets the :class:`RecordedRequest`.
        """
        if not replies:
            raise ValueError("respond() needs at least one reply")
        self.routes.append(_Route(matcher, list(replies)))
        return self

    # -- inspection -------------------------------------------------------
    @property
    def last(self) -> RecordedRequest:
        """The most recent request. Fails the test if nothing was issued."""
        assert self.requests, "no HTTP request was issued"
        return self.requests[-1]

    def matching(self, matcher: Matcher) -> list[RecordedRequest]:
        """Every recorded request matching ``matcher``."""
        probe = _Route(matcher, [reply()])
        return [recorded for recorded in self.requests if probe.matches(recorded)]

    def param_series(self, name: str) -> list[str | None]:
        """One query parameter's value across every request, in order."""
        return [recorded.params.get(name) for recorded in self.requests]

    # -- the transport itself ---------------------------------------------
    def _handle(self, request: httpx.Request) -> httpx.Response:
        recorded = _record(request)
        with self._lock:
            self.requests.append(recorded)
            if len(self.requests) > self.max_requests:
                raise AssertionError(
                    f"{len(self.requests)} requests and counting -- the extractor is looping; "
                    f"last: {recorded}"
                )
            chosen = self._choose(recorded)
        if isinstance(chosen, BaseException):
            raise chosen
        return chosen(recorded)

    def _choose(self, recorded: RecordedRequest) -> Reply:
        for route in self.routes:
            if route.matches(recorded):
                return route.next_reply()
        raise AssertionError(
            f"unrouted request: {recorded}\n"
            f"registered routes: {[route.matcher for route in self.routes]}"
        )


def _record(request: httpx.Request) -> RecordedRequest:
    parts = urlsplit(str(request.url))
    timeouts = request.extensions.get("timeout") or {}
    return RecordedRequest(
        method=request.method,
        url=str(request.url),
        path=parts.path,
        multi_params=parse_qs(parts.query, keep_blank_values=True),
        headers={key.lower(): value for key, value in request.headers.items()},
        content=request.content,
        timeout=timeouts.get("read"),
    )


def wfs_capabilities(
    monkeypatch: pytest.MonkeyPatch,
    xml: bytes | dict[str, bytes],
    schema: dict[str, Any] | Iterable[tuple[str, dict[str, Any]]] | None = None,
) -> list[str]:
    """Serve OWSLib canned capabilities from ``xml`` (one document or ``{version: document}``).
    Returns the versions OWSLib asked for, in order. ``schema=None`` makes ``get_schema()`` raise.
    """
    from owslib.wfs import WebFeatureService as _real

    documents = {"*": xml} if isinstance(xml, bytes) else dict(xml)
    asked: list[str] = []

    def _factory(url: str, version: str = "1.0.0", **kwargs: Any):
        asked.append(version)
        document = documents.get(version, documents.get("*"))
        if document is None:
            raise ConnectionError(f"no capabilities canned for WFS {version}")
        service = _real(url=url, version=version, xml=document, **kwargs)
        service.get_schema = _schema_reader(schema)  # type: ignore[method-assign]
        return service

    monkeypatch.setattr("owslib.wfs.WebFeatureService", _factory)
    return asked


def _schema_reader(
    schema: dict[str, Any] | Iterable[tuple[str, dict[str, Any]]] | None,
) -> Callable[[str], dict[str, Any] | None]:
    if schema is None:

        def _raise(_typename):
            raise ConnectionError("DescribeFeatureType unavailable")

        return _raise

    table = dict(schema) if not isinstance(schema, dict) else schema
    if "properties" in table or "geometry" in table:
        return lambda _typename: table
    return lambda typename: table.get(typename)
