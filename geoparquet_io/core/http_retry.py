"""Shared HTTP request utilities and gpio's one retry policy for remote requests."""

from __future__ import annotations

import json
import math
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any, cast

from geoparquet_io.core.exceptions import (
    FATAL_STATUS_MESSAGES,
    BatchTooLargeError,
    FailureKind,
    RemoteAccessError,
    classify_failure,
    status_message,
)
from geoparquet_io.core.logging_config import warn

if TYPE_CHECKING:
    import httpx

# Module-level HTTP client for connection pooling with thread safety
_shared_http_client: httpx.Client | None = None
_http_client_lock = threading.Lock()

# Default timeout and retry settings
DEFAULT_TIMEOUT = 60.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_DELAY = 1.0
#: The remedy a 401/403 names when the caller does not say which options carry a credential.
DEFAULT_CREDENTIALS_HINT = "Check your credentials."

# Statuses worth another attempt: request timeout, rate limit, and every 5xx.
RETRYABLE_STATUSES = frozenset({408, 429})


def is_retryable_status(status: int) -> bool:
    """Whether an HTTP status is transient: 408, 429 or any 5xx."""
    return status in RETRYABLE_STATUSES or 500 <= status < 600


# The HTTP statuses by which a server or proxy refuses a page it could not produce. Not 501,
# 503 or 429, which mean something specific. Applies only when ``batch_size`` is set.
PAGE_REFUSAL_STATUSES = frozenset({500, 502, 504})

# The longest a server's Retry-After is honoured for, so a hostile or confused
# header (or a WAF in front of the server) cannot park the client for a day.
MAX_RETRY_AFTER = 60.0  # seconds


def _retry_after_seconds(value: str, now: datetime | None) -> float | None:
    """Either Retry-After form (RFC 9110) as seconds from now, uncapped."""
    try:
        seconds = float(value)
    except ValueError:
        return _retry_after_date(value, now)
    if not math.isfinite(seconds) or seconds < 0:
        return None
    return seconds


def _retry_after_date(value: str, now: datetime | None) -> float | None:
    """The HTTP-date form as seconds from ``now``, 0 for a date already past."""
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:  # the "-0000" zone; HTTP dates are always UTC
        when = when.replace(tzinfo=UTC)
    current = now or datetime.now(UTC)
    return max(0.0, (when - current).total_seconds())


def parse_retry_after(value: str | None, *, now: datetime | None = None) -> float | None:
    """A server's ``Retry-After`` (seconds or HTTP-date) in seconds, capped at ``MAX_RETRY_AFTER``.
    None when absent or unreadable, so the caller keeps its own backoff.
    """
    text = (value or "").strip()
    if not text:
        return None
    seconds = _retry_after_seconds(text, now)
    if seconds is None:
        return None
    if seconds > MAX_RETRY_AFTER:
        warn(
            f"Server asked to wait {seconds:g}s (Retry-After: {text}), "
            f"capping the wait at {MAX_RETRY_AFTER:g}s"
        )
        return MAX_RETRY_AFTER
    return seconds


def response_retry_after(response: Any) -> float | None:
    """The capped ``Retry-After`` of an httpx response; the one place the header is read."""
    return parse_retry_after(response.headers.get("Retry-After"))


def _json_error_envelope(response: httpx.Response) -> dict[str, Any] | None:
    """The ArcGIS ``{"error": {...}}`` body of an error response, if it has one."""
    try:
        body = response.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    if isinstance(body, dict) and isinstance(body.get("error"), dict):
        return body
    return None


def get_shared_http_client(
    timeout: float = DEFAULT_TIMEOUT,
    http2: bool = False,
    max_connections: int = 50,
) -> httpx.Client:
    """Get or create the shared, thread-safe HTTP client for connection pooling.
    Only the call that creates it sets the options; later values are ignored.
    """
    global _shared_http_client
    import httpx

    with _http_client_lock:
        if _shared_http_client is None:
            _shared_http_client = httpx.Client(
                timeout=timeout,
                follow_redirects=True,
                http2=http2,
                limits=httpx.Limits(
                    max_connections=max_connections,
                    max_keepalive_connections=max_connections,
                ),
            )
        return _shared_http_client


def reset_http_client() -> None:
    """Close the shared HTTP client so a new one can be created. Thread-safe."""
    global _shared_http_client

    with _http_client_lock:
        if _shared_http_client is not None:
            client_to_close = _shared_http_client
            _shared_http_client = None
            client_to_close.close()


def retry_wait(attempt: int, retry_delay: float, retry_after: float | None = None) -> float:
    """Seconds to wait after failed attempt number ``attempt`` (0-based).
    Exponential, at least the server's ``Retry-After``, at most ``MAX_RETRY_AFTER``.
    """
    delay = float(retry_delay * (2**attempt))
    if retry_after is not None:
        delay = max(delay, retry_after)
    return min(delay, MAX_RETRY_AFTER)


@dataclass(frozen=True)
class RetryVerdict:
    """What a caller's ``classify`` decided about one failed attempt.
    ``retry_after`` is in seconds; ``detail`` is handed back to the caller on exhaustion.
    """

    retryable: bool
    retry_after: float | None = None
    reset_client: bool = False
    description: str = ""
    detail: Any = None


class RetryExhaustedError(Exception):
    """Every attempt failed with a retryable error.
    ``last_exception`` is None when no attempt ran.
    """

    def __init__(
        self,
        attempts: int,
        last_exception: BaseException | None,
        verdict: RetryVerdict | None = None,
    ) -> None:
        super().__init__(f"Request failed after {attempts} attempts: {last_exception}")
        self.attempts = attempts
        self.last_exception = last_exception
        self.verdict = verdict


def classify_httpx_error(exc: BaseException) -> RetryVerdict:
    """The default ``classify``: transport failures and 408/429/5xx are retryable."""
    verdict = classify_failure(exc)
    if verdict.kind is FailureKind.HTTP_STATUS and verdict.status is not None:
        response = getattr(exc, "response", None)
        return RetryVerdict(
            is_retryable_status(verdict.status),
            retry_after=response_retry_after(response) if response is not None else None,
            description=f"HTTP {verdict.status}",
        )
    if verdict.kind is FailureKind.TIMEOUT:
        return RetryVerdict(True, description="HTTP timeout")
    if verdict.kind is FailureKind.UNREACHABLE:
        return RetryVerdict(
            True, reset_client=True, description=f"HTTP network error: {type(exc).__name__}"
        )
    return RetryVerdict(False)


def run_with_retry(
    attempt_fn: Callable[[], Any],
    *,
    max_retries: int = DEFAULT_MAX_RETRIES,
    retry_delay: float = DEFAULT_RETRY_DELAY,
    classify: Callable[[BaseException], RetryVerdict] = classify_httpx_error,
) -> Any:
    """Call ``attempt_fn`` until it returns, raising ``RetryExhaustedError`` when every try fails.
    A non-retryable verdict re-raises the original exception; ``classify`` may raise its own.
    """
    last_exception: Exception | None = None
    last_verdict: RetryVerdict | None = None

    for attempt in range(max_retries):
        try:
            return attempt_fn()
        except Exception as exc:  # noqa: BLE001 - classify decides what is transient
            verdict = classify(exc)
            if not verdict.retryable:
                raise
            last_exception, last_verdict = exc, verdict
            if verdict.reset_client:
                reset_http_client()
            if attempt >= max_retries - 1:
                warn(f"{verdict.description} (attempt {attempt + 1}/{max_retries})")
                break
            delay = retry_wait(attempt, retry_delay, verdict.retry_after)
            warn(
                f"{verdict.description} (attempt {attempt + 1}/{max_retries}), "
                f"retrying in {delay:.1f}s..."
            )
            time.sleep(delay)

    raise RetryExhaustedError(max_retries, last_exception, last_verdict) from last_exception


def status_error(
    url: str, response: Any, credentials: str, detail: str | None = None
) -> RemoteAccessError:
    """The user-facing error for an HTTP status that will not be retried further.
    ``detail`` is the server's own explanation, appended when given.
    """
    message = status_message(
        response.status_code,
        subject="the service",
        credentials=credentials,
        reason=getattr(response, "reason_phrase", ""),
    )
    if detail:
        message = f"{message}: {detail}"
    return RemoteAccessError(url, message)


def make_request_with_retry(
    method: str,
    url: str,
    params: dict | None = None,
    data: dict | None = None,
    headers: dict | None = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
    retry_delay: float = DEFAULT_RETRY_DELAY,
    timeout: float = DEFAULT_TIMEOUT,
    parse_json: bool = True,
    batch_size: int | None = None,
    credentials: str = DEFAULT_CREDENTIALS_HINT,
) -> dict[str, Any] | bytes:
    """Make an HTTP request with retries, returning parsed JSON or raw bytes.
    Raises RemoteAccessError, or BatchTooLargeError if a paged request (``batch_size``) is refused.
    """
    import httpx

    # Build headers with compression support
    request_headers = {"Accept-Encoding": "gzip, deflate"}
    if headers:
        request_headers.update(headers)

    def attempt() -> dict[str, Any] | bytes:
        client = get_shared_http_client(timeout=timeout)

        # Pass timeout per request too: the shared client keeps the timeout it was created with,
        # which would silently cap a later, longer one.
        if method == "GET":
            response = client.get(url, params=params, headers=request_headers, timeout=timeout)
        else:
            response = client.post(url, data=data, headers=request_headers, timeout=timeout)

        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as e:
            if _is_page_refusal(e.response.status_code, batch_size) and parse_json:
                if e.response.status_code == 500:
                    envelope = _json_error_envelope(e.response)
                    if envelope is not None:
                        # ArcGIS servers mirror their JSON error code as an HTTP 500, never a
                        # proxy's 502/504, so the caller's classifier decides what it means.
                        return envelope
            raise

        if not parse_json:
            return bytes(response.content)
        try:
            return cast(dict[str, Any], response.json())
        except json.JSONDecodeError as e:
            # Non-JSON, likely an HTML error page. Never put the body in the error, as it may hold
            # tokens; the status code and Content-Type are safe.
            content_type = response.headers.get("content-type", "unknown")
            detail = (
                f"Server returned non-JSON response "
                f"(Content-Type: {content_type}, HTTP {response.status_code}), "
                f"likely an HTML error or block page"
            )
            if batch_size is None:
                # No batch was requested, so reducing the batch size cannot
                # help and BatchTooLargeError would be misleading.
                raise RemoteAccessError(url, detail) from e
            # This is NOT retryable with same params - batch is too large
            raise BatchTooLargeError(url=url, batch_size=batch_size, reason=detail) from e

    try:
        return cast(
            "dict[str, Any] | bytes",
            run_with_retry(attempt, max_retries=max_retries, retry_delay=retry_delay),
        )
    except _request_failure_types() as e:
        error, cause = final_request_error(
            url, e, max_retries=max_retries, credentials=credentials, batch_size=batch_size
        )
        raise error from cause


def _request_failure_types() -> tuple[type[Exception], ...]:
    """The terminal failures from a request attempt run through the retry owner."""
    import httpx

    return httpx.HTTPStatusError, RetryExhaustedError


def final_request_error(
    url: str,
    failure: BaseException,
    *,
    max_retries: int,
    credentials: str,
    batch_size: int | None = None,
) -> tuple[RemoteAccessError | BatchTooLargeError, BaseException | None]:
    """The user-facing error (and its chained cause) for a ``run_with_retry`` failure.
    ``failure`` is a non-retryable ``HTTPStatusError`` or a ``RetryExhaustedError``.
    """
    import httpx

    if isinstance(failure, httpx.HTTPStatusError):
        return status_error(url, failure.response, credentials), _cause(failure)
    last = failure.last_exception if isinstance(failure, RetryExhaustedError) else failure
    if isinstance(last, httpx.HTTPStatusError):
        status = last.response.status_code
        if _is_page_refusal(status, batch_size):
            # ArcGIS Server answers a page it cannot serialize with 500 + HTML, and a proxy with
            # 502/504. Only a smaller page can help, which is the caller's batch-size ladder.
            return (
                BatchTooLargeError(
                    url=url,
                    batch_size=cast(int, batch_size),  # _is_page_refusal says it is set
                    reason=f"HTTP {status} persisted after {max_retries} attempts",
                ),
                last,
            )
        return status_error(url, last.response, credentials), _cause(last)
    return RemoteAccessError(url, f"Request failed after {max_retries} attempts: {last}"), last


def _is_page_refusal(status: int, batch_size: int | None) -> bool:
    return batch_size is not None and status in PAGE_REFUSAL_STATUSES


def _cause(exc: Any) -> Any:
    """The chained cause of a status error: none for the fixed fatal-status messages."""
    return None if exc.response.status_code in FATAL_STATUS_MESSAGES else exc
