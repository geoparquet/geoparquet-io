"""Framework-agnostic exceptions for geoparquet-io core modules.

Core must NOT import or raise click exceptions: cli/exception_handler.py converts these.
"""

from __future__ import annotations

import enum
import json
import re
import socket
import xml.etree.ElementTree  # nosec B405 -- only classifies ParseError; never parses XML
from collections.abc import Sequence
from typing import NamedTuple, TypeGuard


def _url_without_credentials(url: str) -> str:
    """Remove URL secrets from diagnostic text, including malformed URLs.

    Deliberately over-redacts through the last @: a leaked password may hold an unescaped slash.
    """

    parts = re.split(r"(\s+)", url)
    for i, token in enumerate(parts):
        scheme = token.find("://")
        if scheme == -1:
            continue
        start = scheme + 3
        last_at = token.rfind("@", start)
        if last_at != -1:
            # A query/fragment @ makes even the apparent hostname secret.
            prefix = token[start:last_at]
            if "?" in prefix or "#" in prefix:
                token = token[:start] + "[redacted]"
            else:
                token = token[:start] + "[redacted]@" + token[last_at + 1 :]
        prefix, token = token[:start], token[start:]
        path, query, parameters = token.partition("?")
        # A question mark in a filename glob is not a parameter list.
        parts[i] = prefix + (path if query and "=" in parameters else token).split("#", 1)[0]
    return "".join(parts)


def sanitize_url_for_logging(url: str) -> str:
    """Remove credentials and query params from a URL for safe logging.

    Truncates a long path but keeps its filename.
    """
    if not url:
        return url
    url = _url_without_credentials(url)
    # A directory URL ends in "/" and has no filename to keep: truncating it would leave
    # `s3://bucket/datasets/.../`, which names nothing.
    parts = url.split("/")
    if len(parts) > 5 and parts[-1]:
        return "/".join(parts[:4]) + "/..." + "/" + parts[-1]
    return url


#: A complete ANSI escape sequence, removed whole so no readable tail is left
#: behind when the introducing ESC goes.
_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")

#: Keep boundaries when removing terminal controls; tabs/newlines already separate tokens.
_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")


_CREDENTIAL_PAIR = re.compile(
    r"(?i:(?<![\w.-])([\"']?(?:api[_-]?key|token|access_token|secret|password|"
    r"passwd|signature|credential|authorization|x-amz-signature|x-amz-credential|"
    r"x-amz-security-token)[\"']?\s*[=:]\s*)"
    r"(?:bearer\s+|basic\s+)?(?:\"(?:[^\"\\]|\\(?:[\s\S]|$))*(?:\"|$)|"
    r"'(?:[^'\\]|\\(?:[\s\S]|$))*(?:'|$)|"
    r"[^\s\"',;&\]}>]+))"
)


#: DuckDB cuts a long statement on the left of its error snippet, so what follows
#: the dots can be the tail of a signed URL with neither scheme nor key to spot it by.
_CUT_SQL_SNIPPET = re.compile(r"(LINE \d+: \.\.\.)'?(?:''|[^\s'])+")


def redact_credentials(text: str) -> str:
    """Best-effort diagnostic redaction: normalize, strip URL secrets, then named values."""
    text = _CONTROL_CHARS.sub(" ", _ANSI_ESCAPE.sub("", text))
    text = _CUT_SQL_SNIPPET.sub(r"\1[redacted]", text)
    text = _url_without_credentials(text)
    return _CREDENTIAL_PAIR.sub(lambda match: f"{match.group(1)}***", text)


def clean_error_text(text: str) -> str:
    """Clean text that reaches a user, a log line or a gpio error.

    Removes URL credentials and query strings, ANSI escapes and controls except tab and newline.
    """
    if not text:
        return text
    return redact_credentials(text)


class GeoParquetError(Exception):
    """Base exception for all geoparquet-io errors."""

    def __init__(self, message: str) -> None:
        # The one place a gpio error's text is cleaned, so ``str(error)`` is safe for the CLI
        # and the API alike.
        self.message = clean_error_text(message)
        super().__init__(self.message)


class FileNotFoundGeoParquetError(GeoParquetError):
    """Raised when a required file or path is not found."""

    def __init__(self, path: str, detail: str | None = None) -> None:
        self.path = path  # Original path for programmatic access
        msg = f"File not found: {path}"
        if detail:
            msg = f"{msg} - {detail}"
        super().__init__(msg)


class InvalidParameterError(GeoParquetError):
    """Raised when a function parameter has an invalid value."""

    def __init__(self, param_name: str, reason: str) -> None:
        self.param_name = param_name
        self.reason = clean_error_text(reason)
        super().__init__(f"Invalid parameter '{param_name}': {self.reason}")


class RemoteAccessError(GeoParquetError):
    """Raised when remote file access (S3/GCS/Azure) fails."""

    def __init__(self, url: str, reason: str) -> None:
        self.url = clean_error_text(url)
        self.reason = clean_error_text(reason)
        super().__init__(f"Remote access error for {self.url}: {self.reason}")


class GeometryError(GeoParquetError):
    """Raised when geometry column operations fail."""

    pass


class PartitionError(GeoParquetError):
    """Raised when partitioning operations fail.

    ``result`` is the partial run of a directory sub-partition, None for a single file.
    """

    def __init__(self, message: str, result: dict | None = None) -> None:
        super().__init__(message)
        self.result = result


class ValidationError(GeoParquetError):
    """Raised when GeoParquet validation fails."""

    pass


class VariantExportError(GeoParquetError):
    """Raised when this DuckDB cannot export a VARIANT column over Arrow; 1.5 cannot, 2.0 can.

    Pass ``geoparquet_version`` only when that version is what chose the Arrow strategy.
    """

    def __init__(
        self,
        columns: Sequence[str],
        strategy: str,
        geoparquet_version: str | None = None,
        duckdb_version: str | None = None,
    ) -> None:
        self.columns = list(columns)
        self.strategy = strategy
        self.geoparquet_version = geoparquet_version
        named = ", ".join(repr(column) for column in self.columns)
        # No column name to give is still singular ("A column holds..."), not
        # "a column" glued onto the plural branch below ("Columns a column hold...").
        if not self.columns:
            subject = "A column"
            verb = "holds"
        elif len(self.columns) == 1:
            subject = f"Column {named}"
            verb = "holds"
        else:
            subject = f"Columns {named}"
            verb = "hold"
        duckdb_named = f" ({duckdb_version})" if duckdb_version else ""
        # The two ways out, and which one to reach for first: a version that
        # routed the write here has to change before the strategy can.
        if geoparquet_version:
            change = (
                f"GeoParquet {geoparquet_version} output is written by that strategy, so "
                "the version is what needs the export here: write another "
                "--geoparquet-version to use the default write strategy (duckdb-kv), "
            )
        else:
            change = "Write with the default write strategy (duckdb-kv), "
        super().__init__(
            f"{subject} {verb} VARIANT values, which this DuckDB"
            f"{duckdb_named} cannot export over Arrow, and the {strategy} write strategy "
            f"writes through that export. {change}which carries a VARIANT column through "
            "without crossing Arrow, or use DuckDB 2.0, which exports VARIANT as the "
            "arrow.parquet.variant extension type."
        )


# DuckDB's text for "not published for your DuckDB". Only the 404 is a signal: an offline error
# also says "Failed to download extension". 2.0's community a5 stub gives the second phrase.
_NOT_PUBLISHED_SIGNATURES = ("http 404", "not the duckdb community repository")


def is_unpublished_extension_error(exc: BaseException | str | None) -> bool:
    """True when `exc` carries DuckDB's "not published for this version" signature.

    Must not match gpio's own wording, which is on every :class:`ExtensionUnavailableError`.
    """
    if exc is None:
        return False
    if isinstance(exc, str):
        blob = exc.lower()
    else:
        parts: list[str] = []
        seen: set[int] = set()
        cur: BaseException | None = exc
        while cur is not None and id(cur) not in seen:
            seen.add(id(cur))
            parts.append(str(cur))
            cur = cur.__cause__ or cur.__context__
        blob = " ".join(parts).lower()
    return any(sig in blob for sig in _NOT_PUBLISHED_SIGNATURES)


# Shown only when the extension really is unpublished. Add an entry only for what the
# generic message cannot say.
_UNPUBLISHED_EXTENSION_HINTS = {
    "a5": (
        "For DuckDB 2.0 and later, gpio installs a5 automatically from the "
        "Query.Farm extension repository (https://duckdb-extensions.query.farm), "
        "where its maintainers publish it; the community registry carries only "
        "a stub. This failure means the Query.Farm install itself did not "
        "produce a loadable a5: either no build is published there for this "
        "DuckDB version and platform, or a community stub installed outside "
        "gpio was loaded."
    ),
    "geography": (
        "'geography' is published for gpio's whole DuckDB range on mainstream "
        "platforms (Linux/macOS amd64+arm64, Windows amd64), so a 404 here "
        "means a platform the registry carries no community builds for "
        "(Windows ARM, musl/Alpine, a source-built DuckDB) or a proxy "
        "answering in the registry's place. For a hierarchical cell index "
        "meanwhile, use `gpio add a5` or `gpio partition a5`."
    ),
}


#: The extension name inside DuckDB's download failure, e.g. ``Failed to
#: download extension "geography" at URL "..." (HTTP 404)``.
_EXTENSION_NAME_IN_ERROR = re.compile(r'extension\s+"([^"]+)"')


def unpublished_extension_hint(exc: BaseException | str | None) -> str | None:
    """Guidance to append for DuckDB's "not published for this version" 404, or ``None``.

    Needed because that ``HTTPException`` otherwise reads as an unreachable input file.
    """
    if not is_unpublished_extension_error(exc):
        return None
    match = _EXTENSION_NAME_IN_ERROR.search(exc if isinstance(exc, str) else str(exc))
    if match is None:
        return None
    name = match.group(1)
    listing = f"https://community-extensions.duckdb.org/extensions/{name}.html"
    hint = (
        f"This is the extension registry answering, not your input file: community "
        f"extensions are built per DuckDB release, and '{name}' is not published for "
        f"this one (see {listing})."
    )
    extra = _UNPUBLISHED_EXTENSION_HINTS.get(name)
    return f"{hint} {extra}" if extra else hint


#: How DuckDB 1.5 (first line) and 2.0 (all) word a geometry value they cannot decode.
_BAD_WKB_TEXT = re.compile(
    r"(?:Unexpected|Skipping beyond) end of binary data at position|Unsupported geometry type in WKB"
    r"|Unsupported geometry flag \d+ in WKB|Unexpected trailing data at position"
    r"|inconsistent Z/M dimensions|Unexpected geometry type \d+ in a collection"
)


def unreadable_wkb_hint(exc: BaseException) -> str | None:
    """What DuckDB's WKB decoding error means and where to find the row, or ``None``."""
    # The curved-geometry error quotes DuckDB's text, but says what to do itself.
    if not _BAD_WKB_TEXT.search(str(exc)) or "CONVERT_TO_LINEAR" in str(exc):
        return None
    return (
        "A geometry value in the input is empty, damaged or of a type DuckDB cannot read. "
        "For a Parquet input, 'gpio check spec' counts such values and names the first row."
    )


class ExtensionUnavailableError(GeoParquetError):
    """Raised when a required DuckDB community extension cannot be installed/loaded.

    Such extensions are built per DuckDB release, so a new release may not have one yet.
    """

    def __init__(
        self,
        name: str,
        duckdb_version: str,
        detail: str | None = None,
        feature: str | None = None,
        query_farm: bool = False,
    ) -> None:
        """``query_farm``: the install went to the Query.Farm repository.

        Its guidance must name https://duckdb-extensions.query.farm, not the community registry.
        """
        self.name = name
        self.duckdb_version = duckdb_version
        self.feature = feature
        self.query_farm = query_farm
        self.unpublished = is_unpublished_extension_error(detail)
        subject = f"'{feature}' requires" if feature else "This operation requires"
        listing = f"https://community-extensions.duckdb.org/extensions/{name}.html"
        msg = (
            f"{subject} the DuckDB community extension '{name}', which could not "
            f"be loaded for DuckDB {duckdb_version}."
        )
        if self.unpublished:
            # DuckDB said "not published for this version" outright.
            msg += (
                f" Community extensions are built per DuckDB release, and '{name}' "
                f"is not published for this one (see {listing})."
            )
            hint = _UNPUBLISHED_EXTENSION_HINTS.get(name)
            if hint:
                msg = f"{msg} {hint}"
        elif detail:
            # A failure that is NOT a 404: do not blame the extension registry,
            # and name the registry this install actually talked to.
            registry = (
                "https://duckdb-extensions.query.farm"
                if query_farm
                else "https://community-extensions.duckdb.org"
            )
            msg += (
                " This is not the 'not published for this DuckDB version' 404, so "
                f"check that {registry} is reachable "
                "from here (proxy, firewall, offline)."
            )
        else:
            # No underlying error to reason from: state the possibility, claim nothing.
            msg += (
                f" Community extensions are built per DuckDB release, so '{name}' "
                f"may not be published for this version yet (see {listing})."
            )
        if detail:
            msg = f"{msg} Original error: {detail}"
        super().__init__(msg)


class OptionalDependencyError(GeoParquetError):
    """Raised when an optional Python package a command needs is not installed.

    The message carries the exact install commands for the missing package.
    """


class BatchTooLargeError(GeoParquetError):
    """Raised when a server refused a page of features because of its size.

    The caller should retry the same offset with a smaller batch.
    """

    def __init__(self, url: str, batch_size: int, reason: str) -> None:
        self.url = clean_error_text(url)
        self.batch_size = batch_size
        self.reason = clean_error_text(reason)
        super().__init__(f"Batch size {batch_size} too large for {self.url}: {self.reason}")


# Classify on exception type and structured fields, not message text: a message embeds the
# request URL, and so the user's own layer name, filter and API key.


class FailureKind(enum.Enum):
    """What kind of failure a caught exception was."""

    #: Happened on this machine (memory, interrupt, a bad query of our own);
    #: no response exists to classify and retrying cannot help.
    LOCAL = "local"
    #: The request timed out.
    TIMEOUT = "timeout"
    #: No connection was made: refused, DNS, reset, protocol error.
    UNREACHABLE = "unreachable"
    #: The server answered with an HTTP status (see ``FailureClass.status``).
    HTTP_STATUS = "http_status"
    #: The server answered but the body could not be parsed.
    MALFORMED_RESPONSE = "malformed_response"
    #: The file is not Parquet at all (wrong format, truncated, no magic bytes).
    NOT_PARQUET = "not_parquet"
    #: Not recognised; the caller keeps its generic message.
    UNKNOWN = "unknown"


class FailureClass(NamedTuple):
    """The verdict of :func:`classify_failure`."""

    kind: FailureKind
    status: int | None = None


def _status_of(exc: BaseException) -> int | None:
    """The HTTP status a library exception carries as a structured field, or None.

    ``duckdb.HTTPException.status_code`` is 0 when the request got no status, which reads as None.
    """
    response = getattr(exc, "response", None)
    code = getattr(response, "status_code", None)
    if code is None:
        code = getattr(exc, "status_code", None)
    if isinstance(code, int) and not isinstance(code, bool) and code > 0:
        return code
    return None


#: DuckDB's and pyarrow's phrases for "this is not a Parquet file": neither gives a
#: structured field. Ask :func:`classify_failure`, do not copy this.
_NOT_PARQUET_TEXT = re.compile(
    r"no magic bytes found|not a parquet file|magic bytes not found|too small to be a parquet"
    r"|smaller than the minimum file footer",
    re.IGNORECASE,
)

#: A quoted run or a URL: user-chosen text inside a DuckDB message. Removed first, so a
#: file or table *named* "forbidden" cannot decide the verdict.
_USER_TEXT_IN_MESSAGE = re.compile(r"'[^']*'|\"[^\"]*\"|" + r"\S*://\S*")
_HTTP_STATUS_TEXT = re.compile(r"\(HTTP (\d{3})\)|\bHTTP(?: error)?[ :]+(\d{3})\b", re.IGNORECASE)


def _duckdb_io_verdict(exc: BaseException) -> FailureClass | None:
    """DuckDB's remote-read failure, read from its text, which is its only account of the cause.

    Only for DuckDB's IO exception types; the user's own path, URL and SQL are cut out first.
    """
    import duckdb

    if not isinstance(exc, (duckdb.IOException, duckdb.HTTPException)):
        return None
    text = _USER_TEXT_IN_MESSAGE.sub(" ", str(exc))
    match = _HTTP_STATUS_TEXT.search(text)
    if match:
        return FailureClass(FailureKind.HTTP_STATUS, int(match.group(1) or match.group(2)))
    lowered = text.lower()
    if "unauthorized" in lowered:
        return FailureClass(FailureKind.HTTP_STATUS, 401)
    if "forbidden" in lowered or "access denied" in lowered:
        return FailureClass(FailureKind.HTTP_STATUS, 403)
    if "not found" in lowered or "does not exist" in lowered:
        return FailureClass(FailureKind.HTTP_STATUS, 404)
    if "timeout" in lowered or "timed out" in lowered:
        return FailureClass(FailureKind.TIMEOUT)
    if "unable to connect" in lowered or "connection" in lowered:
        return FailureClass(FailureKind.UNREACHABLE)
    return None


def _is_not_parquet(exc: BaseException) -> bool:
    import duckdb
    import pyarrow as pa

    return isinstance(exc, (duckdb.Error, pa.ArrowException, OSError)) and bool(
        _NOT_PARQUET_TEXT.search(str(exc))
    )


def _classify_one(exc: BaseException) -> FailureClass:
    import duckdb

    if isinstance(exc, (MemoryError, KeyboardInterrupt, SystemExit)):
        return FailureClass(FailureKind.LOCAL)
    if _is_not_parquet(exc):
        return FailureClass(FailureKind.NOT_PARQUET)
    if isinstance(exc, _local_duckdb_errors(duckdb)):
        return FailureClass(FailureKind.LOCAL)

    status = _status_of(exc)
    if status is not None:
        return FailureClass(FailureKind.HTTP_STATUS, status)

    # httpx / requests are matched by class lineage, not imported: this module
    # classifies their errors, it is not an HTTP client.
    if (
        isinstance(exc, TimeoutError)
        or _derives_from(exc, "httpx", "TimeoutException")
        or (_derives_from(exc, "requests", "Timeout"))
    ):
        return FailureClass(FailureKind.TIMEOUT)
    if (
        isinstance(exc, (ConnectionError, socket.gaierror))
        or _derives_from(exc, "httpx", "TransportError")
        or _derives_from(exc, "requests", "ConnectionError")
    ):
        return FailureClass(FailureKind.UNREACHABLE)
    if isinstance(exc, _MALFORMED_RESPONSE_TYPES) or _derives_from(exc, "lxml", "XMLSyntaxError"):
        return FailureClass(FailureKind.MALFORMED_RESPONSE)
    verdict = _duckdb_io_verdict(exc)
    if verdict is not None:
        return verdict
    return FailureClass(FailureKind.UNKNOWN)


def _derives_from(exc: BaseException, package: str, class_name: str) -> bool:
    """Whether ``exc`` is ``<package>...<class_name>`` or a subclass, without importing it."""
    return any(
        base.__name__ == class_name and base.__module__.split(".")[0] == package
        for base in type(exc).__mro__
    )


def _local_duckdb_errors(duckdb) -> tuple[type[BaseException], ...]:
    return (
        duckdb.OutOfMemoryException,
        duckdb.InterruptException,
        duckdb.BinderException,
        duckdb.CatalogException,
        duckdb.ParserException,
        duckdb.InvalidInputException,
    )


_MALFORMED_RESPONSE_TYPES: tuple[type[BaseException], ...] = (
    xml.etree.ElementTree.ParseError,
    json.JSONDecodeError,
    UnicodeDecodeError,
)


def classify_failure(exc: BaseException, *, follow_chain: bool = True) -> FailureClass:
    """Classify a caught exception by its type and structured fields.

    With ``follow_chain`` the first recognised link of its cause/context chain decides.
    """
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        verdict = _classify_one(cur)
        if verdict.kind is not FailureKind.UNKNOWN:
            return verdict
        cur = (cur.__cause__ or cur.__context__) if follow_chain else None
    return FailureClass(FailureKind.UNKNOWN)


#: The statuses that are the *caller's* problem and never worth a retry, with the sentence
#: each one gets. WFS, ArcGIS and Carto share it.
FATAL_STATUS_MESSAGES: dict[int, str] = {
    401: "Authentication required for {subject}. {credentials}",
    403: "Access denied to {subject}. {credentials}",
    404: "{subject} not found (404). Check the name and the URL.",
}


def is_auth_status(status: int | None) -> TypeGuard[int]:
    """Whether ``status`` means "this needs a credential" (401 or 403)."""
    return status in (401, 403)


def fatal_status_message(status: int, *, subject: str, credentials: str) -> str | None:
    """The message for a 401/403/404, or ``None`` for any other status.

    ``subject`` is what was asked for; ``credentials`` is the remedy to name for 401/403.
    """
    template = FATAL_STATUS_MESSAGES.get(status)
    if template is None:
        return None
    if status == 404:
        subject = subject[:1].upper() + subject[1:]
    return template.format(subject=subject, credentials=credentials).strip()


def status_message(status: int, *, subject: str, credentials: str, reason: str = "") -> str:
    """The sentence for any HTTP status, fatal or not.

    ``reason`` must be the response's reason phrase, never ``str(exc)``, which has the full URL.
    """
    return fatal_status_message(status, subject=subject, credentials=credentials) or (
        f"HTTP error {status} {reason}".rstrip() + f" for {subject}"
    )


def not_parquet_file_error(path: str | None) -> GeoParquetError:
    """The one answer to "this file is not Parquet", naming the file."""
    subject = f"The file '{path}'" if path else "This file"
    if not path or not path.lower().endswith(".parquet"):
        return GeoParquetError(
            f"{subject} is not a Parquet file; this command reads .parquet files. "
            "Use 'gpio convert' to create a proper GeoParquet file."
        )
    return GeoParquetError(
        f"{subject} has a .parquet extension but is not a valid "
        f"Parquet file. It may be a different format (CSV, JSON, etc.) that was "
        f"incorrectly named. Check the file contents or use 'gpio convert' to "
        f"create a proper GeoParquet file."
    )
