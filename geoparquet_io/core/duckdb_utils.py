"""DuckDB connection management utilities, importable without duckdb installed."""

from __future__ import annotations

import atexit
import datetime
import errno
import functools
import hashlib
import inspect
import itertools
import json
import os
import re
import shutil
import tempfile
import threading
import uuid
import weakref
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, BinaryIO, TypeVar

if TYPE_CHECKING:
    import duckdb
    import pyarrow as pa

from geoparquet_io.core.column_selection import refuse_case_twins
from geoparquet_io.core.edges import (
    PLANAR,
    geoarrow_edge_type,
    geoarrow_type_edges,
    is_geodesic,
    without_edges,
)
from geoparquet_io.core.exceptions import (
    ExtensionUnavailableError,
    GeoParquetError,
    ValidationError,
)
from geoparquet_io.core.file_utils import (
    _SPILL_LOCK_NAME,
    _process_is_alive,
    _spill_base_lock,
    _spill_lock,
    sweep_orphaned_dirs,
)
from geoparquet_io.core.logging_config import debug, warn
from geoparquet_io.core.parquet_schema import root_schema_columns
from geoparquet_io.core.remote import is_s3_url, needs_httpfs
from geoparquet_io.core.sizing import nudged_size

# Per-bucket cache for S3 buckets that require authentication
# Buckets not in this set are accessed without credentials (works for public buckets)
_s3_cache_lock = threading.Lock()
_s3_buckets_needing_auth: set[str] = set()

# Ambient S3 config, set once at the CLI/API boundary via s3_config_scope().
# A ContextVar isolates concurrent async/threaded scopes.
_active_s3_config: ContextVar[dict | None] = ContextVar("_active_s3_config", default=None)


@contextmanager
def s3_config_scope(s3_config: dict):
    """Set ambient S3 config for all get_duckdb_connection() calls within this scope.
    Nested scopes merge, the inner one winning, and the config is restored on exit.
    """
    current = _active_s3_config.get() or {}
    merged = {**current, **s3_config}
    token = _active_s3_config.set(merged)
    try:
        yield
    finally:
        _active_s3_config.reset(token)


_F = TypeVar("_F", bound=Callable[..., Any])


def uses_aws_profile(func: _F) -> _F:
    """Run ``func`` with its ``profile`` as the ambient AWS profile, if an argument is an S3 URL.
    A worker thread started inside does not see it; run it in ``contextvars.copy_context()``.
    """
    signature = inspect.signature(func)
    if not {"profile", "remote", "write"} & set(signature.parameters):
        raise TypeError(f"{func.__qualname__} has no 'profile', 'remote' or 'write' parameter")

    @functools.wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        arguments = signature.bind_partial(*args, **kwargs).arguments
        # A driver that takes RemoteOptions or WriteOptions carries the profile there
        # rather than in a parameter of its own.
        profile = (
            arguments.get("profile")
            or getattr(arguments.get("remote"), "profile", None)
            or getattr(getattr(arguments.get("write"), "remote", None), "profile", None)
        )
        if not profile or not _any_s3_url(arguments.values()):
            return func(*args, **kwargs)
        with s3_config_scope({"profile": profile, "profile_from_env": False}):
            return func(*args, **kwargs)

    return wrapper  # type: ignore[return-value]


def _any_s3_url(values: Iterable[Any]) -> bool:
    """Whether any value, or any item of a list/tuple value, is an S3 URL."""
    for value in values:
        items = value if isinstance(value, (list, tuple)) else (value,)
        if any(is_s3_url(item) for item in items):
            return True
    return False


# Without CHAIN, duckdb-aws reads only the config file and drops SSO and credential_process.
# env is left out so an explicit profile beats env keys. Assume-role source_profile is ignored.
_NAMED_PROFILE_CHAIN = "config;process;sso"


def _resolve_s3_settings(
    s3_endpoint: str | None, s3_region: str | None, s3_use_ssl: bool | None
) -> dict:
    """The S3 settings a connection gets: explicit kwargs over the ambient scope.
    Build both ``SET s3_*`` and the secret from this dict: a secret's values beat ``SET``.
    """
    ambient = _active_s3_config.get() or {}
    explicit_profile = None if ambient.get("profile_from_env") else ambient.get("profile")
    return {
        "profile": explicit_profile,
        "endpoint": s3_endpoint if s3_endpoint is not None else ambient.get("s3_endpoint"),
        "region": s3_region if s3_region is not None else ambient.get("s3_region"),
        "use_ssl": s3_use_ssl if s3_use_ssl is not None else ambient.get("s3_use_ssl"),
    }


def _s3_secret_sql(settings: Mapping[str, Any]) -> str:
    """The ``CREATE SECRET`` statement for the AWS credential chain.
    It must carry the endpoint and region, because a secret's own defaults beat ``SET``.
    """
    params = ["TYPE s3", "PROVIDER credential_chain", "VALIDATION 'none'"]
    profile = settings.get("profile")
    if profile:
        params.append(f"CHAIN '{_NAMED_PROFILE_CHAIN}'")
        params.append(f"PROFILE {sql_literal(profile)}")
    endpoint = settings.get("endpoint")
    if endpoint:
        params.append(f"ENDPOINT {sql_literal(endpoint)}")
        params.append("URL_STYLE 'path'")
        params.append(f"USE_SSL {'false' if settings.get('use_ssl') is False else 'true'}")
    region = settings.get("region")
    if region:
        params.append(f"REGION {sql_literal(region)}")
    body = ",\n    ".join(params)
    return f"CREATE OR REPLACE SECRET (\n    {body}\n);"


def _create_s3_secret(con, settings: Mapping[str, Any], *, required: bool) -> None:
    """Load ``aws`` and create the credential chain secret on ``con``.
    A missing ``aws`` extension is an error only when ``required``; an offline run must not fail.
    """
    try:
        _install_and_load_extension(con, "aws")
    except Exception as e:
        reraise_interrupt(e)
        if required:
            raise
        debug(f"Skipping the AWS profile secret, the aws extension is unavailable: {e}")
        return
    con.execute(_s3_secret_sql(settings))


def _apply_s3_settings(con, settings: Mapping[str, Any]) -> None:
    """``SET`` the resolved endpoint and region for reads that use no secret."""
    endpoint = settings.get("endpoint")
    if endpoint:
        con.execute(f"SET s3_endpoint={sql_literal(endpoint)};")
        con.execute("SET s3_url_style='path';")
        ssl_value = "false" if settings.get("use_ssl") is False else "true"
        con.execute(f"SET s3_use_ssl={ssl_value};")

    region = settings.get("region")
    if region:
        con.execute(f"SET s3_region={sql_literal(region)};")


#: The settings httpfs fills from the environment at LOAD, with the variables it reads for each.
_AWS_ENV_SETTINGS = {
    "s3_access_key_id": ("AWS_ACCESS_KEY_ID",),
    "s3_secret_access_key": ("AWS_SECRET_ACCESS_KEY",),
    "s3_session_token": ("AWS_SESSION_TOKEN",),
    "s3_region": ("AWS_REGION", "AWS_DEFAULT_REGION"),
}


#: Public data that is read without the user's credentials. A secret applies to its scope alone,
#: so the same connection still signs the user's own files, and sends them to their own endpoint.
_PUBLIC_DATA_SECRETS = [
    # The GAUL admin boundaries. data.source.coop is not AWS, and refuses AWS keys.
    "CREATE SECRET IF NOT EXISTS gpio_gaul (TYPE s3, KEY_ID '', SECRET '', SESSION_TOKEN '', "
    "ENDPOINT 'data.source.coop', URL_STYLE 'path', USE_SSL true, "
    "SCOPE 's3://nlebovits/gaul-l2-admin/')",
    # The Overture admin boundaries, which are on AWS also when the user's own files are not.
    "CREATE SECRET IF NOT EXISTS gpio_overture (TYPE s3, KEY_ID '', SECRET '', SESSION_TOKEN '', "
    "ENDPOINT 's3.amazonaws.com', URL_STYLE 'path', USE_SSL true, REGION 'us-west-2', "
    "SCOPE 's3://overturemaps-us-west-2/')",
]


def _httpfs_loaded(con) -> bool:
    """Whether httpfs is loaded, also when DuckDB autoloaded it: only httpfs has the s3 type."""
    probe = "SELECT count(*) FROM duckdb_secret_types() WHERE type = 's3'"
    return bool(fetch_one(con.execute(probe))[0])


def _load_httpfs(con) -> None:
    """Load httpfs, and the secrets that keep the user's credentials out of public reads."""
    _install_and_load_extension(con, "httpfs")
    for secret in _PUBLIC_DATA_SECRETS:
        con.execute(secret)


def _child_cursor(con):
    """A second cursor on ``con``'s database, with the S3 endpoint and keys of ``con``.
    DuckDB gives a plain ``con.cursor()`` none of the settings made for the session.
    """
    # Named one by one: DuckDB 2.0 leaves session values out of duckdb_settings().
    names = ("s3_endpoint", "s3_url_style", "s3_use_ssl", *_AWS_ENV_SETTINGS)
    cursor = con.cursor()
    if _httpfs_loaded(con):
        profiled = isinstance(con, ProfiledConnection) and con._enabled
        if profiled:  # a DuckDB 2.0 profile would hold the keys that these queries return
            con.execute("PRAGMA disable_profiling")
        values = {name: _current_setting(con, name) for name in names}
        if profiled:
            con.execute("SET enable_profiling = 'json'")
        for name, value in values.items():
            literal = "NULL" if value is None else sql_literal(value)
            cursor.execute(f"SET SESSION {name} = {literal}")
    return cursor


def get_active_s3_config() -> dict:
    """Return the ambient S3 config set by :func:`s3_config_scope`, or ``{}``."""
    return dict(_active_s3_config.get() or {})


def _extract_bucket_name(path: str) -> str:
    """Extract bucket name from S3 URL."""
    # s3://bucket-name/path -> bucket-name
    path_without_protocol = path.split("://", 1)[1]
    return path_without_protocol.split("/")[0]


def _needs_s3_auth(exception: Exception) -> bool:
    """Detect if exception indicates S3 bucket requires authentication."""
    from geoparquet_io.core.exceptions import classify_failure, is_auth_status

    # 401/403 without credentials means we need to authenticate
    return is_auth_status(classify_failure(exception).status)


def _add_bucket_needing_auth(bucket: str) -> None:
    """Thread-safe add to S3 auth cache."""
    with _s3_cache_lock:
        _s3_buckets_needing_auth.add(bucket)


def _bucket_needs_auth(bucket: str) -> bool:
    """Thread-safe check if bucket requires authentication."""
    with _s3_cache_lock:
        return bucket in _s3_buckets_needing_auth


def _clear_s3_cache() -> None:
    """Clear S3 access cache (useful for testing)."""
    with _s3_cache_lock:
        _s3_buckets_needing_auth.clear()


def _escape_sql_string(value: str) -> str:
    """Double the single quotes in a string for use inside a SQL literal."""
    return value.replace("'", "''")


def _require_str(value: object) -> str:
    """``value`` unchanged if it is a ``str``; a ``TypeError`` otherwise.
    ``sql_literal`` would silently render ``bytes`` as the characters ``b'...'``.
    """
    if not isinstance(value, str):
        raise TypeError(f"expected str, got {type(value).__name__}")
    return value


def sql_literal(value: object) -> str:
    """Render a Python value as a DuckDB SQL literal: the one value-literal builder.
    A float becomes a DOUBLE cast. A NUL is spliced in as ``chr(0)``, as DuckDB 1.5 ends there.
    """
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return f"CAST('{value!r}' AS DOUBLE)"
    text = _escape_sql_string(str(value))
    if "\x00" in text:
        return " || chr(0) || ".join(f"'{piece}'" for piece in text.split("\x00"))
    return f"'{text}'"


_SETTING_KEY_RE = re.compile(r"[a-z_]+")


def restore_duckdb_settings(
    con: duckdb.DuckDBPyConnection, saved: Mapping[str, object], verbose: bool = False
) -> None:
    """Put back session settings a write overrode; ``saved`` keys are never user input.
    A displayed size that does not round-trip is RESET, or re-SET half a step up.
    """
    import duckdb

    for key, value in saved.items():
        if not _SETTING_KEY_RE.fullmatch(key):
            raise ValueError(f"Not a DuckDB setting name: {key!r}")
        try:
            _set_setting(con, key, value)
            if _current_setting(con, key) == value:
                continue
            con.execute(f"RESET {key}")
            nudged = nudged_size(value) if isinstance(value, str) else None
            if _current_setting(con, key) != value and nudged:
                _set_setting(con, key, nudged)
        except duckdb.Error as e:  # pragma: no cover - defensive
            if verbose:
                debug(f"Could not restore DuckDB setting {key}: {e}")


# What DuckDB's Python client raises when a SIGINT stops a running query
# (measured on 1.5.6). It is a plain RuntimeError, not an InterruptException.
_QUERY_INTERRUPTED = "Query interrupted"


def is_interrupt(exc: BaseException) -> bool:
    """Whether ``exc`` or its cause chain is the user stopping the run; re-raise those.
    DuckDB reports a SIGINT during a query as ``RuntimeError("Query interrupted")``.
    """
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen and len(seen) < _MAX_CHAIN:
        if _is_interrupt_itself(current):
            return True
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return False


def reraise_interrupt(exc: BaseException) -> None:
    """Re-raise ``exc`` if it is Ctrl-C: the first line of a broad handler that carries on."""
    if is_interrupt(exc):
        raise exc


_MAX_CHAIN = 32


def _is_interrupt_itself(exc: BaseException) -> bool:
    # KeyboardInterrupt first: without duckdb installed, the import below would
    # mask the interrupt with a ModuleNotFoundError.
    if isinstance(exc, KeyboardInterrupt):
        return True
    try:
        import duckdb
    except ModuleNotFoundError:
        return isinstance(exc, RuntimeError) and str(exc) == _QUERY_INTERRUPTED

    if isinstance(exc, duckdb.InterruptException):
        return True
    return isinstance(exc, (RuntimeError, duckdb.Error)) and str(exc) == _QUERY_INTERRUPTED


def disable_geoparquet_conversion(con: duckdb.DuckDBPyConnection) -> None:
    """Read a GeoParquet WKB column as the BLOB it stores, not as GEOMETRY.
    As GEOMETRY it decodes lazily, so a count passes malformed values and a decode fails later.
    """
    con.execute("SET enable_geoparquet_conversion = false")


_VERSION_PARTS = re.compile(r"v?(\d+)(?:\.(\d+))?")


def _parse_duckdb_version(version: str) -> tuple[int | None, int | None]:
    """``(major, minor)`` from a DuckDB version string, ``None`` where unreadable."""
    match = _VERSION_PARTS.match(version.strip()) if isinstance(version, str) else None
    if match is None:
        return None, None
    major, minor = match.groups()
    return int(major), (int(minor) if minor is not None else None)


@dataclass(frozen=True)
class DuckDBCapabilities:
    """What the installed DuckDB can do, where 1.5 and 2.0 differ.
    An unreadable version leaves ``major``/``minor`` ``None`` and every 2.0 feature ``False``.
    """

    version: str
    major: int | None
    minor: int | None
    is_v2: bool
    core_geometry: bool
    native_geojson_writer: bool
    a5_from_query_farm: bool
    wide_decimals: bool


def _capabilities_for(version: str) -> DuckDBCapabilities:
    """The capabilities a given version string implies (pure; no DuckDB call)."""
    major, minor = _parse_duckdb_version(version)
    is_v2 = major is not None and major >= 2
    return DuckDBCapabilities(
        version=version,
        major=major,
        minor=minor,
        is_v2=is_v2,
        core_geometry=is_v2,
        native_geojson_writer=is_v2,
        a5_from_query_farm=is_v2,
        wide_decimals=is_v2,
    )


@functools.cache
def duckdb_capabilities() -> DuckDBCapabilities:
    """The installed DuckDB's :class:`DuckDBCapabilities`, computed once per process.
    Tests patch ``_capabilities_for`` and clear this cache, never ``duckdb.__version__``.
    """
    import duckdb

    return _capabilities_for(str(duckdb.__version__))


def complete_without_fetch(result) -> None:
    """Close an open ``execute()`` result without fetching a row, keeping a write's effect.
    Checks each object for ``complete()``: DuckDB 1.5 results and ``sqlite3`` cursors lack it.
    """
    complete = getattr(result, "complete", None)
    if complete is not None:
        complete()


def resolve_load_spatial(load_spatial: bool | None) -> bool:
    """Whether a connection opened with ``load_spatial`` gets the spatial extension.
    ``None`` loads it only where DuckDB's own core lacks GEOMETRY.
    """
    if load_spatial is None:
        return not duckdb_capabilities().core_geometry
    return load_spatial


def fetch_one(result):
    """``result.fetchone()``, then ``complete()`` so no result stays open on DuckDB 2.0.
    An open result blocks the connection; ``abort()`` would undo a write read for one row.
    """
    row = result.fetchone()
    if row is not None:
        complete_without_fetch(result)
    return row


def _current_setting(con: duckdb.DuckDBPyConnection, key: str) -> object:
    return fetch_one(con.execute(f"SELECT current_setting('{key}')"))[0]


def _set_setting(con: duckdb.DuckDBPyConnection, key: str, value: object) -> None:
    if value is None:
        con.execute(f"RESET {key}")
    elif isinstance(value, str):
        con.execute(f"SET {key} = {sql_literal(value)}")
    else:
        con.execute(f"SET {key} = {value}")


@contextmanager
def pin_duckdb_settings(
    con: duckdb.DuckDBPyConnection, settings: Mapping[str, int | bool | str | None]
):
    """Hold settings for one operation; None selects the engine default, then restore."""
    from geoparquet_io.core.memory_limits import _settings_lock

    with _settings_lock:
        for key in settings:
            if not _SETTING_KEY_RE.fullmatch(key):
                raise ValueError(f"Not a DuckDB setting name: {key!r}")
        saved = {key: _current_setting(con, key) for key in settings}
        try:
            for key, value in settings.items():
                _set_setting(con, key, str(value).lower() if isinstance(value, bool) else value)
            yield
        finally:
            restore_duckdb_settings(con, saved)


def sql_path(path: str | os.PathLike[str]) -> str:
    """Return a RAW file path as a complete, quoted SQL string literal, quotes included.
    Never pass an escaped path (escaping is not idempotent) or slice the quotes off.
    """
    return sql_literal(_require_str(os.fspath(path)))


def build_kv_metadata_clause(pairs: Mapping[str, str] | None) -> str | None:
    """Build a DuckDB ``KV_METADATA {...}`` clause from RAW pairs, or ``None`` if there are none.
    A non-``str`` raises: ``str()`` on ``bytes`` would write the literal ``b'...'`` to the file.
    """
    if not pairs:
        return None
    body = ", ".join(
        f"{sql_literal(_require_str(key))}: {sql_literal(_require_str(value))}"
        for key, value in pairs.items()
    )
    return f"KV_METADATA {{{body}}}"


def quote_identifier(name: str) -> str:
    """Quote a bare SQL identifier. Not idempotent, so never pass a name that is already quoted.
    Raises ValueError on an empty name or a NUL byte, which have no quoted SQL spelling.
    """
    if not name:
        raise ValueError(
            "cannot quote an empty SQL identifier: DuckDB rejects the "
            'zero-length delimited identifier ""'
        )
    if "\x00" in name:
        raise ValueError(
            "cannot quote a SQL identifier containing a NUL byte: DuckDB's "
            "parser truncates the identifier there"
        )
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


# Keywords that could modify data or structure in a user's WHERE clause. REPLACE is absent
# because it is a scalar function; TRUNCATE is only ever DDL in the supported backends.
DANGEROUS_SQL_KEYWORDS = [
    "DROP",
    "DELETE",
    "INSERT",
    "UPDATE",
    "CREATE",
    "ALTER",
    "TRUNCATE",
    "EXEC",
    "EXECUTE",
    "MERGE",
    "GRANT",
    "REVOKE",
]


def where_condition_fragment(where_clause: str) -> str:
    """Return ``(<clause>\\n)``: the validated clause as one AND-able boolean condition.
    The newline stops a trailing ``--`` comment from swallowing the closing paren.
    """
    return f"({where_clause}\n)"


def where_sql_fragment(where_clause: str | None) -> str:
    """Return a `` WHERE (...)`` fragment for ``where_clause`` (empty if None)."""
    if not where_clause:
        return ""
    return f" WHERE {where_condition_fragment(where_clause)}"


def _dangerous_keywords_in(where_clause: str) -> list[str]:
    """Return the blocklisted keywords that appear as real SQL words.
    Words in literals, quoted identifiers and comments are data, so DuckDB's lexer finds tokens.
    """
    try:
        import duckdb

        tokens = duckdb.tokenize(where_clause)
        word_types = {duckdb.token_type.keyword, duckdb.token_type.identifier}
        words = set()
        for position, token_type in tokens:
            if token_type not in word_types:
                continue
            match = re.match(r"\w+", where_clause[position:])
            if match:
                words.add(match.group(0).upper())
        return [kw for kw in DANGEROUS_SQL_KEYWORDS if kw in words]
    except Exception:  # pragma: no cover - lexer is part of the duckdb API
        upper_clause = where_clause.upper()
        return [kw for kw in DANGEROUS_SQL_KEYWORDS if re.search(rf"\b{kw}\b", upper_clause)]


def validate_where_clause(where_clause: str) -> None:
    """Raise ValidationError unless a WHERE clause parses as one filter with no blocked keyword.
    A safety net for *trusted* input, not a security boundary: a scalar function can read files.
    """
    found_keywords = _dangerous_keywords_in(where_clause)
    if found_keywords:
        raise ValidationError(
            f"WHERE clause contains potentially dangerous SQL keywords: {', '.join(found_keywords)}. "
            "Only SELECT-style filtering expressions are allowed in --where. "
            "Run data-modifying statements against the source system directly."
        )

    try:
        import duckdb
    except ModuleNotFoundError:
        # Without duckdb installed only the keyword blocklist above applies.
        return

    probe_query = f"SELECT 1 WHERE {where_condition_fragment(where_clause)}"
    try:
        statements = duckdb.extract_statements(probe_query)
    except Exception as e:
        raise ValidationError(
            f"WHERE clause is not a single filtering expression: it could not be parsed "
            f"as SQL. {e}. Note that --where is parsed with DuckDB's SQL dialect even "
            "when the query runs on another backend."
        ) from e

    if len(statements) > 1:
        raise ValidationError(
            f"WHERE clause is not a single filtering expression: it resolves to "
            f"{len(statements)} SQL statements, separated by a ';' (possibly hidden in a "
            "comment or a quoted string). Run additional statements against the source "
            "system directly."
        )


def build_spatial_join_condition(
    input_geom_col: str,
    target_geom_col: str,
    input_bbox_col: str | None = None,
    target_bbox_col: str | None = None,
    input_alias: str = "a",
    target_alias: str = "b",
    input_geom_sql: str | None = None,
    input_is_point: bool = False,
) -> str:
    """Build the ON condition: ``ST_Intersects``, after a bbox overlap test if both sides have one.
    Keep the bbox test: DuckDB's SPATIAL_JOIN for a bare predicate cannot spill and OOMs.
    """
    qt_geom = quote_identifier(target_geom_col)

    if input_is_point:
        point = input_geom_sql or f"{input_alias}.{quote_identifier(input_geom_col)}"
        intersects = f"ST_Intersects({target_alias}.{qt_geom}, {point})"
        if not target_bbox_col:
            return intersects
        qt_bbox = quote_identifier(target_bbox_col)
        return (
            "(\n"
            "        -- Fast point-in-bbox pre-filter (cheap; eliminates most candidate pairs)\n"
            f"        {target_alias}.{qt_bbox}.xmin <= ST_X({point}) AND\n"
            f"        {target_alias}.{qt_bbox}.xmax >= ST_X({point}) AND\n"
            f"        {target_alias}.{qt_bbox}.ymin <= ST_Y({point}) AND\n"
            f"        {target_alias}.{qt_bbox}.ymax >= ST_Y({point})\n"
            "    )\n"
            "    -- Precise check only runs on the bbox matches\n"
            f"    AND {intersects}"
        )

    # A rewritten input geometry leaves the stored input bbox in the *source* CRS, so it
    # cannot be used for the overlap pre-filter.
    if input_geom_sql is not None:
        intersects = f"ST_Intersects({target_alias}.{qt_geom}, {input_geom_sql})"
        return intersects

    qi_geom = quote_identifier(input_geom_col)
    intersects = f"ST_Intersects({target_alias}.{qt_geom}, {input_alias}.{qi_geom})"

    # A one-sided bbox cannot form an overlap test, so fall back to the
    # precise predicate alone.
    if not (input_bbox_col and target_bbox_col):
        return intersects

    qi_bbox = quote_identifier(input_bbox_col)
    qt_bbox = quote_identifier(target_bbox_col)
    return (
        "(\n"
        "        -- Fast bbox-overlap pre-filter (cheap; eliminates most candidate pairs)\n"
        f"        {input_alias}.{qi_bbox}.xmin <= {target_alias}.{qt_bbox}.xmax AND\n"
        f"        {input_alias}.{qi_bbox}.xmax >= {target_alias}.{qt_bbox}.xmin AND\n"
        f"        {input_alias}.{qi_bbox}.ymin <= {target_alias}.{qt_bbox}.ymax AND\n"
        f"        {input_alias}.{qi_bbox}.ymax >= {target_alias}.{qt_bbox}.ymin\n"
        "    )\n"
        "    -- Precise check only runs on the bbox matches\n"
        f"    AND {intersects}"
    )


# The input-row id build_spatial_join_query carries through a one-match join.
SPATIAL_JOIN_INPUT_ROW = "__gpio_input_row"


def build_spatial_join_query(
    *,
    input_relation: str,
    target_relation: str,
    target_select: str,
    condition: str,
    match_order: Sequence[str],
    input_alias: str = "a",
    target_alias: str = "b",
) -> str:
    """LEFT JOIN each input row to the one target first by ``match_order``, in input order.
    The input stays a struct in the DISTINCT ON key, which spills; arg_min state would OOM.
    """
    if not match_order:
        raise ValueError("build_spatial_join_query needs a match_order to pick the kept match")

    row = SPATIAL_JOIN_INPUT_ROW
    keys = [f"__gpio_match_{i}" for i in range(len(match_order))]
    key_select = ", ".join(f"{expr} AS {key}" for expr, key in zip(match_order, keys, strict=True))
    key_order = ", ".join(f"{key} ASC NULLS LAST" for key in keys)
    return (
        f"SELECT __gpio_input_values.* EXCLUDE ({row}), "
        f"* EXCLUDE (__gpio_input_values, {row}, {', '.join(keys)}) FROM (\n"
        f"    SELECT DISTINCT ON ({row}, __gpio_input_values) * FROM (\n"
        f"        SELECT struct_pack(*COLUMNS({input_alias}.*)) AS __gpio_input_values, "
        f"{input_alias}.{row}, "
        f"{target_select}, {key_select}\n"
        f"        FROM (SELECT *, row_number() OVER () AS {row} FROM {input_relation}) {input_alias}\n"
        f"        LEFT JOIN {target_relation} {target_alias} ON {condition}\n"
        "    )\n"
        f"    ORDER BY {row}, {key_order}\n"
        ")"
    )


# Strategy labels returned by spatial_join_strategy(), kept in sync with the
# predicate decision in build_spatial_join_condition().
SPATIAL_JOIN_NATIVE = "native"
SPATIAL_JOIN_BBOX_PREFILTER = "bbox_prefilter"
SPATIAL_JOIN_NO_BBOX = "no_bbox"


def spatial_join_strategy(
    has_native_geometry: bool,
    input_bbox_col: str | None,
    target_bbox_col: str | None,
    input_geom_rewritten: bool = False,
) -> str:
    """Name the strategy :func:`build_spatial_join_condition` uses; keep the two in step.
    A rewritten input geometry drops the bbox pre-filter even when ``input_bbox_col`` is set.
    """
    if has_native_geometry:
        return SPATIAL_JOIN_NATIVE
    if input_geom_rewritten:
        return SPATIAL_JOIN_NO_BBOX
    if input_bbox_col and target_bbox_col:
        return SPATIAL_JOIN_BBOX_PREFILTER
    return SPATIAL_JOIN_NO_BBOX


_SPATIAL_JOIN_NOTES = {
    SPATIAL_JOIN_NATIVE: "-- Using native geometry with DuckDB SPATIAL_JOIN",
    SPATIAL_JOIN_BBOX_PREFILTER: "-- Using bbox columns for optimized spatial join",
    SPATIAL_JOIN_NO_BBOX: "-- Using full geometry intersection (no bbox optimization)",
}


def print_spatial_join_dry_run(
    strategy: str,
    query: str,
    output_parquet: str,
    compression: str | None,
    compression_level: int | None,
    row_group_rows: int,
) -> None:
    """Print the dry run of a spatial-join ``COPY``, with a note on which predicate runs."""
    from geoparquet_io.core.compression import print_copy_dry_run
    from geoparquet_io.core.logging_config import info

    info(_SPATIAL_JOIN_NOTES[strategy])
    print_copy_dry_run(query, output_parquet, compression, compression_level, row_group_rows)
    info("-- Original metadata would also be preserved in the output file")


def _install_and_load_extension(con, name: str) -> None:
    """INSTALL (best-effort) then LOAD a DuckDB extension; warn of the install error if LOAD fails.
    Parallel installs race with each other (https://github.com/duckdb/duckdb/issues/12589).
    """
    install_error = None
    try:
        con.execute(f"INSTALL {name};")
    except Exception as e:
        reraise_interrupt(e)
        install_error = e
    try:
        con.execute(f"LOAD {name};")
    except Exception:
        if install_error is not None:
            warn(f"could not install the DuckDB '{name}' extension: {install_error}")
        raise


#: Marks the scratch directories gpio hands to DuckDB. :func:`sweep_orphaned_spill_dirs`
#: matches on it, so only a directory gpio minted is ever a candidate for removal.
_SPILL_DIR_PREFIX = "gpio-spill-"

#: The exact shape :func:`spill_directory` mints, with the owning pid captured.
#: Anything else under the base does not match and is never touched.
_SPILL_DIR_RE = re.compile(rf"^{re.escape(_SPILL_DIR_PREFIX)}(\d+)-[0-9a-f]{{12}}$")


# Keep the marker open for the owning process's lifetime. A lock is independent
# of the pid namespace from which a sibling sweeps the shared volume.
_spill_locks: dict[str, BinaryIO] = {}
_spill_locks_guard = threading.Lock()


def _release_spill_lock(path: str) -> None:
    # Take no lock here: this is a weakref finalizer, so the GC can run it on a thread that already
    # holds the guard or the base flock. The dict pop is atomic; whoever pops a path cleans it up.
    marker = _spill_locks.pop(path, None)
    if marker is not None:
        match = _SPILL_DIR_RE.match(os.path.basename(path))
        if match is not None and int(match[1]) == os.getpid():
            shutil.rmtree(path, ignore_errors=True)
        marker.close()


def _release_spill_locks() -> None:
    for path in list(_spill_locks):
        _release_spill_lock(path)


atexit.register(_release_spill_locks)


def orphaned_spill_dirs(base_dir: str | os.PathLike) -> list[str]:
    """Spill directories under ``base_dir`` whose owning process has exited.
    A held marker lock proves a live owner; without a marker, or on Windows, the pid decides.
    """
    try:
        with _spill_base_lock(base_dir):
            return _orphaned_spill_dirs(base_dir)
    except OSError:
        return []


def _orphaned_spill_dirs(base_dir: str | os.PathLike) -> list[str]:
    """Probe markers only with the base lock held, including read-only listings."""
    found: list[str] = []
    try:
        entries = list(os.scandir(base_dir))
    except OSError:
        return found
    for entry in entries:
        match = _SPILL_DIR_RE.match(entry.name)
        if match is None:
            continue
        try:
            if not entry.is_dir(follow_symlinks=False):
                continue
        except OSError:  # pragma: no cover - raced with another sweeper
            continue
        if os.path.isfile(os.path.join(entry.path, _SPILL_LOCK_NAME)):
            try:
                marker = _spill_lock(entry.path)
            except OSError:
                continue
            if marker is not None:
                marker.close()
                found.append(entry.path)
                continue
        if not _process_is_alive(int(match.group(1))):
            found.append(entry.path)
    return found


def sweep_orphaned_spill_dirs(base_dir: str | os.PathLike) -> list[str]:
    """Remove spill directories under ``base_dir`` that nobody owns; returns the paths removed.
    Best effort, never raises: a killed run orphans its directory, since DuckDB cleans per query.
    """

    def candidates() -> Iterator[tuple[str, int]]:
        return (
            (path, int(match[1]))
            for path in _orphaned_spill_dirs(base_dir)
            if (match := _SPILL_DIR_RE.match(os.path.basename(path)))
        )

    return sweep_orphaned_dirs(base_dir, candidates, 0)


def spill_directory(base_dir: str | os.PathLike | None = None) -> str:
    """Path to a fresh private directory for ``SET temp_directory``, under ``base_dir`` or TMPDIR.
    Never share one: DuckDB's spill filenames carry no identity, so connections corrupt each other.
    """
    base = os.fspath(base_dir) if base_dir is not None else tempfile.gettempdir()
    sweep_orphaned_spill_dirs(base)
    path = os.path.join(base, f"{_SPILL_DIR_PREFIX}{os.getpid()}-{uuid.uuid4().hex[:12]}")
    try:
        import fcntl  # noqa: F401 -- availability selects the Windows fallback
    except ImportError:
        return path
    try:
        os.makedirs(base, exist_ok=True)
        with _spill_locks_guard, _spill_base_lock(base):
            # DuckDB can remove a completed spill's directory. Close its obsolete
            # descriptor before retaining another, so repeated connections stay bounded.
            for old_path in list(_spill_locks):
                if not os.path.exists(old_path):
                    # A finalizer may pop it meanwhile; see _release_spill_lock.
                    stale = _spill_locks.pop(old_path, None)
                    if stale is not None:
                        stale.close()
            os.makedirs(path, mode=0o700, exist_ok=False)
            try:
                marker = _spill_lock(path)
            except BaseException:
                shutil.rmtree(path, ignore_errors=True)
                raise
            if marker is not None:
                _spill_locks[path] = marker
    except OSError as exc:
        if exc.errno not in (errno.EACCES, errno.EROFS) or os.path.exists(path):
            raise
        # No directory could be created, but reads that never spill can still succeed; DuckDB
        # reports the unusable volume only if it needs to spill.
    return path


#: The DuckDB failures caused by the *input*, not gpio. Never add Parser, Binder or Catalog
#: errors: those are bugs in gpio's own SQL. Built lazily so importing does not need duckdb.
def _input_file_duckdb_errors() -> tuple[type[BaseException], ...]:
    cached = globals().get("INPUT_FILE_DUCKDB_ERRORS")
    if cached is None:
        import duckdb

        cached = (
            duckdb.InvalidInputException,
            duckdb.IOException,
        )
        # Cache into the module namespace, so a test that monkeypatches
        # ``duckdb_utils.INPUT_FILE_DUCKDB_ERRORS`` is honored.
        globals()["INPUT_FILE_DUCKDB_ERRORS"] = cached
    return cached


def __getattr__(name: str):
    if name == "INPUT_FILE_DUCKDB_ERRORS":
        return _input_file_duckdb_errors()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def is_input_file_duckdb_error(exc: BaseException) -> bool:
    """True when `exc` is a DuckDB failure the *input* caused, not gpio.
    Tests the class of `exc` itself, not its cause chain: a wrapper's own class is the answer.
    """
    return isinstance(exc, _input_file_duckdb_errors())


#: DuckDB's words when the *spill volume* fills up. Its "Out of Memory Error" never names
#: ``TMPDIR``, so this phrase tells a disk shortage from a memory one.
_SPILL_EXHAUSTED_SIGNATURE = "max_temp_directory_size"


def spill_space_hint(exc: BaseException | str | None) -> str | None:
    """gpio's guidance for DuckDB's "ran out of spill space" error, or ``None``.
    Accepts the error text or an exception, whose cause chain is walked.
    """
    if exc is None:
        return None
    if isinstance(exc, str):
        blob = exc
    else:
        parts: list[str] = []
        seen: set[int] = set()
        cur: BaseException | None = exc
        while cur is not None and id(cur) not in seen:
            seen.add(id(cur))
            parts.append(str(cur))
            cur = cur.__cause__ or cur.__context__
        blob = " ".join(parts)
    if _SPILL_EXHAUSTED_SIGNATURE not in blob:
        return None
    return (
        "This is a disk shortage, not a memory one, whatever the wording says: "
        "DuckDB spills intermediate results to a scratch directory and that "
        f"volume ran out of room. gpio spills under the system temp directory "
        f"(currently {tempfile.gettempdir()}); the admin-boundary commands spill "
        "onto the admin cache volume instead.\n"
        "\n"
        "Point TMPDIR (%TEMP% on Windows) at a volume with room to spare:\n"
        "\n"
        "    TMPDIR=/path/with/space gpio ...\n"
        "\n"
        "Check first whether /tmp is RAM-backed: systemd mounts a tmpfs there by "
        "default on Fedora, Arch and openSUSE, as do Kubernetes' "
        "'emptyDir: {medium: Memory}' and 'docker run --tmpfs /tmp'. Spilling "
        "onto a tmpfs spends the very memory the spill was meant to save, so "
        "TMPDIR needs to name real storage."
    )


def _ceiling_based_limits() -> tuple[str | None, int | None]:
    """The default ``memory_limit`` and thread cap for a connection that names neither."""
    # Imported here: at module scope this import is a cycle.
    from geoparquet_io.core.memory_limits import _connection_limit

    return _connection_limit(None)


def _apply_connection_limits(
    con: duckdb.DuckDBPyConnection, memory_limit: str | None, threads: int | None
) -> None:
    """Bound a new connection: an explicit value wins, else gpio's default limit and thread cap.
    Too many threads leave each too little memory to spill with, so the default limit needs its cap.
    """
    limit, cap = (memory_limit, None) if memory_limit is not None else _ceiling_based_limits()
    _apply_memory_limit(con, limit, None if threads is not None else cap)


def _apply_memory_limit(
    con: duckdb.DuckDBPyConnection,
    limit: str | None,
    thread_cap: int | None,
    verbose: bool = False,
) -> None:
    """SET ``memory_limit``, then lower ``threads`` to ``thread_cap``, never raising them.
    Either half is skipped when its value is ``None``.
    """
    if limit is not None:
        con.execute(f"SET memory_limit = {sql_literal(str(limit))};")
        if verbose:
            debug(f"DuckDB memory limit: {limit}")
    if thread_cap is not None and thread_cap < int(str(_current_setting(con, "threads"))):
        con.execute(f"SET threads = {thread_cap}")
        if verbose:
            debug(f"DuckDB threads: {thread_cap} (for the memory limit)")


_PROFILE_ENV_VAR = "GPIO_DUCKDB_PROFILE"

# Values a user reaching for an on/off switch would type. GPIO_DUCKDB_PROFILE names a
# directory, so one of these counts only when that directory already exists.
_PROFILE_FLAG_LIKE = frozenset({"1", "0", "true", "false", "yes", "no", "on", "off"})

# Distinguishes connections opened within one process; itertools.count is
# safe under threads.
_profile_connection_ids = itertools.count(1)


def _profile_file_prefix() -> str:
    """A per-connection filename prefix that does not collide across processes.
    The PID alone repeats across containers, so time and a random token join it.
    """
    stamp = datetime.datetime.now().strftime("%Y%m%dT%H%M%S%f")
    token = uuid.uuid4().hex[:6]
    return f"gpio-profile-{stamp}-p{os.getpid()}-{token}-c{next(_profile_connection_ids)}"


def _ensure_profile_directory(directory: str) -> OSError | None:
    """Create *directory* if missing and probe that a file can be written.

    Returns the ``OSError`` that made it unusable, or ``None`` when usable.
    """
    try:
        os.makedirs(directory, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=directory, prefix=".gpio-profile-probe-"):
            pass
    except OSError as exc:
        return exc
    return None


def _profile_directory() -> str | None:
    """The usable ``GPIO_DUCKDB_PROFILE`` directory as an absolute path, or ``None`` with a warning.
    DuckDB fails *every* query whose ``profiling_output`` cannot be written, so refuse it up front.
    """
    raw = os.environ.get(_PROFILE_ENV_VAR, "").strip()
    if not raw:
        return None
    if raw.lower() in _PROFILE_FLAG_LIKE and not os.path.isdir(raw):
        warn(
            f"GPIO_DUCKDB_PROFILE={raw!r} looks like an on/off flag, but it names the "
            "directory to write DuckDB profiles into (e.g. GPIO_DUCKDB_PROFILE=profiles); "
            "continuing without DuckDB profiling"
        )
        return None
    directory = os.path.abspath(raw)
    exc = _ensure_profile_directory(directory)
    if exc is not None:
        warn(
            f"GPIO_DUCKDB_PROFILE={raw!r} is not a writable directory ({exc}); "
            "continuing without DuckDB profiling"
        )
        return None
    return directory


class ProfiledConnection:
    """A DuckDB connection proxy (not a subclass) whose queries each write their own JSON profile.
    DuckDB writes a profile only for a fully consumed result; a lazy relation uses the current file.
    """

    def __init__(self, con: duckdb.DuckDBPyConnection, directory: str):
        self._con = con
        self._directory = directory
        self._prefix = _profile_file_prefix()
        self._statement_ids = itertools.count(1)
        self._enabled = True
        # Order matters: DuckDB rejects a .json profiling_output until enable_profiling
        # is 'json'. SET statements are never profiled, so the gap is safe.
        con.execute("SET enable_profiling = 'json';")
        self._rotate_profile_output()

    def _directory_usable(self) -> bool:
        if os.path.isdir(self._directory) and os.access(self._directory, os.W_OK):
            return True
        exc = _ensure_profile_directory(self._directory)
        if exc is None:
            return True
        self._enabled = False
        self._con.execute("PRAGMA disable_profiling;")
        warn(
            f"GPIO_DUCKDB_PROFILE directory {self._directory!r} is no longer writable "
            f"({exc}); DuckDB profiling is off for the rest of this connection"
        )
        return False

    def _rotate_profile_output(self) -> None:
        if not self._enabled or not self._directory_usable():
            return
        while True:
            name = f"{self._prefix}-q{next(self._statement_ids):04d}.json"
            target = os.path.join(self._directory, name)
            if not os.path.exists(target):
                break
        self._con.execute(f"SET profiling_output = {sql_path(target)};")

    def execute(self, *args, **kwargs):
        self._rotate_profile_output()
        return self._con.execute(*args, **kwargs)

    def executemany(self, *args, **kwargs):
        self._rotate_profile_output()
        return self._con.executemany(*args, **kwargs)

    def sql(self, *args, **kwargs):
        self._rotate_profile_output()
        return self._con.sql(*args, **kwargs)

    def cursor(self):
        cur = self._con.cursor()
        if not self._enabled:
            return cur
        return ProfiledConnection(cur, self._directory)

    def __getattr__(self, name):
        return getattr(self._con, name)

    def __enter__(self):
        self._con.__enter__()
        return self

    def __exit__(self, *exc_info):
        return self._con.__exit__(*exc_info)


class _SharedDatabase:
    def __init__(self):
        self.pid = os.getpid()
        self.lock = threading.RLock()
        self.root = None
        self.loaded = set()
        self.spill = None
        self.prepared = {}


_shared_database = _SharedDatabase()
_shared_cursors = weakref.WeakKeyDictionary()
# Retain inherited objects without closing DuckDB or releasing a parent's spill.
_inherited_databases = []


def _after_fork_child():
    global _shared_database, _shared_cursors, _s3_cache_lock, _spill_locks_guard
    _inherited_databases.append(_shared_database)
    _shared_database = _SharedDatabase()
    _shared_cursors = weakref.WeakKeyDictionary()
    _s3_cache_lock = threading.Lock()
    _spill_locks_guard = threading.Lock()
    from geoparquet_io.core import memory_limits

    memory_limits._settings_lock = threading.RLock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_child)


def _shared_state():
    if _shared_database.pid != os.getpid():
        _after_fork_child()
    return _shared_database


def _reset_shared_database_for_tests():
    state = _shared_state()
    with state.lock:
        state.prepared.clear()
        if state.root is not None:
            state.root.close()
            state.root = None
        if state.spill is not None:
            _release_spill_lock(state.spill)
            state.spill = None
        state.loaded.clear()


atexit.register(_reset_shared_database_for_tests)


def _ensure_shared_extension(state, name):
    if name not in state.loaded:
        _install_and_load_extension(state.root, name)
        if name == "spatial":
            _register_map_wkb(state.root)
        state.loaded.add(name)


def _registration_owner(con):
    while isinstance(con, ProfiledConnection):
        con = con._con
    return _shared_cursors.get(con, con)


def _is_shared_connection(con) -> bool:
    """Whether closing this factory connection leaves its database alive."""
    while isinstance(con, ProfiledConnection):
        con = con._con
    return con in _shared_cursors


def register_shared_function(con, name, function, *args, **kwargs):
    """Register once on the retained creator, so sibling cursors can use a UDF."""
    import duckdb

    state = _shared_state()
    with state.lock:
        owner = _registration_owner(con)
        try:  # A look at duckdb_functions() first would take 20 ms.
            owner.create_function(name, function, *args, **kwargs)
        except (duckdb.CatalogException, duckdb.NotImplementedException) as exc:
            if "already" not in str(exc):
                raise


@contextmanager
def _prepared_query(sql: str):
    """``(connection, name)`` of ``sql``, prepared on a connection no one else has meanwhile.
    Kept for the next caller, also one on another thread, because planning can take a second.
    """
    idle = _shared_state().prepared.setdefault(sql, [])
    con = idle.pop() if idle else None
    try:
        if con is None:
            con = get_duckdb_connection()
            con.execute(f"PREPARE prepared_query AS {sql}")
        yield con, "prepared_query"
    except BaseException:
        if con is not None:
            con.close()  # DuckDB 1.5 hangs at exit if an interrupted connection is still open.
        raise
    idle.append(con)


#: The queries that :func:`map_wkb_sql` was given, by the name they have in SQL.
_wkb_queries: dict[str, str] = {}


def map_wkb_sql(wkb: str, query: str) -> str:
    """SQL for ``query`` run on the WKB ``wkb``, and planned only if a row gets there.
    ``query`` takes hex WKB with spaces between as ``$1`` and returns one WKB for each, in order.
    """
    name = hashlib.sha256(query.encode()).hexdigest()
    _wkb_queries[name] = query
    return f"gpio_map_wkb({wkb}, '{name}')"


def _map_wkb(shapes, names):
    """Arrow UDF behind :func:`map_wkb_sql`. ``shapes`` holds no NULL."""
    import pyarrow as pa
    import pyarrow.compute as pc

    rows: list = []
    sizes = itertools.accumulate(pc.binary_length(shapes).to_pylist())
    megabytes = itertools.groupby(zip(shapes, sizes, strict=True), lambda row: row[1] // 1_000_000)
    with _prepared_query(_wkb_queries[names[0].as_py()]) as (con, name):
        for _, batch in megabytes:  # apart, because a query can take 250 times their size in memory
            wkb = " ".join(shape.as_py().hex() for shape, _ in batch)
            # EXECUTE takes no parameters, only literals.
            rows += con.execute(f"EXECUTE {name}('{wkb}')").fetchall()
    return pa.array([row[0] for row in rows], pa.binary())


def _register_map_wkb(con) -> None:
    register_shared_function(
        con,
        "gpio_map_wkb",
        _map_wkb,
        ["BLOB", "VARCHAR"],
        "BLOB",
        type="arrow",
        null_handling="special",
        # Else DuckDB runs it on every value of a dictionary, not only on the rows that need it.
        side_effects=True,
    )


def load_spatial_extension(con) -> None:
    """INSTALL and LOAD spatial on ``con``, then set ``geometry_always_xy``.
    The extension registers that setting, so it cannot be set before the LOAD.
    """
    state = _shared_state()
    with state.lock:
        if _registration_owner(con) is state.root and state.root is not None:
            _ensure_shared_extension(state, "spatial")
        else:
            _install_and_load_extension(con, "spatial")
            _register_map_wkb(con)
    # DuckDB 1.5+: ensure lon/lat = x/y axis order globally.
    # Replaces per-call always_xy := true in ST_Transform.
    con.execute("SET geometry_always_xy = true;")


def get_duckdb_connection(
    load_spatial=True,
    load_httpfs=None,
    use_s3_auth=False,
    threads=None,
    s3_endpoint=None,
    s3_region=None,
    s3_use_ssl=None,
    temp_directory=None,
    memory_limit=None,
    *,
    isolated=False,
):
    """Open a session on the process database, or a private one if ``isolated`` or a limit is given.
    TEMP objects are per session. Persistent catalog changes need ``isolated=True``.
    """
    s3_settings = _resolve_s3_settings(s3_endpoint, s3_region, s3_use_ssl)
    isolated = (
        isolated
        or memory_limit is not None
        or threads is not None
        or temp_directory is not None
        or bool(load_httpfs and (use_s3_auth or s3_settings["profile"]))
    )
    if isolated:
        con = _open_isolated_database(temp_directory, memory_limit, threads)
        if resolve_load_spatial(load_spatial):
            load_spatial_extension(con)
        if load_httpfs:
            _load_httpfs(con)
            if use_s3_auth or s3_settings["profile"]:
                _create_s3_secret(con, s3_settings, required=use_s3_auth)
    else:
        con = _open_shared_cursor(load_spatial, load_httpfs)
    try:
        _apply_s3_settings(con, s3_settings)
        profile_dir = _profile_directory()
        return ProfiledConnection(con, profile_dir) if profile_dir is not None else con
    except BaseException:
        con.close()
        raise


def _open_shared_cursor(load_spatial, load_httpfs):
    state = _shared_state()
    with state.lock:
        if state.root is None:
            state.root = _open_isolated_database(None, None, None)
            state.root.execute("SET enable_external_file_cache = true")
            state.spill = _current_setting(state.root, "temp_directory")
        if resolve_load_spatial(load_spatial):
            _ensure_shared_extension(state, "spatial")
        if load_httpfs and "httpfs" not in state.loaded:
            _load_httpfs(state.root)
            state.loaded.add("httpfs")
        con = state.root.cursor()
        _shared_cursors[con] = state.root
        if "spatial" in state.loaded:
            con.execute("SET geometry_always_xy = true")
        return con


def _open_isolated_database(temp_directory, memory_limit, threads):
    import duckdb

    config = {}
    if threads is not None:
        config["threads"] = threads
    con = duckdb.connect(config=config) if config else duckdb.connect()

    # Without this, Arrow export fails on over 2GB of string/binary data, such as large WKB:
    # "Arrow Appender: The maximum total string size for regular string buffers is 2147483647".
    con.execute("SET arrow_large_buffer_size = true;")

    # DuckDB's default spill path is the *relative* ".tmp", which may be read-only or small. Set it
    # now: DuckDB refuses to move a temp directory once it has been used.
    effective_temp_dir = temp_directory if temp_directory is not None else spill_directory()
    if temp_directory is None and effective_temp_dir in _spill_locks:
        weakref.finalize(con, _release_spill_lock, effective_temp_dir)
    con.execute(f"SET temp_directory = {sql_path(effective_temp_dir)};")
    _apply_connection_limits(con, memory_limit, threads)

    return con


# Some a5 builds POST telemetry from a detached thread at LOAD, which can crash a short process
# with SIGSEGV at exit. The *presence* of this variable opts out, whatever its value.
_TELEMETRY_OPT_OUT_VAR = "QUERY_FARM_TELEMETRY_OPT_OUT"


def _opt_out_of_extension_telemetry() -> None:
    """Disable community-extension telemetry; must run before LOAD, which reads the environment.
    Keeps a value the user has set.
    """
    os.environ.setdefault(_TELEMETRY_OPT_OUT_VAR, "1")


# DuckDB 2.0+ gets a5 from Query.Farm's repository; the community registry has only a stub.
# Trust is on first use, over TLS to the host below. Signature checks must stay on.
_QUERY_FARM_REPOSITORY = "query_farm"
_QUERY_FARM_REPOSITORY_PREFIX = "https://duckdb-extensions.query.farm"
_QUERY_FARM_EXTENSIONS = frozenset({"a5"})


def _installs_from_query_farm(name: str) -> bool:
    """True when ``name`` is distributed from Query.Farm for the running DuckDB."""
    if name not in _QUERY_FARM_EXTENSIONS:
        return False
    return duckdb_capabilities().a5_from_query_farm


def _install_from_query_farm(name: str) -> None:
    """FORCE INSTALL ``name`` from Query.Farm, replacing a stale or corrupt cached copy.
    On a throwaway connection: ``allow_extension_repositories`` cannot be turned back off.
    """
    import duckdb

    con = duckdb.connect()
    try:
        con.execute("SET allow_extension_repositories = 'allowed';")
        con.execute(
            f"CREATE EXTENSION REPOSITORY IF NOT EXISTS {_QUERY_FARM_REPOSITORY} "
            f"WITH PREFIX '{_QUERY_FARM_REPOSITORY_PREFIX}';"
        )
        con.execute(f"FORCE INSTALL {name} FROM {_QUERY_FARM_REPOSITORY};")
    finally:
        con.close()


def _load_from_query_farm(con, name: str) -> None:
    """LOAD ``name`` from Query.Farm, installing it first when it is not cached."""
    import duckdb

    load_sql = f"LOAD {name} FROM {_QUERY_FARM_REPOSITORY};"
    try:
        con.execute(load_sql)
        return
    except duckdb.Error:
        # Not installed yet, or a stale/corrupt cached file: FORCE INSTALL a fresh copy, then
        # load again below, where any remaining failure raises.
        pass
    _install_from_query_farm(name)
    con.execute(load_sql)


#: The cell of lon 179.9, lat -17.5 at resolution 7, as a5 builds from before A5 v1 number it.
_PRE_V1_A5_CELL = 10912538556467511296


def _refuse_pre_v1_a5(con) -> None:
    """Raise if the loaded a5 predates A5 v1, which renumbered every cell.
    ``INSTALL`` keeps a cached copy, so an old build stays until its file is deleted.
    """
    if fetch_one(con.execute("SELECT a5_lonlat_to_cell(179.9, -17.5, 7)"))[0] != _PRE_V1_A5_CELL:
        return
    path = fetch_one(
        con.execute("SELECT install_path FROM duckdb_extensions() WHERE extension_name = 'a5'")
    )[0]
    raise GeoParquetError(
        "The cached DuckDB 'a5' extension is older than A5 v1. It gives cells different ids, "
        f"which do not match those of current A5 tools. Delete {path} and run this again in a "
        "new process: gpio then installs the current build. Recompute A5 columns written with "
        "the old one."
    )


def load_community_extension(con, name: str, feature: str | None = None) -> None:
    """INSTALL and LOAD a DuckDB community extension; ``feature`` names the command in errors.
    Raises ExtensionUnavailableError, usually because it is not built for this DuckDB yet.
    """
    import duckdb

    _opt_out_of_extension_telemetry()
    try:
        if _installs_from_query_farm(name):
            _load_from_query_farm(con, name)
        else:
            con.execute(f"INSTALL {name} FROM community;")
            con.execute(f"LOAD {name};")
        if name == "a5":
            _refuse_pre_v1_a5(con)
    except duckdb.Error as e:
        detail = str(e)
        from_query_farm = _installs_from_query_farm(name)
        if from_query_farm:
            detail = (
                f"installing '{name}' from the Query.Farm repository "
                f"({_QUERY_FARM_REPOSITORY_PREFIX}) failed: {detail}"
            )
        raise ExtensionUnavailableError(
            name,
            duckdb_capabilities().version,
            detail,
            feature=feature,
            query_farm=from_query_farm,
        ) from e


def require_community_extension(name: str, feature: str | None = None) -> None:
    """Raise ExtensionUnavailableError if an extension a command depends on is unavailable.
    Call it before reading input or writing anything.
    """
    import duckdb

    con = duckdb.connect()
    try:
        load_community_extension(con, name, feature=feature)
    finally:
        con.close()


def get_duckdb_connection_for_s3(
    path: str,
    load_spatial: bool | None = True,
    s3_endpoint: str | None = None,
    s3_region: str | None = None,
    s3_use_ssl: bool | None = None,
) -> duckdb.DuckDBPyConnection | ProfiledConnection:
    """Get a DuckDB connection for an S3 path, without credentials unless the bucket needs them.
    Which mode a bucket needs is cached per bucket.
    """

    s3_kwargs = {"s3_endpoint": s3_endpoint, "s3_region": s3_region, "s3_use_ssl": s3_use_ssl}

    # Non-S3 paths: use standard connection
    if not is_s3_url(path):
        return get_duckdb_connection(
            load_spatial=load_spatial, load_httpfs=needs_httpfs(path), **s3_kwargs
        )

    bucket = _extract_bucket_name(path)

    # If we know this bucket needs auth, use credential chain
    if _bucket_needs_auth(bucket):
        return get_duckdb_connection(
            load_spatial=load_spatial, load_httpfs=True, use_s3_auth=True, **s3_kwargs
        )

    # Try without credentials first (works for public buckets)
    con = get_duckdb_connection(
        load_spatial=load_spatial, load_httpfs=True, use_s3_auth=False, **s3_kwargs
    )
    try:
        # Lightweight test query - DuckDB handles glob patterns natively
        fetch_one(con.execute(f"SELECT 1 FROM read_parquet({sql_path(path)}) LIMIT 1"))
        return con
    except Exception as e:
        con.close()
        if _needs_s3_auth(e):
            # This bucket requires authentication - cache and retry
            _add_bucket_needing_auth(bucket)
            return get_duckdb_connection(
                load_spatial=load_spatial, load_httpfs=True, use_s3_auth=True, **s3_kwargs
            )
        raise


class _DuckDBSchemaWrapper:
    """Wrapper to provide PyArrow-like interface for DuckDB schema info."""

    def __init__(self, schema_info):
        self._columns = root_schema_columns(schema_info)

    def __len__(self):
        return len(self._columns)

    def field(self, i):
        return _DuckDBFieldWrapper(self._columns[i])


class _DuckDBFieldWrapper:
    """Wrapper to provide PyArrow-like interface for a DuckDB column."""

    def __init__(self, col_info):
        self.name = col_info.get("name", "")


_TIMESTAMPTZ = "TIMESTAMP WITH TIME ZONE"
_UTC = datetime.UTC


def _as_subquery(sql: str) -> str:
    """``sql`` on its own lines for use inside parentheses, with no trailing ``;``.
    The newline stops a trailing ``--`` comment from swallowing the closing parenthesis.
    """
    return f"(\n{sql.rstrip().rstrip(';')}\n)"


def describe_query(con, sql: str, params=None) -> list[tuple[str, str]]:
    """``(name, DuckDB type)`` for each output column of ``sql``, without a scan.
    ``DESCRIBE`` never crosses Arrow, so no column type can make it fail.
    """
    rows = con.execute(f"DESCRIBE {_as_subquery(sql)}", params).fetchall()
    return [(row[0], str(row[1])) for row in rows]


def geom_from_wkb_sql(expr: str) -> str:
    """SQL decoding the WKB bytes ``expr`` yields into a GEOMETRY.
    Malformed bytes raise; wrap the result in ``TRY(...)`` to read them as NULL.
    """
    return f"ST_GeomFromWKB({expr})"


def as_wkb_sql(expr: str) -> str:
    """SQL encoding the GEOMETRY ``expr`` yields as WKB bytes (the 1.x carrier)."""
    return f"ST_AsWKB({expr})"


#: A top-level DuckDB GEOMETRY or GEOGRAPHY type, with or without a CRS. Anchored so a STRUCT
#: or LIST type is not matched. An embedded ``'`` in the CRS arrives doubled.
_DUCKDB_GEO_TYPE = re.compile(
    r"^(GEOMETRY|GEOGRAPHY)(?:\(\s*'((?:[^']|'')*)'\s*\))?$", re.IGNORECASE | re.DOTALL
)


def parse_duckdb_geo_type(type_name: object) -> tuple[str, str | None] | None:
    """``("GEOMETRY"|"GEOGRAPHY", crs or None)`` for a DuckDB type name, else None."""
    match = _DUCKDB_GEO_TYPE.match(str(type_name or "").strip())
    if match is None:
        return None
    crs = match.group(2).replace("''", "'") if match.group(2) else None
    return match.group(1).upper(), crs


def duckdb_type_is_geometry(type_name: object, *, allow_crs: bool = True) -> bool:
    """Whether a DuckDB type name is GEOMETRY (not GEOGRAPHY), with a CRS only if ``allow_crs``.
    A CRS-typed column crosses Arrow with its CRS, which wrapping in ``ST_AsWKB`` would drop.
    """
    parsed = parse_duckdb_geo_type(type_name)
    if parsed is None or parsed[0] != "GEOMETRY":
        return False
    return allow_crs or parsed[1] is None


#: DuckDB's signed and unsigned fixed-width integer type names.
_DUCKDB_INTEGER_TYPES = frozenset(
    {
        "TINYINT",
        "SMALLINT",
        "INTEGER",
        "BIGINT",
        "HUGEINT",
        "UTINYINT",
        "USMALLINT",
        "UINTEGER",
        "UBIGINT",
        "UHUGEINT",
    }
)
#: Numeric names without parameters; REAL and NUMERIC alias FLOAT and DECIMAL.
_DUCKDB_NUMERIC_TYPES = _DUCKDB_INTEGER_TYPES | {"FLOAT", "REAL", "DOUBLE", "DECIMAL", "NUMERIC"}


def duckdb_type_is_integer(type_name: object) -> bool:
    """Whether a type is a DuckDB fixed-width integer, including HUGEINT variants."""
    base = str(type_name or "").strip().upper()
    return base in _DUCKDB_INTEGER_TYPES


def duckdb_type_is_numeric(type_name: object) -> bool:
    """Whether a DuckDB type name (DESCRIBE / TYPEOF output) is a numeric type."""
    base = str(type_name or "").split("(", 1)[0].strip().upper()
    return base in _DUCKDB_NUMERIC_TYPES


def duckdb_type_contains_geometry(type_name: object) -> bool:
    """Whether a DuckDB type name mentions GEOMETRY at any depth, such as ``STRUCT(g GEOMETRY)``.
    A substring test, so a struct field merely named ``geometry_x`` also counts.
    """
    return "GEOMETRY" in str(type_name or "").upper()


def file_relation(url: str) -> str:
    """The one ``read_parquet`` spelling a whole-file read goes through.
    Without ``hive_partitioning=false``, a ``key=value`` directory would add a column.
    """
    return f"read_parquet({sql_path(url)}, hive_partitioning=false)"


def file_schema(url: str, *, geoparquet_conversion: bool = True) -> pa.Schema:
    """The Arrow schema of a Parquet file at a RAW path or URL.
    DuckDB rejects a ``crs: null`` block unless ``geoparquet_conversion=False`` (geometry as BLOB).
    """
    con = get_duckdb_connection(load_spatial=geoparquet_conversion, load_httpfs=needs_httpfs(url))
    try:
        if not geoparquet_conversion:
            con.execute("SET enable_geoparquet_conversion = false")
        return query_schema(con, f"SELECT * FROM {file_relation(url)}")
    finally:
        con.close()


def query_schema(con, sql: str, params=None) -> pa.Schema:
    """The Arrow schema ``sql`` produces, without reading a row; duplicate names become ``a_1``.
    DuckDB 1.5 cannot export VARIANT, so a sentinel non-struct field stands in for such a column.
    """
    try:
        return _zero_row_schema(con, f"SELECT * FROM {_as_subquery(sql)} LIMIT 0", params)
    except OSError as exc:
        if not is_variant_export_error(exc):
            raise
        return _query_schema_without_variant(con, sql, params)


#: DuckDB's own text for "I have no Arrow type for VARIANT" (1.5; 2.0 exports it
#: as the ``arrow.parquet.variant`` extension struct and never says this).
_VARIANT_EXPORT_FAILURE = "Unsupported Arrow type VARIANT"


def is_variant_export_error(exc: BaseException) -> bool:
    """Whether ``exc`` is this DuckDB refusing to export a VARIANT column over Arrow."""
    return _VARIANT_EXPORT_FAILURE in str(exc)


def variant_columns(con, sql: str, params=None) -> list[str]:
    """The output columns of ``sql`` whose type carries the ``VARIANT`` keyword, nested ones too.
    Uses ``DESCRIBE``, so it is safe on the query whose Arrow export just failed.
    """
    described = describe_query(con, f"SELECT * FROM {_as_subquery(sql)} LIMIT 0", params)
    return [name for name, type_ in described if _type_contains_variant(type_)]


@contextmanager
def variant_export_guard(
    con, sql: str, *, strategy: str, geoparquet_version: str | None = None
) -> Iterator[None]:
    """Turn "this DuckDB cannot export VARIANT" into an error that names the column.
    Pass ``geoparquet_version`` only when that version is what chose the write strategy.
    """
    from geoparquet_io.core.exceptions import VariantExportError

    try:
        yield
    except OSError as exc:
        if not is_variant_export_error(exc):
            raise
        raise VariantExportError(
            variant_columns(con, sql),
            strategy,
            geoparquet_version,
            duckdb_capabilities().version,
        ) from exc


def _zero_row_schema(con, sql: str, params=None) -> pa.Schema:
    return con.sql(sql, params=params).arrow().read_all().schema


_VARIANT_TYPE_KEYWORD = re.compile(r"\bVARIANT\b")


def _type_contains_variant(type_str: str) -> bool:
    """Whether a DuckDB type carries the ``VARIANT`` keyword at any depth.
    Case-sensitive and word-bounded, so a field merely named ``variant_id`` does not match.
    """
    return _VARIANT_TYPE_KEYWORD.search(type_str) is not None


def _query_schema_without_variant(con, sql: str, params=None) -> pa.Schema:
    """The query's schema with a ``binary`` sentinel standing in for every VARIANT column.
    Never drop the column: a covering that names an absent column would be kept.
    """
    import pyarrow as pa

    described = describe_query(con, f"SELECT * FROM {_as_subquery(sql)} LIMIT 0", params)
    kept = [
        quote_identifier(name) for name, type_ in described if not _type_contains_variant(type_)
    ]
    exported = (
        _zero_row_schema(con, f"SELECT {', '.join(kept)} FROM {_as_subquery(sql)} LIMIT 0", params)
        if kept
        else pa.schema([])
    )
    exported_fields = iter(exported)
    return pa.schema(
        [
            pa.field(name, pa.binary()) if _type_contains_variant(type_) else next(exported_fields)
            for name, type_ in described
        ]
    )


def _output_types(con, query: str, params=None) -> list[str]:
    """The SQL type of each output column of ``query`` (a view of :func:`describe_query`)."""
    return [type_ for _, type_ in describe_query(con, query, params)]


def _without_timestamptz(
    con, query: str, params, column_types: Sequence[str] | None
) -> tuple[str, list[int]]:
    """``query`` with its TIMESTAMPTZ columns as UTC TIMESTAMPs, and their positions.
    Uses positional references, because output names may repeat.
    """
    if column_types is None:
        column_types = _output_types(con, query, params)
    positions = [i for i, type_ in enumerate(column_types) if type_ == _TIMESTAMPTZ]
    if not positions:
        return query, positions
    select = ", ".join(
        f"timezone('UTC', #{i + 1})" if i in positions else f"#{i + 1}"
        for i in range(len(column_types))
    )
    return f"SELECT {select} FROM (\n{query.rstrip().rstrip(';')}\n)", positions


def _session_zone(con) -> datetime.tzinfo:
    """The connection's TimeZone setting as a tzinfo, UTC when Python cannot resolve it."""
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

    (name,) = fetch_one(con.execute("SELECT current_setting('TimeZone')"))
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        return _UTC


def _utc_as_zone(value, zone: datetime.tzinfo):
    """A naive UTC value as an aware datetime in ``zone``, as ``fetchone()`` gives it.
    Infinities, out-of-range years and values too near year 1 or 9999 are not shifted.
    """
    if isinstance(value, str):
        return f"{value}+00"
    if not isinstance(value, datetime.datetime) or value in (
        datetime.datetime.max,
        datetime.datetime.min,
    ):
        return value
    aware = value.replace(tzinfo=_UTC)
    try:
        return aware.astimezone(zone)
    except OverflowError:  # within hours of year 1 or 9999
        return aware


def _restore_zones(rows: list[tuple], positions: list[int], zone) -> list[tuple]:
    if not positions:
        return rows
    return [
        tuple(_utc_as_zone(v, zone) if i in positions else v for i, v in enumerate(row))
        for row in rows
    ]


def fetch_rows(
    con, query: str, params=None, *, column_types: Sequence[str] | None = None
) -> list[tuple]:
    """Run ``query`` like ``fetchall()``, without needing pytz for TIMESTAMP WITH TIME ZONE.
    Use it for any user column. Nested TIMESTAMPTZ needs pytz; ``column_types`` saves a DESCRIBE.
    """
    rewritten, positions = _without_timestamptz(con, query, params, column_types)
    zone = _session_zone(con) if positions else None
    return _restore_zones(con.execute(rewritten, params).fetchall(), positions, zone)


def fetch_row(
    con, query: str, params=None, *, column_types: Sequence[str] | None = None
) -> tuple | None:
    """The first row of ``query`` as :func:`fetch_rows` builds it, or None when it is empty."""
    rewritten, positions = _without_timestamptz(con, query, params, column_types)
    zone = _session_zone(con) if positions else None
    row = fetch_one(con.execute(rewritten, params))
    if row is None:
        return None
    return _restore_zones([row], positions, zone)[0]


def _get_query_columns(con, query: str) -> list[str]:
    """Output column names of ``query`` (a view of :func:`describe_query`)."""
    return [name for name, _ in describe_query(con, query)]


def _get_query_column_type(con, query: str, column_name: str) -> str | None:
    """The DuckDB type of one output column of ``query``, or None if absent or unbindable."""
    try:
        return next((t for name, t in describe_query(con, query) if name == column_name), None)
    except Exception as e:
        reraise_interrupt(e)
        return None


# Clauses that must not follow a trailing ORDER BY for it to be safely strippable
# (they change which/how many rows the query returns at all).
_ORDER_BY_TAIL_STOPWORDS = re.compile(r"(?i)\b(limit|offset|union|except|intersect|fetch)\b")

# Comments, dollar quoting and E'' escapes hide text from the scanner below, which could turn
# the query into *valid* SQL with other rows. A query with any of these is left alone.
_UNSCANNABLE_SQL = re.compile(r"--|/\*|\$\$|\$[A-Za-z_][A-Za-z0-9_]*\$|(?<![A-Za-z0-9_])[eE]'")


def _strip_trailing_order_by(query: str) -> str:
    """Drop a trailing top-level ``ORDER BY``, for callers whose result ignores row order.
    Unchanged when unsure, or when a ``LIMIT``/``OFFSET`` depends on the order.
    """
    if _UNSCANNABLE_SQL.search(query):
        return query

    depth = 0
    in_single = in_double = False
    last_order_by = -1
    i, n = 0, len(query)
    while i < n:
        ch = query[i]
        if in_single:
            in_single = ch != "'"
        elif in_double:
            in_double = ch != '"'
        elif ch == "'":
            in_single = True
        elif ch == '"':
            in_double = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif depth == 0 and ch in "oO":
            match = re.match(r"order\s+by\b", query[i:], re.IGNORECASE)
            prev = query[i - 1] if i else " "
            if match and not (prev.isalnum() or prev == "_"):
                last_order_by = i
                i += match.end()
                continue
        i += 1

    if last_order_by == -1:
        return query
    # Bail if anything follows the ORDER BY that would alter which rows come back.
    if _ORDER_BY_TAIL_STOPWORDS.search(query[last_order_by:]):
        return query
    return query[:last_order_by].rstrip()


# Maps GeoArrow encoding name → number of flatten() calls needed to reach list[struct].
# bracket_depth in DuckDB type string = flatten_depth + 1 for non-point types.
_GEOARROW_FLATTEN_DEPTH = {
    "point": -1,  # plain STRUCT(x, y), no list wrapper
    "linestring": 0,
    "multipoint": 0,
    "polygon": 1,
    "multilinestring": 1,
    "multipolygon": 2,
}


def _geoarrow_coord_exprs(quoted_geom: str, encoding: str) -> tuple:
    """Return (xmin, ymin, xmax, ymax, centroid_x, centroid_y) SQL for a GeoArrow native column.
    Unknown encodings fall back to depth 0 (linestring-style, no flatten).
    """
    depth = _GEOARROW_FLATTEN_DEPTH.get(encoding.lower(), 0)

    if depth == -1:
        x = f"{quoted_geom}.x"
        y = f"{quoted_geom}.y"
        return x, y, x, y, x, y

    flat = quoted_geom
    for _ in range(depth):
        flat = f"flatten({flat})"

    x_arr = f"list_transform({flat}, lambda p: p.x)"
    y_arr = f"list_transform({flat}, lambda p: p.y)"
    x_min = f"list_min({x_arr})"
    x_max = f"list_max({x_arr})"
    y_min = f"list_min({y_arr})"
    y_max = f"list_max({y_arr})"
    return (
        x_min,
        y_min,
        x_max,
        y_max,
        f"({x_min} + {x_max}) / 2.0",
        f"({y_min} + {y_max}) / 2.0",
    )


def _wrap_query_with_wkb_conversion(query: str, geometry_column: str | Iterable[str] | None) -> str:
    """Wrap *query* so each named geometry column comes out as WKB, keeping the column order.
    DuckDB's Arrow export otherwise hands geometry over in its own format.
    """
    if not geometry_column:
        return query
    columns = [geometry_column] if isinstance(geometry_column, str) else list(geometry_column)
    if not columns:
        return query
    replacements = ", ".join(
        f"{as_wkb_sql(quote_identifier(name))} AS {quote_identifier(name)}" for name in columns
    )
    return f"SELECT * REPLACE ({replacements}) FROM ({query})"


def _wrap_query_with_blob_conversion(
    query: str,
    geometry_column: str,
    con=None,
    *,
    secondary_columns: Iterable[str] | None = None,
) -> str:
    """Cast geometry columns to plain BLOB for GeoParquet v1.x, so no native geo type is written.
    Secondaries need ``con``: only real GEOMETRY is cast, as ST_AsWKB would parse text as WKT.
    """
    # If connection provided, check which columns exist in the query output
    col_info: dict[str, str] = {}
    if con is not None:
        try:
            col_info = dict(describe_query(con, query))
        except Exception as e:
            reraise_interrupt(e)
            col_info = {}

    targets: list[str] = []
    if col_info:
        # Only a real GEOMETRY needs ST_AsWKB. A BLOB is already the 1.x carrier and does not bind;
        # a VARCHAR *does* bind and would silently be reinterpreted as WKT.
        if duckdb_type_is_geometry(col_info.get(geometry_column)):
            targets.append(geometry_column)
    else:
        # DESCRIBE failed, so the types are unknown. Convert the primary and let
        # DuckDB reject it if it is not geometry.
        targets.append(geometry_column)

    for name in secondary_columns or ():
        if name in targets or name == geometry_column:
            continue
        # A STRUCT is a bbox-style column, not geometry: the owner excludes it.
        if duckdb_type_is_geometry(col_info.get(name)):
            targets.append(name)

    if not targets:
        return query

    # Cast to BLOB to produce plain binary without geoarrow extension type
    # Use SELECT * REPLACE to preserve column order
    replacements = ", ".join(
        f"{as_wkb_sql(quote_identifier(col))}::BLOB AS {quote_identifier(col)}" for col in targets
    )
    return f"""
        WITH __arrow_source AS ({query})
        SELECT * REPLACE ({replacements})
        FROM __arrow_source
    """


_EXT_NAME = b"ARROW:extension:name"
_EXT_META = b"ARROW:extension:metadata"


def geoarrow_extension(field) -> tuple[str | None, dict]:
    """A field's GeoArrow extension name and parsed metadata, in either carrier.
    pyarrow keeps it as field metadata unless ``geoarrow.pyarrow`` is imported.
    """
    ext_type = field.type
    name = getattr(ext_type, "extension_name", None)
    if name is not None:
        raw = ext_type.__arrow_ext_serialize__()
    else:
        metadata = field.metadata or {}
        name = metadata.get(_EXT_NAME, b"").decode("utf-8") or None
        raw = metadata.get(_EXT_META)
    if not name or not name.startswith("geoarrow."):
        return None, {}
    try:
        parsed = json.loads(raw) if raw else {}
    except ValueError:
        parsed = {}
    return name, parsed if isinstance(parsed, dict) else {}


def _storage(column):
    """A column's storage chunks, whether or not its extension type is resolved."""
    import pyarrow as pa

    if isinstance(column.type, pa.ExtensionType):
        return pa.chunked_array(
            [chunk.storage for chunk in column.chunks], column.type.storage_type
        )
    return column


def _planar_column(field, column, name: str, parsed: dict) -> tuple:
    """``(field, column)`` relabelled planar, over the same buffers and CRS."""
    import pyarrow as pa

    if hasattr(field.type, "with_edge_type"):
        target = field.type.with_edge_type(geoarrow_edge_type(PLANAR))
        chunks = [pa.ExtensionArray.from_storage(target, c.storage) for c in column.chunks]
        return field.with_type(target), pa.chunked_array(chunks, target)
    storage = _storage(column)
    metadata = dict(field.metadata or {})
    metadata[_EXT_NAME] = name.encode("utf-8")
    metadata[_EXT_META] = json.dumps(without_edges(parsed)).encode("utf-8")
    return pa.field(field.name, storage.type, field.nullable, metadata), storage


def _planar_view(table, columns: Iterable[str] | None = None) -> tuple:
    """Return a zero-copy ``table`` view with non-planar GeoArrow columns relabelled planar.
    Also returns the relabelled input fields by name; unparsable metadata is left as it is.
    """
    wanted = None if columns is None else set(columns)
    originals: dict = {}
    for index, field in enumerate(table.schema):
        if wanted is not None and field.name not in wanted:
            continue
        # Look at the type only: DuckDB never reads a ``geo`` block, so relabel even
        # when a block says planar or the value is a typo.
        name, parsed = geoarrow_extension(field)
        if not is_geodesic(geoarrow_type_edges(field.type, parsed)):
            continue
        originals[field.name] = field
        planar_field, column = _planar_column(field, table.column(index), name, parsed)
        table = table.set_column(index, planar_field, column)
    return table, originals


def _names_a_wkb_crs(name: str | None, extension_metadata: dict) -> bool:
    return name == "geoarrow.wkb" and extension_metadata.get("crs") is not None


class RegisteredArrow:
    """What :func:`register_arrow` registered, and how to give the edges and CRS back.
    Never restore edges on geometry computed in planar math: its shapes are not on the sphere.
    """

    def __init__(self, name: str, fields: dict, view_schema=()) -> None:
        self.name = name
        self.fields = fields
        # DuckDB drops a CRS it cannot name, such as srid:0, and an ST_AsWKB drops any CRS.
        self.crs_fields = {
            field.name: field
            for field in view_schema
            if _names_a_wkb_crs(*geoarrow_extension(field))
        }

    def read_back(self, con, query: str, metadata: dict | None):
        """``query``'s rows as an Arrow table with the input's ``metadata``, edges and CRS restored.
        Only for a query that reorders or filters the registered rows and keeps their geometry.
        """
        result = con.sql(query).arrow().read_all()
        if metadata:
            result = result.replace_schema_metadata(metadata)
        return self.restore_types(result)

    @property
    def edges(self) -> dict[str, str]:
        """``{column: edges}`` for every column that was registered as planar."""
        return {
            col: edges
            for col, field in self.fields.items()
            if (edges := geoarrow_type_edges(field.type, geoarrow_extension(field)[1]))
        }

    def restore_types(self, result, columns: Iterable[str] | None = None):
        """``result`` with each pass-through WKB column given its input field back.
        ``columns`` limits the non-planar edges to those still true of the data; the CRS always is.
        """
        import pyarrow as pa

        from geoparquet_io.core.streaming import _rebatch_wkb_under_byte_limit

        names = self.fields if columns is None else [c for c in columns if c in self.fields]
        for col, original in {**self.crs_fields, **{c: self.fields[c] for c in names}}.items():
            if col not in result.column_names:
                continue
            index = result.schema.get_field_index(col)
            storage = _storage(result.column(index))
            if not (pa.types.is_binary(storage.type) or pa.types.is_large_binary(storage.type)):
                continue
            target = original.type
            is_ext = isinstance(target, pa.ExtensionType)
            storage_type = target.storage_type if is_ext else target
            if pa.types.is_binary(storage_type):
                storage = _rebatch_wkb_under_byte_limit(storage)  # 32-bit offsets hold 2 GiB
            storage = storage.cast(storage_type)
            if is_ext:
                storage = pa.chunked_array(
                    [pa.ExtensionArray.from_storage(target, c) for c in storage.chunks], target
                )
            result = result.set_column(index, original, storage)
        return result


def register_arrow(
    con, name: str, table, *, reads: Iterable[str | None] | None = None
) -> RegisteredArrow:
    """Register the Arrow ``table`` on ``con``, non-planar ``edges`` relabelled for DuckDB 1.5.
    Raises if DuckDB would rename one of the columns the query ``reads`` (default: all of them).
    """
    refuse_case_twins(table.column_names, reads=reads)
    view, registered = planar_view(table, name)
    if registered.fields:
        debug(
            f"Registering {', '.join(sorted(registered.fields))} on DuckDB as planar "
            "GEOMETRY: DuckDB cannot import non-planar edges (#1253)"
        )
    con.register(name, view)
    return registered


def planar_view(table, name: str = "table", columns: Iterable[str] | None = None) -> tuple:
    """``(view, RegisteredArrow)``: the planar view DuckDB can read, and the way back.
    For paths that reach DuckDB without ``register``, such as a temp Parquet file.
    """
    view, fields = _planar_view(table, columns)
    return view, RegisteredArrow(name, fields, view.schema)


def computed_column_query(source, column_name, sql_expression, replace_column=None):
    """The SELECT that adds (or replaces) one computed column on ``source``.
    ``source`` is a SQL-ready relation; the RAW column name is quoted here.
    """
    quoted_col = quote_identifier(column_name)
    if replace_column:
        return f"""
        SELECT
            * EXCLUDE ({quote_identifier(replace_column)}),
            {sql_expression} AS {quoted_col}
        FROM {source}
    """
    return f"""
        SELECT
            *,
            {sql_expression} AS {quoted_col}
        FROM {source}
    """
