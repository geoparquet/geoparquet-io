"""Carto SQL API to GeoParquet conversion."""

from __future__ import annotations

import json
import math
import os
import time
from typing import NamedTuple, cast
from urllib.parse import quote, urlparse

import duckdb
import pyarrow as pa

from geoparquet_io.core import http_retry
from geoparquet_io.core.bbox_parse import BBox, any_piece, parse_optional_bbox
from geoparquet_io.core.column_selection import (
    exclude_columns,
    resolve_columns_against_schema,
    split_column_list,
    unique_name,
)
from geoparquet_io.core.crs_utils import (
    UnresolvableCRSError,
    canonical_crs_code,
    projjson_for_label,
)
from geoparquet_io.core.duckdb_utils import (
    fetch_one,
    get_duckdb_connection,
    quote_identifier,
    sql_literal,
    sql_path,
    validate_where_clause,
    where_condition_fragment,
)
from geoparquet_io.core.exceptions import (
    FailureKind,
    GeoParquetError,
    InvalidParameterError,
    classify_failure,
    status_message,
)
from geoparquet_io.core.file_utils import handle_output_overwrite
from geoparquet_io.core.geo_metadata import (
    GeoBlockOptions,
    SchemaSource,
    compose_geo_block,
    with_geo_block,
)
from geoparquet_io.core.geojson_datetimes import DATE_AS_STRING
from geoparquet_io.core.geometry_detection import BUILT_GEOMETRY_COLUMN
from geoparquet_io.core.geometry_repair import repair_arrow_table_geometry
from geoparquet_io.core.http_retry import (
    DEFAULT_MAX_RETRIES,
    DEFAULT_RETRY_DELAY,
    RetryExhaustedError,
    RetryVerdict,
    is_retryable_status,
    make_request_with_retry,
    response_retry_after,
    run_with_retry,
)
from geoparquet_io.core.logging_config import (
    configure_verbose,
    debug,
    info,
    progress,
    success,
    warn,
)
from geoparquet_io.core.paging import check_row_count
from geoparquet_io.core.parquet_writer import version_to_describe
from geoparquet_io.core.remote import has_http_scheme
from geoparquet_io.core.write_funnels import write_geoparquet_table

# Default timeout and retry settings
CARTO_REQUEST_TIMEOUT = 120  # seconds; Carto queries run long, so this is above the shared 60s

# Caps the extra request that diagnoses a failed fetch, so a long --timeout is not
# paid twice.
STATUS_PROBE_TIMEOUT = 30.0  # seconds

# How much of a 4xx response body the probe reads to explain the failure.
PROBE_DETAIL_BYTES = 2048

# Environment variable for API key
CARTO_API_KEY_ENV = "CARTO_API_KEY"

# What a 401/403 tells the user to fix.
CARTO_CREDENTIALS_HINT = "Set the CARTO_API_KEY environment variable or check permissions."


class CartoError(GeoParquetError):
    """Carto-specific error."""

    pass


class _CartoStatus(NamedTuple):
    """What the transport reported about one failed fetch attempt.

    ``code`` None (no HTTP answer) is the retryable class; ``local`` means this machine failed.
    """

    code: int | None
    timed_out: bool
    local: bool = False
    detail: str | None = None
    retry_after: float | None = None


def _validate_carto_url(url: str) -> str:
    """Return the URL normalized to end with /api/v2/sql.

    Raises InvalidParameterError if it is not a Carto SQL API endpoint.
    """
    url = url.rstrip("/")
    parsed = urlparse(url)

    # Restrict to http(s) — rejects empty, file://, and other schemes so the
    # URL can be safely handed to the HTTP owner (see _carto_sql_json).
    if not has_http_scheme(url):
        raise InvalidParameterError(
            "url",
            f"Invalid URL: {url}. Must include an http:// or https:// scheme",
        )

    # Accept URLs ending with /api/v2/sql or /api/v1/sql
    if url.endswith("/api/v2/sql") or url.endswith("/api/v1/sql"):
        return url

    # Try to construct the URL if user gave base domain
    if not parsed.path or parsed.path == "/":
        # User gave just the domain, append standard path
        return f"{url}/api/v2/sql"

    raise InvalidParameterError(
        "url",
        f"Invalid Carto SQL API URL: {url}. "
        "Expected format: https://account.carto.com/api/v2/sql or https://account.carto.com",
    )


def _validate_table_name(table_name: str) -> str:
    """Return the table name; raise InvalidParameterError if it could inject SQL."""
    # Basic validation - table names should be alphanumeric with underscores
    # Allow schema-qualified names (schema.table)
    import re

    if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_]*)?$", table_name):
        raise InvalidParameterError(
            "table_name",
            f"Invalid table name: {table_name}. "
            "Table names must be alphanumeric with underscores, optionally schema-qualified.",
        )
    return table_name


def _build_carto_query(
    table_name: str,
    columns: list[str] | None = None,
    where: str | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    limit: int | None = None,
    include_geom: bool = True,
) -> str:
    """Build the Carto SELECT; ``where`` must already be validated by ``validate_where_clause``.

    Without ``include_geom``, ``the_geom`` is not added and ``bbox`` is ignored.
    """
    # Validate and quote table name to prevent SQL injection
    _validate_table_name(table_name)
    quoted_table = quote_identifier(table_name)

    # Column selection - quote each column name
    if columns:
        # Always include the_geom for geometry extraction
        if include_geom and _CARTO_GEOMETRY_COLUMN not in columns:
            columns = [*columns, _CARTO_GEOMETRY_COLUMN]
        col_str = ", ".join(quote_identifier(c) for c in columns)
    else:
        col_str = "*"

    sql = f"SELECT {col_str} FROM {quoted_table}"

    # Build WHERE clause
    conditions = []
    if where:
        # where_condition_fragment() closes the paren on its own line, so a trailing '--' in
        # the clause cannot comment out the bbox condition or the LIMIT.
        conditions.append(where_condition_fragment(where))
    if bbox and include_geom:
        conditions.append(_bbox_condition(bbox))

    if conditions:
        sql += " WHERE " + " AND ".join(conditions)

    if limit is not None:
        sql += f" LIMIT {limit}"

    return sql


def _bbox_condition(bbox: tuple[float, float, float, float]) -> str:
    """The PostGIS bbox condition on ``the_geom``; a wrapped bbox ORs its two lobes."""
    geom = quote_identifier(_CARTO_GEOMETRY_COLUMN)
    return any_piece(
        BBox(*bbox),
        lambda b: (
            f"ST_Intersects({geom}, ST_MakeEnvelope({b.xmin}, {b.ymin}, {b.xmax}, {b.ymax}, 4326))"
        ),
    )


def _build_carto_count_query(
    table_name: str,
    where: str | None = None,
    bbox: tuple[float, float, float, float] | None = None,
) -> str:
    """Build the COUNT(*) query for a Carto table with the same filters as the scan.

    ``where`` must already be validated by ``validate_where_clause``.
    """
    _validate_table_name(table_name)
    quoted_table = quote_identifier(table_name)

    sql = f"SELECT COUNT(*) as count FROM {quoted_table}"

    conditions = []
    if where:
        conditions.append(where_condition_fragment(where))
    if bbox:
        conditions.append(_bbox_condition(bbox))

    if conditions:
        sql += " WHERE " + " AND ".join(conditions)

    return sql


def _get_row_count(
    url: str,
    table_name: str,
    where: str | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
) -> int:
    """Get the number of rows in a Carto table that match the filters."""
    sql = _build_carto_count_query(table_name, where=where, bbox=bbox)

    full_url = f"{url}?q={quote(sql)}"
    debug(f"Request URL: {full_url}")
    if api_key:
        full_url += f"&api_key={quote(api_key)}"

    conn = get_duckdb_connection()
    # DuckDB takes whole seconds; preserve fractional budgets by rounding up.
    conn.execute(f"SET http_timeout = {math.ceil(timeout)}")
    result = fetch_one(
        conn.execute(f"SELECT rows[1].count FROM read_json_auto({sql_path(full_url)})")
    )

    return int(result[0]) if result else 0


def _geometry_column_from_fields(fields: dict | None) -> str | None:
    """The first geometry column in a Carto ``fields`` block, or None if absent or malformed."""
    for col_name, descriptor in (fields or {}).items():
        if isinstance(descriptor, dict) and descriptor.get("type") == "geometry":
            return str(col_name)
    return None


def _columns_declared(fields: dict | None, carto_type: str) -> list[str]:
    """The columns that a Carto ``fields`` block declares as ``carto_type``."""
    return [
        str(name)
        for name, descriptor in (fields or {}).items()
        if isinstance(descriptor, dict) and descriptor.get("type") == carto_type
    ]


def _carto_sql_json(
    url: str,
    sql: str,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
) -> dict:
    """Run a small SQL query against the Carto API and return the parsed JSON.

    Raises CartoError on a request or parse failure, or an API error payload.
    """
    full_url = f"{url}?q={quote(sql)}"
    debug(f"Request URL: {full_url}")
    if api_key:
        full_url += f"&api_key={quote(api_key)}"

    try:
        # url scheme is constrained to http(s) by _validate_carto_url upstream.
        payload = json.loads(
            cast(
                bytes,
                make_request_with_retry(
                    "GET",
                    full_url,
                    headers={"User-Agent": "geoparquet-io"},
                    timeout=timeout,
                    parse_json=False,
                ),
            )
        )
    except (GeoParquetError, OSError, ValueError) as e:
        raise CartoError(f"Carto SQL request failed: {e}") from e

    if not isinstance(payload, dict):
        raise CartoError("Unexpected Carto SQL API response (not a JSON object)")
    if payload.get("error"):
        raise CartoError(f"Carto API error: {payload['error']}")
    return payload


def _probe_table_schema(
    url: str,
    table_name: str,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
) -> dict | None:
    """Fetch a Carto table's ``fields`` schema block with a ``LIMIT 0`` query, or None if malformed.

    Raises CartoError if the probe request fails.
    """
    _validate_table_name(table_name)
    quoted_table = quote_identifier(table_name)
    payload = _carto_sql_json(url, f"SELECT * FROM {quoted_table} LIMIT 0", api_key, timeout)
    fields = payload.get("fields")
    return fields if isinstance(fields, dict) else None


def _geometry_column_has_values(
    url: str,
    table_name: str,
    geom_col: str,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
) -> bool:
    """Probe whether a geometry column holds any non-NULL value; CartoError on failure.

    Carto adds an often all-NULL ``the_geom`` to tabular tables, so the schema is not enough.
    """
    _validate_table_name(table_name)
    quoted_table = quote_identifier(table_name)
    quoted_geom = quote_identifier(geom_col)
    sql = f"SELECT 1 AS has_geom FROM {quoted_table} WHERE {quoted_geom} IS NOT NULL LIMIT 1"
    payload = _carto_sql_json(url, sql, api_key, timeout)
    return bool(payload.get("rows"))


def _warn_types_are_guessed(error: CartoError) -> None:
    warn(
        f"Could not read the table's schema ({error}). Column types are guessed from the values, "
        "so text that looks like a number or a date can change."
    )


def _detect_table_shape(
    url: str,
    table_name: str,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
) -> tuple[bool, dict | None]:
    """Return ``(has_geometry, fields)`` for a Carto table.

    An inconclusive probe counts as geometry. ``fields`` is None when there is no schema.
    """
    try:
        fields = _probe_table_schema(url, table_name, api_key, timeout)
    except CartoError as e:
        _warn_types_are_guessed(e)
        return True, None

    geom_col = _geometry_column_from_fields(fields)
    if not geom_col:
        debug("No geometry-typed column in schema; extracting as plain table")
        return False, fields

    try:
        populated = _geometry_column_has_values(url, table_name, geom_col, api_key, timeout)
    except CartoError as e:
        debug(f"Geometry detection inconclusive ({e}); assuming geometry present")
        return True, fields

    if populated:
        debug(f"Detected populated geometry column: {geom_col}")
        return True, fields
    debug(f"Geometry column {geom_col!r} is entirely NULL; extracting as plain table")
    return False, fields


def _probe_schema(
    url: str,
    table_name: str,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
) -> dict | None:
    """``_probe_table_schema``, or None when the probe fails: the download works without it."""
    try:
        return _probe_table_schema(url, table_name, api_key, timeout)
    except CartoError as e:
        _warn_types_are_guessed(e)
        return None


def _apply_column_exclusions(
    table: pa.Table,
    exclude_list: list[str] | None,
    *,
    protect_geometry: bool,
) -> pa.Table:
    """Drop the ``--exclude-cols`` columns from the table, where ``the_geom`` is ``geometry``.

    Raises InvalidParameterError for an unknown name, a protected geometry, or no columns left.
    """
    protect = BUILT_GEOMETRY_COLUMN if protect_geometry else None
    keep = exclude_columns(table.column_names, exclude_list, protect=protect)
    if len(keep) == len(table.column_names):
        return table
    debug(f"Excluded columns: {set(table.column_names) - set(keep)}")
    return table.select(keep)


# The geometry column Carto's GeoJSON format serializes, and the one
# _build_carto_query always selects.
_CARTO_GEOMETRY_COLUMN = "the_geom"


def _coerce_srid(raw: object) -> int | None:
    """An integer SRID out of a JSON value, or None when it is not one."""
    if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        return None
    if isinstance(raw, float) and not raw.is_integer():
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _probe_geometry_srids(
    url: str,
    table_name: str,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
    source_sql: str | None = None,
) -> list[int]:
    """The distinct SRIDs ``the_geom`` holds (at most two), empty with no non-NULL geometry.

    Carto's GeoJSON is not transformed, so coordinates are in these SRIDs. CartoError on failure.
    """
    _validate_table_name(table_name)
    geom = quote_identifier(_CARTO_GEOMETRY_COLUMN)
    if source_sql is None:
        sql = (
            f"SELECT ST_SRID({geom}) AS srid FROM {quote_identifier(table_name)} "
            f"WHERE {geom} IS NOT NULL LIMIT 1"
        )
    else:
        sql = (
            f"SELECT DISTINCT ST_SRID({geom}) AS srid FROM ({source_sql}) AS q "
            f"WHERE {geom} IS NOT NULL LIMIT 2"
        )
    rows = _carto_sql_json(url, sql, api_key, timeout).get("rows")
    srids: list[int] = []
    for row in rows if isinstance(rows, list) else []:
        srid = _coerce_srid(row.get("srid")) if isinstance(row, dict) else None
        if srid is not None and srid not in srids:
            srids.append(srid)
    return srids


def _crs_for_srid(srid: int) -> dict | None:
    """PROJJSON for a PostGIS SRID, or None when no authority defines it."""
    if srid <= 0:
        return None
    try:
        # 4326 is CRS84 because ST_AsGeoJSON writes it lon/lat; every other SRID
        # is an EPSG code (the legacy Web Mercator 900913 is the owner's alias).
        return projjson_for_label(
            "OGC:CRS84" if srid == 4326 else f"EPSG:{canonical_crs_code(srid)}"
        )
    except UnresolvableCRSError:
        return None


def _crs84() -> dict:
    return _crs_for_srid(4326)  # type: ignore[return-value]


def _resolve_table_crs(
    url: str,
    table_name: str,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
    source_sql: str | None = None,
) -> dict:
    """The CRS to tag the output with, from the SRID the table really stores.

    Raises CartoError if the SRID is unreadable, mixed or unknown. No geometry at all keeps CRS84.
    """
    try:
        srids = _probe_geometry_srids(url, table_name, api_key, timeout, source_sql)
    except CartoError as e:
        raise CartoError(
            f"Carto: could not read the SRID of '{table_name}'.{_CARTO_GEOMETRY_COLUMN}, so "
            f"the output cannot be tagged with a CRS: {e}"
        ) from e
    if not srids:
        debug("No non-NULL geometry to read an SRID from; tagging OGC:CRS84")
        return _crs84()
    if len(srids) > 1:
        raise CartoError(
            f"Table '{table_name}' stores {_CARTO_GEOMETRY_COLUMN} in more than one SRID "
            f"(at least {srids[0]} and {srids[1]}), and a GeoParquet column has one CRS. "
            f"Filter with --where 'ST_SRID({_CARTO_GEOMETRY_COLUMN}) = <srid>' to extract one."
        )
    srid = srids[0]
    crs = _crs_for_srid(srid)
    if crs is None:
        raise CartoError(
            f"Table '{table_name}' stores {_CARTO_GEOMETRY_COLUMN} in SRID {srid}, which "
            "resolves to no EPSG definition, so the output cannot be tagged with a CRS. "
            "Writing it as OGC:CRS84 would label its coordinates as longitude/latitude."
        )
    if srid != 4326:
        info(f"Table geometry is stored in SRID {srid}; tagging the output with it")
    return crs


def _with_geo_metadata(table: pa.Table, version: str | None, crs: dict) -> pa.Table:
    """Attach the ``geo`` block for the ``geometry`` column, keeping other metadata."""
    geo_metadata = compose_geo_block(
        SchemaSource(table.schema),
        GeoBlockOptions(
            geometry_column=BUILT_GEOMETRY_COLUMN,
            version=version or version_to_describe(table.schema),
            describe=version is None,
            covering=None,
            crs=crs,
            stats={BUILT_GEOMETRY_COLUMN: {"geometry_types": []}},  # Mixed types possible
        ),
    )
    return with_geo_block(table, geo_metadata)


def _create_empty_geoparquet_table(
    geoparquet_version: str | None = None, crs: dict | None = None
) -> pa.Table:
    """Create an empty table with GeoParquet metadata; ``crs`` defaults to OGC:CRS84."""
    table = pa.table({BUILT_GEOMETRY_COLUMN: pa.array([], type=pa.binary())})
    return _with_geo_metadata(table, geoparquet_version, crs or _crs84())


def _probe_request_status(full_url: str, timeout: float) -> _CartoStatus:
    """Ask the server what status this exact request gets.

    GDAL's error hides the HTTP status. A probe with no answer returns None, the retryable class.
    """
    # The enclosing run_with_retry owns the attempt budget; do not retry the
    # probe separately or buffer a potentially huge successful response.
    try:
        with http_retry.get_shared_http_client().stream(
            "GET",
            full_url,
            timeout=min(timeout, STATUS_PROBE_TIMEOUT),
            follow_redirects=True,
        ) as response:
            code = response.status_code
            # Carto puts the reason for a 4xx in the body, so read a bounded part of it.
            detail = _read_probe_detail(response) if 400 <= code < 500 and code != 429 else None
            return _CartoStatus(
                code, False, detail=detail, retry_after=response_retry_after(response)
            )
    except Exception as probe_error:  # noqa: BLE001 - any failure means "no status"
        # A probe that times out has no status, so it is retryable. It is *not* evidence that
        # the data request timed out: that comes from the data request's own clock.
        debug(f"Status probe failed ({probe_error}); treating the failure as retryable")
        return _CartoStatus(None, False)


def _read_probe_detail(response) -> str | None:
    """The first ``PROBE_DETAIL_BYTES`` of a 4xx body, made safe to print.

    Unwraps Carto's ``{"error": [...]}`` messages, else uses the raw text.
    """
    try:
        chunk = next(response.iter_bytes(PROBE_DETAIL_BYTES), b"")
    except Exception:  # noqa: BLE001 - the detail is a courtesy, never the verdict
        return None
    text = chunk.decode("utf-8", "replace").strip()
    try:
        payload = json.loads(text)
    except ValueError:
        payload = None
    if isinstance(payload, dict) and isinstance(payload.get("error"), list):
        text = "; ".join(str(item) for item in payload["error"])
    return text or None


def _carto_status_of(
    exc: BaseException, full_url: str, timeout: float, elapsed: float = 0.0
) -> _CartoStatus:
    """What a failed fetch attempt was, per ``exceptions.classify_failure``.

    An attempt that used the whole ``timeout`` timed out; probing it would re-run a heavy query.
    """
    verdict = classify_failure(exc)
    if verdict.kind is FailureKind.LOCAL:
        return _CartoStatus(None, False, local=True)
    if elapsed >= timeout:
        return _CartoStatus(None, True)
    if verdict.kind is FailureKind.HTTP_STATUS:
        return _CartoStatus(verdict.status, False)
    return _probe_request_status(full_url, timeout)


def _is_retryable(status: _CartoStatus) -> bool:
    """No status (refused, DNS, timed out), 408/429, or a 5xx: worth another go."""
    if status.local:
        return False
    code = status.code
    return code is None or is_retryable_status(code)


def _fatal_status_error(
    status: _CartoStatus, table_name: str, fmt: str, exc: BaseException
) -> CartoError | None:
    """Build the fatal error for a classified failure, or None when it is retryable.

    Fatal: a 4xx other than 408/429, a local failure, or an unreadable 2xx/3xx response.
    """
    if _is_retryable(status):
        return None
    reason = exc
    if status.local:
        return CartoError(
            f"Reading table '{table_name}' from Carto failed before any response could be "
            f"classified -- this is a local failure, not a Carto one: {reason}"
        )
    if status.code is not None and status.code < 400:
        return CartoError(
            f"Carto answered HTTP {status.code} for table '{table_name}', but the response "
            f"could not be read as {fmt}. Retrying would fetch the same response; the "
            f"query or the format is the problem: {reason}"
        )
    code = status.code
    if code is None:  # pragma: no cover - _is_retryable already answered for no status
        return None
    message = status_message(
        code,
        subject=f"table '{table_name}'",
        credentials=CARTO_CREDENTIALS_HINT,
    )
    if status.detail:
        message += f" Carto said: {status.detail}"
    return CartoError(message)


def _retry_description(status: _CartoStatus) -> str:
    """Word the retry warning from the classified status, not from the message."""
    if status.timed_out:
        return "Request timed out"
    if status.code is None:
        return "Could not reach Carto"
    return f"Carto returned HTTP {status.code}"


#: The types GDAL gives date text, and the text that each one takes.
_DATE_TEXT = (
    ("DATE", r"\d{4}-\d\d-\d\d"),
    ("TIME", r"\d\d:\d\d:\d\d(\.\d+)?"),
    ("TIMESTAMP_MS", r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(\.\d+)?"),
    ("TIMESTAMPTZ", r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d(:?\d\d)?)"),
)


def _parse_declared_dates(
    conn: duckdb.DuckDBPyConnection, table: pa.Table, fields: dict | None
) -> pa.Table:
    """Give columns that are not declared as strings, and arrive as text, the type of their text."""
    declared_text = set(_columns_declared(fields, "string"))
    for name in table.column_names if fields else ():
        is_text = table[name].type in (pa.string(), pa.large_string())
        if name in declared_text or not is_text or table[name].null_count == table.num_rows:
            continue
        conn.register("_carto_dates", pa.table({"c": table[name].cast(pa.string())}))
        for sql_type, pattern in _DATE_TEXT:
            (fits,) = fetch_one(
                conn.execute(
                    f"SELECT bool_and(regexp_full_match(c, '{pattern}')"
                    f" AND TRY_CAST(c AS {sql_type}) IS NOT NULL)"
                    " FROM _carto_dates WHERE c IS NOT NULL"
                )
            )
            if fits:
                dates = conn.sql(f"SELECT CAST(c AS {sql_type}) FROM _carto_dates").arrow()
                index = table.column_names.index(name)
                table = table.set_column(index, name, dates.read_all().column(0))
                break
        conn.unregister("_carto_dates")
    return table


def _fetch_with_retry(
    url: str,
    table_name: str,
    sql: str,
    fmt: str = "GeoJSON",
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
    max_retries: int = DEFAULT_MAX_RETRIES,
    retry_delay: float = DEFAULT_RETRY_DELAY,
    fields: dict | None = None,
) -> pa.Table:
    """Fetch from Carto, retrying transient failures; CartoError when fatal or exhausted.

    ``fmt="csv"`` reads geometry-less tables. ``fields`` says which columns must stay text.
    """
    # Construct full URL with the requested response format
    fmt_param = "GeoJSON" if fmt == "GeoJSON" else "csv"
    full_url = f"{url}?q={quote(sql)}&format={fmt_param}"
    debug(f"Request URL: {full_url}")
    if api_key:
        full_url += f"&api_key={quote(api_key)}"

    # GeoJSON is parsed with ST_Read; CSV (geometry-less) with read_csv_auto. Both guess
    # types from text, so tell them what the schema declares.
    options = ""
    if fmt == "GeoJSON":
        if fields:
            options = f", open_options := ['{DATE_AS_STRING}']"
        read_expr = f"ST_Read({sql_path(full_url)}{options})"
    else:
        # The reader renames a column whose name differs from another one only in case.
        names: dict[str, str] = {}
        for column in fields or {}:
            names[column] = unique_name(column, names.values())
        text = _columns_declared(fields, "string")
        text_types = [f"{sql_literal(names[column])}: 'VARCHAR'" for column in text]
        # Without it, a header with no rows below it is read as a row.
        options = ", header = true"
        if text_types:
            options += f", types = {{{', '.join(text_types)}}}"
        read_expr = f"read_csv_auto({sql_path(full_url)}{options})"

    started = time.monotonic()

    def attempt() -> pa.Table:
        nonlocal started
        conn = get_duckdb_connection()
        conn.execute("SET allow_asterisks_in_http_paths = true")
        conn.execute(f"SET http_timeout = {math.ceil(timeout)}")
        # run_with_retry owns this request's retry budget. DuckDB's defaults
        # otherwise repeat each native HTTP operation inside every attempt.
        conn.execute("SET http_retries = 0")

        # Start the timeout clock at the request, not at the connection: loading the
        # spatial extension can take longer than a short --timeout.
        started = time.monotonic()
        table = conn.sql(f"SELECT * FROM {read_expr}").arrow().read_all()
        return _parse_declared_dates(conn, table, fields) if fmt == "GeoJSON" else table

    def classify(exc: BaseException) -> RetryVerdict:
        # Classify on the HTTP status, never on the exception message: it embeds full_url
        # and so the user's own table name, WHERE clause and LIMIT.
        status = _carto_status_of(exc, full_url, timeout, elapsed=time.monotonic() - started)
        fatal = _fatal_status_error(status, table_name, fmt_param, exc)
        if fatal is not None:
            raise fatal from exc
        # Retryable: a 408/429/5xx, or no status at all (refused, DNS, timeout).
        return RetryVerdict(
            True,
            retry_after=status.retry_after,
            description=_retry_description(status),
            detail=status,
        )

    try:
        return run_with_retry(
            attempt, max_retries=max_retries, retry_delay=retry_delay, classify=classify
        )
    except RetryExhaustedError as e:
        last = e.last_exception
        if e.verdict is not None and e.verdict.detail.timed_out:
            raise CartoError(
                f"Request timed out after {max_retries} attempts. "
                "The table may be too large. Try using --limit or --where to reduce the result set, "
                "or increase --timeout."
            ) from last
        # The DuckDB message names the URL it failed on, key and all; sanitized
        # rather than echoed.
        raise CartoError(
            f"Failed to fetch data from Carto after {max_retries} attempts: {last}"
        ) from last


def carto_to_table(
    url: str,
    table_name: str,
    *,
    where: str | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    limit: int | None = None,
    include_cols: str | None = None,
    exclude_cols: str | None = None,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
    max_retries: int = DEFAULT_MAX_RETRIES,
    geoparquet_version: str | None = None,
    verbose: bool = False,
    repair_geometry: bool = True,
    geometry: bool | None = None,
) -> pa.Table:
    """Extract a Carto table to PyArrow: GeoParquet metadata with a geometry column, plain without.

    ``geometry=None`` detects the kind, True or False forces it. ``bbox`` (WGS84) needs geometry.
    """
    configure_verbose(verbose)

    # Validate --where before it is interpolated into any query and before any network
    # request. Every carto_to_table caller passes through here.
    if where:
        validate_where_clause(where)
    # The one bbox verdict (bbox_parse); a wrapped bbox is ORed in the SQL.
    bbox = parse_optional_bbox(bbox)

    # Validate URL
    url = _validate_carto_url(url)
    debug(f"Carto URL: {url}")

    # Get API key from parameter or environment
    effective_api_key = api_key or os.environ.get(CARTO_API_KEY_ENV)
    if effective_api_key:
        debug("Using API key for authentication")

    # Rejects a blank entry here too: the Python API never goes through the Click callback.
    include_list = split_column_list(include_cols, "--include-cols")
    exclude_list = split_column_list(exclude_cols, "--exclude-cols")

    # Decide between geometry and plain/tabular extraction. The shape probe
    # carries the schema, which names the columns and says which of them are text.
    if geometry is None:
        has_geometry, fields = _detect_table_shape(url, table_name, effective_api_key, timeout)
    else:
        has_geometry = geometry
        fields = _probe_schema(url, table_name, effective_api_key, timeout)

    # --include-cols becomes the SELECT list, so it names *source* columns and is
    # the only list a schema can answer for ahead of the fetch.
    if fields is not None:
        include_list = resolve_columns_against_schema(include_list, list(fields), "--include-cols")
        if include_list:
            fields = {name: fields[name] for name in include_list}

    if not has_geometry:
        if bbox:
            warn("Ignoring --bbox: table has no geometry column (tabular extraction)")
        return _carto_plain_table(
            url,
            table_name,
            where=where,
            limit=limit,
            include_list=include_list,
            exclude_list=exclude_list,
            fields=fields,
            api_key=effective_api_key,
            timeout=timeout,
            max_retries=max_retries,
        )

    return _carto_geo_table(
        url,
        table_name,
        where=where,
        bbox=bbox,
        limit=limit,
        include_list=include_list,
        exclude_list=exclude_list,
        fields=fields,
        api_key=effective_api_key,
        timeout=timeout,
        max_retries=max_retries,
        geoparquet_version=geoparquet_version,
        repair_geometry=repair_geometry,
    )


def _check_complete(received: int, total: int | None, limit: int | None, recount) -> None:
    """Raise when Carto sent other than the ``total`` rows it counted, up to ``limit``."""
    if received == limit:
        return
    if total is None:
        warn("Carto gives no row count, so gpio cannot check that the download is complete.")
        return

    def _capped(count: int) -> int:
        return count if limit is None else min(count, limit)

    def _recount() -> int | None:
        try:
            return _capped(recount())
        except Exception as e:
            debug(f"Could not get the second row count: {e}")
            return None

    check_row_count(received, _capped(total), _recount)


def _carto_geo_table(
    url: str,
    table_name: str,
    *,
    where: str | None,
    bbox: tuple[float, float, float, float] | None,
    limit: int | None,
    include_list: list[str] | None,
    exclude_list: list[str] | None,
    fields: dict | None,
    api_key: str | None,
    timeout: float,
    max_retries: int,
    geoparquet_version: str | None,
    repair_geometry: bool,
) -> pa.Table:
    """Extract a Carto table with geometry to a GeoParquet-ready PyArrow Table."""
    # Get row count for progress
    try:
        total_count = _get_row_count(url, table_name, where, bbox, api_key, timeout)
        info(f"Table: {table_name}")
        info(f"Total rows matching filter: {total_count:,}")
    except Exception as e:
        debug(f"Could not get row count: {e}")
        total_count = None

    if total_count == 0:
        warn("No rows match the specified filters")
        crs = _resolve_table_crs(url, table_name, api_key, timeout)
        return _create_empty_geoparquet_table(geoparquet_version, crs)

    # Build query
    sql = _build_carto_query(
        table_name=table_name,
        columns=include_list,
        where=where,
        bbox=bbox,
        limit=limit,
    )
    debug(f"SQL: {sql}")

    # Fetch data with retry logic
    progress("Fetching data from Carto...")
    table = _fetch_with_retry(
        url=url,
        table_name=table_name,
        sql=sql,
        fmt="GeoJSON",
        api_key=api_key,
        timeout=timeout,
        max_retries=max_retries,
        fields=fields,
    )
    _check_complete(
        table.num_rows,
        total_count,
        limit,
        lambda: _get_row_count(url, table_name, where, bbox, api_key, timeout),
    )

    # Probed after the fetch, so a missing table or a rejected key still gets
    # the fetch's own status handling rather than a bare probe failure.
    crs = _resolve_table_crs(
        url, table_name, api_key, timeout, source_sql=sql if table.num_rows else None
    )

    if table.num_rows == 0:
        warn("Query returned no rows")
        return _create_empty_geoparquet_table(geoparquet_version, crs)

    debug(f"Received {table.num_rows:,} rows")

    # Rename 'geom' to 'geometry' for consistency
    # DuckDB ST_Read uses 'geom' by default
    col_names = table.column_names
    if "geom" in col_names:
        idx = col_names.index("geom")
        col_names[idx] = BUILT_GEOMETRY_COLUMN
        table = table.rename_columns(col_names)

    # Remove OGC_FID if present (added by ST_Read)
    if "OGC_FID" in table.column_names:
        cols_to_keep = [c for c in table.column_names if c != "OGC_FID"]
        table = table.select(cols_to_keep)

    # Resolve exclusions against the fetched table, after the geometry rename above.
    table = _apply_column_exclusions(table, exclude_list, protect_geometry=True)

    # Tag the CRS the coordinates are really in.
    table = _with_geo_metadata(table, geoparquet_version, crs)

    if table.num_rows > 0:
        table, _ = repair_arrow_table_geometry(table, BUILT_GEOMETRY_COLUMN, repair=repair_geometry)

    success(f"Extracted {table.num_rows:,} features")
    return table


def _carto_plain_table(
    url: str,
    table_name: str,
    *,
    where: str | None,
    limit: int | None,
    include_list: list[str] | None,
    exclude_list: list[str] | None,
    fields: dict | None,
    api_key: str | None,
    timeout: float,
    max_retries: int,
) -> pa.Table:
    """Extract a geometry-less Carto table, via CSV, to a table with no ``geo`` metadata.

    ``bbox`` does not apply here.
    """
    # Get row count for progress (no spatial filter for tabular tables)
    try:
        total_count = _get_row_count(url, table_name, where, None, api_key, timeout)
        info(f"Table: {table_name} (no geometry — extracting as plain table)")
        info(f"Total rows matching filter: {total_count:,}")
    except Exception as e:
        debug(f"Could not get row count: {e}")
        total_count = None

    # Build query without geometry/bbox
    sql = _build_carto_query(
        table_name=table_name,
        columns=include_list,
        where=where,
        limit=limit,
        include_geom=False,
    )
    debug(f"SQL: {sql}")

    # Fetch data with retry logic (CSV format)
    progress("Fetching data from Carto...")
    table = _fetch_with_retry(
        url=url,
        table_name=table_name,
        sql=sql,
        fmt="csv",
        api_key=api_key,
        timeout=timeout,
        max_retries=max_retries,
        fields=fields,
    )
    _check_complete(
        table.num_rows,
        total_count,
        limit,
        lambda: _get_row_count(url, table_name, where, None, api_key, timeout),
    )

    if table.num_rows == 0:
        warn("Query returned no rows")

    debug(f"Received {table.num_rows:,} rows")

    # 'geometry' is not a column on this path, so naming it is an error rather than
    # something to protect.
    table = _apply_column_exclusions(table, exclude_list, protect_geometry=False)

    success(f"Extracted {table.num_rows:,} rows (plain table, no geometry)")
    return table


def convert_carto_to_geoparquet(
    url: str,
    table_name: str,
    output_file: str,
    *,
    where: str | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    limit: int | None = None,
    include_cols: str | None = None,
    exclude_cols: str | None = None,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
    max_retries: int = DEFAULT_MAX_RETRIES,
    skip_hilbert: bool = False,
    skip_bbox: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    geoparquet_version: str | None = None,
    overwrite: bool = False,
    verbose: bool = False,
    repair_geometry: bool = True,
    geometry: bool | None = None,
) -> None:
    """Extract a Carto table to optimized GeoParquet, or to plain Parquet when it has no geometry.

    With ``repair_geometry=False``, invalid geometry is kept and a warning reports the count.
    """
    configure_verbose(verbose)

    handle_output_overwrite(output_file, overwrite)

    # Fetch data
    table = carto_to_table(
        url=url,
        table_name=table_name,
        where=where,
        bbox=bbox,
        limit=limit,
        include_cols=include_cols,
        exclude_cols=exclude_cols,
        api_key=api_key,
        timeout=timeout,
        max_retries=max_retries,
        geoparquet_version=geoparquet_version,
        verbose=verbose,
        repair_geometry=repair_geometry,
        geometry=geometry,
    )

    # Plain/tabular tables carry no 'geo' metadata; Hilbert/bbox don't apply.
    is_geo = bool(table.schema.metadata and b"geo" in table.schema.metadata)

    # Apply Hilbert ordering (unless skipped, geometry only)
    if is_geo and not skip_hilbert and table.num_rows > 0:
        progress("Applying Hilbert curve ordering...")
        from geoparquet_io.core.hilbert_order import hilbert_order_table

        table = hilbert_order_table(table, geometry_column=BUILT_GEOMETRY_COLUMN)
        debug("Hilbert sort complete")

    # Add bbox column (unless skipped, geometry only)
    if is_geo and not skip_bbox and table.num_rows > 0:
        progress("Adding bbox column...")
        from geoparquet_io.core.add.bbox import add_bbox_table

        table = add_bbox_table(table, geometry_column=BUILT_GEOMETRY_COLUMN)
        debug("Bbox column added")

    # An empty geometry_column stops write_geoparquet_table's name-based detection from
    # mistaking a tabular 'the_geom' string column for geometry.
    progress(f"Writing to {output_file}...")
    write_geoparquet_table(
        table,
        output_file,
        geometry_column=None if is_geo else "",
        compression=compression,
        compression_level=compression_level,
        row_group_size_mb=row_group_size_mb,
        row_group_rows=row_group_rows,
        geoparquet_version=geoparquet_version if is_geo else None,
    )

    noun = "features" if is_geo else "rows"
    success(f"Wrote {table.num_rows:,} {noun} to {output_file}")
