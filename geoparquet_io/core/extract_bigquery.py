#!/usr/bin/env python3
"""BigQuery extraction to GeoParquet, through DuckDB's BigQuery extension."""

from __future__ import annotations

import os
import re
from contextlib import nullcontext

import duckdb
import pyarrow as pa

from geoparquet_io.core.bbox_parse import any_piece, parse_bbox
from geoparquet_io.core.column_selection import (
    exclude_columns,
    find_column,
    has_column,
    resolve_columns_against_schema,
    same_column,
    split_column_list,
)
from geoparquet_io.core.duckdb_utils import (
    as_wkb_sql,
    describe_query,
    duckdb_type_is_geometry,
    fetch_one,
    get_duckdb_connection,
    quote_identifier,
    sql_literal,
    validate_where_clause,
    where_condition_fragment,
)
from geoparquet_io.core.edges import SPHERICAL
from geoparquet_io.core.exceptions import ValidationError, clean_error_text
from geoparquet_io.core.file_utils import handle_output_overwrite
from geoparquet_io.core.geometry_detection import GEOGRAPHY_SOURCE_NAMES, primary_geometry_column
from geoparquet_io.core.geometry_repair import repair_arrow_table_geometry
from geoparquet_io.core.logging_config import (
    configure_verbose,
    debug,
    progress,
    success,
    warn,
)
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.parquet_writer import WriteOptions
from geoparquet_io.core.write_funnels import write_geoparquet_table, write_plain_parquet_table

# Regex patterns for GCP resource validation
# Project IDs: 6-30 chars, lowercase letters, digits, hyphens, must start with letter
_PROJECT_ID_PATTERN = r"^[a-z][a-z0-9\-]{5,29}$"
# Table ID parts: alphanumeric with underscores and hyphens
_TABLE_PART_PATTERN = r"^[a-zA-Z0-9_\-]+$"


def _quote_bigquery_identifier(name: str) -> str:
    """Quote a RAW identifier for **BigQuery** with backticks; raises ValueError if empty or NUL.
    Never use :func:`quote_identifier` here: GoogleSQL reads ``"..."`` as a string literal.
    """
    if not name:
        raise ValueError("Cannot quote an empty BigQuery identifier")
    if "\x00" in name:
        raise ValueError(clean_error_text(f"BigQuery identifier contains a NUL byte: {name!r}"))
    escaped = name.replace("\\", "\\\\").replace("`", "\\`")
    return f"`{escaped}`"


def _validate_project_id(project: str) -> str:
    """Return the GCP project ID, or raise ValueError; it is interpolated into SQL."""
    import re

    if not re.match(_PROJECT_ID_PATTERN, project):
        raise ValueError(
            clean_error_text(
                f"Invalid GCP project ID: '{project}'. "
                "Project IDs must be 6-30 characters, start with a lowercase letter, "
                "and contain only lowercase letters, digits, and hyphens."
            )
        )
    return project


def _validate_table_part(part: str, part_name: str) -> str:
    """Return one part of a BigQuery table ID, or raise ValueError on invalid characters."""
    import re

    if not re.match(_TABLE_PART_PATTERN, part):
        raise ValueError(
            clean_error_text(
                f"Invalid BigQuery {part_name}: '{part}'. "
                "Must contain only alphanumeric characters, underscores, and hyphens."
            )
        )
    return part


def _normalize_table_id(table_id: str, project: str | None = None) -> str:
    """Return a validated project.dataset.table ID; ``project`` overrides the one in ``table_id``.
    Raises ValueError if the format is invalid or no project is known.
    """
    parts = table_id.split(".")

    if len(parts) == 3:
        # project.dataset.table format
        table_project, dataset, table = parts
        _validate_table_part(table_project, "project")
        _validate_table_part(dataset, "dataset")
        _validate_table_part(table, "table")

        # Project override takes precedence
        if project:
            _validate_project_id(project)
            return f"{project}.{dataset}.{table}"
        return table_id

    elif len(parts) == 2:
        # dataset.table format - requires project parameter
        dataset, table = parts
        _validate_table_part(dataset, "dataset")
        _validate_table_part(table, "table")

        if not project:
            raise ValueError(
                clean_error_text(
                    f"Table ID '{table_id}' uses dataset.table format but no project was specified. "
                    "Either use project.dataset.table format or provide --project."
                )
            )
        _validate_project_id(project)
        return f"{project}.{dataset}.{table}"

    else:
        raise ValueError(
            clean_error_text(
                f"Invalid BigQuery table ID: '{table_id}'. "
                "Expected format: dataset.table or project.dataset.table"
            )
        )


class BigQueryConnection:
    """Context manager for DuckDB connection with BigQuery extension.
    Restores environment variables even if setup fails partway through.
    """

    def __init__(
        self,
        project: str | None = None,
        credentials_file: str | None = None,
    ):
        self.project = project
        self.credentials_file = credentials_file
        self._original_creds: str | None = None
        self._creds_was_set: bool = False
        self._creds_modified: bool = False
        self._con: duckdb.DuckDBPyConnection | None = None

    def _restore_credentials(self) -> None:
        """Restore original GOOGLE_APPLICATION_CREDENTIALS state."""
        if not self._creds_modified:
            return
        if self._creds_was_set:
            if self._original_creds is not None:
                os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = self._original_creds
        else:
            os.environ.pop("GOOGLE_APPLICATION_CREDENTIALS", None)
        self._creds_modified = False

    def _cleanup(self) -> None:
        """Clean up connection and credentials."""
        if self._con:
            try:
                self._con.close()
            except Exception:
                pass  # Ignore close errors during cleanup
            self._con = None
        self._restore_credentials()

    def __enter__(self) -> duckdb.DuckDBPyConnection:
        # Save original credentials state before any modifications
        self._original_creds = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
        self._creds_was_set = "GOOGLE_APPLICATION_CREDENTIALS" in os.environ

        try:
            self._con = _setup_bigquery_connection()

            # Configure authentication via environment variable if credentials file provided
            if self.credentials_file:
                expanded_path = os.path.expanduser(self.credentials_file)
                if not os.path.exists(expanded_path):
                    raise FileNotFoundError(
                        clean_error_text(f"Credentials file not found: {expanded_path}")
                    )
                os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = expanded_path
                self._creds_modified = True

            return self._con

        except Exception:
            # Clean up any partial state on failure
            self._cleanup()
            raise

    def __exit__(self, _exc_type, _exc_val, _exc_tb):
        self._cleanup()
        return False  # Don't suppress exceptions


def _setup_bigquery_connection() -> duckdb.DuckDBPyConnection:
    """Create a DuckDB connection with spatial, BigQuery and ZSTD Arrow compression."""
    # Use get_duckdb_connection for consistent setup (spatial + geometry_always_xy)
    con = get_duckdb_connection(load_spatial=True, load_httpfs=False, isolated=True)

    try:
        # Layer BigQuery extension on top
        # CRITICAL: spatial must be loaded BEFORE bigquery for geography conversion
        try:
            con.execute("FORCE INSTALL bigquery FROM community;")
        except Exception:
            # Ignore race conditions during parallel extension installation
            pass
        con.execute("LOAD bigquery;")

        # Reduce BigQuery Storage API network transfer with ZSTD compression
        con.execute("SET bq_arrow_compression = 'ZSTD';")

        # Note: bq_geography_as_geometry is NOT set — deprecated in DuckDB 1.5.
        # GEOGRAPHY columns map to GEOMETRY automatically (core type).

        return con
    except Exception:
        con.close()
        raise


def _googlesql_string(value: str) -> str:
    """Quote a RAW value as a **GoogleSQL** string literal; raises ValueError on a NUL byte.
    Never for DuckDB SQL: GoogleSQL escapes with a backslash, not a doubled quote.
    """
    if "\x00" in value:
        raise ValueError(clean_error_text(f"GoogleSQL string contains a NUL byte: {value!r}"))
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _get_table_row_count(
    con: duckdb.DuckDBPyConnection,
    table_id: str,
) -> int | None:
    """Get approximate row count from __TABLES__ metadata without a scan, or None on failure."""
    try:
        # Parse table_id to get project.dataset.table
        parts = table_id.split(".")
        if len(parts) == 3:
            project, dataset, table = parts
        elif len(parts) == 2:
            # Use default project from connection
            dataset, table = parts
            project = None
        else:
            return None

        # The path is a GoogleSQL backtick identifier and the table a GoogleSQL string.
        # _bigquery_query_relation then escapes the whole statement once for DuckDB.
        path = f"{project}.{dataset}.__TABLES__" if project else f"{dataset}.__TABLES__"
        googlesql = (
            f"SELECT row_count FROM {_quote_bigquery_identifier(path)} "
            f"WHERE table_id = {_googlesql_string(table)}"
        )
        query = f"SELECT * FROM {_bigquery_query_relation(project or '', googlesql)}"
        result = fetch_one(con.execute(query))
        return result[0] if result else None
    except Exception:
        return None


# BigQuery's words when the Storage Read API behind bigquery_scan is given a view,
# materialized view or external table. Lowercased, to match a lowercased error message.
_NON_TABLE_ENTITY = "non-table entities cannot be read with the storage api"


#: What ``table_id`` is called in an error message when there is no table id,
#: because the relation came from ``--sql``.
_SQL_SOURCE_LABEL = "the --sql query"

#: Raised when --sql is combined with anything that shapes the query. Shared
#: with the CLI so the flag names a user sees are written once.
_SQL_EXCLUSIVE_MESSAGE = (
    "--sql replaces the table source; express columns, filters and limits in the SQL itself."
)


# One GoogleSQL lexeme to step over whole, so a ';' or keyword inside it is not taken for
# code: a literal or a comment. Block comments do not nest. \x22 is a double quote.
_GOOGLESQL_OPAQUE = re.compile(
    r"(?:[rRbB]{1,2})?(?:'{3}(?:\\.|[^\\])*?'{3}|\x22{3}(?:\\.|[^\\])*?\x22{3})"
    r"|(?:[rRbB]{1,2})?(?:'(?:\\.|[^'\\\n])*'|\"(?:\\.|[^\"\\\n])*\")"
    r"|`(?:\\.|[^`\\])*`"
    r"|(?:--|#)[^\n]*"
    r"|/\*.*?\*/",
    re.S,
)
_READ_ONLY_LEADS = ("SELECT", "WITH")


def _require_single_query(sql: str) -> None:
    """Raise InvalidParameterError unless ``--sql`` is exactly one SELECT (or WITH) query.
    BigQuery runs it while gpio only describes the schema. Not a permission boundary.
    """
    from geoparquet_io.core.exceptions import InvalidParameterError

    # A comment becomes whitespace and a literal becomes an empty one, so what
    # is left is the statement's code alone.
    code = _GOOGLESQL_OPAQUE.sub(lambda m: " " if m.group(0)[0] in "-#/" else "''", sql)
    statements = [part for part in code.split(";") if part.strip()]
    head = code.lstrip(" \t\r\n(")
    lead = head.split(None, 1)[0].upper() if head.strip() else ""
    if len(statements) != 1 or lead not in _READ_ONLY_LEADS:
        raise InvalidParameterError(
            "sql",
            "--sql must be a single SELECT (or WITH ... SELECT) query: extract "
            "only reads, and BigQuery would run any other statement -- or a "
            "second one after a ';' -- against the warehouse before a row came "
            "back.",
        )


def _bigquery_query_relation(project: str, googlesql: str) -> str:
    """Wrap a RAW GoogleSQL statement as a DuckDB ``bigquery_query(...)`` relation.
    Escapes it exactly once, so it cannot close the DuckDB literal; never pre-escape.
    """
    return f"bigquery_query({sql_literal(project)}, {sql_literal(googlesql)})"


def _bigquery_view_relation(
    table_id: str,
    conditions: list[str] | None = None,
    limit: int | None = None,
    columns: list[str] | None = None,
) -> str:
    """Build a ``bigquery_query(...)`` relation for a view, which ``bigquery_scan`` cannot read.
    ``table_id`` must come from :func:`_normalize_table_id`: it is interpolated raw.
    """
    # bigquery_query bills the job to its first argument. _normalize_table_id
    # has already made the id fully qualified, so its project is the right one.
    project = table_id.split(".")[0]
    projection = ", ".join(_quote_bigquery_identifier(c) for c in columns) if columns else "*"
    inner = f"SELECT {projection} FROM `{table_id}`"
    if conditions:
        inner += " WHERE " + " AND ".join(conditions)
    if limit is not None:
        inner += f" LIMIT {limit}"
    return _bigquery_query_relation(project, inner)


# The only string literal both dialects lex identically: single quotes, with no quote or
# backslash inside.
_PORTABLE_STRING = re.compile(r"'[^'\\]*'\s*")
# Any other token is one unbroken word or operator; whitespace followed by more
# text inside its span means a comment the tokenizer skipped.
_PORTABLE_TOKEN = re.compile(r"\S+\s*")


def _where_portability_problem(text: str, kind: object) -> str | None:
    """Name what makes one token of a --where read differently in GoogleSQL."""
    # DuckDB 2.0's tokenizer emits a comment as a token of its own; 1.5 skips
    # it, which the unbroken-token check below catches instead.
    if kind == duckdb.token_type.comment:
        return "a comment"
    if kind == duckdb.token_type.string_const:
        if _PORTABLE_STRING.fullmatch(text):
            return None
        return f"the string literal {text.strip()} (a quote, a backslash or a comment)"
    if kind == duckdb.token_type.identifier and text.startswith('"'):
        return f"the double-quoted name {text.strip()}, which GoogleSQL reads as a string"
    if not _PORTABLE_TOKEN.fullmatch(text):
        return "a comment"
    return None


def _require_where_portable_to_googlesql(where: str) -> None:
    """Raise ValidationError on a --where that BigQuery would read differently from DuckDB.
    It was validated as DuckDB SQL, so only bare names and plain single-quoted strings pass.
    """
    tokens = duckdb.tokenize(where)
    if not tokens:
        # Whitespace-only, or all comment on a tokenizer that skips comments:
        # refuse cleanly instead of crashing on the zip's length mismatch.
        problem = "a comment" if where.strip() else "no SQL at all"
    else:
        problem = "a comment" if where[: tokens[0][0]].strip() else None
    if "\\" in where:
        problem = "a backslash"
    ends = ([pos for pos, _ in tokens[1:]] + [len(where)]) if tokens else []
    for (start, kind), end in zip(tokens, ends, strict=True):
        problem = problem or _where_portability_problem(where[start:end], kind)
    if problem:
        raise ValidationError(
            f"--where contains {problem}. This relation is a view, so the clause runs "
            "inside BigQuery as GoogleSQL, and only bare column names, plain "
            "single-quoted strings (no quote or backslash inside) and no comments "
            "read the same there as in DuckDB. Simplify the clause, or write the "
            "whole GoogleSQL statement with --sql."
        )


def _schema_rows(
    con: duckdb.DuckDBPyConnection,
    table_id: str | None = None,
    table_source: str = "bigquery",
    relation: str | None = None,
) -> list[tuple[str, str]]:
    """Return ``(column name, column type)`` for every column, in schema order.
    ``table_id`` must come from :func:`_normalize_table_id`; ``relation`` must already be escaped.
    """
    if relation is None:
        if table_source == "bigquery":
            relation = f"bigquery_scan({sql_literal(table_id)})"
        else:
            relation = quote_identifier(table_id)
    return describe_query(con, f"SELECT * FROM {relation}")


def _detect_geometry_column_from_schema(
    con: duckdb.DuckDBPyConnection,
    table_id: str,
    geography_column: str | None = None,
    table_source: str = "bigquery",
    schema_rows: list[tuple[str, str]] | None = None,
) -> str | None:
    """Detect the native GEOMETRY-typed column, or None.
    VARCHAR columns holding WKT/GeoJSON are never detected; the user must name them.
    """
    if schema_rows is None:
        schema_rows = _schema_rows(con, table_id, table_source)

    geometry_cols = []
    all_cols = []
    for col_name, col_type in schema_rows:
        all_cols.append(col_name)
        if duckdb_type_is_geometry(col_type):
            geometry_cols.append(col_name)

    # If explicit column provided and it's a native GEOMETRY column, use it
    if geography_column:
        found = find_column(geography_column, geometry_cols)
        if found is not None:
            return found
        # Check column exists (for better error messages later)
        if not has_column(all_cols, geography_column):
            raise ValueError(
                clean_error_text(
                    f"Column '{geography_column}' not found in table '{table_id}'. "
                    f"Available columns: {all_cols}."
                )
            )
        # Column exists but isn't GEOMETRY type - return None so caller
        # can handle it as VARCHAR with WKT/GeoJSON parsing
        return None

    # The owner over the GEOMETRY-typed columns only (a VARCHAR is never one
    # here): a standard name among them, else the first.
    typed = [(c, t) for c, t in schema_rows if duckdb_type_is_geometry(t)]
    return primary_geometry_column(typed, extra_names=GEOGRAPHY_SOURCE_NAMES)


def _schema_column_names(
    con: duckdb.DuckDBPyConnection,
    table_id: str | None = None,
    table_source: str = "bigquery",
    schema_rows: list[tuple[str, str]] | None = None,
) -> list[str]:
    """Return the table's column names, in schema order.
    A ``--sql`` relation has no table id, so it needs ``schema_rows``.
    """
    if schema_rows is None:
        schema_rows = _schema_rows(con, table_id, table_source)
    return [name for name, _ in schema_rows]


def _get_column_type(
    con: duckdb.DuckDBPyConnection,
    table_id: str | None,
    column_name: str,
    schema_rows: list[tuple[str, str]] | None = None,
) -> str:
    """Get the uppercase DuckDB type of a column in a BigQuery table."""
    if schema_rows is None:
        schema_rows = _schema_rows(con, table_id)
    found = find_column(column_name, [name for name, _ in schema_rows])
    if found is None:
        return "VARCHAR"
    return next(col_type for name, col_type in schema_rows if name == found).upper()


def _resolve_column_name(
    con: duckdb.DuckDBPyConnection,
    table_id: str | None,
    column_name: str,
    table_source: str = "bigquery",
    schema_rows: list[tuple[str, str]] | None = None,
) -> str:
    """Resolve a column name to its schema spelling, or return the input if not found."""
    names = _schema_column_names(con, table_id, table_source, schema_rows)
    return find_column(column_name, names) or column_name


def _build_geometry_select_expr(
    column_name: str,
    column_type: str,
    geometry_format: str = "wkt",
) -> str:
    """Build the ST_AsWKB(...) expression for a native, WKT or GeoJSON geometry column."""
    if duckdb_type_is_geometry(column_type):
        return f"{as_wkb_sql(quote_identifier(column_name))} AS {quote_identifier(column_name)}"
    elif geometry_format == "geojson":
        return f"{as_wkb_sql(f'ST_GeomFromGeoJSON({quote_identifier(column_name)})')} AS {quote_identifier(column_name)}"
    else:
        # Default: WKT
        return f"{as_wkb_sql(f'ST_GeomFromText({quote_identifier(column_name)})')} AS {quote_identifier(column_name)}"


def _build_select_with_wkb(
    columns: list[str] | None,
    geometry_column: str | None,
    con: duckdb.DuckDBPyConnection,
    table_id: str | None,
    geometry_format: str = "wkt",
    schema_rows: list[tuple[str, str]] | None = None,
) -> tuple[str, list[str]]:
    """Build the SELECT clause with ST_AsWKB on geometry, and the list of actual column names.
    DuckDB exports GEOMETRY to Arrow in an internal format, not standard WKB.
    """
    # Get all column names if selecting all
    if columns is None:
        columns = _schema_column_names(con, table_id, schema_rows=schema_rows)

    # Detect geometry column type if we have one
    geom_col_type = ""
    if geometry_column:
        geom_col_type = _get_column_type(con, table_id, geometry_column, schema_rows)

    # Build SELECT with appropriate geometry conversion
    select_parts = []
    for col in columns:
        if geometry_column and same_column(col, geometry_column):
            select_parts.append(_build_geometry_select_expr(col, geom_col_type, geometry_format))
        else:
            select_parts.append(quote_identifier(col))

    return ", ".join(select_parts), columns


def _handle_dry_run(
    validated_table_id: str,
    include_list: list[str] | None,
    bbox: str | None,
    bbox_mode: str,
    bbox_threshold: int,
    where: str | None,
    limit: int | None,
) -> None:
    """Handle dry_run mode by printing the SQL query without executing."""
    if include_list:
        select_cols = ", ".join(quote_identifier(c) for c in include_list)
    else:
        select_cols = "*"

    query = _build_dry_run_query(validated_table_id, select_cols, bbox, bbox_mode, bbox_threshold)

    # Add DuckDB-side conditions. where_condition_fragment() closes the paren on
    # its own line so a trailing '--' in the clause cannot comment out the LIMIT.
    if where:
        keyword = " AND " if "WHERE" in query else " WHERE "
        query += keyword + where_condition_fragment(where)
    if limit is not None:
        query += f" LIMIT {limit}"

    progress(f"SQL: {query}")
    progress("(Actual query will use ST_AsWKB for geometry columns)")


def _handle_sql_dry_run(project: str, sql: str) -> None:
    """Print the statement a ``--sql`` run would issue, without connecting.
    It omits the ``ST_AsWKB`` on geometry, whose type is only known after a connection.
    """
    progress(f"SQL: SELECT * FROM {_bigquery_query_relation(project, sql)}")
    progress("(Actual query will use ST_AsWKB for geometry columns)")


def _build_dry_run_query(
    table_id: str,
    select_cols: str,
    bbox: str | None,
    bbox_mode: str,
    bbox_threshold: int,
) -> str:
    """Build a dry run query string for display."""
    if not bbox:
        return f"SELECT {select_cols} FROM bigquery_scan({sql_literal(table_id)})"

    # Show bbox mode info
    if bbox_mode == "auto":
        progress(f"Bbox mode: auto (threshold: {bbox_threshold:,} rows)")
        progress("(Will check table size to determine server vs local filtering)")
    else:
        progress(f"Bbox mode: {bbox_mode}")

    parsed = parse_bbox(bbox)

    if bbox_mode == "local":
        query = f"SELECT {select_cols} FROM bigquery_scan({sql_literal(table_id)})"
        query += " WHERE " + any_piece(
            parsed,
            lambda b: f"ST_Intersects(<geometry_column>, ST_GeomFromText('{b.polygon_wkt()}'))",
        )
    else:
        # Server or auto mode - show server-side as example. Escaped once here,
        # mirroring the real path in _build_bigquery_query.
        bq_filter = any_piece(
            parsed,
            lambda b: f"ST_INTERSECTS(<geometry_column>, ST_GEOGFROMTEXT('{b.polygon_wkt()}'))",
        )
        query = (
            f"SELECT {select_cols} FROM bigquery_scan("
            f"{sql_literal(table_id)}, filter={sql_literal(bq_filter)})"
        )

    return query


def _build_column_list(
    con: duckdb.DuckDBPyConnection,
    table_id: str,
    include_list: list[str] | None,
    exclude_list: list[str] | None,
    geom_col: str | None,
    schema_columns: list[str] | None = None,
) -> list[str] | None:
    """Build the column list for SELECT from include/exclude lists, or None for all columns.
    ``schema_columns`` saves a DESCRIBE round-trip against BigQuery.
    """
    if include_list is not None:
        # Ensure geometry column is included unless explicitly excluded
        cols_to_select = list(include_list)
        if geom_col and geom_col not in cols_to_select:
            if exclude_list is None or geom_col not in exclude_list:
                cols_to_select.append(geom_col)
        return cols_to_select

    if exclude_list is not None:
        # Push down exclusions: get all columns, then remove excluded ones
        all_schema_cols = (
            schema_columns if schema_columns is not None else _schema_column_names(con, table_id)
        )
        return exclude_columns(all_schema_cols, exclude_list)

    return None  # All columns


def _determine_bbox_strategy(
    con: duckdb.DuckDBPyConnection,
    table_id: str,
    bbox_mode: str,
    bbox_threshold: int,
    is_view: bool = False,
) -> bool:
    """Return True to filter the bbox server-side, False to filter locally."""
    if bbox_mode == "server":
        debug("Using server-side bbox filter (forced by --bbox-mode server)")
        return True
    if bbox_mode == "local":
        debug("Using local bbox filter (forced by --bbox-mode local)")
        return False

    # A view has no __TABLES__ row count for auto mode to weigh. Filter it server-side, or
    # the whole view is streamed only to be discarded.
    if is_view:
        debug("Using server-side bbox filter (a view has no row count to weigh)")
        return True

    row_count = _get_table_row_count(con, table_id)
    if row_count is not None:
        use_server = row_count >= bbox_threshold
        debug(f"Table has {row_count:,} rows, threshold is {bbox_threshold:,}")
        if use_server:
            debug("Using server-side bbox filter (table exceeds threshold)")
        else:
            debug("Using local bbox filter (table below threshold)")
        return use_server

    # Fallback to local if we can't get row count
    debug("Could not determine row count, defaulting to local filter")
    return False


def _build_bbox_filters(
    bbox: str,
    geom_col: str,
    use_server_side: bool,
    is_native_geometry: bool = True,
    geometry_format: str = "wkt",
) -> tuple[list[str], list[str]]:
    """Build (bq_filters, local_conditions) for a "xmin,ymin,xmax,ymax" bbox.
    bq_filters are unescaped GoogleSQL: the caller escapes them once, in the DuckDB literal.
    """
    parsed = parse_bbox(bbox)
    bq_filters = []
    local_conditions = []

    if use_server_side:
        # BigQuery server-side filter. GoogleSQL dialect: identifiers are
        # backtick-quoted, because "..." is a STRING literal here.
        bq_col = _quote_bigquery_identifier(geom_col)
        if is_native_geometry:
            subject = bq_col  # Native GEOGRAPHY column - use directly
        elif geometry_format == "geojson":
            subject = f"ST_GEOGFROMGEOJSON({bq_col})"
        else:
            subject = f"ST_GEOGFROMTEXT({bq_col})"
        bbox_filter = any_piece(
            parsed, lambda b: f"ST_INTERSECTS({subject}, ST_GEOGFROMTEXT('{b.polygon_wkt()}'))"
        )
        bq_filters.append(bbox_filter)
        debug(f"BigQuery filter: {bbox_filter}")
    else:
        # DuckDB local filter - DuckDB dialect, so quote_identifier applies.
        local_col = quote_identifier(geom_col)
        if is_native_geometry:
            subject = local_col
        elif geometry_format == "geojson":
            subject = f"ST_GeomFromGeoJSON({local_col})"
        else:
            subject = f"ST_GeomFromText({local_col})"
        bbox_filter = any_piece(
            parsed, lambda b: f"ST_Intersects({subject}, ST_GeomFromText('{b.polygon_wkt()}'))"
        )
        local_conditions.append(bbox_filter)
        debug(f"DuckDB filter: {bbox_filter}")

    return bq_filters, local_conditions


def _validate_sql_source(
    table_id: str | None,
    sql: str | None,
    project: str | None,
    query_shaping: dict[str, object],
) -> None:
    """Raise InvalidParameterError on a missing or ambiguous source, or ``--sql`` with shaping.
    ``--sql`` needs ``project`` to bill; ``query_shaping`` holds only what the user supplied.
    """
    from geoparquet_io.core.exceptions import InvalidParameterError

    # "is None", not truthiness: an empty statement is a (bad) statement, and
    # reading it as "no --sql" would silently fall back to the table.
    if not table_id and sql is None:
        raise InvalidParameterError(
            "TABLE_ID",
            "No BigQuery source given. Pass a TABLE_ID, or --sql with the "
            "GoogleSQL statement to run.",
        )
    if sql is None:
        return
    if table_id:
        raise InvalidParameterError(
            "sql",
            f"{_SQL_EXCLUSIVE_MESSAGE} Drop the TABLE_ID, and name the "
            "relation inside the statement instead.",
        )
    if not project:
        raise InvalidParameterError(
            "project",
            "--sql requires --project: the query job has to be billed to a "
            "project, and with no TABLE_ID there is none to take it from.",
        )
    _require_single_query(sql)
    # "is not None", not truthiness: limit=0 or an empty column list is still
    # an answer to a question the statement already answers.
    supplied = sorted(name for name, value in query_shaping.items() if value is not None)
    if supplied:
        raise InvalidParameterError(
            "sql",
            f"{_SQL_EXCLUSIVE_MESSAGE} Given with sql: {', '.join(supplied)}.",
        )


def extract_bigquery(
    table_id: str | None = None,
    output_parquet: str | None = None,
    *,
    sql: str | None = None,
    project: str | None = None,
    credentials_file: str | None = None,
    where: str | None = None,
    bbox: str | None = None,
    bbox_mode: str = "auto",
    bbox_threshold: int = 500000,
    limit: int | None = None,
    include_cols: str | None = None,
    exclude_cols: str | None = None,
    geography_column: str | None = None,
    geometry_format: str = "wkt",
    edges: str | None = None,
    dry_run: bool = False,
    show_sql: bool = False,
    verbose: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    geoparquet_version: str | None = None,
    overwrite: bool = False,
    repair_geometry: bool = True,
    memory_limit: str | None = None,
) -> pa.Table | None:
    """Extract a BigQuery table, view or ``sql`` statement to (Geo)Parquet, or return a Table.
    Without a geometry column the output is plain Parquet. ``memory_limit`` bounds the read only.
    """
    configure_verbose(verbose)

    # The dict uses the Python API argument names: the CLI refuses these combinations
    # itself, by flag name, so only an API caller reads them.
    _validate_sql_source(
        table_id,
        sql,
        project,
        {
            "columns": include_cols,
            "exclude_columns": exclude_cols,
            "where": where,
            "bbox": bbox,
            "bbox_mode": bbox_mode if bbox_mode != "auto" else None,
            "bbox_threshold": bbox_threshold if bbox_threshold != 500000 else None,
            "limit": limit,
        },
    )

    # Validate --where before it is interpolated into any query and before any connection.
    if where:
        validate_where_clause(where)

    if sql:
        # --sql carries no table id, so use the given project. _validate_project_id keeps
        # the id from breaking out of the DuckDB string literal.
        validated_table_id = None
        normalized_project = _validate_project_id(project)
    else:
        # Normalize table_id early - validates format and applies project override
        # This ensures validated_table_id is always project.dataset.table format
        validated_table_id = _normalize_table_id(table_id, project)

        # Extract project from normalized table_id for connection setup
        normalized_project = validated_table_id.split(".")[0]

    # Parse column lists
    include_list = split_column_list(include_cols, "--include-cols")
    exclude_list = split_column_list(exclude_cols, "--exclude-cols")

    # Check if output file exists and handle overwrite
    if output_parquet and not dry_run:
        handle_output_overwrite(output_parquet, overwrite)

    # Handle dry_run without connecting to BigQuery
    if dry_run:
        if sql:
            _handle_sql_dry_run(normalized_project, sql)
        else:
            _handle_dry_run(
                validated_table_id, include_list, bbox, bbox_mode, bbox_threshold, where, limit
            )
        return None

    # Execute the actual BigQuery extraction
    return _execute_bigquery_extraction(
        validated_table_id=validated_table_id,
        sql=sql,
        project=normalized_project,
        credentials_file=credentials_file,
        geography_column=geography_column,
        geometry_format=geometry_format,
        edges=edges,
        include_list=include_list,
        exclude_list=exclude_list,
        bbox=bbox,
        bbox_mode=bbox_mode,
        bbox_threshold=bbox_threshold,
        where=where,
        limit=limit,
        show_sql=show_sql,
        output_parquet=output_parquet,
        write=WriteOptions.pick(locals()),
        verbose=verbose,
        repair_geometry=repair_geometry,
    )


def _run_read(
    con: duckdb.DuckDBPyConnection,
    query: str,
    show_sql: bool,
) -> pa.Table:
    """Issue one read and return its Arrow table."""
    if show_sql:
        progress(f"SQL: {query}")
    debug(f"Executing BigQuery query: {query}")
    progress("Querying BigQuery...")
    return con.sql(query).arrow().read_all()


def _read_with_view_fallback(
    con: duckdb.DuckDBPyConnection,
    build_query,
    validated_table_id: str,
    *,
    show_sql: bool,
) -> pa.Table:
    """Read through ``bigquery_scan``, retrying as a query job for a view or external table.
    Only the read can tell: a DESCRIBE succeeds for a view too.
    """
    try:
        return _run_read(con, build_query(is_view=False), show_sql)
    except duckdb.Error as exc:
        if _NON_TABLE_ENTITY not in str(exc).lower():
            raise
        progress(
            f"{validated_table_id} is a view or external table, which the Storage "
            "Read API cannot serve; reading it with a BigQuery query job instead, "
            "billed by bytes scanned"
        )
        return _run_read(con, build_query(is_view=True), show_sql)


def _execute_bigquery_extraction(
    *,
    validated_table_id: str | None,
    sql: str | None = None,
    project: str | None,
    credentials_file: str | None,
    geography_column: str | None,
    geometry_format: str = "wkt",
    edges: str | None = None,
    include_list: list[str] | None,
    exclude_list: list[str] | None,
    bbox: str | None,
    bbox_mode: str,
    bbox_threshold: int,
    where: str | None,
    limit: int | None,
    show_sql: bool,
    output_parquet: str | None,
    write: WriteOptions,
    verbose: bool,
    repair_geometry: bool = True,
) -> pa.Table | None:
    """Execute the BigQuery extraction with the given parameters."""
    debug("Connecting to BigQuery...")
    with (
        BigQueryConnection(
            project=project,
            credentials_file=credentials_file,
        ) as con,
        (
            scoped_write_memory_limit(con, write.memory_limit, verbose=True)
            if write.memory_limit is not None
            else nullcontext()
        ),
    ):
        # The scan's result is materialised as an Arrow table before the PyArrow write, so the
        # memory limit and its thread cap must bound this connection.

        # Build the --sql relation once, so every step below reads the same
        # statement and it is escaped once.
        sql_relation = _bigquery_query_relation(project, sql) if sql else None
        # Everything downstream that wants a name for the source in a message
        # has to say something when there is no table id.
        source_name = validated_table_id if validated_table_id else _SQL_SOURCE_LABEL

        # One DESCRIBE serves both the geometry detection and the column check below.
        schema_rows = _schema_rows(con, validated_table_id, relation=sql_relation)

        # Detect geometry column from schema (native GEOMETRY type only)
        geom_col = _detect_geometry_column_from_schema(
            con, source_name, geography_column, schema_rows=schema_rows
        )
        is_native_geometry = geom_col is not None  # Track whether geometry is native GEOGRAPHY type
        if geom_col:
            debug(f"Detected geometry column: {geom_col}")
        else:
            if geography_column:
                # A named column that is not native GEOMETRY is parsed as WKT or GeoJSON.
                # Resolve its schema spelling, since matching is case-insensitive.
                geom_col = _resolve_column_name(
                    con, validated_table_id, geography_column, schema_rows=schema_rows
                )
                debug(
                    f"Using '{geom_col}' as geometry column (parsing as {geometry_format.upper()})"
                )
            else:
                warn(
                    "No geometry column detected. Output will be plain Parquet "
                    "without GeoParquet metadata. Use --geography-column to "
                    "specify a column containing WKT or GeoJSON geometry."
                )

        # Edges: an explicit value wins; native GEOGRAPHY is spherical (BigQuery uses S2);
        # VARCHAR stays planar (None) because its edge interpretation is unknown.
        if edges is not None:
            final_edges = edges
        elif is_native_geometry:
            final_edges = SPHERICAL
        else:
            final_edges = None  # Planar (no edges metadata)

        # Check the requested columns against the table before any is quoted into the SELECT.
        schema_columns = [name for name, _ in schema_rows]
        include_list = resolve_columns_against_schema(
            include_list, schema_columns, "--include-cols"
        )
        exclude_list = resolve_columns_against_schema(
            exclude_list, schema_columns, "--exclude-cols"
        )

        # Build column list and SELECT clause
        cols_to_select = _build_column_list(
            con, validated_table_id, include_list, exclude_list, geom_col, schema_columns
        )
        select_cols, _ = _build_select_with_wkb(
            cols_to_select, geom_col, con, validated_table_id, geometry_format, schema_rows
        )
        # A query job reads only these when it names them; None reads all.
        source_columns = None if cols_to_select is None else list(cols_to_select)

        # Build query with bbox and where filters
        def build_query(is_view: bool) -> str:
            return _build_bigquery_query(
                con=con,
                validated_table_id=validated_table_id,
                select_cols=select_cols,
                bbox=bbox,
                bbox_mode=bbox_mode,
                bbox_threshold=bbox_threshold,
                geom_col=geom_col,
                where=where,
                limit=limit,
                is_native_geometry=is_native_geometry,
                geometry_format=geometry_format,
                is_view=is_view,
                source_columns=source_columns,
            )

        if sql_relation is not None:
            # --sql is already a query job, so there is no Storage Read API
            # attempt to make and nothing to fall back from.
            result = _run_read(con, f"SELECT {select_cols} FROM {sql_relation}", show_sql)
        else:
            result = _read_with_view_fallback(
                con, build_query, validated_table_id, show_sql=show_sql
            )
        row_count = result.num_rows
        progress(f"Retrieved {row_count:,} rows from BigQuery")

        # Determine if geometry column is in the final result
        final_geom_col = geom_col if geom_col and geom_col in result.column_names else None

        # Repair invalid geometry (already WKB here). Spherical edges skip the planar repair, which
        # would corrupt pole-enclosing and antimeridian rings that are valid on the sphere.
        if final_geom_col and result.num_rows > 0:
            result, _ = repair_arrow_table_geometry(
                result, final_geom_col, repair=repair_geometry, nonplanar_edges=final_edges
            )

        # Write output if path provided
        if output_parquet:
            if final_geom_col:
                write_geoparquet_table(
                    result,
                    output_parquet,
                    geometry_column=final_geom_col,
                    verbose=verbose,
                    edges=final_edges,
                    **write.funnel_kwargs(),
                )
            else:
                # Not write_geoparquet_table: it reads geometry_column=None as "auto-detect by
                # name" and would stamp a geo key on a plain VARCHAR column named `geom`.
                write_plain_parquet_table(
                    result,
                    output_parquet,
                    verbose=verbose,
                    **write.funnel_kwargs(),
                )

            success(f"Extracted {row_count:,} rows to {output_parquet}")
            return None

        return result


def _build_bigquery_query(
    *,
    con: duckdb.DuckDBPyConnection,
    validated_table_id: str,
    select_cols: str,
    bbox: str | None,
    bbox_mode: str,
    bbox_threshold: int,
    geom_col: str | None,
    where: str | None,
    limit: int | None,
    is_native_geometry: bool = True,
    geometry_format: str = "wkt",
    is_view: bool = False,
    source_columns: list[str] | None = None,
) -> str:
    """Build the BigQuery query with filters applied.
    ``source_columns`` are the RAW names ``select_cols`` reads, or None for every column.
    """
    bq_filters: list[str] = []
    local_conditions: list[str] = []

    # Handle bbox filtering
    if bbox and geom_col:
        use_server_side = _determine_bbox_strategy(
            con, validated_table_id, bbox_mode, bbox_threshold, is_view=is_view
        )
        bq_filters, local_conditions = _build_bbox_filters(
            bbox, geom_col, use_server_side, is_native_geometry, geometry_format
        )
    elif bbox and not geom_col:
        warn("--bbox specified but no geometry column detected; ignoring spatial filter")

    # Build base query
    if is_view:
        return _build_view_query(
            validated_table_id,
            select_cols,
            bq_filters=bq_filters,
            local_conditions=local_conditions,
            where=where,
            limit=limit,
            source_columns=source_columns,
            geom_col=geom_col,
        )
    if bq_filters:
        # The GoogleSQL filter travels inside a DuckDB string literal, so escape it once, here:
        # a BigQuery flexible column name may contain an apostrophe.
        filter_literal = sql_literal(" AND ".join(bq_filters))
        query = (
            f"SELECT {select_cols} FROM bigquery_scan({sql_literal(validated_table_id)}, "
            f"filter={filter_literal})"
        )
    else:
        query = f"SELECT {select_cols} FROM bigquery_scan({sql_literal(validated_table_id)})"

    # Add WHERE clause
    conditions = local_conditions.copy()
    if where:
        # Validated upstream in extract_bigquery(); wrapped so a trailing '--'
        # cannot comment out a following condition or the LIMIT.
        conditions.append(where_condition_fragment(where))
    if conditions:
        query += " WHERE " + " AND ".join(conditions)

    # Add LIMIT
    if limit is not None:
        query += f" LIMIT {limit}"

    return query


def _build_view_query(
    validated_table_id: str,
    select_cols: str,
    *,
    bq_filters: list[str],
    local_conditions: list[str],
    where: str | None,
    limit: int | None,
    source_columns: list[str] | None,
    geom_col: str | None,
) -> str:
    """Build the DuckDB query that reads a view through a BigQuery query job.
    --where must run inside the job: left outside, BigQuery materialises the whole view first.
    """
    view_conditions = list(bq_filters)
    if where:
        _require_where_portable_to_googlesql(where)
        # Validated upstream in extract_bigquery(); wrapped so a trailing
        # '--' cannot comment out the rest of the GoogleSQL either.
        view_conditions.append(where_condition_fragment(where))
    # The outer DuckDB filter reads the geometry column, so the query job must
    # return it even when the user excluded it from the output.
    columns = list(source_columns) if source_columns is not None else None
    if columns is not None and local_conditions and geom_col and geom_col not in columns:
        columns.append(geom_col)
    # Push LIMIT down only when nothing filters after it, or a local bbox filter
    # would run on too few candidates.
    push_limit = limit if not local_conditions else None
    relation = _bigquery_view_relation(validated_table_id, view_conditions, push_limit, columns)
    query = f"SELECT {select_cols} FROM {relation}"
    if local_conditions:
        query += " WHERE " + " AND ".join(local_conditions)
    if limit is not None and push_limit is None:
        query += f" LIMIT {limit}"
    return query
