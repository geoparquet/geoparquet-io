"""DuckDB-based Parquet metadata extraction."""

import json
import os
import re
from collections.abc import Callable, Iterable, Iterator
from typing import Any, Literal

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.column_selection import fold, refuse_case_twins
from geoparquet_io.core.crs_utils import (
    _GEOARROW_EXTENSION_NAMES,
    AUTHORITY_CODE_CRS,
    UnresolvableCRSError,
    column_is_geographic,
    geoarrow_crs_to_projjson,
    projjson_for_label,
)
from geoparquet_io.core.duckdb_utils import (
    describe_query,
    disable_geoparquet_conversion,
    duckdb_capabilities,
    fetch_one,
    quote_identifier,
    reraise_interrupt,
    sql_literal,
    sql_path,
)
from geoparquet_io.core.edges import logical_type_algorithm
from geoparquet_io.core.exceptions import (
    FailureKind,
    GeoParquetError,
    InvalidParameterError,
    RemoteAccessError,
    classify_failure,
    not_parquet_file_error,
)
from geoparquet_io.core.file_utils import (
    STDIN_SPOOL_PREFIX,
    get_first_parquet_file,
    is_partition_path,
    resolve_file_url,
    resolve_partition_path,
)
from geoparquet_io.core.geo_metadata import row_group_geometry_stats
from geoparquet_io.core.geoarrow_compat import srid_crs_as_text
from geoparquet_io.core.parquet_schema import (
    root_schema_columns,
    root_schema_index,
    schema_direct_children,
    schema_root_offset,
    schema_subtree_end,
)
from geoparquet_io.core.remote import (
    get_remote_error_hint,
    is_remote_url,
    is_s3_url,
    needs_httpfs,
    parquet_source,
)


def _is_local_file(path: str) -> bool:
    """Check if path is a local file (not remote URL)."""

    return not is_remote_url(path)


def _resolve_local_path(parquet_file: str) -> str:
    """Resolve local path, handling partitions and globs.

    For partitioned datasets, returns the first parquet file.
    """

    if is_partition_path(parquet_file):
        first_file = get_first_parquet_file(parquet_file)
        if first_file:
            return first_file
    return parquet_file


def _pyarrow_get_kv_metadata(parquet_file: str) -> dict[bytes, bytes]:
    """Get key-value metadata using PyArrow (fast path for local files).

    The one footer read for both the KV and the ``geo`` readers.
    """
    try:
        # Closed on exit, not left to the collector: an in-place `check --fix`
        # renames over this file next, and Windows refuses while a reader holds it.
        with pq.ParquetFile(parquet_file) as pf:
            metadata = pf.metadata.metadata
        return dict(metadata) if metadata else {}
    except Exception as e:
        error_msg = str(e)
        if classify_failure(e).kind is FailureKind.NOT_PARQUET:
            raise not_parquet_file_error(parquet_file) from e
        raise GeoParquetError(f"Cannot read file: {parquet_file}\n{error_msg}") from e


def _pyarrow_get_file_metadata(parquet_file: str) -> dict:
    """Get file-level metadata using PyArrow (fast path for local files)."""
    try:
        metadata = pq.read_metadata(parquet_file)
        return {
            "num_rows": metadata.num_rows,
            "num_row_groups": metadata.num_row_groups,
            "created_by": metadata.created_by,
            "format_version": metadata.format_version,
        }
    except Exception as e:
        raise GeoParquetError(f"Cannot read file: {parquet_file}\n{str(e)}") from e


def _pyarrow_get_schema_info(parquet_file: str) -> list[dict] | None:
    """Get schema info using PyArrow, in DuckDB's parquet_schema() format.
    Returns None if PyArrow cannot handle the file (e.g., unsupported CRS format).
    """
    try:
        with pq.ParquetFile(parquet_file) as pf:
            schema = pf.schema_arrow
            parquet_schema = pf.schema  # Physical Parquet schema
        result = []

        # `parquet_schema.column(i)` walks *leaves*, so a leaf nested in a struct (`meta.label`) has
        # the name "label". Keep only leaves whose `path` is their `name`: those are top-level.
        parquet_col_map = {}
        for i in range(len(parquet_schema)):
            col = parquet_schema.column(i)
            if col.path == col.name:
                parquet_col_map[col.name] = col

        # Get schema info with proper type mapping
        for field in schema:
            # Prefer the Parquet schema's native logical type. The Arrow view flips to a geoarrow
            # type, losing Geometry/Geography, once geoarrow.pyarrow is imported anywhere.
            logical_type = None
            if field.name in parquet_col_map:
                parquet_col = parquet_col_map[field.name]
                if parquet_col.logical_type is not None:
                    logical_type_str = str(parquet_col.logical_type)
                    # PyArrow returns "Geometry(crs=srid:5070)" format
                    # DuckDB returns "GeometryType(crs=srid:5070)" format
                    if logical_type_str.startswith("Geometry("):
                        # Convert to DuckDB format
                        logical_type = "GeometryType" + logical_type_str[8:]
                    elif logical_type_str.startswith("Geography("):
                        logical_type = "GeographyType" + logical_type_str[9:]

            # Fall back to the Arrow schema (GeoArrow extension types, e.g.
            # 1.1-geoarrow files with no native Parquet logical type)
            if logical_type is None:
                logical_type = _get_pyarrow_logical_type(field)

            # Report the storage type for extension fields: whether pyarrow sees geoarrow.wkb
            # depends on whether geoarrow.pyarrow was imported, and schema info must not.
            field_type = field.type
            # BaseExtensionType also covers C++-defined extensions (e.g.
            # pyarrow's built-in ones), which pa.ExtensionType would miss.
            if isinstance(field_type, pa.BaseExtensionType):
                field_type = field_type.storage_type

            # ``num_children`` must count the rows this listing emits, not the type's fields:
            # consumers skip a subtree by it. List, map and nested struct columns report 0.
            children = list(field.type) if hasattr(field.type, "__iter__") else []

            col_info = {
                "name": field.name,
                "type": str(field_type),
                "type_length": None,
                "repetition_type": "OPTIONAL" if field.nullable else "REQUIRED",
                "num_children": len(children),
                "converted_type": None,
                "scale": None,
                "precision": None,
                "field_id": field.metadata.get(b"PARQUET:field_id", None)
                if field.metadata
                else None,
                "logical_type": logical_type,
            }

            result.append(col_info)

            for child_field in children:
                child_info = {
                    "name": child_field.name,
                    "type": str(child_field.type),
                    "type_length": None,
                    "repetition_type": "OPTIONAL" if child_field.nullable else "REQUIRED",
                    "num_children": 0,
                    "converted_type": None,
                    "scale": None,
                    "precision": None,
                    "field_id": None,
                    "logical_type": None,
                }
                result.append(child_info)

        return result
    except ValueError as e:
        # geoarrow-pyarrow may fail on unsupported CRS formats (e.g., srid:5070)
        # Return None to fall back to DuckDB
        if "Can't create geoarrow.types.Crs" in str(e):
            return None
        raise GeoParquetError(f"Cannot read schema: {parquet_file}\n{str(e)}") from e
    except Exception as e:
        raise GeoParquetError(f"Cannot read schema: {parquet_file}\n{str(e)}") from e


def _format_geometry_type_crs(crs) -> str:
    """Render a CRS into DuckDB's ``GeometryType(crs=...)`` logical-type string.
    A string stays verbatim; PROJJSON is inlined as JSON.
    """
    if isinstance(crs, str):
        return f"GeometryType(crs={crs})"
    return f"GeometryType(crs={json.dumps(crs)})"


def _get_pyarrow_logical_type(field) -> str | None:
    """Extract a DuckDB-style logical type string from a PyArrow field, or None.
    The CRS is on ``field.type.crs`` or in ``field.metadata``, depending on geoarrow-pyarrow.
    """

    # Check for extension type registered with PyArrow
    if hasattr(field.type, "extension_name"):
        ext_name = field.type.extension_name
        if ext_name in _GEOARROW_EXTENSION_NAMES:
            # Case 1: geoarrow-pyarrow is imported, so the CRS is in field.type.crs. This takes
            # priority because geoarrow-pyarrow consumes the metadata.
            resolved = geoarrow_crs_to_projjson(getattr(field.type, "crs", None))
            if resolved is not None:
                return _format_geometry_type_crs(resolved)

            # Case 2: Try extension_metadata (older geoarrow or direct Arrow)
            if hasattr(field.type, "extension_metadata") and field.type.extension_metadata:
                try:
                    ext_meta = json.loads(field.type.extension_metadata)
                    crs = srid_crs_as_text(ext_meta).get("crs")
                    if crs:
                        return _format_geometry_type_crs(crs)
                except (json.JSONDecodeError, TypeError):
                    pass
            return "GeometryType()"

    # Check field metadata for GeoArrow extension types (Arrow IPC schema stores these here)
    if field.metadata:
        ext_name = field.metadata.get(b"ARROW:extension:name")
        if ext_name:
            ext_name_str = ext_name.decode("utf-8") if isinstance(ext_name, bytes) else ext_name
            if ext_name_str in _GEOARROW_EXTENSION_NAMES:
                # Get extension metadata
                ext_meta_raw = field.metadata.get(b"ARROW:extension:metadata")
                if ext_meta_raw:
                    try:
                        ext_meta_str = (
                            ext_meta_raw.decode("utf-8")
                            if isinstance(ext_meta_raw, bytes)
                            else ext_meta_raw
                        )
                        ext_meta = json.loads(ext_meta_str)
                        crs = ext_meta.get("crs")
                        if crs:
                            return _format_geometry_type_crs(crs)
                    except (json.JSONDecodeError, TypeError):
                        pass
                return "GeometryType()"

    # Check for nested struct types
    type_str = str(field.type)
    if "struct" in type_str.lower():
        return None

    return None


def _get_connection_for_file(
    parquet_file: str, existing_con=None, load_spatial: bool | None = None
):
    """Return (connection, should_close) for the file, reusing ``existing_con`` if given.
    ``load_spatial=None`` loads spatial only when DuckDB's core lacks the GEOMETRY type.
    """
    from geoparquet_io.core.duckdb_utils import (
        get_duckdb_connection,
        get_duckdb_connection_for_s3,
    )

    if existing_con:
        return existing_con, False  # False = don't close

    if is_s3_url(parquet_file):
        return get_duckdb_connection_for_s3(parquet_file, load_spatial=load_spatial), True
    else:
        return get_duckdb_connection(
            load_spatial=load_spatial, load_httpfs=needs_httpfs(parquet_file)
        ), True


def _metadata_path(parquet_file: str) -> str:
    """Resolve the RAW path to read for a metadata query; escape it at the SQL boundary.
    A directory or glob resolves to its first file.
    """

    # For partitions, use first file for metadata operations
    if is_partition_path(parquet_file):
        first_file = get_first_parquet_file(parquet_file)
        if first_file:
            parquet_file = first_file

    return resolve_file_url(parquet_file, verbose=False)


def get_kv_metadata(parquet_file: str, con=None) -> dict[bytes, bytes]:
    """Extract key-value metadata, like {b'geo': b'{"version": "1.1.0", ...}'}.
    Raises GeoParquetError if the file is not valid Parquet or cannot be read.
    """
    # Fast path: use PyArrow for local files (no existing connection required)
    resolved_path = _resolve_local_path(parquet_file)
    if _is_local_file(resolved_path) and con is None:
        return _pyarrow_get_kv_metadata(resolved_path)

    # Slow path: use DuckDB for remote files or when connection is provided
    # Convert to dict with bytes keys for backward compatibility
    kv_dict = {}
    for key_bytes, val_bytes in _read_kv_entries(parquet_file, con):
        if key_bytes:
            kv_dict[key_bytes] = val_bytes
    return kv_dict


def count_kv_key(parquet_file: str, key: str, con=None) -> int:
    """How many footer key/value entries ``key`` has; the footer is a list, so a key can repeat.
    Raises GeoParquetError on an unreadable file. DuckDB also refuses an unparsable ``geo`` value.
    """
    wanted = key.encode("utf-8")
    return sum(1 for key_bytes, _ in _read_kv_entries(parquet_file, con) if key_bytes == wanted)


def _read_kv_entries(parquet_file: str, con=None) -> list[tuple[bytes | None, bytes | None]]:
    """Every footer key/value entry, in order and with repeats, read by DuckDB."""
    import duckdb

    metadata_path = _metadata_path(parquet_file)
    connection, should_close = _get_connection_for_file(parquet_file, con, load_spatial=False)

    try:
        # Get raw bytes to avoid DuckDB's VARCHAR escaping
        result = connection.execute(f"""
            SELECT key, value
            FROM parquet_kv_metadata({sql_path(metadata_path)})
        """).fetchall()

        # Handle both bytes and string types
        return [
            (
                k if isinstance(k, bytes) else k.encode("utf-8") if k else None,
                v if isinstance(v, bytes) else v.encode("utf-8") if v else None,
            )
            for k, v in result
        ]
    except duckdb.InvalidInputException as e:
        # File is not a valid Parquet file (e.g., wrong format, corrupt)
        error_msg = str(e)
        if classify_failure(e).kind is FailureKind.NOT_PARQUET:
            raise not_parquet_file_error(parquet_file) from e
        raise GeoParquetError(f"Invalid Parquet file: {parquet_file}\n{error_msg}") from e
    except duckdb.IOException as e:
        # File not found, permission denied, or other I/O error
        raise GeoParquetError(f"Cannot read file: {parquet_file}\n{str(e)}") from e
    finally:
        if should_close:
            connection.close()


def get_file_metadata(parquet_file: str, con=None) -> dict:
    """Get file-level metadata (num_rows, num_row_groups)."""
    # Fast path: use PyArrow for local files
    resolved_path = _resolve_local_path(parquet_file)
    if _is_local_file(resolved_path) and con is None:
        return _pyarrow_get_file_metadata(resolved_path)

    # Slow path: use DuckDB for remote files or when connection is provided
    metadata_path = _metadata_path(parquet_file)
    connection, should_close = _get_connection_for_file(parquet_file, con, load_spatial=False)

    try:
        result = fetch_one(
            connection.execute(f"""
            SELECT * FROM parquet_file_metadata({sql_path(metadata_path)})
        """)
        )

        columns = [desc[0] for desc in connection.description]
        return dict(zip(columns, result, strict=True)) if result else {}
    finally:
        if should_close:
            connection.close()


def get_schema_info(parquet_file: str, con=None) -> list[dict]:
    """Get schema column info as dicts with 'name', 'type', 'logical_type', etc."""
    # Fast path: use PyArrow for local files
    resolved_path = _resolve_local_path(parquet_file)
    if _is_local_file(resolved_path) and con is None:
        result = _pyarrow_get_schema_info(resolved_path)
        if result is not None:
            return result
        # Fall through to DuckDB if PyArrow couldn't handle the file

    # Slow path: use DuckDB for remote files or when connection is provided
    metadata_path = _metadata_path(parquet_file)
    connection, should_close = _get_connection_for_file(parquet_file, con, load_spatial=False)

    try:
        result = connection.execute(f"""
            SELECT * FROM parquet_schema({sql_path(metadata_path)})
        """).fetchall()

        columns = [desc[0] for desc in connection.description]
        return [dict(zip(columns, row, strict=True)) for row in result]
    finally:
        if should_close:
            connection.close()


def input_label(parquet_file: str) -> str:
    """How an error names an input: a spooled stdin has a scratch path the user never saw."""
    spooled = os.path.basename(parquet_file).startswith(STDIN_SPOOL_PREFIX)
    return "the input stream" if spooled else parquet_file


def resolve_rewrite_url(
    parquet_file: str,
    verbose: bool = False,
    *,
    reads: Iterable[str | None] | None = None,
    label: str | None = None,
) -> str:
    """``resolve_file_url`` for an input whose rows are written out again; errors say ``label``.
    Raises if DuckDB would change a value or a name in the columns it ``reads`` (default: all).
    """
    import duckdb

    url = resolve_file_url(parquet_file, verbose)
    files = resolve_partition_path(url)[0] if is_partition_path(url) else url
    con = None
    try:
        con, _ = _get_connection_for_file(files, load_spatial=False)
        # A damaged ``geo`` block must not hide the columns: some commands repair it and go on.
        disable_geoparquet_conversion(con)
        # One row per distinct schema, so a large dataset does not list every file's columns.
        rows = con.execute(f"""
            SELECT DISTINCT list({{
                'file_name': '', 'name': name, 'type': type, 'num_children': num_children,
                'wide': duckdb_type = 'DOUBLE'
                    AND (converted_type = 'DECIMAL' OR logical_type LIKE 'Decimal%')
            }} ORDER BY column_id)
            FROM parquet_schema({sql_path(files)}) GROUP BY file_name
        """).fetchall()
    except duckdb.Error as error:
        if is_remote_url(url) and isinstance(error, duckdb.IOException):
            hint = get_remote_error_hint(error, parquet_file)
            raise RemoteAccessError(
                parquet_file, f"Failed to read remote file. {hint}. Original error: {error}"
            ) from error
        if is_remote_url(url):
            if classify_failure(error).kind is FailureKind.NOT_PARQUET:
                raise not_parquet_file_error(parquet_file) from error
            raise
        return url  # The read that follows fails too, and names what is wrong with the file.
    finally:
        if con is not None:
            con.close()
    label = label or input_label(parquet_file)
    read = None if reads is None else {fold(name) for name in reads if name}
    wide = set()
    for (schema,) in rows:
        refuse_case_twins((c["name"] for c in root_schema_columns(schema)), label, reads=read)
        for column, fields in _column_subtrees(schema):
            if read is not None and fold(column) not in read:
                continue
            for index in range(len(fields)):
                twins = [child["name"] for child in schema_direct_children(fields, index)]
                refuse_case_twins(twins, label)
            if any(field["wide"] for field in fields):
                wide.add(column)
    if wide and not duckdb_capabilities().wide_decimals:
        raise GeoParquetError(
            f"Cannot rewrite {label}: {', '.join(sorted(wide))} holds decimals "
            f"with more than 38 digits, which DuckDB {duckdb_capabilities().version} reads as "
            "wrong numbers. Store the column with 38 digits or fewer, or as text, first, or leave "
            f"it out with 'gpio extract --exclude-cols {','.join(sorted(wide))}' and no --where, "
            "and use that output here."
        )
    return url


def wide_decimal_columns(parquet_file: str, con=None) -> dict[str, str]:
    """The columns that are, or hold, a decimal this DuckDB would show as a wrong number.

    Maps the name in the file to DuckDB's own, which differs for one of two case twins.
    """
    if duckdb_capabilities().wide_decimals:
        return {}
    connection, should_close = _get_connection_for_file(parquet_file, con, load_spatial=False)
    try:
        columns = list(_column_subtrees(get_schema_info(parquet_file, connection)))
        wide = [any((f.get("precision") or 0) > 38 for f in fields) for _, fields in columns]
        if not any(wide):
            return {}
        source = f"read_parquet({sql_path(_metadata_path(parquet_file))})"
        shown = [name for name, _ in describe_query(connection, f"SELECT * FROM {source}")]
    finally:
        if should_close:
            connection.close()
    return {
        stored: name for (stored, _), name, bad in zip(columns, shown, wide, strict=False) if bad
    }


def _column_subtrees(schema: list[dict]) -> Iterator[tuple[str, list[dict]]]:
    """Each top-level column of ``schema`` with its own entry and every one nested in it."""
    index = schema_root_offset(schema)
    while index < len(schema):
        end = schema_subtree_end(schema, index)
        yield schema[index]["name"], schema[index:end]
        index = end


def get_column_names(parquet_file: str, con=None) -> list[str]:
    """Get list of column names from schema."""
    schema = get_schema_info(parquet_file, con)
    # Filter out the schema root element and nested struct fields: the listing is
    # depth first, so a struct's children have to be skipped as whole subtrees.
    return [col["name"] for col in root_schema_columns(schema)]


def get_usable_columns(parquet_file: str, con=None) -> list[dict]:
    """Get the columns ``SELECT * FROM read_parquet()`` exposes, as 'name' and 'type' dicts.
    Differs from the physical schema for files that wrap all data in a struct.
    """
    metadata_path = _metadata_path(parquet_file)
    connection, should_close = _get_connection_for_file(parquet_file, con)

    try:
        described = describe_query(
            connection, f"SELECT * FROM read_parquet({sql_path(metadata_path)})"
        )
        return [{"name": name, "type": type_} for name, type_ in described]
    finally:
        if should_close:
            connection.close()


def get_usable_column_names(
    parquet_file: str, con=None, *, read_expr: str | None = None
) -> list[str]:
    """The column names a query over the input can name, hive partition columns included.
    Pass ``read_expr`` when the query reads more than the first file with default options.
    """
    if read_expr is None:
        return [col["name"] for col in get_usable_columns(parquet_file, con)]
    connection, should_close = _get_connection_for_file(parquet_file, con)
    try:
        return [name for name, _ in describe_query(connection, f"SELECT * FROM {read_expr}")]
    finally:
        if should_close:
            connection.close()


def get_row_group_metadata(parquet_file: str, con=None) -> list[dict]:
    """
    Get per-row-group statistics using parquet_metadata().

    Returns list of dicts with row_group_id, path_in_schema, stats_min, stats_max, etc.
    """
    rows = _parquet_metadata_rows(parquet_file, con, "SELECT * FROM {source}", load_spatial=None)
    wide = wide_decimal_columns(parquet_file, con)
    for row in rows:
        path = row["path_in_schema"]
        if any(path == name or path.startswith(f"{name}, ") for name in wide):
            row.update({key: None for key in row if key.startswith("stats_m")})
    return rows


def _materialize_row_group_metadata(parquet_file: str, con, table_name: str) -> None:
    """Read one footer into a TEMP table owned by the caller's cursor.
    Pass ``table_name`` as ``metadata_table`` to the row-group readers to reuse the snapshot.
    """
    con.execute(
        f"CREATE TEMP TABLE {quote_identifier(table_name)} AS SELECT * FROM "
        f"parquet_metadata({sql_path(_metadata_path(parquet_file))})"
    )


def _parquet_metadata_rows(
    parquet_file: str,
    con,
    select: str | Callable[[str], str],
    *,
    load_spatial: bool | None,
    metadata_table: str | None = None,
) -> list[dict]:
    """Rows of one query over the file's ``parquet_metadata()``, as dicts.
    ``select`` names the table function as ``{source}``; a None ``con`` opens and closes one.
    """
    metadata_path = _metadata_path(parquet_file)
    connection, should_close = _get_connection_for_file(
        parquet_file, con, load_spatial=load_spatial
    )
    try:
        source = (
            quote_identifier(metadata_table)
            if metadata_table is not None
            else f"parquet_metadata({sql_path(metadata_path)})"
        )
        # A query that interpolates a column name must be a callable, so no brace in the
        # name can reach ``str.format``.
        query = select(source) if callable(select) else select.format(source=source)
        # The result's own description: a wrapped connection (validate's
        # reopening one) answers ``execute`` but carries no ``description``.
        result = connection.execute(query)
        columns = [desc[0] for desc in result.description]
        return [dict(zip(columns, row, strict=True)) for row in result.fetchall()]
    finally:
        if should_close:
            connection.close()


def get_compression_stats(parquet_file: str, con=None) -> list[dict]:
    """Get compressed and uncompressed bytes per column, largest compressed first.
    ``ratio`` is uncompressed / compressed.
    """
    return _parquet_metadata_rows(
        parquet_file,
        con,
        """
            SELECT
                path_in_schema AS column_name,
                ANY_VALUE(compression) AS compression,
                SUM(total_compressed_size)::BIGINT AS compressed_bytes,
                SUM(total_uncompressed_size)::BIGINT AS uncompressed_bytes,
                ROUND(
                    SUM(total_uncompressed_size)::FLOAT
                    / NULLIF(SUM(total_compressed_size), 0),
                    2
                ) AS ratio
            FROM {source}
            GROUP BY path_in_schema
            ORDER BY compressed_bytes DESC
        """,
        load_spatial=False,
    )


def get_row_count(parquet_file: str, con=None) -> int:
    """Get total row count from file metadata."""
    metadata = get_file_metadata(parquet_file, con)
    return metadata.get("num_rows", 0)


#: The prefixed CRS forms share the ``a:b`` shape of ``<authority>:<code>``, so match them
#: *before* it: ``srid:`` is an SRID and ``projjson:`` names a file-metadata key.
_PREFIXED_CRS_FORMS = ("projjson:", "srid:")


def resolve_authority_code_crs(crs_value: Any) -> Any:
    """Resolve a bare ``<authority>:<code>`` CRS to PROJJSON.
    Anything else, or a code PROJ does not carry, is returned unchanged.
    """
    if not isinstance(crs_value, str):
        return crs_value
    token = crs_value.strip()
    if token.lower().startswith(_PREFIXED_CRS_FORMS) or not AUTHORITY_CODE_CRS.match(token):
        return crs_value
    try:
        return projjson_for_label(token)
    except UnresolvableCRSError:
        return crs_value


#: DuckDB's spellings of "this geo type declares no CRS". Only these may become None, which
#: means OGC:CRS84: any other value would become a claim the file never made.
_NO_CRS_TOKENS = frozenset({"", "<null>"})

#: DuckDB's own parameter after ``crs=`` on a ``GEOGRAPHY`` logical type. The ``crs`` value
#: may contain commas (WKT does), so it ends here rather than at the first comma.
_ALGORITHM_PARAM = ", algorithm="


def _parse_crs_property(params: str) -> Any:
    """The ``crs=`` property as a dict (inline PROJJSON), a literal string, or None if undeclared.
    None reads as OGC:CRS84, so an unrecognized value must stay a string and fail closed.
    """
    crs_start = params.find("crs=")
    if crs_start == -1:
        return None
    crs_value = params[crs_start + 4 :]

    if crs_value.startswith("{"):
        # Find the matching closing brace for inline PROJJSON.
        brace_count = 0
        end_pos = 0
        for i, char in enumerate(crs_value):
            if char == "{":
                brace_count += 1
            elif char == "}":
                brace_count -= 1
                if brace_count == 0:
                    end_pos = i + 1
                    break
        if end_pos == 0:
            # Unbalanced braces: malformed, but still a CRS the type *declares*. Keep the raw string
            # so it fails closed downstream; None would read as the OGC:CRS84 default.
            return crs_value
        crs_json_str = crs_value[:end_pos]
        try:
            return json.loads(crs_json_str)
        except json.JSONDecodeError:
            return crs_json_str

    # Every other form is one free-form value, ending at DuckDB's own trailing
    # algorithm parameter when there is one.
    token = crs_value.split(_ALGORITHM_PARAM, 1)[0].strip()
    return None if token.lower() in _NO_CRS_TOKENS else token


def parse_geometry_logical_type(logical_type: str) -> dict | None:
    """Parse a Geometry/Geography logical type, in DuckDB's or PyArrow's spelling, or None.
    No ``crs`` key means OGC:CRS84; a **string** is an unresolved CRS, never the default.
    """
    if not logical_type:
        return None

    match = re.match(r"(Geometry|Geography)(?:Type)?\((.*)\)$", logical_type, re.DOTALL)
    if not match:
        return None

    geo_type = match.group(1)
    params = match.group(2)

    result: dict[str, Any] = {"geo_type": geo_type}

    # Parse CRS if present. A type that declares no CRS leaves no "crs" key at
    # all, which callers read as the Parquet spec's OGC:CRS84 default.
    crs = _parse_crs_property(params)
    if crs is not None:
        result["crs"] = crs

    # Parse algorithm for Geography.
    algorithm = logical_type_algorithm(params)
    if algorithm:
        result["algorithm"] = algorithm

    # Parse geometry type and coordinate dimension from positional params
    # Split by comma but respect braces
    parts = []
    current_part: list[str] = []
    brace_depth = 0
    for char in params:
        if char == "{":
            brace_depth += 1
            current_part.append(char)
        elif char == "}":
            brace_depth -= 1
            current_part.append(char)
        elif char == "," and brace_depth == 0:
            parts.append("".join(current_part).strip())
            current_part = []
        else:
            current_part.append(char)
    if current_part:
        parts.append("".join(current_part).strip())

    # First positional param is geometry type
    valid_geom_types = [
        "Point",
        "LineString",
        "Polygon",
        "MultiPoint",
        "MultiLineString",
        "MultiPolygon",
        "GeometryCollection",
    ]
    if len(parts) >= 1:
        geom_type = parts[0].strip()
        if geom_type in valid_geom_types:
            result["geometry_type"] = geom_type

    # Second positional param is coordinate dimension
    valid_coord_dims = ["XY", "XYZ", "XYM", "XYZM"]
    if len(parts) >= 2:
        coord_dim = parts[1].strip()
        if coord_dim in valid_coord_dims:
            result["coordinate_dimension"] = coord_dim

    return result


def native_geo_type(logical_type: object) -> str | None:
    """``"GEOMETRY"``, ``"GEOGRAPHY"`` or None for a column's Parquet logical type.
    Accepts DuckDB's ``GeometryType(...)`` and PyArrow's ``Geometry(...)`` spellings.
    """
    text = str(logical_type or "")
    if text.startswith("Geometry"):
        return "GEOMETRY"
    if text.startswith("Geography"):
        return "GEOGRAPHY"
    return None


def is_native_geo_column(schema_info: list[dict] | None, column: str) -> str | None:
    """:func:`native_geo_type` of ``column`` in :func:`get_schema_info` rows; None if absent."""
    rows = schema_info or []
    index = root_schema_index(rows, column)
    return native_geo_type(rows[index].get("logical_type")) if index is not None else None


def is_geometry_column(logical_type: str) -> bool:
    """Whether ``logical_type`` is a native GEOMETRY or GEOGRAPHY (see :func:`native_geo_type`)."""
    return native_geo_type(logical_type) is not None


def resolve_crs_reference(parquet_file: str, crs_value: Any) -> Any:
    """Resolve a CRS value ("projjson:key", "srid:5070", "EPSG:32633" or a dict) to PROJJSON."""
    if crs_value is None:
        return None

    # If already a dict (inline PROJJSON), return as-is
    if isinstance(crs_value, dict):
        return crs_value

    # Handle projjson:key_name reference to file metadata. The prefixes are
    # matched case-insensitively, like the parser's guard that carried them here.
    if isinstance(crs_value, str) and crs_value.lower().startswith("projjson:"):
        key_name = crs_value[9:]  # Skip "projjson:"
        try:
            import pyarrow.parquet as pq

            # Callers rewrite the file in place next; a lingering read handle
            # makes os.replace fail on Windows.
            with parquet_source(parquet_file) as source, pq.ParquetFile(source) as pf:
                file_metadata = pf.metadata.metadata
                if file_metadata:
                    # Keys are bytes in PyArrow metadata
                    key_bytes = key_name.encode("utf-8")
                    if key_bytes in file_metadata:
                        projjson_str = file_metadata[key_bytes].decode("utf-8")
                        return json.loads(projjson_str)
        except Exception:
            pass  # Fall through to return the reference string
        return crs_value  # Return the reference string if resolution failed

    # Handle srid:XXXX format - convert to PROJJSON using pyproj
    if isinstance(crs_value, str) and crs_value.lower().startswith("srid:"):
        srid = crs_value[5:]  # Skip "srid:"
        if srid.strip() == "0":
            # `srid:0` is the type's spelling of an unknown CRS, not EPSG:0.
            return None
        try:
            return projjson_for_label(f"EPSG:{int(srid)}")
        except (ValueError, UnresolvableCRSError):
            pass  # Fall through to return the original value
        return crs_value  # Return the srid string if resolution failed

    # Handle a bare <authority>:<code>, e.g. "EPSG:32633". Checked last: the
    # prefixed forms above share its shape and mean something else.
    return resolve_authority_code_crs(crs_value)


def detect_geometry_columns(parquet_file: str, con=None) -> dict[str, str]:
    """
    Detect GEOMETRY/GEOGRAPHY logical types from schema.

    Returns dict mapping column name to geo type ('Geometry' or 'Geography').
    """
    schema = get_schema_info(parquet_file, con)
    geo_columns = {}

    for col in root_schema_columns(schema):
        logical_type = col.get("logical_type") or ""
        name = col.get("name", "")

        kind = native_geo_type(logical_type)
        if kind is not None:
            geo_columns[name] = kind.title()

    return geo_columns


# Arrow storage types that hold coordinates rather than serialized bytes.
_NESTED_TYPE_PREFIXES = ("struct", "list", "large_list", "fixed_size_list")


def detect_native_geometry_columns(parquet_file: str, con=None) -> dict[str, str]:
    """The subset of ``detect_geometry_columns`` stored as Parquet GEOMETRY/GEOGRAPHY.
    Drops GeoArrow struct and list columns: native types only annotate a BYTE_ARRAY.
    """
    geo_columns = detect_geometry_columns(parquet_file, con)
    if not geo_columns:
        return geo_columns
    nested = {
        col.get("name")
        for col in get_schema_info(parquet_file, con)
        if col.get("num_children")
        or str(col.get("type") or "").lower().startswith(_NESTED_TYPE_PREFIXES)
    }
    return {name: kind for name, kind in geo_columns.items() if name not in nested}


def _bbox_stats_aggregates(bbox_column: str) -> str:
    """The four ``MIN/MAX(stats) FILTER`` columns over a bbox struct's chunk statistics."""

    # path_in_schema is compared against a string LITERAL, not an identifier.
    def field(axis: str) -> str:
        return sql_literal(f"{bbox_column}, {axis}")

    return f"""
                MIN(TRY_CAST(stats_min AS DOUBLE))
                    FILTER (WHERE path_in_schema = {field("xmin")}) as xmin,
                MIN(TRY_CAST(stats_min AS DOUBLE))
                    FILTER (WHERE path_in_schema = {field("ymin")}) as ymin,
                MAX(TRY_CAST(stats_max AS DOUBLE))
                    FILTER (WHERE path_in_schema = {field("xmax")}) as xmax,
                MAX(TRY_CAST(stats_max AS DOUBLE))
                    FILTER (WHERE path_in_schema = {field("ymax")}) as ymax"""


def get_per_row_group_bbox_stats(
    parquet_file: str,
    bbox_column: str = "bbox",
    con=None,
    *,
    metadata_table: str | None = None,
    geometry_column: str | None = None,
) -> list[dict]:
    """Get row_group_id and bbox bounds per row group.
    With geometry_column, adds compressed geometry_bytes and keeps groups with unknown bounds.
    """
    geometry_bytes = (
        ", SUM(total_compressed_size) FILTER "
        f"(WHERE path_in_schema = {sql_literal(geometry_column)}) AS geometry_bytes"
        if geometry_column is not None
        else ""
    )
    # parquet_metadata() only: no spatial extension, which is most of a connection's cost.
    rows = _parquet_metadata_rows(
        parquet_file,
        con,
        lambda source: (
            f"""
            SELECT row_group_id, {_bbox_stats_aggregates(bbox_column)}{geometry_bytes}
            FROM {source}
            GROUP BY row_group_id
            ORDER BY row_group_id
        """
        ),
        load_spatial=False,
        metadata_table=metadata_table,
    )
    if geometry_column is not None:
        return rows
    keys = ("xmin", "ymin", "xmax", "ymax")
    return [
        {"row_group_id": row["row_group_id"], **{k: row[k] for k in keys}}
        for row in rows
        if all(row[k] is not None for k in keys)
    ]


def get_compression_info(parquet_file: str, column_name: str | None = None, con=None) -> dict:
    """
    Get compression information for columns.

    Returns dict mapping column path to compression algorithm.
    """
    where = f" WHERE path_in_schema = {sql_literal(column_name)}" if column_name else ""

    def query(source: str) -> str:
        return f"""
            SELECT DISTINCT path_in_schema, compression
            FROM {source}
        {where}"""

    # parquet_metadata() only: no spatial extension, which is most of a connection's cost.
    rows = _parquet_metadata_rows(parquet_file, con, query, load_spatial=False)
    return {row["path_in_schema"]: row["compression"] for row in rows}


def get_row_group_stats_summary(parquet_file: str, con=None) -> dict:
    """
    Get summary statistics about row groups.

    Returns dict with num_groups, total_rows, avg_rows_per_group, total_size, avg_group_size.
    """
    # parquet_metadata() only: no spatial extension, which is most of a connection's cost.
    connection, should_close = _get_connection_for_file(parquet_file, con, load_spatial=False)
    try:
        # Get file-level info
        file_meta = get_file_metadata(parquet_file, connection)
        num_groups = file_meta.get("num_row_groups", 0)
        total_rows = file_meta.get("num_rows", 0)

        # Get total size from row groups
        rows = _parquet_metadata_rows(
            parquet_file,
            connection,
            "SELECT SUM(total_compressed_size) AS total_size FROM {source}",
            load_spatial=False,
        )
    finally:
        if should_close:
            connection.close()

    total_size = rows[0]["total_size"] if rows and rows[0]["total_size"] else 0
    return {
        "num_groups": num_groups,
        "total_rows": total_rows,
        "avg_rows_per_group": total_rows / num_groups if num_groups > 0 else 0,
        "total_size": total_size,
        "avg_group_size": total_size / num_groups if num_groups > 0 else 0,
    }


def get_row_group_sizes(
    parquet_file: str, con=None, *, metadata_table: str | None = None
) -> list[dict]:
    """Per-row-group ``row_group_id``, ``num_rows`` and ``compressed_bytes``, in id order."""
    # parquet_metadata() only: no spatial extension, which is most of a connection's cost.
    rows = _parquet_metadata_rows(
        parquet_file,
        con,
        """
            SELECT
                row_group_id,
                MIN(row_group_num_rows) AS num_rows,
                SUM(total_compressed_size)::BIGINT AS compressed_bytes
            FROM {source}
            GROUP BY row_group_id
            ORDER BY row_group_id
        """,
        load_spatial=False,
        metadata_table=metadata_table,
    )
    return [
        {
            "row_group_id": row["row_group_id"],
            "num_rows": int(row["num_rows"]),
            "compressed_bytes": int(row["compressed_bytes"]),
        }
        for row in rows
    ]


def _get_column_ranges(parquet_file: str, column: str, con=None) -> list[dict]:
    """Per-row-group ``row_group_id``, ``low`` and ``high`` of one root column, in id order.
    The bounds are text, and None where the file has no statistics or no such column.
    """
    return _parquet_metadata_rows(
        parquet_file,
        con,
        lambda source: (
            f"""
            SELECT row_group_id,
                MAX(stats_min_value) FILTER (path_in_schema = {sql_literal(column)}) AS low,
                MAX(stats_max_value) FILTER (path_in_schema = {sql_literal(column)}) AS high
            FROM {source}
            GROUP BY row_group_id
            ORDER BY row_group_id
        """
        ),
        load_spatial=False,
    )


def get_bloom_filter_info(parquet_file: str, con=None) -> list[dict]:
    """Get bloom filter coverage and total bytes per column, filtered columns first."""
    return _parquet_metadata_rows(
        parquet_file,
        con,
        """
            SELECT
                path_in_schema AS column_name,
                COUNT(*) AS row_groups,
                COUNT(bloom_filter_offset) AS row_groups_with_bloom_filter,
                ROUND(
                    100.0 * COUNT(bloom_filter_offset) / COUNT(*), 1
                ) AS bloom_filter_coverage_pct,
                COALESCE(SUM(bloom_filter_length), 0) AS total_bloom_filter_bytes
            FROM {source}
            GROUP BY path_in_schema
            ORDER BY row_groups_with_bloom_filter DESC, path_in_schema
        """,
        load_spatial=False,
    )


def get_row_group_bbox_stats(
    parquet_file: str,
    *,
    bbox_column: Callable[[], str | None],
    native: Callable[[], list[dict]] | None = None,
    con=None,
    metadata_table: str | None = None,
) -> tuple[list[dict], Literal["native", "bbox_struct"] | None]:
    """Per-row-group bboxes and where they came from, or ``([], None)``.
    Native geo statistics first; ``bbox_column`` is only called when they are empty.
    """
    stats = (
        native()
        if native is not None
        else get_per_row_group_native_geo_stats(
            parquet_file, con=con, metadata_table=metadata_table
        )
    )
    if stats:
        return stats, "native"
    column = bbox_column()
    if column:
        stats = get_per_row_group_bbox_stats(
            parquet_file, column, con=con, metadata_table=metadata_table
        )
        if stats:
            return stats, "bbox_struct"
    return [], None


def get_native_geo_stats_by_row_group(
    parquet_file: str, geometry_column: str, con=None, *, metadata_table: str | None = None
) -> list[dict] | None:
    """Native Parquet geospatial statistics for one column, one dict per column chunk.
    ``None`` means "no such column" and nothing else; an unreadable file raises.
    """
    # path_in_schema is compared against a string LITERAL, not an
    # identifier, so the guard is sql_literal, not quote_identifier.
    rows = _parquet_metadata_rows(
        parquet_file,
        con,
        lambda source: (
            f"""
            SELECT row_group_id, geo_bbox, geo_types
            FROM {source}
            WHERE path_in_schema = {sql_literal(geometry_column)}
            ORDER BY row_group_id
        """
        ),
        load_spatial=None,
        metadata_table=metadata_table,
    )
    if not rows:
        return None

    chunks = []
    for row_group_id, geo_bbox, geo_types in (tuple(r.values()) for r in rows):
        if not geo_bbox and not geo_types:
            continue
        bbox = geo_bbox or {}
        chunks.append(
            {
                "row_group_id": row_group_id,
                "xmin": bbox.get("xmin"),
                "ymin": bbox.get("ymin"),
                "xmax": bbox.get("xmax"),
                "ymax": bbox.get("ymax"),
                "zmin": bbox.get("zmin"),
                "zmax": bbox.get("zmax"),
                "geometry_types": list(geo_types or []),
            }
        )
    return chunks


def get_aggregated_native_geo_stats(
    parquet_file: str, geometry_column: str, con=None, *, geographic: bool | None = None
) -> dict:
    """Get the overall 'bbox' and 'geometry_types' from a file's native Parquet geo statistics.
    ``geographic`` says whether the CRS is geographic; None reads it from the file.
    """
    try:
        chunks = get_native_geo_stats_by_row_group(parquet_file, geometry_column, con)
    except Exception as e:
        reraise_interrupt(e)
        return {}
    if not chunks:
        return {}
    if geographic is None:
        geographic = column_is_geographic(parquet_file, geometry_column)
    return aggregate_native_geo_stats(chunks, geographic=geographic)


def aggregate_native_geo_stats(chunks: list[dict], *, geographic: bool) -> dict:
    """Per-column-chunk statistics as one ``{'bbox', 'geometry_types'}`` dict.
    X merges on the circle when ``geographic``. A key is absent when nothing supplies it.
    """
    folded = row_group_geometry_stats(chunks, geographic=geographic)
    stats: dict = {}
    if folded.bbox is not None:
        stats["bbox"] = folded.bbox
    if folded.geometry_types:
        stats["geometry_types"] = folded.geometry_types
    return stats


def _chunk_bboxes(chunks: list[dict]) -> list[dict]:
    """The per-row-group bbox rows of the chunks that carry one."""
    return [
        {key: chunk[key] for key in ("row_group_id", "xmin", "ymin", "xmax", "ymax")}
        for chunk in chunks
        if chunk["xmin"] is not None
    ]


def get_per_row_group_native_geo_stats(
    parquet_file: str,
    geometry_column: str | None = None,
    con=None,
    *,
    strict: bool = False,
    metadata_table: str | None = None,
) -> list[dict]:
    """Get per-row-group native geo_bbox statistics, empty if there are none.
    ``strict`` raises for a missing named column or an unreadable file; ignored if auto-detected.
    """
    if not geometry_column:
        from geoparquet_io.core.geometry_detection import primary_geometry_column

        try:
            geometry_column = primary_geometry_column(parquet_file, con=con)
        except Exception as e:
            reraise_interrupt(e)
            return []
        if geometry_column is None:
            return []
    elif strict:
        chunks = get_native_geo_stats_by_row_group(
            parquet_file, geometry_column, con, metadata_table=metadata_table
        )
        if chunks is None:
            raise InvalidParameterError(
                "geometry_column", f"the file has no column named {geometry_column!r}"
            )
        return _chunk_bboxes(chunks)

    try:
        chunks = get_native_geo_stats_by_row_group(
            parquet_file, geometry_column, con, metadata_table=metadata_table
        )
    except Exception as e:
        reraise_interrupt(e)
        return []
    return _chunk_bboxes(chunks or [])
