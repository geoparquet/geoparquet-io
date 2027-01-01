"""Utilities for inspecting GeoParquet files."""

import datetime
import os
import struct
from typing import Any

import duckdb
import pyarrow as pa
from rich.console import Console
from rich.table import Table
from rich.text import Text

from geoparquet_io.core.bbox_parse import BBox
from geoparquet_io.core.crs_utils import (
    _extract_crs_identifier,
    crs_equal,
    crs_of,
    is_default_crs,
    is_geographic,
)
from geoparquet_io.core.duckdb_metadata import (
    detect_geometry_columns,
    get_compression_info,
    get_file_metadata,
    get_row_count,
    wide_decimal_columns,
)
from geoparquet_io.core.duckdb_utils import (
    _type_contains_variant,
    describe_query,
    disable_geoparquet_conversion,
    fetch_one,
    fetch_row,
    geom_from_wkb_sql,
    get_duckdb_connection,
    is_interrupt,
    load_spatial_extension,
    quote_identifier,
    resolve_load_spatial,
    sql_literal,
    sql_path,
)
from geoparquet_io.core.edges import (
    PLANAR,
    declares_edges,
    detect_edges,
    edges_of,
    logical_type_edges,
    normalized_edges,
    state_edges,
)
from geoparquet_io.core.file_utils import resolve_file_url
from geoparquet_io.core.geo_metadata import (
    GeometryStats,
    geo_info_of_file,
    merged_geometry_stats,
    sanitized_carried_geo_of_file,
)
from geoparquet_io.core.geometry_detection import GeometryRead, primary_geometry_column
from geoparquet_io.core.json_output import dumps_json, to_jsonable
from geoparquet_io.core.logging_config import debug
from geoparquet_io.core.metadata_utils import (
    extract_bbox_from_row_group_stats,
)
from geoparquet_io.core.parquet_schema import root_schema_index
from geoparquet_io.core.remote import is_remote_url, needs_httpfs
from geoparquet_io.core.sizing import format_size


def extract_file_info(parquet_file: str, con=None) -> dict[str, Any]:
    """Extract file info: size, rows, row groups and compression."""

    # Get file metadata using DuckDB
    file_meta = get_file_metadata(parquet_file, con=con)
    num_rows = file_meta.get("num_rows", 0)
    num_row_groups = file_meta.get("num_row_groups", 0)

    # Get compression from first column
    compression_info = get_compression_info(parquet_file, con=con)
    compression = None
    if compression_info:
        # Get compression from first column (any column will do)
        compression = next(iter(compression_info.values()), None)

    # Get file size - handle both local and remote files
    if is_remote_url(parquet_file):
        # For remote files, approximate from metadata
        size_bytes = None
        size_human = "N/A (remote)"
    else:
        size_bytes = os.path.getsize(parquet_file)
        size_human = format_size(size_bytes)

    return {
        "file_path": parquet_file,
        "size_bytes": size_bytes,
        "size_human": size_human,
        "rows": num_rows,
        "row_groups": num_row_groups,
        "compression": compression,
    }


def _extract_crs_string(crs_info: Any) -> str | None:
    """Extract CRS string from various formats."""
    if isinstance(crs_info, dict):
        if "id" in crs_info:
            crs_id = crs_info["id"]
            if isinstance(crs_id, dict):
                authority = crs_id.get("authority", "EPSG")
                code = crs_id.get("code")
                if code:
                    return f"{authority}:{code}"
            else:
                return str(crs_id)
        elif "$schema" in crs_info:
            return "PROJJSON"
        elif "wkt" in crs_info:
            return "WKT"
    elif crs_info:
        return str(crs_info)
    return None


def _format_crs_for_display(crs_info: Any, include_default: bool = True) -> str:
    """Format any CRS as "EPSG:31287" or "OGC:CRS84 (default)"; None is the default CRS."""
    if crs_info is None:
        return "OGC:CRS84 (default)" if include_default else "Not specified"

    # Try to extract EPSG code from PROJJSON
    identifier = _extract_crs_identifier(crs_info)
    if identifier:
        authority, code = identifier
        return f"{authority}:{code}"

    # Fallback to existing extraction
    result = _extract_crs_string(crs_info)
    if result:
        return result

    # Last resort - truncate if too long
    crs_str = str(crs_info)
    return crs_str[:50] + "..." if len(crs_str) > 50 else crs_str


# _extract_crs_identifier is re-exported here for callers that import it from inspect_utils.


def _detect_metadata_mismatches(
    parquet_geo_info: dict[str, Any],
    geoparquet_info: dict[str, Any],
) -> list[str]:
    """
    Detect mismatches between Parquet native geo metadata and GeoParquet metadata.

    Returns a list of warning messages for any mismatches found.
    """
    warnings = []

    parquet_crs = parquet_geo_info.get("crs")
    geoparquet_crs = geoparquet_info.get("crs")

    # Compare CRS - only warn if both are set and different
    if parquet_crs and geoparquet_crs:
        # Use semantic comparison (handles PROJJSON vs "EPSG:31287" etc.)
        if not crs_equal(parquet_crs, geoparquet_crs):
            # Extract display strings for the warning message
            parquet_crs_display = _extract_crs_string(parquet_crs) or str(parquet_crs)
            geoparquet_crs_display = _extract_crs_string(geoparquet_crs) or str(geoparquet_crs)
            warnings.append(
                f"CRS mismatch: Parquet geo type has '{parquet_crs_display}' "
                f"but GeoParquet metadata has '{geoparquet_crs_display}'"
            )
    elif parquet_crs and not geoparquet_crs:
        if not is_default_crs(parquet_crs):
            parquet_crs_display = _extract_crs_string(parquet_crs) or str(parquet_crs)
            warnings.append(
                f"CRS in Parquet geo type ('{parquet_crs_display}') but missing in GeoParquet metadata"
            )
    elif geoparquet_crs and not parquet_crs:
        # GeoParquet has CRS but Parquet type doesn't - might be expected
        pass

    # Compare edges (only relevant for Geography type)
    parquet_edges = edges_of(parquet_geo_info)
    geoparquet_edges = edges_of(geoparquet_info)

    if parquet_edges and geoparquet_edges:
        if normalized_edges(parquet_edges) != normalized_edges(geoparquet_edges):
            warnings.append(
                f"Edges mismatch: Parquet geo type has '{parquet_edges}' "
                f"but GeoParquet metadata has '{geoparquet_edges}'"
            )

    # Compare geometry types
    parquet_geom_type = parquet_geo_info.get("geometry_type")
    geoparquet_geom_types = geoparquet_info.get("geometry_types")

    if parquet_geom_type and geoparquet_geom_types:
        if isinstance(geoparquet_geom_types, list):
            geom_types_lower = [g.lower() for g in geoparquet_geom_types]
            if parquet_geom_type.lower() not in geom_types_lower:
                warnings.append(
                    f"Geometry type mismatch: Parquet geo type restricts to {parquet_geom_type!r} "
                    f"but GeoParquet metadata allows {geoparquet_geom_types}"
                )

    return warnings


def extract_geo_info(parquet_file: str, con=None) -> dict[str, Any]:
    """Extract geo info from the Parquet native types and the 'geo' key.
    Mismatches between the two come back under ``warnings``.
    """
    from geoparquet_io.core.duckdb_metadata import (
        detect_geometry_columns,
        get_aggregated_native_geo_stats,
        get_schema_info,
        parse_geometry_logical_type,
        resolve_crs_reference,
    )

    # Read the geo block's facts the way Table.metadata does.
    block_info = geo_info_of_file(parquet_file, con=con)
    geo_meta = block_info["geo"]
    schema_info = get_schema_info(parquet_file, con=con)
    geo_columns = detect_geometry_columns(parquet_file, con=con)

    # Detect Parquet native geo type
    parquet_type = "No Parquet geo logical type"
    parquet_geo_info = {}

    # The primary's logical type, when it has a native one, is the file's Parquet geo type.
    geometry_column = primary_geometry_column(parquet_file, geo=geo_meta, con=con)
    index = root_schema_index(schema_info, geometry_column)
    if index is not None and geometry_column in geo_columns:
        col = schema_info[index]
        parquet_type = geo_columns[geometry_column]
        logical_type = col.get("logical_type") or ""
        geom_details = parse_geometry_logical_type(logical_type) if logical_type else None
        if geom_details:
            parquet_geo_info["geometry_type"] = geom_details.get("geometry_type")
            parquet_geo_info["coordinate_dimension"] = geom_details.get("coordinate_dimension")
            # Resolve CRS reference if needed (e.g., "projjson:key_name")
            raw_crs = geom_details.get("crs")
            parquet_geo_info["crs"] = resolve_crs_reference(parquet_file, raw_crs)
            if geom_details.get("geo_type") == "Geography":
                state_edges(parquet_geo_info, logical_type_edges(geom_details))

    # Extract GeoParquet metadata
    geoparquet_info = {}
    if geo_meta:
        col_meta = block_info["column_meta"]
        entry = col_meta or {}
        # Note: Keep crs as None if not specified - default handling is a display concern
        geoparquet_info = {
            "version": block_info["version"],
            "crs": entry.get("crs"),  # Keep raw PROJJSON, don't convert to string
            "bbox": entry.get("bbox"),
            "primary_column": block_info["primary_column"],
            "geometry_types": entry.get("geometry_types"),
        }
        if declares_edges(col_meta):
            state_edges(geoparquet_info, edges_of(col_meta))

    # The effective primary column: the owner's one answer.
    primary_column = geometry_column

    # Determine effective CRS (prefer GeoParquet, fallback to Parquet type)
    # Keep as raw PROJJSON - display functions will handle default formatting
    effective_crs = crs_of(parquet_file, geometry_column=primary_column, quiet=True)

    # Determine effective bbox and geometry_types
    # Priority: GeoParquet metadata, then native geo stats, then bbox column stats
    effective_bbox = geoparquet_info.get("bbox")
    effective_geometry_types = geoparquet_info.get("geometry_types")

    # Try native Parquet GeospatialStatistics for files with native geo types
    if parquet_type != "No Parquet geo logical type":
        native_stats = get_aggregated_native_geo_stats(
            parquet_file, primary_column, con=con, geographic=is_geographic(effective_crs)
        )

        # Use native bbox if GeoParquet bbox not available (the fold returns
        # the spec's interleaved layout, as a geo bbox has).
        if not effective_bbox and native_stats.get("bbox"):
            effective_bbox = native_stats["bbox"]

        # Use native geometry_types if GeoParquet geometry_types not available
        if not effective_geometry_types and native_stats.get("geometry_types"):
            effective_geometry_types = native_stats["geometry_types"]

    # Last resort: try bbox struct column stats (for GeoParquet 1.x with covering)
    if not effective_bbox:
        effective_bbox = extract_bbox_from_row_group_stats(parquet_file, primary_column)

    # Detect mismatches
    warnings = []
    if geo_meta and parquet_type != "No Parquet geo logical type":
        warnings = _detect_metadata_mismatches(parquet_geo_info, geoparquet_info)

    geo_info: dict[str, Any] = {
        "parquet_type": parquet_type,
        "has_geo_metadata": bool(geo_meta),
        "version": geoparquet_info.get("version"),
        "crs": effective_crs,
        "bbox": effective_bbox,
        "primary_column": primary_column,
        "geometry_types": effective_geometry_types,
        "warnings": warnings,
    }
    state_edges(geo_info, _effective_edges(parquet_geo_info, geoparquet_info, primary_column))
    return geo_info


def _effective_edges(parquet_geo_info: dict, geoparquet_info: dict, column: str) -> str:
    """The column's edges by the owner's one precedence: the block over the type."""
    native = {column: edges_of(parquet_geo_info)}
    block = {column: edges_of(geoparquet_info)} if declares_edges(geoparquet_info) else None
    return detect_edges(native, block).get(column, PLANAR)


def parse_wkb_type(wkb_bytes: bytes) -> str:
    """Parse WKB bytes to a geometry type name (POINT, LINESTRING, POLYGON, etc.)."""
    if not wkb_bytes or len(wkb_bytes) < 5:
        return "GEOMETRY"

    try:
        # WKB format: byte_order (1 byte) + geometry_type (4 bytes) + ...
        byte_order = wkb_bytes[0]

        # Determine endianness
        if byte_order == 0:  # Big endian
            geom_type = struct.unpack(">I", wkb_bytes[1:5])[0]
        else:  # Little endian
            geom_type = struct.unpack("<I", wkb_bytes[1:5])[0]

        # Base type (ignore Z, M, ZM flags)
        base_type = geom_type % 1000

        type_map = {
            1: "POINT",
            2: "LINESTRING",
            3: "POLYGON",
            4: "MULTIPOINT",
            5: "MULTILINESTRING",
            6: "MULTIPOLYGON",
            7: "GEOMETRYCOLLECTION",
        }

        return type_map.get(base_type, "GEOMETRY")
    except (struct.error, IndexError):
        return "GEOMETRY"


def wkb_to_wkt_preview(wkb_bytes: bytes, max_length: int = 45) -> str:
    """Convert WKB bytes to WKT, truncated for preview, or fall back to the geometry type.
    Accepts ISO WKB and DuckDB's internal GEOMETRY format.
    """
    if not wkb_bytes or len(wkb_bytes) < 5:
        return "<GEOMETRY>"

    try:
        # load_spatial=None: DuckDB core covers ST_AsText/ST_GeomFromWKB on >= 2.0.
        with get_duckdb_connection(load_spatial=None, load_httpfs=False) as con:
            # Check if this is DuckDB's internal GEOMETRY format (starts with 0x02)
            # vs standard ISO WKB (starts with 0x00 or 0x01 for byte order)
            if wkb_bytes[0] == 0x02:
                # DuckDB internal GEOMETRY format - cast directly
                result = fetch_one(con.execute("SELECT ST_AsText(?::GEOMETRY)", [wkb_bytes]))
            else:
                # Standard ISO WKB format
                result = fetch_one(
                    con.execute(f"SELECT ST_AsText({geom_from_wkb_sql('?::BLOB')})", [wkb_bytes])
                )

        if result and result[0]:
            wkt = result[0]
            if len(wkt) > max_length:
                return wkt[: max_length - 3] + "..."
            return wkt
        else:
            # Fall back to geometry type
            return f"<{parse_wkb_type(wkb_bytes)}>"
    except Exception:
        # Fall back to geometry type on any error
        return f"<{parse_wkb_type(wkb_bytes)}>"


def format_geometry_display(value: Any, max_length: int = 45) -> str:
    """Format a geometry value as a WKT preview, or a fallback string."""
    if value is None:
        return "NULL"

    if isinstance(value, bytes):
        return wkb_to_wkt_preview(value, max_length)

    # Handle WKT strings (already converted from geometry)
    value_str = str(value)
    if len(value_str) > max_length:
        return value_str[: max_length - 3] + "..."
    return value_str


def format_bbox_display(value: dict, max_length: int = 45) -> str:
    """Format a bbox struct value as [xmin, ymin, xmax, ymax]."""
    if not isinstance(value, dict):
        return str(value)
    try:
        xmin = value.get("xmin", 0)
        ymin = value.get("ymin", 0)
        xmax = value.get("xmax", 0)
        ymax = value.get("ymax", 0)
        formatted = f"[{xmin:.6f}, {ymin:.6f}, {xmax:.6f}, {ymax:.6f}]"
        if len(formatted) > max_length:
            return formatted[: max_length - 3] + "..."
        return formatted
    except (TypeError, ValueError, AttributeError):
        return str(value)


def is_bbox_value(value: Any) -> bool:
    """Check if a value is a bbox struct (dict with xmin, ymin, xmax, ymax)."""
    if not isinstance(value, dict):
        return False
    bbox_keys = {"xmin", "ymin", "xmax", "ymax"}
    return bbox_keys.issubset(value.keys())


def format_value_for_display(
    value: Any, column_type: str, is_geometry: bool, max_length: int = 45
) -> str:
    """Format a cell value for terminal display."""
    if value is None:
        return "NULL"

    if is_geometry:
        return format_geometry_display(value, max_length)

    # Format bbox struct columns nicely
    if is_bbox_value(value):
        return format_bbox_display(value, max_length)

    # Truncate long strings
    value_str = str(value)
    if len(value_str) > 50:
        return value_str[:47] + "..."

    return value_str


def format_value_for_json(value: Any, is_geometry: bool) -> Any:
    """Format a cell value for JSON output."""
    if value is None:
        return None

    if is_geometry:
        if isinstance(value, bytes):
            return format_geometry_display(value)
        return str(value)

    # Use the conversion every --json report shares.
    return to_jsonable(value)


#: Shown for a decimal that DuckDB would read as a wrong number.
_WIDE_DECIMAL = "over 38 digits"


def get_preview_data(
    parquet_file: str, head: int | None = None, tail: int | None = None
) -> tuple[pa.Table, str]:
    """Read preview rows as (table, "head" or "tail"), with geometry as WKT.
    ``head`` and ``tail`` are mutually exclusive.
    """

    raw_url = resolve_file_url(parquet_file, verbose=False)
    total_rows = get_row_count(parquet_file)

    # The preview needs only DuckDB's core geometry set where it exists. Resolve this once, so
    # the connection and the preview below act on the same answer.
    load_spatial = resolve_load_spatial(None)
    con = get_duckdb_connection(load_spatial=load_spatial, load_httpfs=needs_httpfs(parquet_file))
    # Read stored bytes: DuckDB's own decoding fails the whole preview on one damaged value.
    disable_geoparquet_conversion(con)

    try:
        # Detect geometry columns from native Parquet types
        geo_columns = set(detect_geometry_columns(parquet_file).keys())

        # Also detect geometry columns from GeoParquet metadata
        geo_meta = sanitized_carried_geo_of_file(parquet_file)
        columns_meta = {}
        if geo_meta:
            columns_meta = geo_meta.get("columns", {})
            geo_columns.update(columns_meta.keys())

        # Get all column names and DuckDB types from the parquet file
        schema_result = describe_query(con, f"SELECT * FROM read_parquet({sql_path(raw_url)})")
        all_columns = [row[0] for row in schema_result]
        col_types = {row[0]: row[1] for row in schema_result}

        # DuckDB exposes native GeoArrow geometry as a raw STRUCT/LIST, which ST_AsText cannot
        # consume. Select it raw and convert it to WKT via geoarrow after the query.
        native_geo_columns = {
            c for c in geo_columns if GeometryRead.for_type(c, col_types.get(c)).kind == "geoarrow"
        }

        wide_columns = set(wide_decimal_columns(parquet_file, con).values())

        # Build column list, converting serialized geometry columns to WKT in SQL
        column_expressions = []
        for col in all_columns:
            quoted_col = quote_identifier(col)
            if col in geo_columns and col not in native_geo_columns:
                # Convert serialized geometry to WKT for display
                read = GeometryRead.for_type(col, col_types.get(col))
                column_expressions.append(
                    f"CASE WHEN {read.present_sql} THEN ST_AsText({read.expr}) "
                    f"WHEN {quoted_col} IS NOT NULL THEN 'unreadable WKB' END AS {quoted_col}"
                )
            elif col in wide_columns:
                column_expressions.append(
                    f"CASE WHEN {quoted_col} IS NOT NULL THEN {sql_literal(_WIDE_DECIMAL)} END "
                    f"AS {quoted_col}"
                )
            elif _type_contains_variant(col_types.get(col, "")):
                # DuckDB 1.5 cannot export VARIANT over Arrow and 2.0 exports opaque binary, so use
                # JSON text. The CASE keeps NULL a NULL: 1.5 renders it as the text 'null'.
                column_expressions.append(
                    f"CASE WHEN {quoted_col} IS NULL THEN NULL "
                    f"ELSE CAST({quoted_col} AS JSON) END AS {quoted_col}"
                )
            else:
                column_expressions.append(quoted_col)

        select_clause = ", ".join(column_expressions)

        if tail:
            # Read from end
            start_row = max(0, total_rows - tail)
            num_rows = min(tail, total_rows)
            query = (
                f"SELECT {select_clause} FROM read_parquet({sql_path(raw_url)}) "
                f"OFFSET {start_row} LIMIT {num_rows}"
            )
            mode = "tail"
        else:
            # Read from start (default if head is None, use 10)
            num_rows = head if head is not None else 10
            num_rows = min(num_rows, total_rows)
            query = (
                f"SELECT {select_clause} FROM read_parquet({sql_path(raw_url)}) LIMIT {num_rows}"
            )
            mode = "head"

        # Execute query and convert to PyArrow table. has_spatial is what the
        # connection was opened with.
        table = _preview_table_from_query(con, query, has_spatial=load_spatial)

        # Convert any native GeoArrow geometry columns to WKT strings for display.
        if native_geo_columns:
            table = _native_geoarrow_columns_to_wkt(table, native_geo_columns, columns_meta)
    finally:
        con.close()

    return table, mode


def _preview_table_from_query(con, query: str, has_spatial: bool) -> pa.Table:
    """Run the preview SELECT, loading spatial and retrying once if DuckDB core cannot bind it."""
    try:
        return con.sql(query).arrow().read_all()
    except duckdb.CatalogException as exc:
        # Only a missing-function catalog error triggers the fallback; anything else propagates.
        # No is_interrupt guard is needed: InterruptException is not a CatalogException.
        if has_spatial:
            raise
        debug("Preview query hit a function outside DuckDB core; loading spatial and retrying")
        try:
            load_spatial_extension(con)
        except Exception:
            # Offline host: the user's problem is the missing function, not the failed
            # extension download. The load failure rides along as __context__.
            raise exc  # noqa: B904 -- implicit chaining keeps the load failure
        return con.sql(query).arrow().read_all()


def _native_geoarrow_columns_to_wkt(
    table: pa.Table, native_columns: set[str], columns_meta: dict
) -> pa.Table:
    """Replace native GeoArrow geometry columns with WKT strings for display.
    Columns that cannot be converted are left untouched.
    """
    import geoarrow.pyarrow as ga
    import pyarrow as pa

    def _nullable_type(t):
        """Rebuild an Arrow type with all nested fields/elements nullable.
        Lets DuckDB's large_list geometry with NULL rows cast to geoarrow's non-nullable list.
        """
        if pa.types.is_struct(t):
            return pa.struct([pa.field(f.name, _nullable_type(f.type), nullable=True) for f in t])
        if pa.types.is_list(t) or pa.types.is_large_list(t):
            return pa.list_(pa.field(t.value_field.name, _nullable_type(t.value_type)))
        return t

    for col in native_columns:
        encoding = (columns_meta.get(col) or {}).get("encoding", "")
        if not encoding or encoding.lower() == "wkb":
            continue
        try:
            ga_type = getattr(ga, encoding.lower())()
            arr = table.column(col).combine_chunks()
            wrapped = ga_type.wrap_array(arr.cast(_nullable_type(ga_type.storage_type)))
            wkt = ga.as_wkt(wrapped)
            storage = wkt.storage if hasattr(wkt, "storage") else wkt
            idx = table.schema.get_field_index(col)
            table = table.set_column(idx, col, storage)
        except Exception as e:
            debug(f"Could not render native GeoArrow column '{col}' as WKT: {e}")
            continue
    return table


_UNKNOWN_STATS: dict[str, Any] = {"nulls": None, "min": None, "max": None, "unique": None}


def _column_stats_query(col_name: str, is_geometry: bool, source: str) -> str:
    """Build the stats query for one column (geometry columns only count nulls)."""
    quoted = quote_identifier(col_name)
    if is_geometry:
        return f"SELECT COUNT(*) FILTER (WHERE {quoted} IS NULL) AS null_count FROM {source}"
    return f"""
        SELECT
            COUNT(*) FILTER (WHERE {quoted} IS NULL) AS null_count,
            MIN({quoted}) AS min_val,
            MAX({quoted}) AS max_val,
            APPROX_COUNT_DISTINCT({quoted}) AS unique_count
        FROM {source}
    """


def _stats_query_types(is_geometry: bool, column_type: str | None) -> list[str] | None:
    """The output types of :func:`_column_stats_query`, or None when the column's is unknown."""
    if is_geometry:
        return ["BIGINT"]
    if column_type is None:
        return None
    return ["BIGINT", column_type, column_type, "BIGINT"]


def compute_column_stats(
    con, col_name: str, is_geometry: bool, source: str, column_type: str | None = None
) -> dict[str, Any]:
    """Stats for one column of ``source`` (a SQL-ready relation or path literal).
    A failed query reports every figure as unknown (None); an interrupt propagates.
    """
    query = _column_stats_query(col_name, is_geometry, source)
    try:
        row = fetch_row(con, query, column_types=_stats_query_types(is_geometry, column_type))
    except duckdb.Error as e:
        if is_interrupt(e):
            raise
        debug(f"Could not compute statistics for column '{col_name}': {e}")
        return dict(_UNKNOWN_STATS)
    # An aggregate with no GROUP BY always returns exactly one row.
    assert row is not None
    if is_geometry:
        return {**_UNKNOWN_STATS, "nulls": row[0]}
    return {"nulls": row[0], "min": row[1], "max": row[2], "unique": row[3]}


def _source_column_types(con, source: str) -> dict[str, str]:
    """Each column's DuckDB type from one DESCRIBE of ``source``, empty if that fails."""
    try:
        rows = describe_query(con, f"SELECT * FROM {source}")
    except duckdb.Error as e:
        if is_interrupt(e):
            raise
        debug(f"Could not describe {source}, so each stats query is described instead: {e}")
        return {}
    return dict(rows)


def _batched_stats_row(con, source: str, names: list[str], types: dict[str, str]) -> tuple | None:
    """Every non-geometry column's four figures in one query, or None if it fails."""
    select_parts = []
    for name in names:
        quoted = quote_identifier(name)
        select_parts += [
            f"COUNT(*) FILTER (WHERE {quoted} IS NULL)",
            f"MIN({quoted})",
            f"MAX({quoted})",
            f"APPROX_COUNT_DISTINCT({quoted})",
        ]
    column_types = None
    if all(name in types for name in names):
        column_types = [t for name in names for t in _stats_query_types(False, types[name]) or []]
    try:
        return fetch_row(
            con, f"SELECT {', '.join(select_parts)} FROM {source}", column_types=column_types
        )
    except duckdb.Error as e:
        if is_interrupt(e):
            raise
        debug(f"Batched stats query failed, falling back to per-column queries: {e}")
        return None


def compute_column_statistics(
    con, source: str, columns_info: list[dict[str, Any]]
) -> dict[str, dict[str, Any]]:
    """Stats per column of ``source`` (a SQL-ready relation or path literal), in input order.
    A column that fails reports None. Geometry columns only count nulls. An interrupt propagates.
    """
    types = _source_column_types(con, source)
    names = [col["name"] for col in columns_info if not col["is_geometry"]]
    row = _batched_stats_row(con, source, names, types) if names else None
    batched = (
        {
            name: dict(zip(("nulls", "min", "max", "unique"), row[i * 4 : i * 4 + 4], strict=True))
            for i, name in enumerate(names)
        }
        if row is not None
        else {}
    )
    return {
        col["name"]: batched.get(col["name"])
        or compute_column_stats(
            con, col["name"], col["is_geometry"], source, types.get(col["name"])
        )
        for col in columns_info
    }


def get_column_statistics(
    parquet_file: str, columns_info: list[dict[str, Any]]
) -> dict[str, dict[str, Any]]:
    """Calculate statistics per column; a figure that could not be computed is None, never zero.
    TIMESTAMP WITH TIME ZONE values are datetimes aware of the session time zone.
    """
    raw_url = resolve_file_url(parquet_file, verbose=False)
    source = sql_path(raw_url)
    con = get_duckdb_connection(load_httpfs=needs_httpfs(parquet_file))
    try:
        statistics = compute_column_statistics(con, source, columns_info)
        if columns_info:
            wide = wide_decimal_columns(parquet_file, con)
            for name in {*wide, *wide.values()} & statistics.keys():
                statistics[name] = {**_UNKNOWN_STATS, "nulls": statistics[name]["nulls"]}
        return statistics
    finally:
        con.close()


def _print_bbox(console: Console, bbox: list) -> None:
    """Print bbox in consistent format."""
    if len(bbox) == 4:
        console.print(
            f"Bbox: [cyan][{bbox[0]:.6f}, {bbox[1]:.6f}, {bbox[2]:.6f}, {bbox[3]:.6f}][/cyan]"
        )
    else:
        console.print(f"Bbox: [cyan]{bbox}[/cyan]")


def _print_geo_info(console: Console, geo_info: dict[str, Any]) -> None:
    """Print CRS, geometry types, and bbox from geo_info."""
    crs_display = _format_crs_for_display(geo_info["crs"])
    console.print(f"CRS: [cyan]{crs_display}[/cyan]")

    if geo_info.get("geometry_types"):
        geom_types = ", ".join(geo_info["geometry_types"])
        console.print(f"Geometry Types: [cyan]{geom_types}[/cyan]")

    if geo_info["bbox"]:
        _print_bbox(console, geo_info["bbox"])


def _print_geo_metadata_section(console: Console, geo_info: dict[str, Any]) -> None:
    """Print geo metadata section based on what's available."""
    parquet_type = geo_info.get("parquet_type", "No Parquet geo logical type")

    if geo_info["has_geo_metadata"]:
        if geo_info.get("version"):
            console.print(f"GeoParquet Version: [cyan]{geo_info.get('version')}[/cyan]")
        _print_geo_info(console, geo_info)
    elif parquet_type in ("Geometry", "Geography"):
        console.print("[dim]No GeoParquet metadata (using Parquet geo type)[/dim]")
        _print_geo_info(console, geo_info)
    else:
        console.print("[yellow]No GeoParquet metadata found[/yellow]")


def _create_columns_table(columns_info: list[dict[str, Any]]) -> Table:
    """Create the columns table."""
    table = Table(show_header=True, header_style="bold")
    table.add_column("Name", style="white")
    table.add_column("Type", style="blue")

    for col in columns_info:
        name = col["name"]
        if col["is_geometry"]:
            name_display = Text(f"{name} 🌍", style="cyan bold")
        else:
            name_display = name
        table.add_row(name_display, col["type"])

    return table


# Preview table fit-to-width tuning. Approximate rich box geometry: each column
# costs its content width plus padding (2) and a separator (1); plus one outer border.
_PREVIEW_MIN_COL_WIDTH = 12
_PREVIEW_COL_OVERHEAD = 3
_PREVIEW_BORDER_WIDTH = 1


def _columns_that_fit(num_columns: int, console_width: int, max_columns: int | None = None) -> int:
    """Return how many columns a preview shows: max_columns, or as many as fit console_width.
    Always between 1 and num_columns.
    """
    if num_columns <= 0:
        return 0
    if max_columns is not None:
        return max(1, min(max_columns, num_columns))
    available = max(0, console_width - _PREVIEW_BORDER_WIDTH)
    per_col = _PREVIEW_MIN_COL_WIDTH + _PREVIEW_COL_OVERHEAD
    fit = available // per_col
    return max(1, min(fit, num_columns))


def _create_preview_table(
    preview_table: pa.Table,
    columns_info: list[dict[str, Any]],
    *,
    console: Console | None = None,
    max_columns: int | None = None,
    no_truncate: bool = False,
) -> tuple[Table, int]:
    """Create the preview table and return (table, hidden_column_count).
    Fit-to-width applies only to a real terminal, so pipes and redirects see every column.
    """
    non_tty = console is not None and not console.is_terminal
    full_columns = no_truncate or (non_tty and max_columns is None)
    if full_columns:
        visible = columns_info
        hidden_count = 0
        overflow = "fold"
        no_wrap = False
    else:
        width = console.width if console is not None else 80
        visible_count = _columns_that_fit(len(columns_info), width, max_columns)
        visible = columns_info[:visible_count]
        hidden_count = len(columns_info) - visible_count
        overflow = "ellipsis"
        no_wrap = True

    preview = Table(show_header=True, header_style="bold")
    for col in visible:
        preview.add_column(col["name"], style="white", overflow=overflow, no_wrap=no_wrap)

    for i in range(preview_table.num_rows):
        row_data = [
            format_value_for_display(
                preview_table.column(col["name"])[i].as_py(),
                col["type"],
                col["is_geometry"],
            )
            for col in visible
        ]
        preview.add_row(*row_data)

    return preview, hidden_count


def _truncate_stat_value(value: Any) -> str:
    """Truncate stat value for display.

    Dates, times and timestamps are shown whole, so a TIMESTAMPTZ keeps its offset.
    """
    if value is None:
        return "-"
    value_str = str(value)
    if isinstance(value, (datetime.date, datetime.time)):
        return value_str
    return value_str[:17] + "..." if len(value_str) > 20 else value_str


def _format_null_count(nulls: int | None) -> str:
    """Null count for display, or "-" when it is unknown."""
    return f"{nulls:,}" if nulls is not None else "-"


def _create_stats_table(
    columns_info: list[dict[str, Any]],
    stats: dict[str, dict[str, Any]],
) -> Table:
    """Create the statistics table."""
    stats_table = Table(show_header=True, header_style="bold")
    stats_table.add_column("Column", style="white")
    stats_table.add_column("Nulls", style="yellow")
    stats_table.add_column("Min", style="blue")
    stats_table.add_column("Max", style="blue")
    stats_table.add_column("Unique", style="green")

    for col in columns_info:
        col_stats = stats.get(col["name"], {})
        unique = col_stats.get("unique")
        stats_table.add_row(
            col["name"],
            _format_null_count(col_stats.get("nulls")),
            _truncate_stat_value(col_stats.get("min")),
            _truncate_stat_value(col_stats.get("max")),
            f"~{unique:,}" if unique is not None else "-",
        )

    return stats_table


def _create_compression_stats_table(compression_stats: list[dict]) -> Table:
    """Create the per-column compression ratios table."""
    table = Table(show_header=True, header_style="bold")
    table.add_column("Column", style="white")
    table.add_column("Compression", style="cyan")
    table.add_column("Compressed", style="yellow", justify="right")
    table.add_column("Uncompressed", style="blue", justify="right")
    table.add_column("Ratio", style="green", justify="right")

    for entry in compression_stats:
        compressed = format_size(entry["compressed_bytes"])
        uncompressed = format_size(entry["uncompressed_bytes"])
        ratio = f"{entry['ratio']}x" if entry["ratio"] is not None else "-"
        table.add_row(
            entry["column_name"],
            entry["compression"],
            compressed,
            uncompressed,
            ratio,
        )

    return table


def format_terminal_output(
    file_info: dict[str, Any],
    geo_info: dict[str, Any],
    columns_info: list[dict[str, Any]],
    preview_table: pa.Table | None = None,
    preview_mode: str | None = None,
    stats: dict[str, dict[str, Any]] | None = None,
    compression_stats: list[dict] | None = None,
    max_columns: int | None = None,
    no_truncate: bool = False,
) -> None:
    """Format and print terminal output using Rich."""
    console = Console()

    # File header
    file_name = os.path.basename(file_info["file_path"])
    console.print()
    console.print(f"📄 [bold]{file_name}[/bold] ({file_info['size_human']})")
    console.print("━" * 60)

    # File metadata
    console.print(f"Rows: [cyan]{file_info['rows']:,}[/cyan]")
    console.print(f"Row Groups: [cyan]{file_info['row_groups']}[/cyan]")
    if file_info.get("compression"):
        console.print(f"Compression: [cyan]{file_info['compression']}[/cyan]")

    # Parquet type
    parquet_type = geo_info.get("parquet_type", "No Parquet geo logical type")
    style = "cyan" if parquet_type in ("Geometry", "Geography") else "dim"
    console.print(f"Parquet Type: [{style}]{parquet_type}[/{style}]")

    # Geo metadata section
    _print_geo_metadata_section(console, geo_info)

    # Warnings
    for warning in geo_info.get("warnings", []):
        console.print(f"[yellow]⚠ {warning}[/yellow]")

    console.print()

    # Columns table
    console.print(f"Columns ({len(columns_info)}):")
    console.print(_create_columns_table(columns_info))

    # Preview table
    if preview_table is not None and preview_table.num_rows > 0:
        console.print()
        label = "first" if preview_mode == "head" else "last"
        console.print(f"Preview ({label} {preview_table.num_rows} rows):")
        preview, hidden = _create_preview_table(
            preview_table,
            columns_info,
            console=console,
            max_columns=max_columns,
            no_truncate=no_truncate,
        )
        console.print(preview)
        if hidden > 0:
            console.print(
                f"[dim]… +{hidden} more columns (--no-truncate or --json to see all)[/dim]"
            )

    # Statistics table
    if stats:
        console.print()
        console.print("Statistics:")
        console.print(_create_stats_table(columns_info, stats))

    # Compression stats table
    if compression_stats:
        console.print()
        console.print("Compression Ratios:")
        console.print(_create_compression_stats_table(compression_stats))

    console.print()


def format_json_output(
    file_info: dict[str, Any],
    geo_info: dict[str, Any],
    columns_info: list[dict[str, Any]],
    preview_table: pa.Table | None = None,
    stats: dict[str, dict[str, Any]] | None = None,
    compression_stats: list[dict] | None = None,
) -> str:
    """Format output as a JSON string."""
    output = {
        "file": file_info["file_path"],
        "size_bytes": file_info["size_bytes"],
        "size_human": file_info["size_human"],
        "rows": file_info["rows"],
        "row_groups": file_info["row_groups"],
        "compression": file_info.get("compression"),
        "parquet_type": geo_info.get("parquet_type", "No Parquet geo logical type"),
        "geoparquet_version": geo_info.get("version"),
        "crs": _format_crs_for_display(geo_info.get("crs"), include_default=False),
        "geometry_types": geo_info.get("geometry_types"),
        "bbox": geo_info.get("bbox"),
        "warnings": geo_info.get("warnings", []),
        "columns": [
            {
                "name": col["name"],
                "type": col["type"],
                "is_geometry": col["is_geometry"],
            }
            for col in columns_info
        ],
    }

    # Add preview data if available
    if preview_table is not None and preview_table.num_rows > 0:
        preview_rows = []
        for i in range(preview_table.num_rows):
            row = {}
            for col in columns_info:
                value = preview_table.column(col["name"])[i].as_py()
                row[col["name"]] = format_value_for_json(value, col["is_geometry"])
            preview_rows.append(row)
        output["preview"] = preview_rows
    else:
        output["preview"] = None

    # Add statistics if available
    if stats:
        output["statistics"] = stats
    else:
        output["statistics"] = None

    # Add compression stats if available
    if compression_stats:
        output["compression_stats"] = compression_stats
    else:
        output["compression_stats"] = None

    return dumps_json(output, indent=2)


def extract_partition_summary(files: list[str], verbose: bool = False) -> dict[str, Any]:
    """Extract totals, combined bbox, formats and per-file details from a partition's files.
    ``schema_consistent`` says whether all schemas match.
    """
    from geoparquet_io.core.geo_metadata import bbox_xy_or_none

    total_rows = 0
    total_size_bytes = 0
    # xmin > xmax means a wrap only in a geographic CRS, so one projected member
    # disqualifies that reading for the whole partition.
    file_boxes: list[GeometryStats] = []
    all_geographic = True
    compressions = set()
    geoparquet_versions = set()
    per_file_info = []
    schema_columns = None
    schema_consistent = True

    for file_path in files:
        if verbose:
            debug(f"Processing file: {file_path}")

        # Get file info
        try:
            file_info = extract_file_info(file_path)
            geo_info = extract_geo_info(file_path)
        except Exception as e:
            if verbose:
                debug(f"Error processing {file_path}: {e}")
            continue

        # Accumulate totals
        total_rows += file_info.get("rows", 0)
        if file_info.get("size_bytes"):
            total_size_bytes += file_info["size_bytes"]

        # Track compression
        if file_info.get("compression"):
            compressions.add(file_info["compression"])

        # Track GeoParquet version
        if geo_info.get("version"):
            geoparquet_versions.add(geo_info.get("version"))

        # A GeoParquet bbox interleaves its dimensions: with 6 or 8 values, indices 2 and 3
        # are not xmax/ymax.
        xy = bbox_xy_or_none(geo_info.get("bbox"))
        if xy:
            file_boxes.append(GeometryStats(list(xy), []))
            all_geographic = all_geographic and is_geographic(geo_info.get("crs"))

        # Check schema consistency
        from geoparquet_io.core.duckdb_metadata import get_usable_columns

        try:
            columns = get_usable_columns(file_path)
            col_names = tuple(c["name"] for c in columns)
            if schema_columns is None:
                schema_columns = col_names
            elif schema_columns != col_names:
                schema_consistent = False
        except Exception:
            pass

        # Store per-file info
        per_file_info.append(
            {
                "file": file_path,
                "file_name": os.path.basename(file_path),
                "rows": file_info.get("rows", 0),
                "size_bytes": file_info.get("size_bytes"),
                "size_human": file_info.get("size_human", "N/A"),
            }
        )

    # The one fold: in geographic data xmin > xmax is an antimeridian wrap,
    # merged on the circle (RFC 7946, 5.2); projected data unions plainly.
    combined_bbox = merged_geometry_stats(file_boxes, geographic=all_geographic).bbox

    return {
        "file_count": len(per_file_info),
        "total_rows": total_rows,
        "total_size_bytes": total_size_bytes if total_size_bytes > 0 else None,
        "total_size_human": format_size(total_size_bytes) if total_size_bytes > 0 else "N/A",
        "combined_bbox": combined_bbox,
        # Whether combined_bbox's xmin > xmax may be read as the wrap: every
        # file declared a geographic CRS (the merge above made the same call).
        "combined_bbox_geographic": all_geographic,
        "schema_consistent": schema_consistent,
        "compressions": sorted(compressions) if compressions else [],
        "geoparquet_versions": sorted(geoparquet_versions) if geoparquet_versions else [],
        "per_file_info": per_file_info,
    }


def _combined_bbox_wrap_note(bbox: list, geographic: bool | None = None) -> str:
    """Trailing note for a combined bbox whose X range wraps the antimeridian.
    Without it, ``xmin > xmax`` looks like corrupt metadata.
    """
    wraps = BBox(*bbox[:4]).crosses_antimeridian(geographic)
    return " (antimeridian-crossing, RFC 7946 5.2)" if wraps else ""


def format_partition_terminal_output(
    partition_summary: dict[str, Any],
    geo_info: dict[str, Any],
    columns_info: list[dict[str, Any]],
) -> None:
    """Format and print partition summary terminal output using Rich.
    ``geo_info`` and ``columns_info`` come from the first file.
    """
    console = Console()

    console.print()
    console.print("[bold]Partition Summary[/bold]")
    console.print("━" * 60)

    # File count and totals
    console.print(f"Files: [cyan]{partition_summary['file_count']} parquet files[/cyan]")
    console.print(f"Total rows: [cyan]{partition_summary['total_rows']:,}[/cyan]")
    console.print(f"Total size: [cyan]{partition_summary['total_size_human']}[/cyan]")

    # Combined bbox
    if partition_summary["combined_bbox"]:
        bbox = partition_summary["combined_bbox"]
        note = _combined_bbox_wrap_note(bbox, partition_summary.get("combined_bbox_geographic"))
        console.print(
            f"Combined bounds: [cyan][{bbox[0]:.6f}, {bbox[1]:.6f}, "
            f"{bbox[2]:.6f}, {bbox[3]:.6f}][/cyan]"
            f"[dim]{note}[/dim]"
        )

    console.print()

    # Schema consistency
    if partition_summary["schema_consistent"]:
        console.print("Schema: [green]Consistent across all files[/green]")
    else:
        console.print("Schema: [yellow]Varies between files[/yellow]")

    # Compression
    compressions = partition_summary.get("compressions", [])
    if compressions:
        if len(compressions) == 1:
            console.print(f"Compression: [cyan]{compressions[0]} (all files)[/cyan]")
        else:
            console.print(f"Compression: [yellow]{', '.join(compressions)} (mixed)[/yellow]")

    # GeoParquet version
    versions = partition_summary.get("geoparquet_versions", [])
    if versions:
        if len(versions) == 1:
            console.print(f"GeoParquet: [cyan]{versions[0]} (all files)[/cyan]")
        else:
            console.print(f"GeoParquet: [yellow]{', '.join(versions)} (mixed)[/yellow]")
    elif geo_info.get("parquet_type") in ("Geometry", "Geography"):
        console.print("GeoParquet: [dim]No GeoParquet metadata (Parquet geo type)[/dim]")

    console.print()

    # Per-file breakdown
    console.print("Per-file breakdown:")
    table = Table(show_header=True, header_style="bold")
    table.add_column("File", style="white")
    table.add_column("Rows", style="cyan", justify="right")
    table.add_column("Size", style="blue", justify="right")

    for file_info in partition_summary["per_file_info"]:
        table.add_row(
            file_info["file_name"],
            f"{file_info['rows']:,}",
            file_info["size_human"],
        )

    console.print(table)
    console.print()

    # Columns table (from first file)
    num_cols = len(columns_info)
    console.print(f"Columns ({num_cols}):")

    col_table = Table(show_header=True, header_style="bold")
    col_table.add_column("Name", style="white")
    col_table.add_column("Type", style="blue")

    for col in columns_info:
        name = col["name"]
        if col["is_geometry"]:
            name = f"{name} 🌍"
            name_display = Text(name, style="cyan bold")
        else:
            name_display = name

        col_table.add_row(name_display, col["type"])

    console.print(col_table)
    console.print()


def format_partition_json_output(
    partition_summary: dict[str, Any],
    geo_info: dict[str, Any],
    columns_info: list[dict[str, Any]],
) -> str:
    """Format partition summary as a JSON string.
    ``geo_info`` and ``columns_info`` come from the first file.
    """
    output = {
        "partition": True,
        "file_count": partition_summary["file_count"],
        "total_rows": partition_summary["total_rows"],
        "total_size_bytes": partition_summary["total_size_bytes"],
        "total_size_human": partition_summary["total_size_human"],
        "combined_bbox": partition_summary["combined_bbox"],
        "schema_consistent": partition_summary["schema_consistent"],
        "compressions": partition_summary["compressions"],
        "geoparquet_versions": partition_summary["geoparquet_versions"],
        "parquet_type": geo_info.get("parquet_type"),
        "crs": _format_crs_for_display(geo_info.get("crs"), include_default=False),
        "columns": [
            {
                "name": col["name"],
                "type": col["type"],
                "is_geometry": col["is_geometry"],
            }
            for col in columns_info
        ],
        "files": partition_summary["per_file_info"],
    }

    return dumps_json(output, indent=2)


def format_partition_markdown_output(
    partition_summary: dict[str, Any],
    geo_info: dict[str, Any],
    columns_info: list[dict[str, Any]],
) -> str:
    """Format partition summary as Markdown.
    ``geo_info`` and ``columns_info`` come from the first file.
    """
    lines = []

    lines.append("## Partition Summary")
    lines.append("")

    lines.append(f"- **Files:** {partition_summary['file_count']} parquet files")
    lines.append(f"- **Total rows:** {partition_summary['total_rows']:,}")
    lines.append(f"- **Total size:** {partition_summary['total_size_human']}")

    if partition_summary["combined_bbox"]:
        bbox = partition_summary["combined_bbox"]
        note = _combined_bbox_wrap_note(bbox, partition_summary.get("combined_bbox_geographic"))
        lines.append(
            f"- **Combined bounds:** [{bbox[0]:.6f}, {bbox[1]:.6f}, "
            f"{bbox[2]:.6f}, {bbox[3]:.6f}]{note}"
        )

    lines.append("")

    # Schema consistency
    if partition_summary["schema_consistent"]:
        lines.append("- **Schema:** Consistent across all files")
    else:
        lines.append("- **Schema:** ⚠️ Varies between files")

    # Compression
    compressions = partition_summary.get("compressions", [])
    if compressions:
        if len(compressions) == 1:
            lines.append(f"- **Compression:** {compressions[0]} (all files)")
        else:
            lines.append(f"- **Compression:** {', '.join(compressions)} (mixed)")

    # GeoParquet version
    versions = partition_summary.get("geoparquet_versions", [])
    if versions:
        if len(versions) == 1:
            lines.append(f"- **GeoParquet:** {versions[0]} (all files)")
        else:
            lines.append(f"- **GeoParquet:** {', '.join(versions)} (mixed)")

    lines.append("")

    # Per-file breakdown
    lines.append("### Per-file breakdown")
    lines.append("")
    lines.append("| File | Rows | Size |")
    lines.append("|------|------|------|")

    for file_info in partition_summary["per_file_info"]:
        lines.append(
            f"| {file_info['file_name']} | {file_info['rows']:,} | {file_info['size_human']} |"
        )

    lines.append("")

    # Columns table
    num_cols = len(columns_info)
    lines.append(f"### Columns ({num_cols})")
    lines.append("")
    lines.append("| Name | Type |")
    lines.append("|------|------|")

    for col in columns_info:
        name = col["name"]
        if col["is_geometry"]:
            name = f"{name} 🌍"
        lines.append(f"| {name} | {col['type']} |")

    lines.append("")

    return "\n".join(lines)


def format_markdown_output(
    file_info: dict[str, Any],
    geo_info: dict[str, Any],
    columns_info: list[dict[str, Any]],
    preview_table: pa.Table | None = None,
    preview_mode: str | None = None,
    stats: dict[str, dict[str, Any]] | None = None,
    compression_stats: list[dict] | None = None,
) -> str:
    """Format output as Markdown for README files or documentation."""
    lines = []

    # File header
    file_name = os.path.basename(file_info["file_path"])
    lines.append(f"## {file_name}")
    lines.append("")

    # Metadata section
    lines.append("### Metadata")
    lines.append("")
    lines.append(f"- **Size:** {file_info['size_human']}")
    lines.append(f"- **Rows:** {file_info['rows']:,}")
    lines.append(f"- **Row Groups:** {file_info['row_groups']}")

    if file_info.get("compression"):
        lines.append(f"- **Compression:** {file_info['compression']}")

    # Parquet type (new field)
    parquet_type = geo_info.get("parquet_type", "No Parquet geo logical type")
    lines.append(f"- **Parquet Type:** {parquet_type}")

    if geo_info["has_geo_metadata"]:
        if geo_info.get("version"):
            lines.append(f"- **GeoParquet Version:** {geo_info.get('version')}")

        crs_display = _format_crs_for_display(geo_info["crs"])
        lines.append(f"- **CRS:** {crs_display}")

        # Geometry types (if available)
        if geo_info.get("geometry_types"):
            geom_types = ", ".join(geo_info["geometry_types"])
            lines.append(f"- **Geometry Types:** {geom_types}")

        if geo_info["bbox"]:
            bbox = geo_info["bbox"]
            if len(bbox) == 4:
                lines.append(
                    f"- **Bbox:** [{bbox[0]:.6f}, {bbox[1]:.6f}, {bbox[2]:.6f}, {bbox[3]:.6f}]"
                )
            else:
                lines.append(f"- **Bbox:** {bbox}")
    elif parquet_type in ("Geometry", "Geography"):
        # Has Parquet geo type but no GeoParquet metadata
        lines.append("")
        lines.append("*No GeoParquet metadata (using Parquet geo type)*")
        crs_display = _format_crs_for_display(geo_info["crs"])
        lines.append(f"- **CRS:** {crs_display}")
        # Display bbox calculated from row group stats
        if geo_info["bbox"]:
            bbox = geo_info["bbox"]
            if len(bbox) == 4:
                lines.append(
                    f"- **Bbox:** [{bbox[0]:.6f}, {bbox[1]:.6f}, {bbox[2]:.6f}, {bbox[3]:.6f}]"
                )
            else:
                lines.append(f"- **Bbox:** {bbox}")
    else:
        lines.append("")
        lines.append("*No GeoParquet metadata found*")

    # Display warnings for metadata mismatches
    warnings = geo_info.get("warnings", [])
    if warnings:
        lines.append("")
        lines.append("**Warnings:**")
        for warning in warnings:
            lines.append(f"- ⚠️ {warning}")

    lines.append("")

    # Columns table
    num_cols = len(columns_info)
    lines.append(f"### Columns ({num_cols})")
    lines.append("")
    lines.append("| Name | Type |")
    lines.append("|------|------|")

    for col in columns_info:
        name = col["name"]
        if col["is_geometry"]:
            name = f"{name} 🌍"
        lines.append(f"| {name} | {col['type']} |")

    lines.append("")

    # Preview table
    if preview_table is not None and preview_table.num_rows > 0:
        preview_label = (
            f"Preview (first {preview_table.num_rows} rows)"
            if preview_mode == "head"
            else f"Preview (last {preview_table.num_rows} rows)"
        )
        lines.append(f"### {preview_label}")
        lines.append("")

        # Build header row
        header_row = "| " + " | ".join(col["name"] for col in columns_info) + " |"
        lines.append(header_row)

        # Build separator row
        separator_row = "|" + "|".join("------" for _ in columns_info) + "|"
        lines.append(separator_row)

        # Build data rows
        for i in range(preview_table.num_rows):
            row_values = []
            for col in columns_info:
                value = preview_table.column(col["name"])[i].as_py()
                formatted = format_value_for_display(value, col["type"], col["is_geometry"])
                # Escape markdown special characters in table cells
                formatted = formatted.replace("|", "\\|")
                formatted = formatted.replace("\n", " ")
                formatted = formatted.replace("\r", "")
                row_values.append(formatted)
            lines.append("| " + " | ".join(row_values) + " |")

        lines.append("")

    # Statistics table
    if stats:
        lines.append("### Statistics")
        lines.append("")
        lines.append("| Column | Nulls | Min | Max | Unique |")
        lines.append("|--------|-------|-----|-----|--------|")

        for col in columns_info:
            col_name = col["name"]
            col_stats = stats.get(col_name, {})

            nulls_str = _format_null_count(col_stats.get("nulls"))
            min_str = _truncate_stat_value(col_stats.get("min"))
            max_str = _truncate_stat_value(col_stats.get("max"))
            unique = col_stats.get("unique")
            unique_str = f"~{unique:,}" if unique is not None else "-"

            lines.append(f"| {col_name} | {nulls_str} | {min_str} | {max_str} | {unique_str} |")

        lines.append("")

    # Compression stats table
    if compression_stats:
        lines.append("### Compression Ratios")
        lines.append("")
        lines.append("| Column | Compression | Compressed | Uncompressed | Ratio |")
        lines.append("|--------|-------------|------------|--------------|-------|")

        for entry in compression_stats:
            compressed = format_size(entry["compressed_bytes"])
            uncompressed = format_size(entry["uncompressed_bytes"])
            ratio = f"{entry['ratio']}x" if entry["ratio"] is not None else "-"
            lines.append(
                f"| {entry['column_name']} | {entry['compression']}"
                f" | {compressed} | {uncompressed} | {ratio} |"
            )

        lines.append("")

    return "\n".join(lines)
