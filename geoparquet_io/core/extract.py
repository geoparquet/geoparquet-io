"""Extract columns and rows from GeoParquet files."""

from __future__ import annotations

import json
import sys
from collections.abc import Callable, Collection
from pathlib import Path

import pyarrow as pa

from geoparquet_io.core import bbox_parse
from geoparquet_io.core.arrow_geo_metadata import _table_bbox_column
from geoparquet_io.core.bbox_structure import (
    bbox_covering_column_for,
    check_bbox_structure,
    dataset_bounds,
)
from geoparquet_io.core.column_selection import (
    exclude_columns,
    fold,
    refuse_case_twins,
    resolve_columns_against_schema,
    split_column_list,
)
from geoparquet_io.core.common import get_parquet_metadata, should_skip_bbox
from geoparquet_io.core.crs_utils import crs_of, get_crs_display_name, is_projected
from geoparquet_io.core.duckdb_metadata import get_column_names, get_row_count, resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    _get_query_columns,
    as_wkb_sql,
    describe_query,
    fetch_one,
    get_duckdb_connection,
    get_duckdb_connection_for_s3,
    query_schema,
    quote_identifier,
    register_arrow,
    sql_literal,
    sql_path,
    validate_where_clause,
)
from geoparquet_io.core.exceptions import (
    FileNotFoundGeoParquetError,
    GeometryError,
    GeoParquetError,
    InvalidParameterError,
)
from geoparquet_io.core.file_utils import (
    get_all_parquet_files,
    get_first_parquet_file,
    handle_output_overwrite,
    is_partition_path,
    resolve_file_url,
)
from geoparquet_io.core.geo_metadata import (
    _NO_BBOX_COVERING,
    SELF_EVIDENT_BBOX_COLUMN,
    backfill_derived_stats,
    prune_geo_metadata_to_columns,
    sanitized_carried_geo,
    strip_derived_stats,
    strip_orientation,
)
from geoparquet_io.core.geometry_detection import (
    _source_schema,
    create_geometry_view,
    file_geometry_value_sql,
    geometry_value_sql,
    primary_geometry_column,
    resolve_geometry_column,
)
from geoparquet_io.core.geometry_repair import (
    nonplanar_edges_of_arrow_table,
    repair_query_geometry,
)
from geoparquet_io.core.logging_config import debug, info, progress, success, warn
from geoparquet_io.core.parquet_writer import (
    WriteOptions,
    resolve_output_geoparquet_version,
    resolve_row_group_rows_for_query,
)
from geoparquet_io.core.partition.reader import (
    build_read_parquet_expr,
    require_parquet_files,
    resolve_read_path,
)
from geoparquet_io.core.remote import (
    display_path,
    is_remote_url,
    needs_httpfs,
)
from geoparquet_io.core.stream_io import open_input, write_output
from geoparquet_io.core.streaming import (
    is_stdin,
    should_stream_output,
)
from geoparquet_io.core.write_funnels import (
    declared_nonplanar_edges,
    write_parquet_with_metadata,
)


def get_parquet_row_count(parquet_file: str) -> int:
    """Get row count from parquet file metadata using DuckDB (O(1) - reads footer only)."""

    return get_row_count(parquet_file)


def looks_like_latlong_bbox(bbox: tuple[float, float, float, float]) -> bool:
    """Check if bbox values look like lat/long coordinates."""
    xmin, ymin, xmax, ymax = bbox
    # Lat/long: x (lon) is -180 to 180, y (lat) is -90 to 90
    return -180 <= xmin <= 180 and -180 <= xmax <= 180 and -90 <= ymin <= 90 and -90 <= ymax <= 90


def _get_data_bounds(input_parquet: str, geometry_col: str) -> tuple | None:
    """The file's data bounds, or None.

    An infinite coordinate is reported here, not raised: only the CRS-mismatch warning reads these.
    """
    try:
        return dataset_bounds(input_parquet, geometry_col, advise=False)
    except GeometryError as exc:
        warn(f"Data bounds not shown: {exc}")
        return None


def _warn_if_crs_mismatch(
    bbox: tuple[float, float, float, float],
    input_parquet: str,
    geometry_col: str,
) -> None:
    """Warn if bbox looks like lat/long but data is in a projected CRS."""
    if not looks_like_latlong_bbox(bbox):
        return  # User's bbox doesn't look like lat/long, no warning needed

    crs_info = crs_of(input_parquet, geometry_column=geometry_col, quiet=True)
    if is_projected(crs_info):  # Definitely projected
        crs_name = get_crs_display_name(crs_info)
        data_bounds = _get_data_bounds(input_parquet, geometry_col)

        msg = (
            f"\nWarning: Your bbox appears to be in lat/long coordinates, but the data "
            f"uses a projected CRS ({crs_name})."
        )
        if data_bounds:
            msg += (
                f"\nData bounds: xmin={data_bounds[0]:.2f}, ymin={data_bounds[1]:.2f}, "
                f"xmax={data_bounds[2]:.2f}, ymax={data_bounds[3]:.2f}"
            )
        msg += "\nIf you get 0 results, try using coordinates in the data's CRS."

        warn(msg)


def convert_geojson_to_wkt(geojson: dict) -> str:
    """Convert a GeoJSON geometry dict to WKT using DuckDB."""
    con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
    try:
        geojson_str = sql_literal(json.dumps(geojson))
        result = fetch_one(
            con.execute(f"""
            SELECT ST_AsText(ST_GeomFromGeoJSON({geojson_str}))
        """)
        )
        return result[0]
    finally:
        con.close()


def _read_geometry_from_stdin() -> str:
    """Read geometry from stdin."""
    if sys.stdin.isatty():
        raise InvalidParameterError(
            "geometry", "No geometry provided on stdin. Pipe geometry data or use @file syntax."
        )
    return sys.stdin.read().strip()


def _is_bare_geometry_path(geometry_input: str) -> bool:
    """Whether a non-``@`` string has the shape of a geometry file path.

    Shape only, never existence.
    """
    if geometry_input.strip().startswith(("{", "POLYGON", "POINT", "LINESTRING", "MULTI")):
        return False
    return Path(geometry_input).suffix.lower() in (".geojson", ".json", ".wkt")


def _resolve_geometry_file(geometry_input: str) -> str | None:
    """
    Resolve file path from geometry input.

    Returns file path if input refers to a file, None otherwise.
    """
    if geometry_input.startswith("@"):
        return geometry_input[1:]
    if _is_bare_geometry_path(geometry_input) and Path(geometry_input).exists():
        return geometry_input
    return None


def refuse_cli_only_geometry_forms(geometry_input: str | None) -> None:
    """Refuse the geometry forms only the CLI takes: ``"-"`` and a bare file path.

    The Python API must call this first, so an untrusted string cannot read stdin or a local file.
    """
    if geometry_input is None:
        return
    if not isinstance(geometry_input, str):
        raise InvalidParameterError(
            "geometry",
            f"takes GeoJSON or WKT text, or '@path' to read a geometry file, "
            f"not a {type(geometry_input).__name__}",
        )
    if geometry_input.startswith("@"):
        return
    if geometry_input == "-" or _is_bare_geometry_path(geometry_input):
        raise InvalidParameterError(
            "geometry",
            f"{geometry_input[:100]!r} is a CLI-only form (stdin or a bare file path); "
            "pass GeoJSON or WKT text, or '@path' to read a geometry file",
        )


def _extract_geometry_from_geojson(geojson: dict, use_first: bool) -> dict:
    """Extract geometry from GeoJSON, handling Feature and FeatureCollection.

    Raises InvalidParameterError if there is none; ``use_first`` picks from a collection.
    """
    if geojson.get("type") == "FeatureCollection":
        features = geojson.get("features", [])
        if not features:
            raise InvalidParameterError(
                "geometry", "FeatureCollection is empty - no geometries found"
            )
        if len(features) > 1 and not use_first:
            raise InvalidParameterError(
                "geometry",
                f"Multiple geometries ({len(features)}) found in FeatureCollection. "
                "Use --use-first-geometry to use only the first geometry.",
            )
        geom = features[0].get("geometry")
        if not geom:
            raise InvalidParameterError("geometry", "First feature has no geometry")
        return geom

    if geojson.get("type") == "Feature":
        geom = geojson.get("geometry")
        if not geom:
            raise InvalidParameterError("geometry", "Feature has no geometry")
        return geom

    # Already a geometry object
    return geojson


def _parse_geojson_to_wkt(geometry_input: str, use_first: bool) -> str:
    """Parse GeoJSON string to WKT."""
    try:
        geojson = json.loads(geometry_input)
    except json.JSONDecodeError as e:
        raise InvalidParameterError("geometry", f"Invalid GeoJSON: {e}") from e

    geojson = _extract_geometry_from_geojson(geojson, use_first)

    try:
        return convert_geojson_to_wkt(geojson)
    except Exception as e:
        raise GeoParquetError(f"Failed to convert GeoJSON to WKT: {e}") from e


def _validate_wkt(wkt: str, original_input: str) -> str:
    """Validate WKT string."""
    valid_prefixes = (
        "POINT",
        "LINESTRING",
        "POLYGON",
        "MULTIPOINT",
        "MULTILINESTRING",
        "MULTIPOLYGON",
        "GEOMETRYCOLLECTION",
    )
    if not any(wkt.upper().startswith(prefix) for prefix in valid_prefixes):
        raise InvalidParameterError(
            "geometry",
            f"Could not parse geometry input as GeoJSON or WKT. "
            f"Input: {original_input[:100]}{'...' if len(original_input) > 100 else ''}",
        )
    return wkt


def parse_geometry_input(geometry_input: str, use_first: bool = False) -> str:
    """Parse GeoJSON, WKT, ``@file``, an existing file path or ``"-"`` (stdin) to WKT.

    Raises InvalidParameterError if unparsable, or on multiple geometries without ``use_first``.
    """
    original_input = geometry_input

    # Handle stdin
    if geometry_input == "-":
        geometry_input = _read_geometry_from_stdin()

    # Handle file reference
    file_path = _resolve_geometry_file(geometry_input)
    if file_path:
        path = Path(file_path)
        if not path.exists():
            raise FileNotFoundGeoParquetError(file_path, "geometry file")
        geometry_input = path.read_text().strip()

    # Parse to WKT
    if geometry_input.strip().startswith("{"):
        return _parse_geojson_to_wkt(geometry_input, use_first)

    return _validate_wkt(geometry_input.strip(), original_input)


def get_schema_columns(input_parquet: str) -> list[str]:
    """Return a parquet file's column names; a glob or directory uses the first file read."""

    file_to_check = input_parquet
    if is_partition_path(input_parquet):
        first_file = get_first_parquet_file(resolve_read_path(input_parquet)[0])
        if first_file:
            file_to_check = first_file

    # Use auto-detecting S3 connection for S3 paths
    if needs_httpfs(file_to_check):
        con = get_duckdb_connection_for_s3(file_to_check, load_spatial=True)
    else:
        con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
    try:
        raw_url = resolve_file_url(file_to_check, verbose=False)
        return _get_query_columns(con, f"SELECT * FROM read_parquet({sql_path(raw_url)})")
    finally:
        con.close()


def build_column_selection(
    all_columns: list[str],
    include_cols: list[str] | None,
    exclude_cols: list[str] | None,
    geometry_col: str | None,
    bbox_col: str | None,
    *,
    include_option: str = "columns",
    exclude_option: str = "exclude_cols",
) -> list[str]:
    """Columns to select, in schema order; geometry and bbox stay unless in ``exclude_cols``.

    Raises InvalidParameterError for a blank, absent or ambiguous name, or if none are left.
    """
    include = resolve_columns_against_schema(include_cols, all_columns, include_option)
    if not include:
        if exclude_cols:
            return exclude_columns(all_columns, exclude_cols, option_name=exclude_option)
        return list(all_columns)

    excluded = set(resolve_columns_against_schema(exclude_cols, all_columns, exclude_option) or [])
    selected = set(include)
    # Geometry and bbox ride along unless explicitly excluded
    for implied in (geometry_col, bbox_col):
        if implied and implied not in excluded:
            selected.add(implied)
    return [c for c in all_columns if c in selected]


def _leave_out_orphaned_bbox(
    source, selected: list[str], listed: list[str] | None, geo: dict | None = None
) -> tuple[list[str], dict | None]:
    """``(columns, custom_metadata)`` without the bbox columns of a geometry left behind.

    gpio reads a column named ``bbox`` as the box of whichever geometry is left, and loses rows.
    """
    geo, _, typed = _source_schema(source, geo, None, False)
    entries = geo.get("columns") if isinstance(geo, dict) else None
    if not isinstance(entries, dict) or typed is None:
        return selected, None
    present = {name for name, _ in typed}
    boxes = {name: bbox_covering_column_for(geo, name) for name in entries if name in present}
    in_use = {box for name, box in boxes.items() if name in selected}
    orphans = {
        box: name
        for name, box in boxes.items()
        if name not in selected and box in selected and box not in in_use
    }
    kept = [(name, kind) for name, kind in typed if name in selected and name not in orphans]
    # With no geometry left, no reader can take the column for one's box.
    primary = primary_geometry_column(kept, geo=geo) if orphans else None
    if primary is None:
        return selected, None
    wanted = {fold(name) for name in listed or ()}
    for box, name in orphans.items():
        if fold(box) in wanted:
            warn(
                f"'{box}' measures '{name}', which is left out: kept because you listed it, with "
                "no covering, but a later --bbox read may use it wrongly."
            )
        else:
            warn(
                f"Left out '{box}': it measures '{name}', which is left out too. "
                "List it among the included columns to keep it."
            )
    dropped = {box for box in orphans if fold(box) not in wanted}
    # A covering that the primary declares itself stays, and then no name is guessed.
    listed_name = SELF_EVIDENT_BBOX_COLUMN in orphans.keys() - dropped
    guessed = listed_name and boxes.get(primary) not in selected
    return [n for n in selected if n not in dropped], _NO_BBOX_COVERING if guessed else None


def build_spatial_filter(
    bbox: tuple[float, float, float, float] | None,
    geometry_wkt: str | None,
    bbox_info: dict,
    geometry_col: str,
    geometry_sql: Callable[[], str] | None = None,
) -> str | None:
    """Build the WHERE clause for spatial filtering.

    ``geometry_sql`` gives the SQL for the GEOMETRY value where it is not the bare column. Filters on the bbox column first when there is one, then on precise intersection.
    """
    conditions = []

    def geometry() -> str:
        return geometry_sql() if geometry_sql else quote_identifier(geometry_col)

    if bbox:
        # A wrapped bbox (xmin > xmax) is its two lobes, ORed (bbox_parse.any_piece).
        if bbox_info.get("has_bbox_column"):
            col = quote_identifier(bbox_info["bbox_column_name"])
            conditions.append(
                bbox_parse.any_piece(
                    bbox_parse.BBox(*bbox),
                    lambda b: (
                        f"({col}.xmax >= {b.xmin} AND {col}.xmin <= {b.xmax} "
                        f"AND {col}.ymax >= {b.ymin} AND {col}.ymin <= {b.ymax})"
                    ),
                )
            )
        else:
            geom = geometry()
            conditions.append(
                bbox_parse.any_piece(
                    bbox_parse.BBox(*bbox),
                    lambda b: (
                        f"ST_Intersects({geom}, "
                        f"ST_MakeEnvelope({b.xmin}, {b.ymin}, {b.xmax}, {b.ymax}))"
                    ),
                )
            )

    if geometry_wkt:
        wkt_literal = sql_literal(geometry_wkt)
        conditions.append(f"ST_Intersects({geometry()}, ST_GeomFromText({wkt_literal}))")

    return " AND ".join(conditions) if conditions else None


def build_extract_query(
    input_path: str,
    columns: list[str],
    spatial_filter: str | None,
    where_clause: str | None,
    limit: int | None = None,
    allow_schema_diff: bool = False,
    hive_input: bool = False,
) -> str:
    """Build the complete extraction query."""

    col_list = ", ".join(quote_identifier(c) for c in columns)
    # Use partition reader to build read_parquet expression with proper options
    read_expr = build_read_parquet_expr(
        input_path,
        allow_schema_diff=allow_schema_diff,
        hive_input=hive_input,
        verbose=False,
    )
    query = f"SELECT {col_list} FROM {read_expr}"

    conditions = []
    if spatial_filter:
        conditions.append(f"({spatial_filter})")
    if where_clause:
        conditions.append(f"({where_clause})")

    if conditions:
        query += " WHERE " + " AND ".join(conditions)

    if limit is not None:
        query += f" LIMIT {limit}"

    return query


def _build_query_for_source(
    source_ref: str,
    columns: list[str],
    spatial_filter: str | None,
    where_clause: str | None,
    limit: int | None = None,
) -> str:
    """Build extraction query for a DuckDB source reference (table or read_parquet)."""
    col_list = ", ".join(quote_identifier(c) for c in columns)
    query = f"SELECT {col_list} FROM {source_ref}"

    conditions = []
    if spatial_filter:
        conditions.append(f"({spatial_filter})")
    if where_clause:
        conditions.append(f"({where_clause})")

    if conditions:
        query += " WHERE " + " AND ".join(conditions)

    if limit is not None:
        query += f" LIMIT {limit}"

    return query


def _build_query_with_wkb_conversion(
    source_ref: str,
    selected_columns: list[str],
    geom_col: str,
    spatial_filter: str | None,
    where: str | None,
    limit: int | None,
) -> str:
    """Build query with WKB conversion for geometry column."""
    cols_with_wkb = [
        f"{as_wkb_sql(quote_identifier(geom_col))} AS {quote_identifier(geom_col)}"
        if c == geom_col
        else quote_identifier(c)
        for c in selected_columns
    ]
    col_list = ", ".join(cols_with_wkb)

    conditions = []
    if spatial_filter:
        conditions.append(f"({spatial_filter})")
    if where:
        conditions.append(f"({where})")

    query = f"SELECT {col_list} FROM {source_ref}"
    if conditions:
        query += " WHERE " + " AND ".join(conditions)
    if limit is not None:
        query += f" LIMIT {limit}"
    return query


def extract_table(
    table: pa.Table,
    columns: list[str] | None = None,
    exclude_columns: list[str] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    where: str | None = None,
    limit: int | None = None,
    geometry_column: str | None = None,
    repair_geometry: bool = True,
) -> pa.Table:
    """Extract columns and rows from an Arrow Table.

    Raises InvalidParameterError for an unknown or overlapping column, or ``bbox`` with no geometry.
    """
    all_columns = table.column_names
    # None for an attribute table; a named column the table lacks raises.
    geom_col = resolve_geometry_column(table, geometry_column, where="the table", required=False)
    bbox_col = _table_bbox_column(table, geom_col) if geom_col else None
    bbox_info = {"has_bbox_column": bbox_col is not None, "bbox_column_name": bbox_col}

    # A table with no geometry column is a valid input: refuse only what needs geometry.
    if geom_col is None and bbox is not None:
        raise InvalidParameterError(
            "bbox",
            f"bbox filtering needs a geometry column; this table has none "
            f"(columns: {', '.join(all_columns)})",
        )

    # Validate before selecting, so an unknown name is reported here by name rather than
    # later as a writer error about a different column.
    _validate_column_overlap(
        columns, exclude_columns, geom_col, bbox_col, param_name="columns/exclude_columns"
    )
    selected_columns = build_column_selection(
        all_columns,
        columns,
        exclude_columns,
        geom_col,
        bbox_col,
        exclude_option="exclude_columns",
    )
    selected_columns, _ = _leave_out_orphaned_bbox(table, selected_columns, columns)
    spatial_filter = build_spatial_filter(bbox, None, bbox_info, geom_col) if bbox else None

    if where:
        validate_where_clause(where)

    keeps_geometry = geom_col is not None and geom_col in selected_columns

    con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
    try:
        registered = register_arrow(con, "__input_table", table)
        source_ref = (
            create_geometry_view(con, "__input_table", geom_col, "__input_view")
            if geom_col
            else "__input_table"
        )
        needs_wkb = source_ref != "__input_table"

        if needs_wkb and keeps_geometry:
            query = _build_query_with_wkb_conversion(
                source_ref, selected_columns, geom_col, spatial_filter, where, limit
            )
        else:
            query = _build_query_for_source(
                source_ref, selected_columns, spatial_filter, where, limit
            )

        # Repair invalid geometry before materializing the result.
        geometry_repaired = False
        if keeps_geometry:
            query, geometry_repaired = _repair_geometry_in_query(
                con,
                query,
                geom_col,
                repair_geometry,
                nonplanar_edges=nonplanar_edges_of_arrow_table(table, geom_col),
            )

        result = con.sql(query).arrow().read_all()
        if table.schema.metadata:
            metadata = _carry_metadata_to_columns(table.schema.metadata, result.column_names)
            if geometry_repaired:
                # Repair rewrote rows, so recompute the carried stats. Drop a carried orientation:
                # ST_MakeValid can rewind rings and gpio does not re-orient.
                metadata = backfill_derived_stats(strip_derived_stats(metadata), result)
                metadata = strip_orientation(metadata, geom_col)
            result = result.replace_schema_metadata(metadata)
        # A repaired column is planar GEOMETRY and must not be relabelled with its old edges.
        passed_through = [c for c in registered.fields if not (geometry_repaired and c == geom_col)]
        return registered.restore_types(result, passed_through)
    finally:
        con.close()


def _repair_geometry_in_query(
    con, query: str, geometry_column: str, repair: bool, nonplanar_edges: str | None = None
) -> tuple[str, bool]:
    """Run the geometry repair pass, reporting whether it rewrote the query.

    If it did not, the input's derived stats and orientation still hold and can be kept.
    """
    repaired_query = repair_query_geometry(
        con, query, geometry_column, repair=repair, nonplanar_edges=nonplanar_edges
    )
    return repaired_query, repaired_query != query


def _carry_metadata_to_columns(metadata: dict, columns: list[str]) -> dict | None:
    """The input's KV metadata rewritten to describe only ``columns``.

    Re-points a dropped primary at another geometry column, or drops ``geo`` when none is left.
    """
    return prune_geo_metadata_to_columns(metadata, columns, repoint_primary=True)


#: ``_stale_stat_columns`` answer meaning "the carried stats still describe the
#: output" — a single-file, unfiltered, unrepaired column projection.
_NOTHING_STALE: tuple[str, ...] = ()


def _stale_stat_columns(
    input_path: str,
    spatial_filter: str | None,
    where: str | None,
    limit: int | None,
    geometry_column: str | None,
    geometry_repaired: bool = False,
) -> Collection[str] | None:
    """Which columns' carried bbox/geometry_types cannot describe the output; ``None`` means all.

    Merged files stale every column (only one footer is read); a filter or repair, the primary.
    """
    if is_partition_path(input_path):
        return None
    if spatial_filter or where or limit is not None or geometry_repaired:
        # Without a known primary column there is nothing to scope to, so fall
        # back to invalidating everything rather than guessing.
        return {geometry_column} if geometry_column else None
    return _NOTHING_STALE


def _extract_streaming(
    input_path: str,
    output_path: str | None,
    include_cols: list[str] | None,
    exclude_cols: list[str] | None,
    bbox_tuple: tuple[float, float, float, float] | None,
    geometry_wkt: str | None,
    where: str | None,
    limit: int | None,
    verbose: bool,
    write: WriteOptions,
    repair_geometry: bool = True,
) -> None:
    """Handle extraction with streaming input/output."""
    # Suppress verbose when streaming to stdout
    if should_stream_output(output_path):
        verbose = False

    def bbox_name(names: list[str]) -> str | None:
        return next((name for name in ("bbox", "bounds") if name in names), None)

    def reads(names: list[str]) -> list[str]:
        return build_column_selection(names, include_cols, exclude_cols, None, bbox_name(names))

    with open_input(
        input_path,
        verbose=verbose,
        stream_output=should_stream_output(output_path),
        reads=None if where else reads,  # A filter can read any column.
    ) as (source, metadata, is_stream, con):
        # Get column names from query result (works with both table names and read_parquet)
        # One relation: its reader has already de-duplicated the names.
        described = describe_query(con, f"SELECT * FROM {source}")
        all_columns = [name for name, _ in described]

        # Find geometry column
        geom_col = primary_geometry_column(described, geo=sanitized_carried_geo(metadata))

        # Another geometry's box would drop rows that match.
        described_table = query_schema(con, f"SELECT * FROM {source}").empty_table()
        described_table = described_table.replace_schema_metadata(metadata)
        bbox_col = _table_bbox_column(described_table, geom_col) if geom_col else None
        bbox_info = {"has_bbox_column": bbox_col is not None, "bbox_column_name": bbox_col}

        # Build column selection
        selected_columns = build_column_selection(
            all_columns, include_cols, exclude_cols, geom_col, bbox_col
        )
        selected_columns, custom_metadata = _leave_out_orphaned_bbox(
            described, selected_columns, include_cols, sanitized_carried_geo(metadata)
        )

        # Build spatial filter
        spatial_filter = build_spatial_filter(
            bbox_tuple,
            geometry_wkt,
            bbox_info,
            geom_col,
            lambda: geometry_value_sql(con, source, geom_col),
        )

        # Build query
        query = _build_query_for_source(source, selected_columns, spatial_filter, where, limit)

        # Repair invalid geometry before streaming the write.
        query, geometry_repaired = _repair_geometry_in_query(
            con,
            query,
            geom_col,
            repair_geometry,
            # open_input carries the resolved field model in metadata before
            # DuckDB registration. It is also the only witness on later hops.
            nonplanar_edges=declared_nonplanar_edges(None, metadata).get(geom_col),
        )

        if verbose:
            debug(f"Streaming extraction query: {query}")

        # A file output recomputes only the primary's stats, so strip that outright. Any other stale
        # column keeps an empty `geometry_types`: a missing REQUIRED key makes the file unreadable.
        stale_columns = _stale_stat_columns(
            input_path, spatial_filter, where, limit, geom_col, geometry_repaired
        )
        if should_stream_output(output_path) and stale_columns:
            # The stdout stream recomputes EVERY column from the rows it writes, so strip them
            # all and get exact stats at no cost.
            stale_columns = None
        if stale_columns is None or stale_columns:
            metadata = strip_derived_stats(
                metadata, columns=stale_columns, recomputed_columns={geom_col}
            )
        if geometry_repaired:
            # ST_MakeValid can rewind rings, so a carried orientation declaration is dropped.
            metadata = strip_orientation(metadata, geom_col)

        # Write output
        write_output(
            con,
            query,
            output_path,
            original_metadata=metadata,
            custom_metadata=custom_metadata,
            geometry_column=geom_col,
            verbose=verbose,
            **write.funnel_kwargs(),
        )

        if not should_stream_output(output_path):
            success(f"Extracted data to {output_path}")


def _extract_connection(input_parquet: str):
    """The connection an extraction reads ``input_parquet`` with (S3 auto-detected)."""
    if needs_httpfs(input_parquet):
        return get_duckdb_connection_for_s3(input_parquet, load_spatial=True)
    return get_duckdb_connection(load_spatial=True, load_httpfs=False)


def _print_dry_run_output(
    input_parquet: str,
    output_parquet: str,
    geometry_col: str,
    bbox_col: str | None,
    selected_columns: list[str],
    bbox: str | None,
    geometry: str | None,
    where: str | None,
    limit: int | None,
    query: str,
    compression: str,
    compression_level: int | None,
    row_group_rows: int | None = None,
    row_group_size_mb: float | None = None,
) -> None:
    """Print dry run output."""
    warn("\n=== DRY RUN MODE - SQL Commands that would be executed ===\n")
    display_input = display_path(input_parquet)
    display_output = display_path(output_parquet)
    info(f"-- Input: {display_input}")
    info(f"-- Output: {display_output}")
    info(f"-- Geometry column: {geometry_col}")
    if bbox_col:
        info(f"-- Bbox column: {bbox_col}")
    info(f"-- Selected columns: {len(selected_columns)}")
    if bbox:
        info(f"-- Bbox filter: {bbox}")
    if geometry:
        info("-- Geometry filter: (provided)")
    if where:
        info(f"-- WHERE clause: {where}")
    if limit:
        info(f"-- Limit: {limit}")
    progress("")

    from geoparquet_io.core.compression import print_copy_dry_run

    # The count the funnel will resolve, measured the same way for an MB target,
    # so the printed COPY writes what gpio writes.
    with _extract_connection(input_parquet) as con:
        rows = resolve_row_group_rows_for_query(con, query, row_group_rows, row_group_size_mb)
    info("-- Main query:")
    print_copy_dry_run(query, output_parquet, compression, compression_level, rows)


def _advise_spatial_stats_on_merge(
    input_parquet: str,
    selected_columns: list[str],
    bbox_col: str | None,
    geoparquet_version: str | None,
    geometry_col: str | None = None,
) -> None:
    """Tell a merge that will not prune that ``--geoparquet-version 2.0`` would.

    Advice only, never a default: older readers cannot open 2.0. A bbox covering prunes too.
    """
    if is_remote_url(input_parquet) or not is_partition_path(input_parquet):
        return
    # Without a geometry column in the output there are no spatial statistics to collect,
    # so 2.0 would not help.
    if not geometry_col or geometry_col not in selected_columns:
        return
    if bbox_col and bbox_col in selected_columns:
        return

    effective_version = resolve_output_geoparquet_version(
        geoparquet_version, input_file=input_parquet
    )
    if should_skip_bbox(effective_version):
        return

    inputs = get_all_parquet_files(input_parquet)
    if len(inputs) < 2:
        return

    warn(
        f"Merging {len(inputs):,} files to GeoParquet {effective_version} with no bbox covering "
        "column: the merged file carries no per-row-group spatial statistics, so a later --bbox "
        "read has to scan every row group. Consider --geoparquet-version 2.0 to enable native "
        "geo_bbox row group statistics."
    )


def _execute_extraction(
    input_parquet: str,
    output_parquet: str,
    query: str,
    spatial_filter: str | None,
    where: str | None,
    limit: int | None,
    skip_count: bool,
    selected_columns: list[str],
    verbose: bool,
    show_sql: bool,
    write: WriteOptions,
    write_strategy: str = "duckdb-kv",
    geometry_col: str | None = None,
    repair_geometry: bool = True,
    custom_metadata: dict | None = None,
) -> None:
    """Execute the extraction query and write output."""
    if verbose:
        debug(f"Input: {input_parquet}")
        debug(f"Output: {output_parquet}")
        debug(f"Selecting {len(selected_columns)} columns: {', '.join(selected_columns)}")
        if spatial_filter:
            debug("Applying spatial filter")
        if where:
            debug(f"Applying WHERE clause: {where}")
        if limit:
            debug(f"Limiting to {limit:,} rows")

    # Use auto-detecting S3 connection for S3 paths
    con = _extract_connection(input_parquet)

    try:
        # Get total row count from input file metadata (fast - reads footer only)
        # DuckDB handles glob patterns natively
        input_total_rows = None
        if not skip_count:
            try:
                input_total_rows = get_parquet_row_count(input_parquet)
            except Exception:
                pass  # Total count is optional

        progress("Extracting rows...")

        # Get metadata from input for preservation
        # DuckDB handles glob patterns natively
        metadata = None
        try:
            metadata, _ = get_parquet_metadata(input_parquet, verbose=False)
        except Exception as e:
            # Preservation is best-effort (a corrupt footer raises many exception types), but
            # never drop the metadata silently.
            warn(f"Could not read input metadata for preservation; skipping: {e}")

        # The funnel drops the whole block with its primary, and the kept geometry's covering too.
        # With no geometry left it has to see the block, to say that the output is plain Parquet.
        carried = _carry_metadata_to_columns(metadata, selected_columns) if metadata else None
        if sanitized_carried_geo(carried):
            metadata = carried

        # Repair must run before the staleness decision, which depends on its outcome.
        geometry_repaired = False
        if geometry_col:
            query, geometry_repaired = _repair_geometry_in_query(
                con,
                query,
                geometry_col,
                repair_geometry,
                nonplanar_edges=declared_nonplanar_edges(input_parquet, metadata).get(geometry_col),
            )

        stale_columns = _stale_stat_columns(
            input_parquet, spatial_filter, where, limit, geometry_col, geometry_repaired
        )
        if geometry_repaired:
            # ST_MakeValid can rewind rings, so a carried orientation declaration is dropped.
            metadata = strip_orientation(metadata, geometry_col)

        # Write output
        write_parquet_with_metadata(
            con,
            query,
            output_parquet,
            original_metadata=metadata,
            custom_metadata=custom_metadata,
            verbose=verbose,
            show_sql=show_sql,
            write_strategy=write_strategy,
            input_file=input_parquet,
            invalidate_derived_stats=stale_columns is None or bool(stale_columns),
            invalidate_derived_stats_columns=stale_columns,
            **write.funnel_kwargs(),
        )

        # Get extracted row count from output file metadata (fast - reads footer only)
        extracted_count = get_parquet_row_count(output_parquet)

        if input_total_rows is not None:
            success(
                f"Extracted {extracted_count:,} rows (out of {input_total_rows:,} total) to {output_parquet}"
            )
        else:
            success(f"Extracted {extracted_count:,} rows to {output_parquet}")

    finally:
        con.close()


def extract(
    input_parquet: str,
    output_parquet: str | None = None,
    include_cols: str | None = None,
    exclude_cols: str | None = None,
    bbox: str | None = None,
    geometry: str | None = None,
    where: str | None = None,
    limit: int | None = None,
    skip_count: bool = False,
    use_first_geometry: bool = False,
    dry_run: bool = False,
    show_sql: bool = False,
    verbose: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    profile: str | None = None,
    geoparquet_version: str | None = None,
    allow_schema_diff: bool = False,
    overwrite: bool = False,
    hive_input: bool = False,
    write_strategy: str = "duckdb-kv",
    memory_limit: str | None = None,
    repair_geometry: bool = True,
) -> None:
    """Extract columns and rows from GeoParquet files, a glob, or an Arrow IPC stream (``"-"``).

    S3 access mode (anonymous or authenticated) is auto-detected per bucket.
    """
    _extract_impl(
        input_parquet,
        output_parquet,
        include_cols,
        exclude_cols,
        bbox,
        geometry,
        where,
        limit,
        skip_count,
        use_first_geometry,
        dry_run,
        show_sql,
        verbose,
        compression,
        compression_level,
        row_group_size_mb,
        row_group_rows,
        profile,
        geoparquet_version,
        allow_schema_diff,
        overwrite,
        hive_input,
        write_strategy,
        memory_limit,
        repair_geometry,
    )


def _validate_column_overlap(
    include_list: list[str] | None,
    exclude_list: list[str] | None,
    geometry_col: str | None,
    bbox_col: str | None,
    param_name: str = "include_cols/exclude_cols",
) -> None:
    """Validate that only special columns appear in both include and exclude lists.

    ``param_name`` names the pair in the error message, as the caller spells it.
    """
    if not (include_list and exclude_list):
        return

    special_cols = {geometry_col, bbox_col} - {None}

    overlap = set(include_list) & set(exclude_list)
    non_special_overlap = overlap - special_cols
    if non_special_overlap:
        raise InvalidParameterError(
            param_name,
            f"Columns cannot be in both: {', '.join(sorted(non_special_overlap))}. "
            f"Only geometry ({geometry_col}) and bbox ({bbox_col}) columns can appear in both.",
        )


def _extract_impl(
    input_parquet: str,
    output_parquet: str | None,
    include_cols: str | None,
    exclude_cols: str | None,
    bbox: str | None,
    geometry: str | None,
    where: str | None,
    limit: int | None,
    skip_count: bool,
    use_first_geometry: bool,
    dry_run: bool,
    show_sql: bool,
    verbose: bool,
    compression: str,
    compression_level: int | None,
    row_group_size_mb: float | None,
    row_group_rows: int | None,
    profile: str | None,
    geoparquet_version: str | None,
    allow_schema_diff: bool = False,
    overwrite: bool = False,
    hive_input: bool = False,
    write_strategy: str = "duckdb-kv",
    memory_limit: str | None = None,
    repair_geometry: bool = True,
) -> None:
    """Internal implementation of extract with auto-detecting S3 access."""
    include_list = split_column_list(include_cols, "--include-cols")
    exclude_list = split_column_list(exclude_cols, "--exclude-cols")
    is_streaming = is_stdin(input_parquet) or should_stream_output(output_parquet)

    if output_parquet and not is_streaming and not dry_run:
        handle_output_overwrite(output_parquet, overwrite, input_parquet)

    write = WriteOptions.pick(locals())
    if is_streaming and not dry_run:
        bbox_tuple = bbox_parse.parse_bbox(bbox) if bbox else None
        geometry_wkt = parse_geometry_input(geometry, use_first_geometry) if geometry else None
        if where:
            validate_where_clause(where)
        return _extract_streaming(
            input_parquet,
            output_parquet,
            include_list,
            exclude_list,
            bbox_tuple,
            geometry_wkt,
            where,
            limit,
            verbose,
            write,
            repair_geometry=repair_geometry,
        )

    # Every read below uses the first file's footer, so an empty dataset must be named here.
    require_parquet_files(input_parquet)
    all_columns = get_schema_columns(input_parquet)
    # Even two twins the output leaves out: DuckDB has renamed one, so the options name another.
    first_file = get_first_parquet_file(input_parquet) or input_parquet
    refuse_case_twins(get_column_names(first_file), input_parquet)
    geometry_col = primary_geometry_column(input_parquet, verbose=verbose)
    bbox_info = check_bbox_structure(input_parquet, verbose=False)
    bbox_col = bbox_info.get("bbox_column_name")

    _validate_column_overlap(include_list, exclude_list, geometry_col, bbox_col)
    if where:
        validate_where_clause(where)

    selected_columns = build_column_selection(
        all_columns,
        include_list,
        exclude_list,
        geometry_col,
        bbox_col,
        include_option="--include-cols",
        exclude_option="--exclude-cols",
    )
    custom_metadata = None
    if len(selected_columns) < len(all_columns):  # the check reads the footer again
        selected_columns, custom_metadata = _leave_out_orphaned_bbox(
            input_parquet, selected_columns, include_list
        )
    # A filter can read any column.
    resolve_rewrite_url(input_parquet, reads=None if where else selected_columns)
    bbox_tuple = bbox_parse.parse_bbox(bbox) if bbox else None
    if bbox_tuple and not dry_run:
        _warn_if_crs_mismatch(bbox_tuple, input_parquet, geometry_col)

    geometry_wkt = parse_geometry_input(geometry, use_first_geometry) if geometry else None
    spatial_filter = build_spatial_filter(
        bbox_tuple,
        geometry_wkt,
        bbox_info,
        geometry_col,
        lambda: file_geometry_value_sql(first_file, geometry_col),
    )

    query = build_extract_query(
        input_parquet,
        selected_columns,
        spatial_filter,
        where,
        limit,
        allow_schema_diff=allow_schema_diff,
        hive_input=hive_input,
    )
    if dry_run:
        _print_dry_run_output(
            input_parquet,
            output_parquet,
            geometry_col,
            bbox_col,
            selected_columns,
            bbox,
            geometry,
            where,
            limit,
            query,
            compression,
            compression_level,
            row_group_rows,
            row_group_size_mb,
        )
    else:
        _advise_spatial_stats_on_merge(
            input_parquet, selected_columns, bbox_col, geoparquet_version, geometry_col
        )
        _execute_extraction(
            input_parquet,
            output_parquet,
            query,
            spatial_filter,
            where,
            limit,
            skip_count,
            selected_columns,
            verbose,
            show_sql,
            write,
            write_strategy,
            geometry_col=geometry_col,
            repair_geometry=repair_geometry,
            custom_metadata=custom_metadata,
        )
