"""Writers for converting GeoParquet to other formats, as local files only."""

import json
from collections.abc import Sequence
from pathlib import Path
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.bbox_parse import parse_bbox
from geoparquet_io.core.column_selection import unique_name
from geoparquet_io.core.crs_utils import (
    _extract_crs_identifier,
    crs_of,
    is_default_crs,
)
from geoparquet_io.core.duckdb_metadata import resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    fetch_one,
    get_duckdb_connection,
    quote_identifier,
    sql_literal,
    sql_path,
    uses_aws_profile,
    validate_where_clause,
)
from geoparquet_io.core.exceptions import (
    FileNotFoundGeoParquetError,
    GeoParquetError,
    InvalidParameterError,
    ValidationError,
)
from geoparquet_io.core.file_utils import (
    atomic_write,
    handle_output_overwrite,
    output_exists_error,
    resolve_file_url,
    validate_output_path,
)
from geoparquet_io.core.geometry_detection import (
    GeometryRead,
    geometry_value_sql,
    primary_geometry_column,
    require_geometry_column,
    resolve_geometry_read,
)
from geoparquet_io.core.geometry_repair import require_planar_export_file
from geoparquet_io.core.logging_config import configure_verbose, debug, progress, success, warn
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.remote import (
    is_remote_url,
    needs_httpfs,
    open_url,
    validate_profile_for_urls,
)
from geoparquet_io.core.sizing import format_size
from geoparquet_io.core.streaming import is_stdin

# Error message templates for consistency
ERROR_REMOTE_OUTPUT = "{format} output path must be local. Use upload() for cloud destinations."
ERROR_CONVERSION_FAILED = "Failed to create {format}: {error}"
ERROR_NATIVE_GEOMETRY = (
    "Geometry column '{column}' uses a GeoArrow-native (nested) encoding, which the "
    "GDAL writers cannot read. Re-encode it as WKB first."
)
# Only `convert geojson` reads an Arrow IPC stream on stdin; the GDAL and CSV writers cannot.
# Suggest `gpio extract -`, which can: `convert geoparquet` takes `-` as an output only.
ERROR_STDIN_UNSUPPORTED = (
    "reading stdin ('-') is not supported for {format} output.\n"
    "Materialize the stream first:\n"
    "  gpio extract - tmp.parquet && gpio convert {command} tmp.parquet {output}"
)


def _reject_stdin_input(input_path: str, description: str, command: str, output: str) -> None:
    """Fail early and legibly when a non-streaming writer is handed ``-``."""

    if is_stdin(input_path):
        raise GeoParquetError(
            ERROR_STDIN_UNSUPPORTED.format(format=description, command=command, output=output)
        )


#: Every file a Shapefile can own beside its ``.shp``.
SHAPEFILE_SIDECARS = (".shx", ".dbf", ".prj", ".cpg", ".sbn", ".sbx", ".qix", ".fix", ".shp.xml")


def shapefile_members(shapefile_path: str | Path) -> list[Path]:
    """The files on disk that belong to the Shapefile at ``shapefile_path``.
    Matched on the end of the name, because ``.shp.xml`` has suffix ``.xml``.
    """
    shp = Path(shapefile_path)
    names = {f"{shp.stem}{ext}".lower() for ext in (".shp", *SHAPEFILE_SIDECARS)}
    return sorted(f for f in shp.parent.iterdir() if f.name.lower() in names)


# Format configuration for GDAL-based writers
GDAL_FORMATS: dict[str, dict[str, object]] = {
    "geopackage": {
        "cli_command": "geopackage",
        "driver": "GPKG",
        "description": "GeoPackage",
        "layer_option": "LAYER_NAME",
        "sidecar_suffixes": None,
        "extension": ".gpkg",
    },
    "flatgeobuf": {
        "cli_command": "flatgeobuf",
        "driver": "FlatGeobuf",
        "description": "FlatGeobuf",
        "layer_option": "LAYER_NAME",
        "sidecar_suffixes": None,
        "extension": ".fgb",
    },
    "shapefile": {
        "cli_command": "shapefile",
        "driver": "ESRI Shapefile",
        "description": "Shapefile",
        "layer_option": None,
        "sidecar_suffixes": SHAPEFILE_SIDECARS,
        "extension": ".shp",
        "encoding_option": "ENCODING",
    },
}

#: Output format by file extension, read by both ``gpio convert`` and ``Table.write``.
EXTENSION_TO_FORMAT: dict[str, str] = {
    ".parquet": "geoparquet",
    **{str(config["extension"]): name for name, config in GDAL_FORMATS.items()},
    ".csv": "csv",
    ".geojson": "geojson",
    ".json": "geojson",
}


def default_output_name(input_path: str, format_name: str) -> str:
    """``<input stem><format extension>`` in the working directory."""
    extension = next(ext for ext, name in EXTENSION_TO_FORMAT.items() if name == format_name)
    return Path(input_path).stem + extension


def _get_srs_parameter(input_path: str, verbose: bool = False) -> str | None:
    """Return the EPSG code, or else PROJJSON, for DuckDB's GDAL SRS parameter.
    The default CRS returns "EPSG:4326", because GDAL formats have no implicit CRS.
    """

    crs = crs_of(input_path, verbose)

    # GDAL formats have no implicit default, so name the CRS or no .prj is written.
    if is_default_crs(crs):
        return "EPSG:4326"

    # Try EPSG code first (preferred format)
    epsg_info = _extract_crs_identifier(crs)
    if epsg_info:
        authority, code = epsg_info
        # Sanitize: authority should be alphanumeric, code should be int
        if authority.isalnum() and isinstance(code, int):
            return f"{authority}:{code}"  # e.g., "EPSG:5070"

    # Fallback to PROJJSON - serialize and it will be escaped later
    return json.dumps(crs)


#: Filtered GeoPackage staging preserves GDAL batch sizes and SQLite header bytes.
_STAGED_TABLE = "__gpio_convert_staged"

#: Single geometry type -> the multi type of its family.
_MULTI_TYPES = {"Point": "MultiPoint", "LineString": "MultiLineString", "Polygon": "MultiPolygon"}


def _build_convert_filter(
    input_path: str,
    geometry_col: str | None,
    bbox: str | Sequence[float] | None,
    geometry: str | None,
    where: str | None,
    use_first_geometry: bool = False,
    *,
    con,
) -> str | None:
    """Compose the SQL filter for a filtered conversion, or ``None`` when no filter was asked for.
    A bbox prunes on the file's bbox covering column when it has one, else ``ST_Intersects``.
    """
    if bbox is None and geometry is None and where is None:
        return None
    from geoparquet_io.core.bbox_structure import check_bbox_structure
    from geoparquet_io.core.extract import (
        _warn_if_crs_mismatch,
        build_spatial_filter,
        parse_geometry_input,
    )

    if where:
        validate_where_clause(where)
    bbox_tuple = parse_bbox(bbox) if bbox is not None else None
    geometry_wkt = parse_geometry_input(geometry, use_first_geometry) if geometry else None
    spatial_filter = None
    if bbox_tuple or geometry_wkt:
        if not geometry_col:
            raise InvalidParameterError(
                "bbox" if bbox_tuple else "geometry",
                "spatial filtering requires a geometry column, and none was found",
            )
        bbox_info: dict = (
            dict(check_bbox_structure(input_path, verbose=False)) if bbox_tuple else {}
        )
        if bbox_tuple:
            _warn_if_crs_mismatch(bbox_tuple, input_path, geometry_col)
        spatial_filter = build_spatial_filter(
            bbox_tuple,
            geometry_wkt,
            bbox_info,
            geometry_col,
            lambda: geometry_value_sql(con, f"read_parquet({sql_path(input_path)})", geometry_col),
        )
    conditions = [f"({condition})" for condition in (spatial_filter, where) if condition]
    return " AND ".join(conditions) if conditions else None


def _should_promote_to_multi(input_path: str, geometry_col: str) -> bool:
    """True when the geo metadata declares mixed single and multi types of one family.
    A GDAL layer holds one geometry type, so these are promoted with ``ST_Multi``.
    """
    from geoparquet_io.core.geo_metadata import sanitized_carried_geo_of_file, split_zm_suffix

    geo = sanitized_carried_geo_of_file(input_path)
    columns = geo.get("columns") or {}
    info = columns.get(geometry_col) or {}
    types = info.get("geometry_types") or []
    names = {split_zm_suffix(t)[0] for t in types if isinstance(t, str)}
    return len(names) > 1 and len({_MULTI_TYPES.get(name, name) for name in names}) == 1


def _attribute_expr(field: pa.Field) -> str:
    """A column's select expression: nested STRUCT, LIST and MAP values as JSON text.
    GDAL layers and CSV cells cannot hold nested types.
    """
    ident = quote_identifier(field.name)
    if (
        pa.types.is_struct(field.type)
        or pa.types.is_list(field.type)
        or pa.types.is_map(field.type)
    ):
        return f"to_json({ident}) AS {ident}"
    return ident


def _gdal_select_exprs(
    schema: pa.Schema,
    geometry_col: str | None,
    input_path: str,
    read: GeometryRead | None = None,
) -> list[str]:
    """Column expressions for a GDAL layer, with nested attributes as JSON.
    Geometry must be decoded: GDAL sees a WKB BLOB as a layer with no geometry.
    """
    promote = geometry_col is not None and _should_promote_to_multi(input_path, geometry_col)
    exprs = []
    for field in schema:
        if field.name != geometry_col or read is None:
            exprs.append(_attribute_expr(field))
            continue
        if read.kind == "geoarrow":
            raise GeoParquetError(ERROR_NATIVE_GEOMETRY.format(column=field.name))
        if not read.readable:
            raise GeoParquetError(read.problem or ERROR_NATIVE_GEOMETRY.format(column=field.name))
        ident = quote_identifier(field.name)
        value = f"ST_Multi({read.expr})" if promote else read.expr
        exprs.append(f"{value} AS {ident}")
    return exprs


#: GDAL takes an Arrow column of exactly this name for the feature ID, never for an attribute.
_ARROW_FID = "OGC_FID"


def _gpkg_collision_options(column_names: list[str], geometry_col: str | None) -> list[str]:
    """``FID=``/``GEOMETRY_NAME=`` options, emitted only when a source column is named fid or geom.
    On a collision GDAL refuses the write or silently drops the attribute.
    """
    attributes = [name for name in column_names if name != geometry_col]
    options = []
    fid = unique_name("fid", attributes)
    if fid != "fid":
        options.append(f"FID={fid}")
    geometry_name = unique_name("geom", [*attributes, fid])
    if geometry_name != "geom":
        options.append(f"GEOMETRY_NAME={geometry_name}")
    return options


def _drop_gpkg_geometry_column(path: str) -> None:
    """Turn the one layer of a geometry-less GeoPackage into an attribute table.
    DuckDB's GDAL writer always adds a geometry column, even when the source has none.
    """
    import sqlite3
    from contextlib import closing

    with closing(sqlite3.connect(path)) as gpkg:
        row = fetch_one(gpkg.execute("SELECT table_name, column_name FROM gpkg_geometry_columns"))
        if row is None:
            return
        table, column = (str(part) for part in row)
        with gpkg:
            gpkg.execute("DELETE FROM gpkg_geometry_columns WHERE table_name = ?", [table])
            gpkg.execute(
                "UPDATE gpkg_contents SET data_type = 'attributes' WHERE table_name = ?", [table]
            )
            # DROP COLUMN needs SQLite 3.35.
            gpkg.execute(
                f"ALTER TABLE {quote_identifier(table)} DROP COLUMN {quote_identifier(column)}"
            )


@uses_aws_profile
def write_gdal_format(
    input_path: str,
    output_path: str,
    format_name: str,
    overwrite: bool = False,
    layer_name: str | None = None,
    encoding: str = "UTF-8",
    verbose: bool = False,
    profile: str | None = None,
    bbox: str | Sequence[float] | None = None,
    geometry: str | None = None,
    where: str | None = None,
    use_first_geometry: bool = False,
) -> str:
    """Write a local GeoPackage, FlatGeobuf or Shapefile via DuckDB's GDAL driver.
    Raises GeoParquetError on failure. ``layer_name`` None names a GeoPackage layer after the file.
    """
    configure_verbose(verbose)

    # Get format configuration
    if format_name not in GDAL_FORMATS:
        raise InvalidParameterError(
            "format_name",
            f"Unsupported GDAL format: {format_name}. Supported: {', '.join(GDAL_FORMATS.keys())}",
        )

    config = GDAL_FORMATS[format_name]

    # str(): GDAL_FORMATS mixes str/tuple/None values, typed `object`.
    _reject_stdin_input(
        input_path,
        str(config["description"]),
        str(config["cli_command"]),
        f"out{config['extension']}",
    )

    # Validate inputs
    if is_remote_url(output_path):
        raise InvalidParameterError(
            "output_path", ERROR_REMOTE_OUTPUT.format(format=config["description"])
        )

    validate_profile_for_urls(profile, input_path)

    # These formats cannot say that a segment is a geodesic, so the same coordinates would mean
    # a different shape. Refuse non-planar edges before anything is written.
    require_planar_export_file(input_path, target=str(config["description"]), profile=profile)

    handle_output_overwrite(output_path, overwrite)

    validate_output_path(output_path, verbose)
    progress(f"Converting to {config['description']}: {output_path}")

    # Get DuckDB connection
    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_path))

    try:
        # Raw (validated) URL for direct reads; SQL-escaped only where interpolated.
        input_url = resolve_rewrite_url(input_path, verbose)

        # Extract CRS for SRS parameter
        srs_param = _get_srs_parameter(input_path, verbose)
        if srs_param:
            srs_clause = f", SRS {sql_literal(srs_param)}"
            debug(f"Setting SRS: {srs_param}")
        else:
            srs_clause = ""
            debug("No CRS metadata found or using default CRS")

        # GDAL formats don't support complex types (STRUCT, LIST, MAP), so select only compatible columns
        # Read schema to filter out incompatible columns (local or remote)
        with open_url(input_url) as f:
            pf = pq.ParquetFile(f)
            schema = pf.schema_arrow

        # Check for geometry column using GeoParquet metadata first, then name-based fallback
        geometry_col = primary_geometry_column(input_url, verbose=verbose)
        has_geometry = geometry_col is not None

        # FlatGeobuf requires geometry - fail early with a clear message
        if not has_geometry and format_name == "flatgeobuf":
            raise GeoParquetError(
                "FlatGeobuf requires geometry data but no geometry column was found. "
                "FlatGeobuf is a geospatial format that cannot store non-spatial data. "
                "Use 'gpio convert csv' for non-spatial data."
            )

        # Shapefile and GeoPackage can work without geometry, but warn the user
        if not has_geometry:
            warn(
                f"No geometry column found. The output {config['description']} will contain "
                f"attribute data only (no spatial features)."
            )

        # Build layer creation options, as RAW strings: the one escape happens
        # at the join below, so a future part cannot be appended unescaped.
        lco_parts = []
        if config.get("encoding_option"):
            lco_parts.append(f"{config['encoding_option']}={encoding}")
        if format_name == "geopackage":
            lco_parts.extend(
                _gpkg_collision_options([field.name for field in schema], geometry_col)
            )
            if not has_geometry:
                # The placeholder geometry column is dropped below; writing it
                # without a spatial index lets it drop cleanly.
                lco_parts.append("SPATIAL_INDEX=NO")

        # The list form: DuckDB hands a bare string to GDAL as ONE key=value
        # pair, so space-separating several options silently corrupts them all.
        lco_options = ", ".join(sql_literal(part) for part in lco_parts)
        lco_clause = f", LAYER_CREATION_OPTIONS ({lco_options})" if lco_parts else ""
        # The layer name must be a COPY option of DuckDB's GDAL writer: GDAL ignores it as a layer
        # creation option. Pass it always, because the staged temp name would otherwise be used.
        if config.get("layer_option"):
            layer = layer_name if layer_name is not None else Path(output_path).stem
            lco_clause = f", {config['layer_option']} {sql_literal(layer)}{lco_clause}"

        geometry_read = (
            resolve_geometry_read(con, input_url, geometry_col) if geometry_col else None
        )
        compatible_cols = _gdal_select_exprs(schema, geometry_col, input_path, geometry_read)

        where_filter = _build_convert_filter(
            input_path, geometry_col, bbox, geometry, where, use_first_geometry, con=con
        )

        # Note: DuckDB's COPY statement doesn't support parameterized paths,
        # so sql_path() supplies the quoted, escaped literal.
        source_query = (
            f"SELECT {', '.join(compatible_cols)} FROM read_parquet({sql_path(input_url)})"
        )
        if where_filter:
            source_query += f" WHERE {where_filter}"
        if (
            format_name == "geopackage"
            and _ARROW_FID in schema.names
            and geometry_col != _ARROW_FID
        ):
            # Not the FID= option: a feature ID must be a unique integer, and this may be neither.
            others = [name for name in schema.names if name != _ARROW_FID]
            renamed = quote_identifier(unique_name(_ARROW_FID.lower(), others))
            source_query = f"SELECT * RENAME ({quote_identifier(_ARROW_FID)} AS {renamed}) FROM ({source_query})"

        def copy_query(target: str) -> str:
            return f"""
            COPY ({source_query})
            TO {sql_path(target)}
            WITH (FORMAT GDAL, DRIVER '{config["driver"]}'{lco_clause}{srs_clause})
        """

        # The export commands have no `--write-memory`, so this is the ceiling-based default.
        debug(f"Export query: {copy_query(output_path)}")
        with scoped_write_memory_limit(con, None, verbose):
            with atomic_write(
                output_path,
                suffix=str(config["extension"]),
                sidecar_suffixes=cast("tuple[str, ...] | None", config["sidecar_suffixes"]),
            ) as target:
                query = copy_query(target)
                con.execute(query)
                if format_name == "geopackage" and not has_geometry:
                    _drop_gpkg_geometry_column(target)

        success(f"Created {config['description']}: {output_path}")
        return output_path

    except (InvalidParameterError, ValidationError):
        # Parameter problems (a reversed bbox, a multi-statement --where) are
        # the caller's to read as such, not a conversion failure.
        raise
    except Exception as e:
        error_msg = str(e)
        # A writer's own "already exists" is the owner's refusal only when the
        # switch was not given; with it, the write failed for another reason.
        if not overwrite and "already exists" in error_msg.lower():
            raise output_exists_error(output_path) from e
        raise GeoParquetError(
            ERROR_CONVERSION_FAILED.format(format=config["description"], error=error_msg)
        ) from e
    finally:
        con.close()


@uses_aws_profile
def write_csv(
    input_path: str,
    output_path: str,
    include_wkt: bool = True,
    include_bbox: bool = True,
    overwrite: bool = False,
    verbose: bool = False,
    profile: str | None = None,
    bbox: str | Sequence[float] | None = None,
    geometry: str | None = None,
    where: str | None = None,
    use_first_geometry: bool = False,
) -> str:
    """Convert GeoParquet to a local CSV, with geometry as WKT and nested types as JSON.
    Raises GeoParquetError if conversion fails.
    """

    configure_verbose(verbose)

    _reject_stdin_input(input_path, "CSV", "csv", "out.csv")

    if is_remote_url(output_path):
        raise InvalidParameterError("output_path", ERROR_REMOTE_OUTPUT.format(format="CSV"))

    validate_profile_for_urls(profile, input_path)

    # WKT cannot express edge interpolation, so a non-planar column is refused here.
    # `--no-wkt` exports no coordinates, so it has nothing to lose.
    if include_wkt:
        require_planar_export_file(input_path, target="CSV", profile=profile)

    handle_output_overwrite(output_path, overwrite)

    validate_output_path(output_path, verbose)

    progress(f"Converting to CSV: {output_path}")

    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_path))

    try:
        input_url = resolve_rewrite_url(input_path, verbose)

        # Read parquet to inspect schema (local or remote)
        with open_url(input_url) as f:
            pf = pq.ParquetFile(f)
            schema = pf.schema_arrow
            columns = [field.name for field in schema]

        # Find geometry column from GeoParquet metadata first, then name-based fallback
        geom_col = primary_geometry_column(input_url, verbose=verbose)

        if not geom_col:
            warn("No geometry column found. Converting as plain CSV without WKT.")

        # Build column list
        relation = f"read_parquet({sql_path(input_path)})"
        select_cols = []
        for col in columns:
            if geom_col and col == geom_col:
                if include_wkt:
                    select_cols.append(
                        f"ST_AsText({geometry_value_sql(con, relation, col)}) as wkt"
                    )
            elif col == "bbox":
                if include_bbox:
                    select_cols.append(f"to_json({quote_identifier(col)}) as bbox")
            else:
                select_cols.append(_attribute_expr(schema.field(col)))

        if not select_cols:
            raise GeoParquetError("No columns to export after filtering geometry.")

        where_filter = _build_convert_filter(
            input_path, geom_col, bbox, geometry, where, use_first_geometry, con=con
        )
        filter_clause = f"\n                WHERE {where_filter}" if where_filter else ""

        # Note: DuckDB's COPY statement doesn't support parameterized paths,
        # so sql_path() supplies the quoted, escaped literal.

        query = f"""
            COPY (
                SELECT {", ".join(select_cols)}
                FROM {relation}{filter_clause}
            )
            TO {sql_path(output_path)}
            WITH (HEADER TRUE, DELIMITER ',')
        """

        debug(f"Executing: {query}")
        with scoped_write_memory_limit(con, None, verbose):
            con.execute(query)

        success(f"Created CSV: {output_path}")
        return output_path

    except (InvalidParameterError, ValidationError):
        raise
    except Exception as e:
        raise GeoParquetError(ERROR_CONVERSION_FAILED.format(format="CSV", error=str(e))) from e
    finally:
        con.close()


@uses_aws_profile
def write_geojson(
    input_path: str,
    output_path: str,
    precision: int = 7,
    write_bbox: bool = False,
    id_field: str | None = None,
    description: str | None = None,
    pretty: bool = False,
    keep_crs: bool = False,
    overwrite: bool = False,
    verbose: bool = False,
    profile: str | None = None,
    repair_geometry: bool = True,
) -> str:
    """Convert GeoParquet, or an Arrow IPC stream when input is "-", to a local GeoJSON file.
    Reprojects to WGS84 unless keep_crs is True; raises GeoParquetError on failure.
    """

    from geoparquet_io.core.geojson_stream import convert_to_geojson

    configure_verbose(verbose)

    if is_remote_url(output_path):
        raise InvalidParameterError(
            "output_path", "GeoJSON output path must be local. Use upload() for cloud destinations."
        )

    handle_output_overwrite(output_path, overwrite)

    validate_profile_for_urls(profile, input_path)

    # "-" is an Arrow IPC stream on stdin, which can only be consumed once. Do not probe it: the
    # streaming converter reads it and raises its own geometry-column error.
    if not is_stdin(input_path):
        # Check if input has geometry column using GeoParquet metadata first
        input_url = resolve_file_url(input_path, verbose)
        # GeoJSON requires geometry data; without it, CSV is the export.
        require_geometry_column(
            primary_geometry_column(input_url, verbose=verbose),
            f"{input_path} (GeoJSON needs one; for data without geometry convert to CSV)",
        )

    progress(f"Converting to GeoJSON: {output_path}")

    try:
        convert_to_geojson(
            input_path=input_path,
            output_path=output_path,
            precision=precision,
            write_bbox=write_bbox,
            id_field=id_field,
            description=description,
            pretty=pretty,
            keep_crs=keep_crs,
            verbose=verbose,
            profile=profile,
            repair_geometry=repair_geometry,
        )

        success(f"Created GeoJSON: {output_path}")
        return output_path

    except Exception as e:
        raise GeoParquetError(f"Failed to create GeoJSON: {str(e)}") from e


# Convenience wrappers for specific formats
def write_geopackage(input_path: str, output_path: str, **kwargs) -> str:
    """Write GeoParquet to GeoPackage format."""
    return write_gdal_format(input_path, output_path, "geopackage", **kwargs)


def write_flatgeobuf(input_path: str, output_path: str, **kwargs) -> str:
    """Write GeoParquet to FlatGeobuf format."""
    return write_gdal_format(input_path, output_path, "flatgeobuf", **kwargs)


def write_shapefile(input_path: str, output_path: str, **kwargs) -> str:
    """Write GeoParquet to Shapefile format."""
    return write_gdal_format(input_path, output_path, "shapefile", **kwargs)


def create_shapefile_zip(shapefile_path: str | Path, verbose: bool = False) -> Path:
    """Create a .shp.zip archive with a shapefile and all its sidecar files.
    Raises if the shapefile or a required sidecar is missing.
    """
    import zipfile

    configure_verbose(verbose)
    shapefile_path = Path(shapefile_path)

    if not shapefile_path.exists():
        raise FileNotFoundGeoParquetError(str(shapefile_path))

    # Shapefile extensions: .shp (main), .shx (index), .dbf (attributes) are required
    # Optional: .prj (projection), .cpg (encoding), .sbn/.sbx (spatial index)
    stem = shapefile_path.stem
    parent = shapefile_path.parent

    sidecar_files = shapefile_members(shapefile_path)

    if not sidecar_files:
        raise FileNotFoundGeoParquetError(str(shapefile_path), "no shapefile components found")

    # Verify required files exist
    required_extensions = {".shp", ".shx", ".dbf"}
    found_extensions = {f.suffix.lower() for f in sidecar_files}
    missing = required_extensions - found_extensions

    if missing:
        raise FileNotFoundGeoParquetError(
            str(shapefile_path), f"missing required shapefile components: {', '.join(missing)}"
        )

    # Create zip file
    zip_path = parent / f"{stem}.shp.zip"

    if verbose:
        debug(f"Creating shapefile archive: {zip_path}")
        debug(f"Including {len(sidecar_files)} files: {[f.name for f in sidecar_files]}")

    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zipf:
        for sidecar in sidecar_files:
            zipf.write(sidecar, sidecar.name)
            if verbose:
                debug(f"  Added: {sidecar.name}")

    if verbose:
        zip_size = zip_path.stat().st_size
        success(f"Created shapefile archive: {zip_path} ({format_size(zip_size)})")

    return zip_path
