#!/usr/bin/env python3
"""Convert vector files and CSV to GeoParquet."""

import codecs
import gc
import os
import re
import time
from collections.abc import Collection
from contextlib import ExitStack, closing, nullcontext, suppress
from pathlib import Path

import duckdb

from geoparquet_io.core.bbox_structure import check_bbox_structure, resolve_bbox_name
from geoparquet_io.core.check_options import DEFAULT_SPEC_SAMPLE_ROWS
from geoparquet_io.core.column_selection import (
    find_column,
    fold,
    matching_columns,
    same_column,
    unique_name,
)
from geoparquet_io.core.common import should_skip_bbox
from geoparquet_io.core.crs_utils import (
    CRS_ABSENT,
    _format_crs_display,
    crs_equal,
    crs_of,
    detect_crs_from_spatial_file,
    horizontal_crs,
    is_default_crs,
    normalize_projjson_crs,
    note_default_crs_normalized,
    projjson_for_label,
    source_crs_is_unknown,
)
from geoparquet_io.core.duckdb_metadata import detect_native_geometry_columns, resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    _child_cursor,
    _geoarrow_coord_exprs,
    _get_query_columns,
    _install_and_load_extension,
    _is_shared_connection,
    as_wkb_sql,
    complete_without_fetch,
    describe_query,
    duckdb_type_is_geometry,
    duckdb_type_is_numeric,
    fetch_one,
    geom_from_wkb_sql,
    get_duckdb_connection,
    quote_identifier,
    sql_literal,
    sql_path,
    uses_aws_profile,
)
from geoparquet_io.core.exceptions import (
    FailureKind,
    GeometryError,
    GeoParquetError,
    InvalidParameterError,
    RemoteAccessError,
    ValidationError,
    classify_failure,
    not_parquet_file_error,
)
from geoparquet_io.core.file_utils import (
    atomic_write,
    is_partition_path,
    is_same_file_path,
    resolve_file_url,
    validate_output_path,
)
from geoparquet_io.core.geo_metadata import (
    KEEP_CRS,
    GeoBlockOptions,
    QuerySource,
    SchemaSource,
    bbox_struct_sql,
    bbox_xy,
    bounds_of,
    build_bbox_covering,
    compose_geo_block,
    sanitized_carried_geo_of_file,
    split_zm_suffix,
    with_geo_block,
)
from geoparquet_io.core.geojson_datetimes import DatetimeRead, plan_datetime_read
from geoparquet_io.core.geometry_detection import (
    BUILT_GEOMETRY_COLUMN,
    STANDARD_GEOMETRY_NAMES,
    GeometryRead,
    find_extended_wkb,
    primary_geometry_column,
    resolve_geometry_read,
)
from geoparquet_io.core.geometry_repair import (
    repair_arrow_table_geometry,
    repair_query_geometry,
)
from geoparquet_io.core.layers import require_layer
from geoparquet_io.core.logging_config import configure_verbose, debug, progress, success, warn
from geoparquet_io.core.memory_limits import _EAGER_BYTES_PER_THREAD, scoped_bounded_connection
from geoparquet_io.core.parquet_writer import resolve_output_geoparquet_version, version_to_describe
from geoparquet_io.core.partition.reader import require_single_file
from geoparquet_io.core.remote import (
    get_remote_error_hint,
    is_remote_url,
    needs_httpfs,
    show_remote_read_message,
    validate_profile_for_urls,
)
from geoparquet_io.core.sizing import BYTES_PER_MIB, format_size
from geoparquet_io.core.source_text import (
    SourceText,
    check_arrow_text,
    decoded_names,
    encoding_name,
    plan_source_text,
    text_error,
    text_safe_expr,
)
from geoparquet_io.core.write_funnels import (
    collect_nonplanar_edges,
    read_preserved_kv_metadata,
    write_parquet_with_metadata,
)


def _validate_layer_name(layer: str) -> str:
    """Validate a layer name and return it as a quoted, escaped SQL literal.

    Raises ValueError if it contains dangerous characters.
    """
    # Block obviously malicious patterns
    dangerous_patterns = ["--", ";", "/*", "*/", "\\"]
    for pattern in dangerous_patterns:
        if pattern in layer:
            raise ValueError(
                f"Invalid layer name '{layer}': contains unsafe character sequence '{pattern}'"
            )

    return sql_literal(layer)


_OPEN_OPTION_RE = re.compile(r"^[A-Z][A-Z0-9_]*=[A-Za-z0-9._:/ -]+$")


def _validate_open_option(option: str) -> str:
    """Accept one GDAL ``KEY=VALUE`` open option, refusing anything SQL could misread."""
    if not _OPEN_OPTION_RE.match(option):
        raise InvalidParameterError(
            "open_options", f"{option!r} is not a GDAL KEY=VALUE open option"
        )
    return option


def validate_source_encoding(encoding: str | None, *, is_parquet: bool) -> None:
    """Check a requested source text encoding; Parquet input takes none.

    Call before any work starts, or InvalidParameterError is re-wrapped as "Conversion failed".
    """
    if not encoding:
        return
    encoding_name(encoding)
    if is_parquet:
        raise InvalidParameterError(
            "encoding", "only applies to sources GDAL or the CSV reader decode, not Parquet"
        )


#: DuckDB's CSV reader names for encodings, keyed by the codec registry's canonical
#: name so ``ISO-8859-1``, ``latin1`` and ``latin-1`` all match.
_DUCKDB_CSV_ENCODINGS = {
    "iso8859-1": "latin-1",
    "utf-8": "utf-8",
    "utf-16": "utf-16",
    "cp1252": "cp1252",
}


#: What the CSV reader decodes without help. Anything else (CP1252, the CJK
#: code pages, ...) comes from DuckDB's ``encodings`` extension.
_DUCKDB_CSV_BUILTIN_ENCODINGS = frozenset({"utf-8", "utf-16", "latin-1"})


def _prepare_csv_encoding(con, encoding: str | None) -> None:
    """Load DuckDB's ``encodings`` extension when the CSV reader needs it.

    The reader knows only UTF-8, UTF-16 and Latin-1, and cannot autoload the rest offline.
    """
    reader_encoding = csv_encoding(encoding)
    if not reader_encoding or reader_encoding.lower() in _DUCKDB_CSV_BUILTIN_ENCODINGS:
        return
    try:
        _install_and_load_extension(con, "encodings")
    except Exception as e:
        raise InvalidParameterError(
            "encoding",
            f"{reader_encoding!r} needs DuckDB's 'encodings' extension, "
            f"which could not be loaded: {e}",
        ) from e


def csv_encoding(encoding: str | None) -> str | None:
    """The DuckDB CSV reader's name for a source text encoding, or None.

    An unknown name is passed through as typed, so DuckDB's error lists what it supports.
    """
    if not encoding:
        return None
    encoding = encoding_name(encoding)
    try:
        canonical = codecs.lookup(encoding).name
    except LookupError:
        return encoding
    return _DUCKDB_CSV_ENCODINGS.get(canonical, encoding)


def force_2d_expr(table_expr: str, geom_column: str) -> str:
    """Wrap a GEOMETRY-typed source so its geometry loses Z and M (``ST_Force2D``).

    Wrap the read expression itself, so bounds, bbox, ordering and the write all see 2D.
    """
    quoted = quote_identifier(geom_column)
    return f"(SELECT * REPLACE (ST_Force2D({quoted}) AS {quoted}) FROM {table_expr})"


def _parquet_geometry_expr(con, source: str, geom_column: str) -> tuple[str, bool]:
    """A GEOMETRY-typed expression for a Parquet geometry column, and whether it was native.

    DuckDB returns native ``GEOMETRY`` or a WKB ``BLOB``; ``ST_GeomFromWKB`` binds only the latter.
    """
    read = resolve_geometry_read(con, source, geom_column, relation=True)
    return read.shape_expr, read.native


def _flatten_geometry_metadata(column_meta: dict) -> dict:
    """The input's declared facts about a geometry column, corrected for 2D.

    Drops Z/M suffixes from ``geometry_types`` and the Z range from a six-element ``bbox``.
    """
    meta = dict(column_meta)
    types = meta.get("geometry_types")
    if isinstance(types, list):
        flat = [split_zm_suffix(t)[0] for t in types if isinstance(t, str)]
        meta["geometry_types"] = list(dict.fromkeys(flat))
    bbox = meta.get("bbox")
    if isinstance(bbox, list) and len(bbox) in (6, 8):
        meta["bbox"] = list(bbox_xy(bbox))
    return meta


def _force_2d_parquet_expr(con, input_file: str, geom_info: dict) -> str:
    """Read a Parquet source with Z/M dropped from *every* geometry column.

    Corrects secondaries' metadata in place on ``geom_info``. Native stays native, WKB stays WKB.
    """
    source = f"read_parquet({sql_path(input_file)})"
    replacements = []
    for column in [geom_info["primary"], *geom_info["secondary"]]:
        source_encoding = geom_info["metadata"].get(column, {}).get("encoding", "WKB")
        if source_encoding.lower() != "wkb":
            raise InvalidParameterError(
                "force_2d", f"Parquet geometry column {column!r} must be WKB to drop Z/M"
            )
        expr, native = _parquet_geometry_expr(con, source, column)
        flattened = f"ST_Force2D({expr})" if native else as_wkb_sql(f"ST_Force2D({expr})")
        replacements.append(f"{flattened} AS {quote_identifier(column)}")
    for column in geom_info["secondary"]:
        geom_info["metadata"][column] = _flatten_geometry_metadata(
            geom_info["metadata"].get(column, {})
        )
    return f"(SELECT * REPLACE ({', '.join(replacements)}) FROM {source})"


def _csv_wkt_geom_expr(wkt_col: str, geom_info: dict, *, try_parse: bool = False) -> str:
    """``ST_GeomFromText`` over a quoted WKT column, honouring ``force_2d``.

    ``ST_Force2D`` must stay outside ``TRY()``, so an unparsable row still yields NULL.
    """
    parsed = f"ST_GeomFromText({wkt_col})"
    if try_parse:
        parsed = f"TRY({parsed})"
    if geom_info.get("force_2d"):
        return f"ST_Force2D({parsed})"
    return parsed


#: The alias gpio gives an ST_Read that had to be renamed column by column.
_ALIASED_SOURCE = "gpio_source"

#: The FID column GDAL adds, per driver; ``ST_Read_Meta`` does not report it. Needed
#: only where a positional alias list must name every column.
_DRIVER_FID_COLUMNS = {"GPKG": "fid", "OpenFileGDB": "OBJECTID", "FileGDB": "OBJECTID"}
_DEFAULT_FID_COLUMN = "OGC_FID"


#: The column GDAL's ``ST_Read(..., keep_wkb := true)`` names its geometry when
#: the source names none: GDAL's fixed name, not one gpio chooses.
_ST_READ_WKB_COLUMN = "wkb_geometry"


def _build_st_read_expr(
    input_path: str,
    layer: str | None = None,
    keep_wkb: bool = False,
    open_options: list[str] | None = None,
    column_aliases: list[str] | None = None,
) -> str:
    """Build an ST_Read expression from a RAW ``input_path``, which is escaped here.

    ``layer`` must exist: see :func:`~geoparquet_io.core.layers.require_layer`.
    """
    # DuckDB uses := for named parameters
    params = ""
    if keep_wkb:
        params += ", keep_wkb := true"
    if layer:
        params += f", layer := {_validate_layer_name(layer)}"
    if open_options:
        joined = ", ".join(f"'{_validate_open_option(option)}'" for option in open_options)
        params += f", open_options := [{joined}]"
    expr = f"ST_Read({sql_path(input_path)}{params})"
    if column_aliases:
        names = ", ".join(quote_identifier(name) for name in column_aliases)
        expr += f" AS {_ALIASED_SOURCE}({names})"
    return expr


def _duplicate_column_error(error: Exception) -> bool:
    """Is this the binder refusing two column names that differ only by case?"""
    return isinstance(error, duckdb.BinderException) and "duplicate column name" in str(error)


def _st_read_layer_meta(con, input_path: str, layer: str | None) -> tuple[str, list[str]] | None:
    """``(driver, column names)`` for the layer ``ST_Read`` would read.

    ``ST_Read_Meta`` binds even when colliding column names stop ``ST_Read`` from binding.
    """
    row = fetch_one(
        con.execute(f"SELECT driver_short_name, layers FROM ST_Read_Meta({sql_path(input_path)})")
    )
    if not row or not row[1]:
        return None
    driver, layers = row[0], row[1]
    chosen = layers[0]
    if layer:
        chosen = next((entry for entry in layers if entry["name"] == layer), None)
        if chosen is None:
            return None
    fields = [field["name"] for field in chosen["fields"]]
    geometries = [geom["name"] for geom in chosen["geometry_fields"]]
    return driver, fields + geometries


def _st_read_column_count(
    con, input_path: str, layer: str | None, open_options: list[str] | None, probe_width: int
) -> int:
    """How many columns ``ST_Read`` actually returns, collision or not.

    Binds with surplus positional names, which DuckDB ignores, so duplicates never bind.
    """
    probe = [f"c{index}" for index in range(probe_width)]
    expr = _build_st_read_expr(input_path, layer, open_options=open_options, column_aliases=probe)
    return len(describe_query(con, f"SELECT * FROM {expr}"))


def _case_collision_aliases(
    con, input_path: str, layer: str | None, open_options: list[str] | None = None
) -> list[str] | None:
    """Positional names that let a source with colliding names be read, or None if unknown.

    DuckDB cannot bind ``id`` beside ``Id``, nor ``wkb_geometry``, which it renames ``geom``.
    """
    meta = _st_read_layer_meta(con, input_path, layer)
    if meta is None:
        return None
    driver, names = meta

    total = _st_read_column_count(con, input_path, layer, open_options, len(names) + 8)
    # The one column ahead of the declared ones is GDAL's FID, which ST_Read_Meta does not
    # name. Any other count is unidentifiable, so leave the collision unresolved.
    prefix = total - len(names)
    if prefix < 0 or prefix > 1:
        return None
    if prefix:
        names = [_DRIVER_FID_COLUMNS.get(driver, _DEFAULT_FID_COLUMN)] + names

    # Suffix every later case-collision (['id', 'Id', 'ID'] -> ['id', 'Id_1', 'ID_2']), never
    # to a name another column has: DuckDB's binder is case-insensitive and would drop one.
    unique: list[str] = []
    for name in names:
        free = unique_name(name, unique) == name
        unique.append(name if free else unique_name(name, [*unique, *names]))
    for before, after in zip(names, unique, strict=True):
        if before != after:
            warn(
                f'Renamed column "{before}" to "{after}": it collides with an earlier '
                "column under DuckDB's case-insensitive identifiers"
            )
    return unique


def _spatial_source_aliases(
    con, input_path: str, layer: str | None, open_options: list[str] | None = None
) -> list[str] | None:
    """``_case_collision_aliases`` if the plain read will not bind, else None."""
    try:
        return _case_collision_aliases(con, input_path, layer, open_options)
    except Exception as error:  # noqa: BLE001 - a failed rescue must not mask the original error
        debug(f"Could not resolve colliding column names for {input_path}: {error}")
        return None


def _choose_read_strategy(input_path, layer=None, linearize_curves=True):
    """Pick how to read a spatial file: 'normal', 'linearized', or 'error'.

    ``input_path`` must be RAW: an escaped path never exists, which silently skips the curve scan.
    """
    from geoparquet_io.core.curved_geometry import find_non_linear_gpkg_types

    path = Path(input_path)
    if path.suffix.lower() != ".gpkg" or not path.exists():
        return "normal"
    if not find_non_linear_gpkg_types(path, layer):
        return "normal"
    return "linearized" if linearize_curves else "error"


def _validate_max_angle(max_angle_deg):
    """Reject non-positive linearization tolerances before they corrupt output."""
    if max_angle_deg is not None and not max_angle_deg > 0:
        raise InvalidParameterError("max_angle_deg", "must be a positive number of degrees")


def _detect_geometry_column(
    con,
    input_file,
    verbose,
    layer=None,
    open_options=None,
    column_aliases=None,
    columns_out=None,
):
    """Detect the geometry column of a GDAL (non-parquet) source.

    ``input_file`` is RAW. ``columns_out``, when a list, receives every ``(name, type)`` bound.
    """

    if verbose:
        debug("Detecting geometry column from input...")

    table_expr = _build_st_read_expr(
        input_file, layer, open_options=open_options, column_aliases=column_aliases
    )
    # A bind, not DESCRIBE: DESCRIBE returns names as row values, and a name that is not
    # UTF-8 then fails as a bare "Invalid unicode".
    description = con.execute(f"SELECT * FROM {table_expr} LIMIT 0").description
    typed = [(col[0], str(col[1])) for col in description]
    if columns_out is not None:
        columns_out[:] = typed
    # ST_Read types its geometry, so an attribute called `geometry` is never it.
    geometries = [col for col in typed if duckdb_type_is_geometry(col[1])]
    return primary_geometry_column(geometries, verbose=verbose)


def _detect_spatial_geometry(con, input_file, verbose, layer, open_options, columns_out=None):
    """Detect a non-parquet source's geometry column; returns ``(column, aliases)``.

    When ``aliases`` is not None the caller must read through it: the source binds no other way.
    """
    if layer is not None:
        require_layer(con, input_file, layer)
    try:
        return (
            _detect_geometry_column(
                con,
                input_file,
                verbose,
                layer=layer,
                open_options=open_options,
                columns_out=columns_out,
            ),
            None,
        )
    except Exception as error:
        if not _duplicate_column_error(error):
            raise
        aliases = _spatial_source_aliases(con, input_file, layer, open_options)
        if aliases is None:
            raise
        return (
            _detect_geometry_column(
                con,
                input_file,
                verbose,
                layer=layer,
                open_options=open_options,
                column_aliases=aliases,
                columns_out=columns_out,
            ),
            aliases,
        )


def _schema_geometry_column(input_file: str, verbose: bool) -> str | None:
    """``_detect_geometry_column`` of a non-parquet source, on its own connection."""
    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_file))
    try:
        return _detect_geometry_column(con, input_file, verbose)
    finally:
        con.close()


def detect_all_geometry_columns(input_file: str, verbose: bool = False) -> dict:
    """Return "primary", "secondary" and per-column "metadata" for a file's geometry columns.

    A non-GeoParquet file reports only its detected primary column.
    """

    result = {"primary": None, "secondary": [], "metadata": {}}

    # Only GeoParquet files can have multiple geometry columns with metadata
    if not _is_parquet_file(input_file):
        # For non-parquet, detect single geometry column the standard way
        geom_col = _schema_geometry_column(input_file, verbose)
        if geom_col:
            result["primary"] = geom_col
            result["metadata"][geom_col] = {"encoding": "WKB"}
        return result

    # Sanitize the carried block: its names and encodings are quoted into the conversion
    # query and copied into the output.
    geo_meta = sanitized_carried_geo_of_file(input_file)

    # A missing or stale `primary_column` falls through to the schema rather than naming
    # a column the file may not have.
    primary_col = primary_geometry_column(input_file, geo=geo_meta, verbose=verbose)
    if not geo_meta or not geo_meta.get("columns"):
        # No GeoParquet metadata -- or nothing left of it once the malformed
        # parts were dropped.
        if primary_col:
            result["primary"] = primary_col
            result["metadata"][primary_col] = {"encoding": "WKB"}
        return result

    columns = geo_meta.get("columns", {})

    result["primary"] = primary_col

    for col_name, col_meta in columns.items():
        result["metadata"][col_name] = col_meta
        if col_name != primary_col:
            result["secondary"].append(col_name)

    if verbose:
        debug(
            f"Detected geometry columns - primary: {primary_col}, secondary: {result['secondary']}"
        )

    return result


def _calculate_bounds(
    con,
    input_file,
    geom_column,
    verbose,
    is_parquet=False,
    encoding="WKB",
    table_expr=None,
    layer=None,
):
    """Calculate dataset bounds, or None with nothing to measure (no rows, or all empty or NULL).

    ``layer`` must be the layer the conversion reads: a bare ``ST_Read`` picks the first one.
    """
    if verbose:
        debug("Calculating dataset bounds...")

    # For parquet files, read directly; for other formats use ST_Read
    if table_expr is None:
        if is_parquet:
            table_expr = f"read_parquet({sql_path(input_file)})"
        else:
            table_expr = _build_st_read_expr(input_file, layer)

    # The owner measures a GeoArrow native column (nested coordinate structs)
    # off its coordinate lists, and anything else as GEOMETRY.
    bbox = bounds_of(QuerySource(con, f"SELECT * FROM {table_expr}"), geom_column)
    if bbox is None:
        return None
    bounds_result = tuple(bbox)

    if verbose:
        xmin, ymin, xmax, ymax = bounds_result
        debug(f"Dataset bounds: ({xmin:.6f}, {ymin:.6f}, {xmax:.6f}, {ymax:.6f})")

    return bounds_result


def _is_csv_file(input_file):
    """Check if input file is CSV/TSV format."""
    ext = os.path.splitext(input_file)[1].lower()
    return ext in [".csv", ".tsv", ".txt"]


def _input_url(input_file, verbose):
    """The RAW path or URL to read, once a Parquet input is known to survive the rewrite."""
    resolve = resolve_rewrite_url if _is_parquet_file(input_file) else resolve_file_url
    return resolve(input_file, verbose)


def _is_parquet_file(input_file):
    """Check if input file is already Parquet format."""
    # Handle URLs by extracting path before query params
    path = input_file.split("?")[0]
    ext = os.path.splitext(path)[1].lower()
    return ext == ".parquet"


def _is_geojson_file(input_file):
    """Check if input file is GeoJSON format."""
    # Handle URLs by extracting path before query params
    path = input_file.split("?")[0]
    ext = os.path.splitext(path)[1].lower()
    return ext in [".geojson", ".json"]


def _plan_dates(input_file, open_options, columns) -> DatetimeRead:
    """Read a GeoJSON source's dates as text for DuckDB to parse.

    ``columns`` is the detection bind, so planning costs no extra read.
    """
    return plan_datetime_read(_is_geojson_file(input_file), open_options, columns)


def _dated_st_read_expr(input_file, layer, dates: DatetimeRead, column_aliases=None) -> str:
    """``ST_Read`` with ``dates``' open options, its text dates cast back."""
    return dates.wrap(
        _build_st_read_expr(
            input_file, layer, open_options=dates.open_options, column_aliases=column_aliases
        )
    )


# DuckDB defaults to 2 MB, which WKT of complex polygons can exceed.
# See: https://github.com/geoparquet/geoparquet-io/issues/301
CSV_MAX_LINE_SIZE_DEFAULT = 50 * BYTES_PER_MIB  # 50 MiB
# Floor for the CSV reader's buffer. DuckDB splits parallel scan work per buffer, so a
# very small one slows the scan.
CSV_READ_BUFFER_MIN = 4 * BYTES_PER_MIB  # 4 MiB

# Module-level override (set by CLI --csv-max-line-size option)
_csv_max_line_size_override = None


def get_csv_max_line_size():
    """Get effective CSV max line size, checking override and env var."""
    import os

    # 1. Module-level override (from CLI)
    if _csv_max_line_size_override is not None:
        return _csv_max_line_size_override

    # 2. Environment variable (power-user escape hatch)
    env_val = os.environ.get("GPIO_CSV_MAX_LINE_SIZE")
    if env_val:
        try:
            return int(env_val)
        except ValueError:
            pass  # Fall through to default

    # 3. Default
    return CSV_MAX_LINE_SIZE_DEFAULT


def set_csv_max_line_size(value):
    """Set the CSV max line size override. Pass None to reset to default."""
    global _csv_max_line_size_override
    _csv_max_line_size_override = value


def _build_csv_read_expr(input_url: str, delimiter: str | None, encoding: str | None = None) -> str:
    """Build a CSV read expression; the RAW ``input_url`` and ``delimiter`` are escaped here.

    ``buffer_size`` must scale with ``max_line_size``: DuckDB's 16x would be one 800 MB allocation.
    """
    max_line_size = get_csv_max_line_size()
    buffer_size = max(max_line_size, CSV_READ_BUFFER_MIN)
    size_options = f"max_line_size={max_line_size}, buffer_size={buffer_size}"
    reader_encoding = csv_encoding(encoding)
    if reader_encoding:
        size_options += f", encoding={sql_literal(reader_encoding)}"
    if delimiter:
        return (
            f"read_csv({sql_path(input_url)}, delim={sql_literal(delimiter)}, "
            f"header=true, AUTO_DETECT=TRUE, {size_options})"
        )
    return f"read_csv_auto({sql_path(input_url)}, {size_options})"


#: How many column names an error message lists before it stops.
_MAX_LISTED_COLUMNS = 20


def _column_suggestions(name, actual_cols):
    """Column names a mistyped ``name`` most likely meant."""
    import difflib

    # 0.7 rather than difflib's 0.6: at 0.6, "LONG" also drags in "GCLONG02".
    close = difflib.get_close_matches(name, actual_cols, n=3, cutoff=0.7)
    # difflib compares case-sensitively, so a pure case slip scores 0 and has
    # to be looked for separately -- it is the likeliest intent of all.
    exact_fold = matching_columns(name, actual_cols)
    return exact_fold + [c for c in close if c not in exact_fold]


def _require_column(parameter, name, columns):
    """Raise unless ``name`` is a column, suggesting the nearest names if not."""
    actual_cols = [col[0] for col in columns]
    if name in actual_cols:
        return
    suggestions = _column_suggestions(name, actual_cols)
    hint = f" Did you mean {', '.join(repr(c) for c in suggestions)}?" if suggestions else ""
    listed = ", ".join(actual_cols[:_MAX_LISTED_COLUMNS])
    if len(actual_cols) > _MAX_LISTED_COLUMNS:
        listed += f", ... (+{len(actual_cols) - _MAX_LISTED_COLUMNS} more)"
    raise InvalidParameterError(
        parameter,
        f"column '{name}' not found in input.{hint} Available columns: {listed}",
    )


def _validate_explicit_wkt_column(wkt_column, columns):
    """Validate explicitly specified WKT column exists."""
    _require_column("wkt_column", wkt_column, columns)


def _validate_explicit_latlon_columns(lat_column, lon_column, columns):
    """Validate explicitly specified lat/lon columns exist."""
    if not (lat_column and lon_column):
        raise InvalidParameterError("lat_column/lon_column", "both must be specified together")
    _require_column("lat_column", lat_column, columns)
    _require_column("lon_column", lon_column, columns)


def _try_detect_wkt_column(con, csv_read, column_names):
    """Try to auto-detect WKT column. Returns column name or None."""
    # "wkt" first: a CSV's own name for a text column, then the geometry names.
    wkt_candidates = ["wkt", *STANDARD_GEOMETRY_NAMES]
    for candidate in wkt_candidates:
        actual_col = find_column(candidate, column_names)
        if actual_col is not None:
            q_col = quote_identifier(actual_col)
            try:
                # Validate by trying to parse sample row
                sample = fetch_one(
                    con.execute(f"SELECT {q_col} FROM {csv_read} WHERE {q_col} IS NOT NULL LIMIT 1")
                )
                if sample and sample[0]:
                    # Validate WKT by parsing. No fetchone: GEOMETRY cannot serialize to Python in
                    # DuckDB 1.5+. complete() discards the rows so the result is not left open.
                    probe = con.execute("SELECT ST_GeomFromText(?)", [sample[0]])
                    complete_without_fetch(probe)
                    return actual_col
            except Exception:
                continue
    return None


_LAT_TOKENS = ("lat", "latitude")
_LON_TOKENS = ("lon", "lng", "long", "longitude")


def _name_tokens(name):
    """Lower-cased words of a column name: ``decimalLatitude`` -> decimal, latitude."""
    spaced = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", name)
    return [token for token in re.split(r"[^0-9a-z]+", fold(spaced)) if token]


def _axis_affix(name, axis_tokens):
    """The name's words with its one axis word blanked out, or None.

    ``pickup_latitude`` gives ``("pickup", "*")``. No axis word, or several (``lat_lon``), is None.
    """
    tokens = _name_tokens(name)
    hits = [i for i, token in enumerate(tokens) if token in axis_tokens]
    if len(hits) != 1:
        return None
    tokens[hits[0]] = "*"
    return tuple(tokens)


def _coordinate_castable(col_type):
    """Whether a column's type could hold a coordinate: numeric or VARCHAR.

    VARCHAR counts because a CSV reader returns text for a column it could not type.
    """
    return duckdb_type_is_numeric(col_type) or str(col_type).split("(")[0] == "VARCHAR"


def _exact_latlon_pair(columns, allow_xy=True):
    """A lat/lon pair named exactly (``lat``/``LONGITUDE``/...), else a y/x pair.

    ``allow_xy`` must be off for Parquet, where ``x``/``y`` are often a grid index or a feature.
    """
    by_name = {col[0]: col for col in columns}
    names = list(by_name)

    def named(tokens):
        """The first column called one of ``tokens``, as the schema spells it."""
        return next((by_name[n] for t in tokens if (n := find_column(t, names))), None)

    candidates = [(_LAT_TOKENS, _LON_TOKENS)]
    if allow_xy:
        candidates.append((("y",), ("x",)))
    for lat_names, lon_names in candidates:
        lat = named(lat_names)
        lon = named(lon_names)
        if lat and lon and _coordinate_castable(lat[1]) and _coordinate_castable(lon[1]):
            return lat[0], lon[0]
    return None, None


#: Words that mark a column as describing a coordinate rather than being one, such as
#: ``latitude_error`` or ``lat_min``. Such a pair is never auto-detected.
_NOT_A_COORDINATE = frozenset(
    {
        "err",
        "error",
        "sigma",
        "stddev",
        "std",
        "sd",
        "uncertainty",
        "unc",
        "variance",
        "var",
        "rms",
        "precision",
        "accuracy",
        "tolerance",
        "min",
        "max",
        "delta",
        "diff",
        "offset",
        "range",
        "step",
        "resolution",
    }
)


def _affixed_latlon_pairs(columns):
    """Numeric lat/lon columns whose names match apart from the axis word, plainest first.

    A pair with a :data:`_NOT_A_COORDINATE` word is dropped: no detection beats a wrong point.
    """
    lats, lons, order = {}, {}, {}
    for index, (name, col_type, *_) in enumerate(columns):
        if not _coordinate_castable(col_type) or str(col_type).split("(")[0] == "VARCHAR":
            continue
        for axis_tokens, found in ((_LAT_TOKENS, lats), (_LON_TOKENS, lons)):
            affix = _axis_affix(name, axis_tokens)
            if affix is not None and affix not in found:
                found[affix] = name
                order.setdefault(affix, index)
    matched = [affix for affix in lats if affix in lons and not (set(affix) & _NOT_A_COORDINATE)]
    matched.sort(key=lambda affix: (len(affix), order[affix]))
    return [(lats[affix], lons[affix]) for affix in matched]


def _try_detect_latlon_columns(columns, allow_xy=True):
    """Auto-detect ``(lat_col, lon_col)`` from a result description, or ``(None, None)``.

    Exact names win at any type; else similarly named numeric columns, first pair with a warning.
    """
    lat, lon = _exact_latlon_pair(columns, allow_xy=allow_xy)
    if lat:
        return lat, lon

    pairs = _affixed_latlon_pairs(columns)
    if not pairs:
        return None, None
    if len(pairs) > 1:
        others = ", ".join(f"{a}/{b}" for a, b in pairs[1:])
        warn(
            f"Several lat/lon column pairs found; using {pairs[0][0]}/{pairs[0][1]} "
            f"(also: {others}). Pass --lat-column/--lon-column to choose another."
        )
    return pairs[0]


def _handle_explicit_columns(wkt_column, lat_column, lon_column, columns, csv_read):
    """Handle explicitly specified columns. Returns geom_info dict or None."""
    if wkt_column:
        _validate_explicit_wkt_column(wkt_column, columns)
        return {"type": "wkt", "wkt_column": wkt_column, "csv_read": csv_read}

    if lat_column or lon_column:
        _validate_explicit_latlon_columns(lat_column, lon_column, columns)
        return {
            "type": "latlon",
            "lat_column": lat_column,
            "lon_column": lon_column,
            "csv_read": csv_read,
        }

    return None


def _auto_detect_geometry(con, csv_read, columns, verbose, allow_xy=True):
    """Auto-detect geometry columns. Returns geom_info dict or None."""
    # Try WKT first
    wkt_col = _try_detect_wkt_column(con, csv_read, [col[0] for col in columns])
    if wkt_col:
        if verbose:
            debug(f"Auto-detected WKT column: {wkt_col}")
        return {"type": "wkt", "wkt_column": wkt_col, "csv_read": csv_read}

    # Try lat/lon
    found_lat, found_lon = _try_detect_latlon_columns(columns, allow_xy=allow_xy)
    if found_lat and found_lon:
        if verbose:
            debug(f"Auto-detected lat/lon columns: {found_lat}, {found_lon}")
        return {
            "type": "latlon",
            "lat_column": found_lat,
            "lon_column": found_lon,
            "csv_read": csv_read,
        }

    return None


def _detect_tabular_geometry(
    con, read_expr, wkt_column, lat_column, lon_column, verbose, allow_xy=True
):
    """Find WKT or lat/lon geometry in any table ``read_expr`` reads.

    Explicit columns win. ``read_expr`` becomes ``geom_info["csv_read"]``, which later queries read.
    """
    # ``(name, DuckDB type)`` pairs; one relation, so its reader has already
    # de-duplicated the names (``a``, ``a_1``) exactly as ``.description`` did.
    columns = describe_query(con, f"SELECT * FROM {read_expr}")
    if verbose:
        debug(f"Detected columns: {', '.join([col[0] for col in columns])}")

    # Explicit columns first, then auto-detection. The bound column names ride along, so
    # later steps need no second bind of the source.
    geom_info = _handle_explicit_columns(
        wkt_column, lat_column, lon_column, columns, read_expr
    ) or _auto_detect_geometry(con, read_expr, columns, verbose, allow_xy=allow_xy)
    if geom_info:
        geom_info["source_columns"] = [col[0] for col in columns]
    return geom_info


def _detect_csv_geometry_column(
    con, input_file, delimiter, wkt_column, lat_column, lon_column, verbose, encoding=None
):
    """Detect geometry columns in CSV/TSV.

    Every later CSV query reuses this read expression, so ``encoding`` is applied only here.
    """
    _prepare_csv_encoding(con, encoding)
    csv_read = _build_csv_read_expr(input_file, delimiter, encoding=encoding)

    if verbose:
        delim_msg = delimiter if delimiter else "auto-detected"
        debug(f"Reading CSV/TSV with delimiter: {delim_msg}")

    geom_info = _detect_tabular_geometry(con, csv_read, wkt_column, lat_column, lon_column, verbose)
    if geom_info is None and verbose:
        debug("No geometry columns found in CSV/TSV file")
    return geom_info


def _carried_geometry_name(parquet_geometry):
    """The geometry column a Parquet file already carries, by any evidence, or None.

    ``primary`` alone is not enough: a ``geo`` block can list ``columns`` with no usable primary.
    """
    if not parquet_geometry:
        return None
    if parquet_geometry.get("primary"):
        return parquet_geometry["primary"]
    secondary = parquet_geometry.get("secondary") or []
    if secondary:
        return secondary[0]
    return next(iter(parquet_geometry.get("metadata") or {}), None)


def _detect_parquet_tabular_geometry(
    con, input_url, existing_geom_column, wkt_column, lat_column, lon_column, verbose
):
    """WKT or lat/lon geometry for a Parquet file with no geometry column, else None.

    ``existing_geom_column``, when set, refuses explicit columns: two geometries would collide.
    """
    explicit = bool(wkt_column or lat_column or lon_column)
    if existing_geom_column:
        if explicit:
            raise InvalidParameterError(
                "lat_column/lon_column" if (lat_column or lon_column) else "wkt_column",
                f"input already has a geometry column ('{existing_geom_column}'); "
                "--lat-column/--lon-column/--wkt-column only apply to a Parquet file without one",
            )
        return None
    read_expr = f"read_parquet({sql_path(input_url)})"
    return _detect_tabular_geometry(
        con, read_expr, wkt_column, lat_column, lon_column, verbose, allow_xy=False
    )


def _check_coord_range(axis, parameter, low, high, measured_min, measured_max):
    """Raise if one axis's measured range falls outside its valid domain.

    ``measured_min`` is None when every value is NULL; the other axis must still be checked.
    """
    if measured_min is None:
        return
    if measured_min < low or measured_max > high:
        raise InvalidParameterError(
            parameter,
            f"invalid {axis} values (range: {measured_min:.6f} to {measured_max:.6f}). "
            f"{axis.capitalize()} must be between {low} and {high}.",
        )


def _validate_latlon_ranges(con, csv_read, lat_col, lon_col, verbose):
    """Validate lat/lon columns have valid numeric ranges."""
    if verbose:
        debug(f"Validating lat/lon ranges for columns: {lat_col}, {lon_col}")

    lat_col = quote_identifier(lat_col)
    lon_col = quote_identifier(lon_col)
    query = f"""
        SELECT
            MIN(CAST({lat_col} AS DOUBLE)) as min_lat,
            MAX(CAST({lat_col} AS DOUBLE)) as max_lat,
            MIN(CAST({lon_col} AS DOUBLE)) as min_lon,
            MAX(CAST({lon_col} AS DOUBLE)) as max_lon,
            COUNT(*) FILTER ({lat_col} IS NULL OR {lon_col} IS NULL) as null_count
        FROM {csv_read}
    """

    try:
        result = fetch_one(con.execute(query))
        min_lat, max_lat, min_lon, max_lon, null_count = result

        if null_count > 0:
            warn(
                f"⚠️  Warning: {null_count} rows have NULL lat/lon values and will be "
                "written with NULL geometry"
            )

        _check_coord_range("latitude", "lat_column", -90, 90, min_lat, max_lat)
        _check_coord_range("longitude", "lon_column", -180, 180, min_lon, max_lon)

        if verbose and min_lat is not None and min_lon is not None:
            debug(
                f"Lat/lon ranges validated: lat=[{min_lat:.6f}, {max_lat:.6f}], "
                f"lon=[{min_lon:.6f}, {max_lon:.6f}]"
            )

    except duckdb.ConversionException as e:
        raise InvalidParameterError(
            "lat_column/lon_column",
            f"contains non-numeric values: {str(e)}. Ensure lat/lon columns contain only numbers.",
        ) from e


def _check_null_wkt_rows(con, csv_read, wkt_col):
    """Check and warn about NULL WKT values."""
    quoted_wkt = quote_identifier(wkt_col)
    null_count = fetch_one(
        con.execute(f"SELECT COUNT(*) FILTER ({quoted_wkt} IS NULL) FROM {csv_read}")
    )[0]

    if null_count > 0:
        warn(
            f"⚠️  Warning: {null_count} rows have NULL WKT values and will be "
            "written with NULL geometry"
        )


def _check_invalid_wkt_rows(con, csv_read, wkt_col):
    """Count WKT rows that do not parse and warn about them, for ``skip_invalid``.

    DuckDB 1.5+ needs TRY(ST_GeomFromText(...)), not a TRY_CAST to GEOMETRY.
    """
    quoted_wkt = quote_identifier(wkt_col)
    try:
        # Use TRY() to catch WKT parse errors — returns NULL for invalid WKT
        invalid_count = fetch_one(
            con.execute(
                f"SELECT COUNT(*) FROM {csv_read} "
                f"WHERE {quoted_wkt} IS NOT NULL AND TRY(ST_GeomFromText({quoted_wkt})) IS NULL"
            )
        )[0]

        if invalid_count > 0:
            warn(f"⚠️  Warning: {invalid_count} rows have invalid WKT and will be skipped")
    except Exception as e:
        # May fail on older DuckDB versions or connection issues; log for debugging
        debug(f"Could not count invalid WKT rows: {e}")


def _validate_wkt_strict(con, csv_read, wkt_col):
    """Parse one non-NULL WKT value, raising GeometryError on failure.

    The ::VARCHAR cast is needed: DuckDB 1.5+ cannot return a GEOMETRY to Python.
    """
    quoted_wkt = quote_identifier(wkt_col)
    try:
        # Use ::VARCHAR cast to avoid DuckDB 1.5+ GEOMETRY serialization error
        fetch_one(
            con.execute(
                f"SELECT ST_GeomFromText({quoted_wkt})::VARCHAR FROM {csv_read} "
                f"WHERE {quoted_wkt} IS NOT NULL LIMIT 1"
            )
        )
    except Exception as e:
        raise GeometryError(
            f"Invalid WKT in column '{wkt_col}': {str(e)}. "
            f"Use --skip-invalid to skip rows with invalid geometries."
        ) from e


def _warn_if_projected_crs(con, csv_read, wkt_col):
    """Warn if coordinates suggest projected CRS instead of WGS84."""
    quoted_wkt = quote_identifier(wkt_col)
    try:
        result = fetch_one(
            con.execute(
                f"SELECT MAX(ABS(ST_XMax(ST_GeomFromText({quoted_wkt})))) as max_x, "
                f"MAX(ABS(ST_YMax(ST_GeomFromText({quoted_wkt})))) as max_y "
                f"FROM {csv_read} WHERE {quoted_wkt} IS NOT NULL LIMIT 1000"
            )
        )

        if result and result[0] is not None:
            max_x, max_y = result
            if max_x > 180 or max_y > 90:
                warn(
                    f"⚠️  Large coordinate values detected (max X: {max_x:.2f}, max Y: {max_y:.2f}). "
                    f"Data may be in projected CRS, not WGS84. "
                    f"Verify CRS or use --crs flag if needed."
                )
    except Exception:
        pass


def _validate_wkt_and_check_crs(con, csv_read, wkt_col, skip_invalid, verbose):
    """Validate WKT column and warn if coordinates suggest non-WGS84 CRS."""
    if verbose:
        debug(f"Validating WKT column: {wkt_col}")

    _check_null_wkt_rows(con, csv_read, wkt_col)

    if skip_invalid:
        _check_invalid_wkt_rows(con, csv_read, wkt_col)
    else:
        _validate_wkt_strict(con, csv_read, wkt_col)

    _warn_if_projected_crs(con, csv_read, wkt_col)


def _csv_carried_columns(geom_info):
    """The source columns the CSV conversion query carries through unchanged.

    Excludes the consumed WKT or lat/lon columns, which cannot collide with a computed name.
    """
    source = [geom_info.get(key) for key in ("wkt_column", "lat_column", "lon_column")]
    consumed = [str(name) for name in source if name]
    return [
        name
        for name in geom_info["source_columns"]
        if not any(same_column(str(name), used) for used in consumed)
    ]


def _resolve_tabular_geometry_name(carried_columns, base=BUILT_GEOMETRY_COLUMN):
    """The name for a geometry column gpio builds: ``base``, or a suffixed one.

    A carried column named ``base`` keeps it: DuckDB would silently rename one of the two.
    """
    geometry_name = unique_name(base, carried_columns)
    if geometry_name != base:
        taken = matching_columns(base, carried_columns)[0]
        warn(
            f"Input already has another column named '{taken}'; "
            f"writing the geometry as '{geometry_name}'"
        )
    return geometry_name


def _build_csv_conversion_query(
    geom_info,
    skip_hilbert,
    bounds,
    skip_invalid,
    skip_bbox=False,
    bbox_name="bbox",
    geometry_name=BUILT_GEOMETRY_COLUMN,
):
    """Return ``(query, order_by)`` for a CSV/TSV conversion with geometry construction.

    ``bbox_name`` and ``geometry_name`` must not match any carried column. Apply ``order_by`` last.
    """
    csv_read = geom_info["csv_read"]
    quoted_geometry = quote_identifier(geometry_name)

    # Build bbox expression (empty string if skipping)
    def bbox_expr(geom):
        if skip_bbox:
            return ""
        return f""",
                {bbox_struct_sql(geom, geometry_name)} AS {quote_identifier(bbox_name)}"""

    # Build geometry expression and exclusion list
    if geom_info["type"] == "wkt":
        wkt_col = quote_identifier(geom_info["wkt_column"])
        geom_expr = _csv_wkt_geom_expr(wkt_col, geom_info)
        exclude_cols = wkt_col

        # TRY() returns NULL for invalid WKT. A row with no WKT is not invalid and keeps its
        # attributes, so only rows that failed to parse are filtered out.
        if skip_invalid:
            # The WKT column stays in the CTE so the outer WHERE can tell "not given" from "did not
            # parse", under a name no source column has.
            parsed = unique_name("_gpio_parsed_geom", geom_info.get("source_columns", []))
            query = f"""
                WITH parsed_geoms AS (
                    SELECT
                        *,
                        {_csv_wkt_geom_expr(wkt_col, geom_info, try_parse=True)} AS {parsed}
                    FROM {csv_read}
                )
                SELECT
                    * EXCLUDE ({exclude_cols}, {parsed}),
                    {parsed} AS {quoted_geometry}{bbox_expr(parsed)}
                FROM parsed_geoms
                WHERE {wkt_col} IS NULL OR {parsed} IS NOT NULL
            """
        else:
            # NULL WKT yields NULL geometry (ST_GeomFromText propagates it), so
            # the row survives with its attributes instead of being filtered.
            where_clause = ""

    elif geom_info["type"] == "latlon":
        lat_col = quote_identifier(geom_info["lat_column"])
        lon_col = quote_identifier(geom_info["lon_column"])
        # Note: ST_Point expects (lon, lat) order
        geom_expr = f"ST_Point(CAST({lon_col} AS DOUBLE), CAST({lat_col} AS DOUBLE))"
        exclude_cols = f"{lat_col}, {lon_col}"

        # A missing coordinate means no geometry, not no row: ST_Point yields NULL and the
        # row keeps its attributes.
        where_clause = ""

    else:
        raise GeoParquetError("Unknown geometry type in CSV detection")

    if not (geom_info["type"] == "wkt" and skip_invalid):
        query = f"""
            SELECT
                * EXCLUDE ({exclude_cols}),
                {geom_expr} AS {quoted_geometry}{bbox_expr(geom_expr)}
            FROM {csv_read}
            {where_clause}
        """
    if skip_hilbert:
        return query, None
    # A WKT column can hold empty geometry, which ST_Hilbert rejects.
    return query, _geometry_order_by(quoted_geometry, bounds)


def _get_geom_expr_and_where(geom_info):
    """Geometry expression and WHERE clause for the CSV *bounds* pass.

    Drops rows without geometry; the conversion query must keep those rows.
    """
    if geom_info["type"] == "wkt":
        wkt_col = quote_identifier(geom_info["wkt_column"])
        geom_expr = f"ST_GeomFromText({wkt_col})"
        where_clause = f"WHERE {wkt_col} IS NOT NULL"
        return geom_expr, where_clause

    # latlon
    lat_col = quote_identifier(geom_info["lat_column"])
    lon_col = quote_identifier(geom_info["lon_column"])
    geom_expr = f"ST_Point(CAST({lon_col} AS DOUBLE), CAST({lat_col} AS DOUBLE))"
    where_clause = f"WHERE {lat_col} IS NOT NULL AND {lon_col} IS NOT NULL"
    return geom_expr, where_clause


def _calculate_csv_bounds(con, geom_info, verbose):
    """Calculate dataset bounds from CSV geometry, or None when there is nothing to measure."""
    if verbose:
        debug("Calculating dataset bounds from CSV...")

    csv_read = geom_info["csv_read"]
    geom_expr, where_clause = _get_geom_expr_and_where(geom_info)
    query = f"SELECT {geom_expr} AS __geometry FROM {csv_read} {where_clause}"

    try:
        bbox = bounds_of(QuerySource(con, query), "__geometry")
    except GeoParquetError:
        raise
    except Exception as e:
        raise GeoParquetError(str(e)) from e

    if bbox is None:
        return None  # nothing to measure: caller writes unordered
    bounds_result = tuple(bbox)

    if verbose:
        xmin, ymin, xmax, ymax = bounds_result
        debug(f"Dataset bounds: ({xmin:.6f}, {ymin:.6f}, {xmax:.6f}, {ymax:.6f})")

    return bounds_result


def _build_plain_select_query(
    input_url,
    is_parquet=False,
    is_csv=False,
    delimiter=None,
    encoding=None,
    con=None,
    layer=None,
):
    """Build a SELECT * query for a file with no geometry to convert.

    ``input_url`` is RAW. With ``con``, a GDAL source's text is decoded or checked there.
    """
    if is_parquet:
        return f"SELECT * FROM read_parquet({sql_path(input_url)})"
    if is_csv:
        csv_read = _build_csv_read_expr(input_url, delimiter, encoding=encoding)
        return f"SELECT * FROM {csv_read}"
    # Spatial formats (GeoJSON, Shapefile, GeoPackage, etc.) - use ST_Read
    return f"SELECT * FROM {_plain_st_read_expr(input_url, encoding, layer, con)}"


def _plain_st_read_expr(input_file, encoding, layer=None, con=None):
    """``ST_Read`` of a source with no geometry, its text decoded or checked on ``con``."""
    text = plan_source_text(input_file, encoding)
    expr = _build_st_read_expr(input_file, layer, open_options=text.open_options)
    return expr if con is None else text_safe_expr(con, expr, text)


#: Must cover both causes: a source with no rows, and one where every geometry is
#: empty or NULL.
_NO_BOUNDS_WARNING = (
    "No geometry to measure (no rows, or every geometry empty or NULL); "
    "writing without Hilbert ordering."
)


def _usable_bounds(bounds):
    """``bounds``, or None with a warning when there was nothing to measure.

    On None, the caller falls back to an unordered write.
    """
    if bounds is None:
        warn(_NO_BOUNDS_WARNING)
    return bounds


def _orderable_geom(geom_expr, xmin, ymin):
    """``geom_expr`` with empty/NULL geometry swapped for a corner of the dataset envelope.

    ``ST_Hilbert`` raises on empty geometry. Callers sort first on a flag that puts those rows last.
    """
    return (
        f"CASE WHEN {geom_expr} IS NULL OR ST_IsEmpty({geom_expr}) "
        f"THEN ST_Point({xmin}, {ymin}) ELSE {geom_expr} END"
    )


def _hilbert_order_by(bounds, unorderable, key):
    """ORDER BY terms: ``unorderable`` rows last, the rest by Hilbert ``key`` in ``bounds``."""
    xmin, ymin, xmax, ymax = bounds
    bounds_box = f"ST_Extent(ST_MakeEnvelope({xmin}, {ymin}, {xmax}, {ymax}))"
    return f"({unorderable}), ST_Hilbert({key}, {bounds_box})"


def _geometry_order_by(geom_expr, bounds):
    """Hilbert ORDER BY over a GEOMETRY/WKB expression, empty or NULL geometry last."""
    return _hilbert_order_by(
        bounds,
        f"{geom_expr} IS NULL OR ST_IsEmpty({geom_expr})",
        _orderable_geom(geom_expr, bounds[0], bounds[1]),
    )


def _apply_order(query, order_by):
    """``query`` sorted by ``order_by``; unchanged when there is no ordering."""
    if not order_by:
        return query
    return f"SELECT * FROM ({query}) ORDER BY {order_by}"


def _build_conversion_query(
    input_file,
    geom_column,
    skip_hilbert,
    bounds=None,
    is_parquet=False,
    layer=None,
    skip_bbox=False,
    existing_bbox_col=None,
    preserve_existing_bbox=False,
    encoding="WKB",
    table_expr=None,
    bbox_name="bbox",
):
    """Return ``(query, order_by)`` for a conversion, ``order_by`` None with ``skip_hilbert``.

    ``bbox_name`` must not match any input column. Apply ``order_by`` last, after row counts.
    """
    # For parquet files, read directly; for other formats use ST_Read
    if table_expr is None:
        if is_parquet:
            table_expr = f"read_parquet({sql_path(input_file)})"
        else:
            table_expr = _build_st_read_expr(input_file, layer)

    # Keep the original geometry column name; never rename it to "geometry".
    quoted_geom = quote_identifier(geom_column)
    quoted_bbox = quote_identifier(existing_bbox_col) if existing_bbox_col else None

    geoarrow_native = encoding.lower() not in {"wkb", "wkt"}
    read = GeometryRead.for_geoarrow(geom_column, encoding) if geoarrow_native else None

    exclude_cols = []
    if existing_bbox_col and skip_bbox:
        # For 2.0: remove existing bbox column (not needed for native geo types)
        exclude_cols.append(quoted_bbox)

    exclude_clause = ", ".join(exclude_cols) if exclude_cols else None

    if skip_bbox:
        # For 2.0/parquet-geo-only: don't add bbox column, preserve original geometry name
        if exclude_clause:
            base_select = f"""
                SELECT * EXCLUDE ({exclude_clause})
                FROM {table_expr}
            """
        else:
            base_select = f"""
                SELECT *
                FROM {table_expr}
            """
    elif preserve_existing_bbox:
        # For 1.x with existing bbox: preserve existing bbox column, don't add new one
        base_select = f"""
            SELECT *
            FROM {table_expr}
        """
    else:
        # An existing bbox column never reaches this arm: the caller either preserves it or,
        # for 2.0, skips the bbox.
        base_select = f"""
            SELECT *,
                {bbox_struct_sql(quoted_geom, geom_column, read)} AS {quote_identifier(bbox_name)}
            FROM {table_expr}
        """

    if skip_hilbert:
        return base_select, None

    if not geoarrow_native:
        return base_select, _geometry_order_by(quoted_geom, bounds)

    # Native encodings key on centroid coordinates. ST_Hilbert returns NULL for NULL ones,
    # so those rows only need the flag to sort last.
    _, _, _, _, cx_e, cy_e = _geoarrow_coord_exprs(quoted_geom, encoding)
    return base_select, _hilbert_order_by(
        bounds, f"{cx_e} IS NULL OR {cy_e} IS NULL", f"{cx_e}, {cy_e}"
    )


def _tabular_geometry_info(geometry_column):
    """The ``geometry_info`` a tabular conversion hands the write funnel.

    Names the column so the funnel does not mistake a source VARCHAR ``geometry`` for the built one.
    """
    if geometry_column is None:
        return None
    return {"primary": geometry_column, "secondary": [], "metadata": {}}


def _convert_csv_path(
    con,
    input_file,
    delimiter,
    wkt_column,
    lat_column,
    lon_column,
    crs,
    skip_hilbert,
    skip_invalid,
    verbose,
    geoparquet_version=None,
    encoding=None,
    force_2d=False,
):
    """Return ``(query, bbox_covering_column, order_by, geometry_column)`` for a CSV/TSV.

    All None when no geometry is found; the caller applies ``order_by`` last.
    """
    geom_info = _detect_csv_geometry_column(
        con, input_file, delimiter, wkt_column, lat_column, lon_column, verbose, encoding=encoding
    )
    if geom_info is None:
        return None, None, None, None
    return _convert_tabular_path(
        con,
        geom_info,
        crs,
        skip_hilbert,
        skip_invalid,
        verbose,
        geoparquet_version=geoparquet_version,
        force_2d=force_2d,
    )


def _convert_tabular_path(
    con,
    geom_info,
    crs,
    skip_hilbert,
    skip_invalid,
    verbose,
    geoparquet_version=None,
    force_2d=False,
):
    """Build the conversion query for the WKT or lat/lon columns named in ``geom_info``.

    The returned geometry column is not always ``geometry``: a carried column may have that name.
    """

    # Determine if bbox should be skipped for this version
    skip_bbox = should_skip_bbox(geoparquet_version)

    # A WKT column can carry Z/M; lat/lon points are 2D by construction.
    geom_info["force_2d"] = force_2d

    # Validate geometry
    if geom_info["type"] == "wkt":
        progress(f"Using WKT column: {geom_info['wkt_column']}")
        _validate_wkt_and_check_crs(
            con, geom_info["csv_read"], geom_info["wkt_column"], skip_invalid, verbose
        )
    else:  # latlon
        progress(f"Using lat/lon columns: {geom_info['lat_column']}, {geom_info['lon_column']}")
        _validate_latlon_ranges(
            con, geom_info["csv_read"], geom_info["lat_column"], geom_info["lon_column"], verbose
        )

    progress(f"Assuming CRS: {crs}")

    # --skip-invalid WKT is parsed once into a temp table, and its bounds are measured
    # there: a second TRY-parse costs a full read and would hide a real error.
    materialize = skip_invalid and geom_info["type"] == "wkt"

    # Calculate bounds if needed
    effective_skip_hilbert = skip_hilbert
    bounds = None
    if not skip_hilbert and not materialize:
        bounds = _calculate_csv_bounds(con, geom_info, verbose)

    if verbose:
        if skip_bbox:
            msg = "Reading CSV and creating geometries (skipping bbox for native geo types)..."
            if not effective_skip_hilbert:
                msg = "Reading CSV, creating geometries, and applying Hilbert ordering (skipping bbox)..."
        else:
            msg = "Reading CSV and creating geometries..."
            if not effective_skip_hilbert:
                msg = "Reading CSV, creating geometries, and applying Hilbert ordering..."
        debug(msg)

    if not skip_hilbert and not materialize:
        bounds = _usable_bounds(bounds)
        effective_skip_hilbert = bounds is None

    # Neither computed column may collide with a carried one: DuckDB silently renames one
    # of the pair, and the covering and geometry references then bind to the input's.
    carried_columns = _csv_carried_columns(geom_info)
    geometry_name = _resolve_tabular_geometry_name(carried_columns)
    bbox_name = (
        "bbox"
        if skip_bbox
        else resolve_bbox_name([*carried_columns, geometry_name], geoparquet_version)
    )

    query, order_by = _build_csv_conversion_query(
        geom_info,
        effective_skip_hilbert or materialize,
        bounds,
        skip_invalid,
        skip_bbox=skip_bbox,
        bbox_name=bbox_name,
        geometry_name=geometry_name,
    )

    # DuckDB <= 1.5.1 segfaults on inlined TRY(ST_GeomFromText(...)). The supported floor,
    # 1.5.6, does not, so this is only overhead; benchmark before removing it.
    if materialize:
        con.execute(f"CREATE OR REPLACE TEMP TABLE _gpio_csv_parsed AS {query}")
        query = "SELECT * FROM _gpio_csv_parsed"
        if not skip_hilbert:
            bounds = _usable_bounds(
                _calculate_bounds(con, None, geometry_name, verbose, table_expr="_gpio_csv_parsed")
            )
            if bounds is not None:
                # Empty geometry sorts last, as on every other path.
                order_by = _geometry_order_by(quote_identifier(geometry_name), bounds)

    # This path computes the bbox from the geometry, so it can vouch for the covering.
    # Report the column rather than let a writer infer it from the name.
    return query, (None if skip_bbox else bbox_name), order_by, geometry_name


def _is_unsupported_wkb_error(e: BaseException) -> bool:
    """Whether ``e`` is DuckDB's message for a WKB type it cannot parse, such as curves.

    DuckDB has no structured field for it, so this is the one place that reads the string.
    """
    return "Unsupported geometry type in WKB" in str(e)


def _conversion_failure(e: Exception, input_file, layer, prefix: str) -> Exception:
    """The error a failed read/convert surfaces as, else ``<prefix>: <text>``.

    Specific cases, in order: unsupported WKB type, not a Parquet file, refused text encoding.
    """
    if _is_unsupported_wkb_error(e):
        from geoparquet_io.core.curved_geometry import unsupported_wkb_error_message

        return GeoParquetError(unsupported_wkb_error_message(input_file, layer, str(e)))
    if classify_failure(e).kind is FailureKind.NOT_PARQUET:
        return not_parquet_file_error(input_file)
    return text_error(e) or GeoParquetError(f"{prefix}: {e}")


def _is_linearizable_curve_error(e, *, is_parquet, linearize_curves):
    """True when ``e`` is DuckDB refusing WKB that gpio may try to linearize.

    Never for Parquet, which has no keep_wkb read, nor with ``--no-linearize-curves``.
    """
    return not is_parquet and linearize_curves and _is_unsupported_wkb_error(e)


def _bounds_with_curve_fallback(
    con,
    input_file,
    geom_column,
    verbose,
    *,
    is_parquet,
    encoding,
    table_expr,
    layer,
    linearize_curves,
    max_angle_deg,
    already_linearized=False,
    open_options=None,
    force_2d=False,
):
    """Return ``(bounds, table_expr)``, linearizing curved sources the pre-scan cannot see.

    ``already_linearized`` must be explicit: ``table_expr`` is also set by GDAL ``open_options``.
    """
    # `layer` only reaches the read when table_expr is None -- a ready-made
    # expression already names its own layer -- but it must reach it then.
    kwargs = {"is_parquet": is_parquet, "encoding": encoding, "layer": layer}
    try:
        bounds = _calculate_bounds(
            con, input_file, geom_column, verbose, table_expr=table_expr, **kwargs
        )
        return bounds, table_expr
    except duckdb.Error as e:
        if already_linearized or not _is_linearizable_curve_error(
            e, is_parquet=is_parquet, linearize_curves=linearize_curves
        ):
            raise
        if verbose:
            debug("Curved geometries detected while measuring bounds; linearizing")
        table_expr = _register_linearized_view(
            con, input_file, layer, geom_column, max_angle_deg, open_options=open_options
        )
        if force_2d:
            table_expr = force_2d_expr(table_expr, geom_column)
        bounds = _calculate_bounds(
            con, input_file, geom_column, verbose, table_expr=table_expr, **kwargs
        )
        return bounds, table_expr


def _text_safe_source(con, input_file, layer, table_expr, text, column_aliases, columns):
    """The source read with its text decoded or checked, or ``table_expr`` as it was.

    A None ``table_expr`` means the bare ``ST_Read``; it stays None with nothing to wrap.
    """
    base = table_expr or _build_st_read_expr(
        input_file, layer, open_options=text.open_options, column_aliases=column_aliases
    )
    safe = text_safe_expr(con, base, text, columns)
    return table_expr if safe is base else safe


def _log_read_plan(secondary_columns, skip_bbox, preserve_existing_bbox, skip_hilbert):
    """Say, in verbose mode, what the spatial conversion's read pass will do."""
    if secondary_columns:
        debug(f"Preserving secondary geometry columns: {secondary_columns}")
    if skip_bbox:
        msg = "Reading input (skipping bbox for native geo types)..."
        if not skip_hilbert:
            msg = "Pass 1: Reading input and applying Hilbert ordering (skipping bbox)..."
    elif preserve_existing_bbox:
        msg = "Reading input (preserving existing bbox)..."
        if not skip_hilbert:
            msg = "Pass 1: Reading input and applying Hilbert ordering (preserving bbox)..."
    else:
        msg = "Reading input and adding bbox column..."
        if not skip_hilbert:
            msg = "Pass 1: Reading input, adding bbox, and applying Hilbert ordering..."
    debug(msg)


def _convert_spatial_path(
    con,
    input_file,
    skip_hilbert,
    verbose,
    is_parquet=False,
    parquet_geometry=None,
    layer=None,
    geoparquet_version=None,
    linearize_curves=True,
    max_angle_deg=None,
    force_linearize=False,
    encoding=None,
    force_2d=False,
):
    """Return ``(query, geometry_info, bbox_covering_column, order_by)``, all None without geometry.

    ``input_file`` is RAW throughout: every helper and SQL builder escapes its own argument.
    """

    # The caller has already validated ``encoding``. Here it becomes GDAL open options, plus
    # a codec when the source's code page is one GDAL cannot recode.
    text = SourceText() if is_parquet else plan_source_text(input_file, encoding)
    open_options = text.open_options

    # Use multi-geometry detection for parquet files
    column_aliases = None
    source_columns = None
    dates = DatetimeRead(open_options)
    if is_parquet:
        geom_info = (
            parquet_geometry
            if parquet_geometry is not None
            else detect_all_geometry_columns(input_file, verbose=verbose)
        )
        geom_column = geom_info["primary"]
        secondary_columns = geom_info["secondary"]
    else:
        source_columns = []
        geom_column, column_aliases = _detect_spatial_geometry(
            con, input_file, verbose, layer, open_options, columns_out=source_columns
        )
        dates = _plan_dates(input_file, open_options, source_columns)
        secondary_columns = []
        geom_info = {
            "primary": geom_column,
            "secondary": [],
            "metadata": {geom_column: {"encoding": "WKB"}} if geom_column else {},
        }

    if geom_column is None:
        return None, None, None, None

    # Curved geometries cannot pass through the ST_Read-based query below, so they are
    # read once via the linearize path and exposed as a view.
    table_expr = None
    linearized = False
    if not is_parquet:
        strategy = _choose_read_strategy(input_file, layer, linearize_curves)
        if strategy == "error":
            from geoparquet_io.core.curved_geometry import unsupported_wkb_error_message

            raise GeoParquetError(
                unsupported_wkb_error_message(input_file, layer, "curved types found in pre-scan")
            )
        if strategy == "linearized" or force_linearize:
            if verbose:
                debug("Curved geometries detected; linearizing via keep_wkb read")
            table_expr = _register_linearized_view(
                con, input_file, layer, geom_column, max_angle_deg, open_options=open_options
            )
            linearized = True
        elif open_options or column_aliases or dates.casts:
            table_expr = _dated_st_read_expr(input_file, layer, dates, column_aliases)

    if force_2d:
        if is_parquet:
            table_expr = _force_2d_parquet_expr(con, input_file, geom_info)
            # The primary column's CRS is reduced by the caller (effective_crs);
            # the secondaries' travel inside geom_info and are reduced here.
            for column in secondary_columns:
                column_meta = geom_info["metadata"].get(column, {})
                if column_meta.get("crs"):
                    column_meta["crs"] = horizontal_crs(column_meta["crs"])
        else:
            table_expr = force_2d_expr(
                table_expr or _build_st_read_expr(input_file, layer, open_options=open_options),
                geom_column,
            )

    if is_parquet:
        source = table_expr or f"read_parquet({sql_path(input_file)})"
        read = resolve_geometry_read(con, source, geom_column, relation=True)
        if read.kind == "wkb":
            table_expr = f"(SELECT * REPLACE ({read.shape_expr} AS {read.quoted}) FROM {source})"

    # Determine if bbox should be skipped for this version
    skip_bbox = should_skip_bbox(geoparquet_version)

    # Check for existing bbox column if input is parquet
    existing_bbox_col = None
    preserve_existing_bbox = False
    bbox_info = {"has_bbox_metadata": False}
    if is_parquet:
        bbox_info = check_bbox_structure(input_file, verbose=False)
        if bbox_info["has_bbox_column"]:
            existing_bbox_col = bbox_info["bbox_column_name"]
            if skip_bbox:
                # For 2.0/parquet-geo-only: remove bbox (not needed for native geo types)
                progress(
                    f"Removing bbox column '{existing_bbox_col}' (not needed for native geo types)"
                )
            else:
                # For 1.x: preserve existing valid bbox column
                preserve_existing_bbox = True
                if verbose:
                    debug(f"Preserving existing bbox column: {existing_bbox_col}")

    geom_encoding = geom_info["metadata"].get(geom_column, {}).get("encoding", "WKB")
    bounds = None
    if not skip_hilbert:
        read_expr = table_expr
        bounds, table_expr = _bounds_with_curve_fallback(
            con,
            input_file,
            geom_column,
            verbose,
            is_parquet=is_parquet,
            encoding=geom_encoding,
            table_expr=table_expr,
            layer=layer,
            linearize_curves=linearize_curves,
            max_angle_deg=max_angle_deg,
            already_linearized=linearized,
            open_options=open_options,
            force_2d=force_2d,
        )
        bounds = _usable_bounds(bounds)
        # The fallback swaps in the linearized view when bounds hit curves.
        linearized = linearized or table_expr is not read_expr
        skip_hilbert = bounds is None

    if verbose:
        _log_read_plan(secondary_columns, skip_bbox, preserve_existing_bbox, skip_hilbert)

    # DuckDB would silently rename the computed bbox if an input column had its name, leaving
    # the covering on the wrong one. A linearized view is a different source, so bind it again.
    if not is_parquet:
        table_expr = _text_safe_source(
            con, input_file, layer, table_expr, text, column_aliases, source_columns
        )
        source_columns = decoded_names([name for name, _ in source_columns], text)
    bbox_name = "bbox"
    if not skip_bbox and not preserve_existing_bbox:
        if is_parquet or linearized:
            source_expr = table_expr or f"read_parquet({sql_path(input_file)})"
            source_columns = _get_query_columns(con, f"SELECT * FROM {source_expr}")
        # A curve retry resolves the name again; it was announced the first time.
        bbox_name = resolve_bbox_name(
            source_columns, geoparquet_version, announce=not force_linearize
        )

    query, order_by = _build_conversion_query(
        input_file,
        geom_column,
        skip_hilbert,
        bounds,
        is_parquet=is_parquet,
        layer=layer,
        skip_bbox=skip_bbox,
        existing_bbox_col=existing_bbox_col,
        preserve_existing_bbox=preserve_existing_bbox,
        encoding=geom_encoding,
        table_expr=table_expr,
        bbox_name=bbox_name,
    )

    # Declare a covering only if gpio computed the column in this query or the input's
    # metadata declared it. A column that merely looks like a bbox does not count.
    if skip_bbox:
        bbox_covering_column = None
    elif preserve_existing_bbox:
        bbox_covering_column = existing_bbox_col if bbox_info["has_bbox_metadata"] else None
    else:
        bbox_covering_column = bbox_name

    return query, geom_info, bbox_covering_column, order_by


def _carry_input_kv_metadata(arrow_table, input_file: str, verbose: bool):
    """Put a Parquet source's non-geo KV keys on the table its query built.

    DuckDB returns no schema metadata. A key the table already has wins.
    """
    preserved = read_preserved_kv_metadata(input_file, verbose=verbose)
    if not preserved:
        return arrow_table
    metadata = {k.encode("utf-8"): v.encode("utf-8") for k, v in preserved.items()}
    metadata.update(arrow_table.schema.metadata or {})
    return arrow_table.replace_schema_metadata(metadata)


def _described_read(arrow_table, geometry_column, input_edges, detected_crs):
    """``arrow_table`` with the block a read describes it by (see the call site)."""
    geo = compose_geo_block(
        SchemaSource(arrow_table.schema),
        GeoBlockOptions(
            geometry_column=geometry_column,
            version=version_to_describe(arrow_table.schema),
            describe=True,
            covering=None,
            column_edges={geometry_column: input_edges} if input_edges else None,
            crs=KEEP_CRS if detected_crs is None else detected_crs,
            stats={geometry_column: {"geometry_types": []}},
        ),
    )
    return with_geo_block(arrow_table, geo)


@uses_aws_profile
def read_spatial_to_arrow(
    input_file,
    *,
    verbose=False,
    wkt_column=None,
    lat_column=None,
    lon_column=None,
    delimiter=None,
    crs="EPSG:4326",
    skip_invalid=False,
    profile=None,
    geometry_column=BUILT_GEOMETRY_COLUMN,
    layer=None,
    repair_geometry=True,
    linearize_curves=True,
    max_angle_deg=None,
    encoding=None,
    force_2d=False,
):
    """Read a geospatial file, returning ``(arrow_table, crs_projjson, geometry_column_name)``.

    The returned name can differ from ``geometry_column``. No Hilbert sort or bbox is applied.
    """
    _validate_max_angle(max_angle_deg)
    validate_source_encoding(encoding, is_parquet=_is_parquet_file(input_file))
    configure_verbose(verbose)

    # Validate profile is only used with S3
    validate_profile_for_urls(profile, input_file)

    # Show progress for remote files
    show_remote_read_message(input_file, verbose=False)

    # RAW path: every SQL interpolation escapes it through sql_path.
    input_url = _input_url(input_file, verbose)

    # Check input file type
    is_csv = _is_csv_file(input_file)
    is_parquet = _is_parquet_file(input_file)

    # Check for partitioned parquet input (not supported)
    if is_parquet and is_partition_path(input_file):
        require_single_file(input_file, "read_spatial_to_arrow")

    # Determine CRS
    user_specified_crs = not crs_equal(crs, "EPSG:4326")
    detected_crs = None

    lifetime = ExitStack()
    con = lifetime.enter_context(
        scoped_bounded_connection(
            load_spatial=True,
            load_httpfs=needs_httpfs(input_file),
            preserve_insertion_order=True,
            per_thread=_EAGER_BYTES_PER_THREAD,
            verbose=verbose,
        )
    )

    try:
        # A plain Parquet file with WKT or lat/lon columns reads like a CSV.
        # Detected once and handed on, so neither path re-reads the footer.
        parquet_geometry = detect_all_geometry_columns(input_file, verbose) if is_parquet else None
        parquet_geom_column = _carried_geometry_name(parquet_geometry)
        parquet_tabular = (
            _detect_parquet_tabular_geometry(
                con, input_url, parquet_geom_column, wkt_column, lat_column, lon_column, verbose
            )
            if is_parquet
            else None
        )
        tabular = is_csv or parquet_tabular is not None

        if user_specified_crs:
            if not tabular:
                raise InvalidParameterError(
                    "crs",
                    f"only valid for CSV/TSV files and Parquet lat/lon or WKT columns. "
                    f"For {os.path.splitext(input_file)[1]} files, CRS is read from the file metadata.",
                )
            detected_crs = projjson_for_label(crs)
            if verbose:
                debug(f"Using user-specified CRS: {crs}")
        elif tabular:
            # CSV with default CRS - detected_crs stays None
            pass
        elif is_parquet:
            # RAW path: crs_of escapes its own argument. Name the primary: with no geo block, a
            # secondary column earlier in the schema would lend it its CRS.
            crs_from_file = crs_of(input_file, verbose=verbose, geometry_column=parquet_geom_column)
            if crs_from_file and not is_default_crs(crs_from_file):
                # Repair or reject here: the API write path copies this CRS to the output verbatim.
                detected_crs = normalize_projjson_crs(crs_from_file, input_file)
                if verbose:
                    debug(f"Preserving input CRS: {_format_crs_display(detected_crs)}")
            _warn_about_all_srids(input_file, parquet_geometry["metadata"])
        else:
            # Spatial files - detect CRS
            crs_from_file = detect_crs_from_spatial_file(input_file, con, verbose=verbose)
            if crs_from_file is None:
                if _is_geojson_file(input_file):
                    # RFC 7946: GeoJSON is always WGS84/EPSG:4326
                    if verbose:
                        debug("GeoJSON file with no detected CRS, assuming WGS84 per RFC 7946")
                else:
                    raise GeoParquetError(
                        f"No CRS found in input file: {input_file}. "
                        f"Spatial files (GeoPackage, Shapefile, GeoJSON, etc.) must have a defined CRS."
                    )
            if crs_from_file is not None and not is_default_crs(crs_from_file):
                detected_crs = normalize_projjson_crs(crs_from_file, input_file)
                if verbose:
                    debug(f"Detected input CRS: {_format_crs_display(detected_crs)}")
        if force_2d:
            # Z is gone, so a compound "horizontal + height" CRS must not
            # describe the output; keep only its horizontal component.
            detected_crs = horizontal_crs(detected_crs)

        # A tabular source can take the requested name, and reports back the one it used,
        # which a collision may have moved aside.
        if parquet_tabular is not None:
            arrow_table, geometry_column = _tabular_geometry_to_arrow(
                con,
                parquet_tabular,
                skip_invalid,
                verbose,
                force_2d=force_2d,
                geometry_name=geometry_column or BUILT_GEOMETRY_COLUMN,
            )
        elif is_csv:
            arrow_table, geometry_column = _read_csv_to_arrow(
                con,
                input_url,
                delimiter,
                wkt_column,
                lat_column,
                lon_column,
                skip_invalid,
                verbose,
                encoding=encoding,
                force_2d=force_2d,
                geometry_name=geometry_column or BUILT_GEOMETRY_COLUMN,
            )
        else:
            # Reports the name it used, not the requested one: the repair below and the
            # returned Table key off it.
            arrow_table, geometry_column = _read_spatial_to_arrow(
                con,
                input_file,
                verbose,
                is_parquet=is_parquet,
                parquet_geom_column=parquet_geom_column,
                layer=layer,
                linearize_curves=linearize_curves,
                max_angle_deg=max_angle_deg,
                encoding=encoding,
                force_2d=force_2d,
            )

        # No geometry found — read as plain table
        if arrow_table is None:
            if is_parquet:
                table_expr = f"read_parquet({sql_path(input_url)})"
            elif is_csv:
                table_expr = _build_csv_read_expr(input_url, delimiter, encoding=encoding)
            else:
                # Spatial formats (GeoJSON, Shapefile, GeoPackage, etc.)
                table_expr = _plain_st_read_expr(input_file, encoding, layer, con=con)
            arrow_table = con.sql(f"SELECT * FROM {table_expr}").arrow().read_all()
            if is_parquet:
                arrow_table = _carry_input_kv_metadata(arrow_table, input_file, verbose)
            return arrow_table, None, None

        # Non-planar edges skip the planar repair. The read renamed the column to "geometry",
        # so look the declaration up under the input's own name.
        input_edges = None
        if is_parquet:
            edges_by_col = collect_nonplanar_edges(input_file)
            input_edges = edges_by_col.get(parquet_geom_column or geometry_column)
        if arrow_table.num_rows > 0:
            arrow_table, _ = repair_arrow_table_geometry(
                arrow_table, geometry_column, repair=repair_geometry, nonplanar_edges=input_edges
            )

        # The query returns bare WKB with no metadata, so describe the geometry column, CRS and
        # edges here. This is not an output decision: the write funnels compose again.
        if geometry_column in arrow_table.column_names:
            arrow_table = _described_read(arrow_table, geometry_column, input_edges, detected_crs)
        if is_parquet:
            arrow_table = _carry_input_kv_metadata(arrow_table, input_file, verbose)
        return arrow_table, detected_crs, geometry_column

    except duckdb.IOException as e:
        error_msg = str(e)
        if is_remote_url(input_file):
            hints = get_remote_error_hint(e, input_file)
            raise RemoteAccessError(
                input_file, f"Failed to read remote file. {hints}. Original error: {error_msg}"
            ) from e
        raise GeoParquetError(f"Failed to read input file: {error_msg}") from e

    except duckdb.BinderException as e:
        raise GeometryError(f"Invalid geometry data: {str(e)}") from e

    except GeoParquetError:
        # Already actionable (e.g. the curved-geometry message from the
        # linearize path) — don't wrap it a second time.
        raise

    except Exception as e:
        raise _conversion_failure(e, input_file, layer, "Reading failed") from e

    finally:
        lifetime.close()
        _collect_after_read(con, is_csv, is_parquet)


def _collect_after_read(con, is_csv, is_parquet):
    # Do the GDAL cleanup only when closing destroys the database.
    if not is_csv and not is_parquet and not _is_shared_connection(con):
        gc.collect()


def _read_csv_to_arrow(
    con,
    input_url,
    delimiter,
    wkt_column,
    lat_column,
    lon_column,
    skip_invalid,
    verbose,
    encoding=None,
    force_2d=False,
    geometry_name=BUILT_GEOMETRY_COLUMN,
):
    """``(table, geometry column)`` with geometry as WKB; ``(None, None)`` if none."""
    geom_info = _detect_csv_geometry_column(
        con, input_url, delimiter, wkt_column, lat_column, lon_column, verbose, encoding=encoding
    )
    if geom_info is None:
        warn("No geometry columns found in CSV/TSV. Reading as plain table.")
        return None, None
    return _tabular_geometry_to_arrow(
        con, geom_info, skip_invalid, verbose, force_2d=force_2d, geometry_name=geometry_name
    )


def _tabular_geometry_to_arrow(
    con, geom_info, skip_invalid, verbose, force_2d=False, geometry_name=BUILT_GEOMETRY_COLUMN
):
    """``(table, geometry column)``: WKB geometry built from WKT or lat/lon columns.

    The column takes ``geometry_name`` unless a carried source column already has it.
    """
    geom_info["force_2d"] = force_2d

    # Validate geometry
    if geom_info["type"] == "wkt":
        if verbose:
            progress(f"Using WKT column: {geom_info['wkt_column']}")
        _validate_wkt_and_check_crs(
            con, geom_info["csv_read"], geom_info["wkt_column"], skip_invalid, verbose
        )
    else:
        if verbose:
            progress(f"Using lat/lon columns: {geom_info['lat_column']}, {geom_info['lon_column']}")
        _validate_latlon_ranges(
            con, geom_info["csv_read"], geom_info["lat_column"], geom_info["lon_column"], verbose
        )

    geometry_name = _resolve_tabular_geometry_name(
        _csv_carried_columns(geom_info), base=geometry_name
    )
    # The CLI's own query, so both keep a row that has no coordinates.
    query, _ = _build_csv_conversion_query(
        geom_info,
        skip_hilbert=True,
        bounds=None,
        skip_invalid=skip_invalid,
        skip_bbox=True,
        geometry_name=geometry_name,
    )
    quoted_geometry = quote_identifier(geometry_name)
    query = f"SELECT * REPLACE ({as_wkb_sql(quoted_geometry)} AS {quoted_geometry}) FROM ({query})"

    result = con.sql(query)
    return result.arrow().read_all(), geometry_name


def _read_spatial_to_arrow(
    con,
    input_file,
    verbose,
    is_parquet=False,
    parquet_geom_column=None,
    layer=None,
    linearize_curves=True,
    max_angle_deg=None,
    encoding=None,
    force_2d=False,
):
    """``(table, geometry column)`` with geometry as WKB; ``(None, None)`` if there is none.

    ``input_file`` is RAW; every helper escapes its own argument.
    """
    text = SourceText() if is_parquet else plan_source_text(input_file, encoding)
    open_options = text.open_options
    column_aliases = None
    columns = []
    if is_parquet:
        # Already detected by the caller for a Parquet source (see
        # read_spatial_to_arrow); detecting again costs a second footer read.
        geom_column = parquet_geom_column
    else:
        geom_column, column_aliases = _detect_spatial_geometry(
            con, input_file, verbose, layer, open_options, columns_out=columns
        )
    if geom_column is None:
        warn("No geometry column found in input file. Reading as plain table.")
        return None, None
    quoted_geom = quote_identifier(geom_column)

    if is_parquet:
        table_expr = f"read_parquet({sql_path(input_file)})"
    else:
        strategy = _choose_read_strategy(input_file, layer, linearize_curves)
        if strategy == "error":
            from geoparquet_io.core.curved_geometry import unsupported_wkb_error_message

            raise GeoParquetError(
                unsupported_wkb_error_message(input_file, layer, "curved types found in pre-scan")
            )
        if strategy == "linearized":
            if verbose:
                debug("Curved geometries detected; linearizing via keep_wkb read")
            return _read_spatial_linearized(
                con,
                input_file,
                layer,
                geom_column,
                max_angle_deg,
                open_options=open_options,
                force_2d=force_2d,
            )
        dates = _plan_dates(input_file, open_options, columns)
        table_expr = text_safe_expr(
            con, _dated_st_read_expr(input_file, layer, dates, column_aliases), text, columns
        )

    # Convert geometry to WKB for geoarrow compatibility
    geometry_expr = quoted_geom
    if force_2d:
        if is_parquet:
            geometry_expr, _native = _parquet_geometry_expr(con, table_expr, geom_column)
        geometry_expr = f"ST_Force2D({geometry_expr})"
    query = f"""
        SELECT * EXCLUDE ({quoted_geom}),
               {as_wkb_sql(geometry_expr)} AS {quoted_geom}
        FROM {table_expr}
    """

    try:
        return _name_built_geometry(con.sql(query).arrow().read_all())
    except duckdb.Error as e:
        # DuckDB's GEOMETRY type cannot hold curves, so linearize them at the WKB boundary. This
        # covers formats the pre-scan skips, such as FileGDB; Parquet has no keep_wkb read.
        if not _is_linearizable_curve_error(
            e, is_parquet=is_parquet, linearize_curves=linearize_curves
        ):
            raise
        if verbose:
            debug("Curved geometries detected; linearizing via keep_wkb read")
        return _read_spatial_linearized(
            con,
            input_file,
            layer,
            geom_column,
            max_angle_deg,
            open_options=open_options,
            force_2d=force_2d,
        )


def _name_built_geometry(table):
    """``(table, name)``: the last column, the geometry, under the name gpio builds it with."""
    *carried, _source_name = table.column_names
    name = _resolve_tabular_geometry_name(carried)
    return table.rename_columns([*carried, name]), name


#: Rows per batch for the linearized read. Keep it small: stroking turns an arc into
#: ~90 vertices, and DuckDB's default of 1,000,000 returns most files as one batch.
_LINEARIZE_BATCH_ROWS = 20_000


class _LinearizedRead:
    """A ``keep_wkb`` read whose curved WKB is stroked batch by batch.

    Geometry keeps its source Arrow type: ``pa.binary()`` caps a column at 2 GB of blobs.
    """

    def __init__(self, con, input_file, layer, geom_column, max_angle_deg=None, open_options=None):
        from geoparquet_io.core.linearize import DEFAULT_MAX_ANGLE_DEG

        self.con = con
        self.open_options = open_options
        # RAW path: _build_st_read_expr escapes it, and error messages quote it back.
        self.input_file = input_file
        self.layer = layer
        self.max_angle_deg = DEFAULT_MAX_ANGLE_DEG if max_angle_deg is None else max_angle_deg
        # DuckDB invalidates a streaming result on the connection's next statement, so the read has
        # its own cursor. arrow_large_buffer_size is GLOBAL and survives the cursor.
        self._cursor = _child_cursor(self.con)
        self._reader = None
        with ExitStack() as on_failure:
            on_failure.callback(self.close)
            self._reader = self._open_reader()
            self.schema = self._reader.schema
            self.wkb_col = geom_column if geom_column in self.schema.names else _ST_READ_WKB_COLUMN
            if self.wkb_col not in self.schema.names:
                raise GeoParquetError(
                    f"keep_wkb read of {input_file} exposes no '{geom_column}' column"
                )
            on_failure.pop_all()
        self.linearized = 0
        self.arcs = 0

    def close(self):
        """Release the reader, and the file it holds open, before the cursor that owns it."""
        with closing(self._cursor):
            if self._reader is not None:
                self._reader.close()

    def _open_reader(self):
        return self._cursor.sql(
            "SELECT * FROM "
            + _build_st_read_expr(
                self.input_file, self.layer, keep_wkb=True, open_options=self.open_options
            )
        ).to_arrow_reader(batch_size=_LINEARIZE_BATCH_ROWS)

    def batches(self):
        """Yield the source's record batches with curved WKB stroked in place."""
        import pyarrow as pa

        idx = self.schema.get_field_index(self.wkb_col)
        wkb_type = self.schema.field(idx).type
        for batch in self._reader:
            columns = list(batch.columns)
            check_arrow_text(batch)
            columns[idx] = pa.array(
                [self._linearize(value) for value in batch.column(idx).to_pylist()],
                type=wkb_type,
            )
            yield pa.RecordBatch.from_arrays(columns, schema=batch.schema)
        self._report()

    def _linearize(self, value):
        from geoparquet_io.core.curved_geometry import unsupported_wkb_error_message
        from geoparquet_io.core.linearize import (
            LinearizeError,
            contains_curved_wkb,
            linearize_wkb_stats,
        )

        if value is None or not contains_curved_wkb(value):
            return value  # NULL, or linear at the top level: keep the bytes as-is
        try:
            linear, changed, arcs = linearize_wkb_stats(value, self.max_angle_deg)
        except LinearizeError as e:
            # The surface family (POLYHEDRALSURFACE/TIN/TRIANGLE) or malformed blobs.
            raise GeoParquetError(
                unsupported_wkb_error_message(self.input_file, self.layer, str(e))
            ) from e
        self.linearized += changed
        self.arcs += arcs
        return linear

    def _report(self):
        if not self.linearized:
            return
        warn(
            f"Linearized {self.linearized} curved "
            f"geometr{'y' if self.linearized == 1 else 'ies'} "
            f"({self.arcs} arc{'' if self.arcs == 1 else 's'} stroked at <= "
            f"{self.max_angle_deg} degrees per segment); GeoParquet cannot "
            "represent curves."
        )


def _read_spatial_linearized(
    con,
    input_file,
    layer,
    geom_column,
    max_angle_deg=None,
    read=None,
    open_options=None,
    force_2d=False,
):
    """Linearized read shaped like :func:`_read_spatial_to_arrow`'s normal path.

    ``input_file`` is a RAW path (see :class:`_LinearizedRead`).
    """
    import pyarrow as pa

    read = read or _LinearizedRead(
        con, input_file, layer, geom_column, max_angle_deg, open_options=open_options
    )
    with closing(read):
        table = pa.Table.from_batches(list(read.batches()), schema=read.schema)

    # Round-trip through DuckDB: validates the stroked WKB and yields the same
    # WKB-encoded geometry column shape as the normal read path.
    con.register("_gpio_linearized_src", table)
    quoted_wkb = quote_identifier(read.wkb_col)
    geometry_expr = f"{geom_from_wkb_sql(quoted_wkb)}"
    if force_2d:
        geometry_expr = f"ST_Force2D({geometry_expr})"
    result = con.sql(
        f"SELECT * EXCLUDE ({quoted_wkb}), "
        f"{as_wkb_sql(geometry_expr)} AS {quoted_wkb} "
        f"FROM _gpio_linearized_src"
    )
    return _name_built_geometry(result.arrow().read_all())


def _register_linearized_view(
    con, input_file, layer, geom_column, max_angle_deg=None, read=None, open_options=None
):
    """Stream a linearized read into a temp relation shaped like ST_Read's output.

    Returns its name. Batches are inserted one at a time, so DuckDB can spill the data to disk.
    """
    import pyarrow as pa

    read = read or _LinearizedRead(
        con, input_file, layer, geom_column, max_angle_deg, open_options=open_options
    )
    quoted_wkb = quote_identifier(read.wkb_col)
    select = (
        f"SELECT * REPLACE ({geom_from_wkb_sql(quoted_wkb)} AS {quoted_wkb}) "
        "FROM _gpio_linearized_batch"
    )
    created = False
    with closing(read):
        con.execute("DROP TABLE IF EXISTS _gpio_linearized")
        for batch in read.batches():
            table = pa.Table.from_batches([batch], schema=read.schema)
            con.register("_gpio_linearized_batch", table)
            if created:
                con.execute(f"INSERT INTO _gpio_linearized {select}")
            else:
                con.execute(f"CREATE TEMP TABLE _gpio_linearized AS {select}")
                created = True
            con.unregister("_gpio_linearized_batch")

    if not created:
        # A source with no batches at all still needs a relation of the right
        # shape for the conversion query to select from.
        con.register("_gpio_linearized_batch", read.schema.empty_table())
        con.execute(f"CREATE TEMP TABLE _gpio_linearized AS {select}")
        con.unregister("_gpio_linearized_batch")
    return "_gpio_linearized"


def _srid_is(srid: int, crs) -> bool:
    """Whether ``srid`` names ``crs``, which may have no id of its own."""
    label = f"EPSG:{srid}"
    if crs_equal(crs, label):
        return True
    try:
        return crs_equal(crs, projjson_for_label(label))
    except GeoParquetError:
        return False  # Not an EPSG code.


def _warn_about_all_srids(parquet_file: str, listed: Collection[str]) -> None:
    """:func:`_warn_about_srids` for the ``listed`` columns and every native one."""
    for name in dict.fromkeys([*listed, *detect_native_geometry_columns(parquet_file)]):
        _warn_about_srids(parquet_file, name)


def _warn_about_srids(parquet_file: str, geometry_column: str) -> None:
    """Warn when the stored geometry values name an SRID that the output's CRS does not carry."""
    # The rows `check spec` samples: extended WKB comes from the writer, so every row has it.
    found = find_extended_wkb(parquet_file, geometry_column, DEFAULT_SPEC_SAMPLE_ROWS)
    if found.unread:
        warn(f"Could not look for SRIDs in the geometry values: {found.unread}")
    if not found.srids:
        return
    unknown = source_crs_is_unknown(parquet_file, geometry_column)
    declared = crs_of(parquet_file, geometry_column=geometry_column, quiet=True)
    crs = None if unknown else declared or CRS_ABSENT
    if all(_srid_is(srid, crs) or _srid_is(srid, horizontal_crs(crs)) for srid in found.srids):
        return
    if unknown:
        says = "the file does not say which CRS it uses. The output does not either"
    elif declared:
        name = _format_crs_display(declared)
        says = f"the file declares {name}. The output keeps {name}"
    else:
        says = "the file declares no other CRS than the default, OGC:CRS84. The output keeps that"
    message = (
        f"The values in column '{geometry_column}' name "
        f"SRID{'s' if len(found.srids) > 1 else ''} {', '.join(map(str, found.srids))}, "
        f"but {says} and drops the SRID."
    )
    # reproject relabels the primary geometry only.
    if len(found.srids) == 1 and geometry_column == primary_geometry_column(parquet_file):
        label = f"EPSG:{found.srids[0]}"
        with suppress(GeoParquetError):  # Raised when it is not an EPSG code.
            projjson_for_label(label)
            message += (
                " If the SRID is right, declare it on the output with 'gpio convert reproject "
                f"OUTPUT NEW_FILE --src-crs {label} --dst-crs {label}'."
            )
    warn(message)


def _determine_effective_crs(
    input_file: str,
    crs: str,
    is_csv: bool,
    is_parquet: bool,
    con,
    verbose: bool,
    geometry_column: str | None = None,
) -> dict | None:
    """Determine the output CRS; ``is_csv`` is true for any source whose geometry gpio builds.

    Name the ``geometry_column``: with no ``geo`` block, a secondary's CRS could answer first.
    """
    user_specified_crs = not crs_equal(crs, "EPSG:4326")

    if user_specified_crs:
        if not is_csv:
            raise InvalidParameterError(
                "crs",
                f"only valid for CSV/TSV files and Parquet lat/lon or WKT columns. "
                f"For {os.path.splitext(input_file)[1]} files, CRS is read from the file metadata.",
            )
        if verbose:
            debug(f"Using user-specified CRS: {crs}")
        return projjson_for_label(crs)

    if is_csv:
        return None  # CSV with default CRS

    if is_parquet:
        # RAW path: crs_of escapes its own argument.
        detected = crs_of(input_file, verbose=verbose, geometry_column=geometry_column)
        if not detected or is_default_crs(detected):
            return None
        # Repair or reject invalid PROJJSON, which would be copied verbatim into the output. Keep
        # this after the default check: gpio itself makes id-only default CRSs.
        detected = normalize_projjson_crs(detected, input_file)
        if verbose:
            debug(f"Preserving input CRS: {_format_crs_display(detected)}")
        return detected

    # Spatial files (GPKG, GeoJSON, Shapefile) - CRS must be present
    detected = detect_crs_from_spatial_file(input_file, con, verbose=verbose)
    if detected is None:
        if _is_geojson_file(input_file):
            # RFC 7946: GeoJSON is always WGS84/EPSG:4326
            if verbose:
                debug("GeoJSON file with no detected CRS, assuming WGS84 per RFC 7946")
            return None
        raise GeoParquetError(
            f"No CRS found in input file: {input_file}. "
            f"Spatial files (GeoPackage, Shapefile, GeoJSON, etc.) must have a defined CRS."
        )
    if is_default_crs(detected):
        if verbose:
            debug("Input has default CRS (WGS84), not writing explicit CRS")
        return None

    detected = normalize_projjson_crs(detected, input_file)
    if verbose:
        debug(f"Detected input CRS: {_format_crs_display(detected)}")
    return detected


def _validate_output_metadata(output_file: str):
    """Cheap metadata-level validation of the final output; None if it can't run."""
    from geoparquet_io.core.validate import validate_geoparquet

    try:
        return validate_geoparquet(output_file, validate_data=False)
    except Exception as e:  # never let the report step fail the conversion
        debug(f"Post-conversion validation could not run: {e}")
        return None


def _failed_checks(result) -> str:
    """What a validation found wrong, or an empty string."""
    from geoparquet_io.core.validate import CheckStatus

    if result is None or result.is_valid:
        return ""
    failed = dict.fromkeys(c.message for c in result.checks if c.status is CheckStatus.FAILED)
    return "; ".join(failed)


def _invalid_output_error(failed: str, outcome: str) -> ValidationError:
    """The error for output that failed validation; ``outcome`` is its last line."""
    return ValidationError(
        f"The output did not pass GeoParquet metadata validation: {failed}. "
        "Correct the metadata of the input, or drop it with "
        f"--geoparquet-version parquet-geo-only.\n{outcome}"
    )


def _report_conversion_results(output_file: str, start_time: float, is_geo: bool, result) -> None:
    """Report timing, file size and the validation ``result``, None if none ran."""
    progress(f"Done in {time.time() - start_time:.1f}s")
    size = "" if is_remote_url(output_file) else f" ({format_size(os.path.getsize(output_file))})"
    progress(f"Output: {output_file}{size}")

    if not is_geo:
        success("✓ Converted to optimized Parquet (no geometry)")
    elif result is None:
        progress("Conversion complete (run 'gpio check spec' to validate)")
    elif failed := _failed_checks(result):
        raise _invalid_output_error(
            failed, f"It is kept at {output_file}: run 'gpio check spec' on it."
        )
    else:
        success("✓ Output passes GeoParquet validation (metadata checks)")


@uses_aws_profile
def convert_to_geoparquet(
    input_file,
    output_file,
    skip_hilbert=False,
    verbose=False,
    compression=None,
    compression_level=None,
    row_group_rows=None,
    row_group_size_mb=None,
    wkt_column=None,
    lat_column=None,
    lon_column=None,
    delimiter=None,
    layer=None,
    crs="EPSG:4326",
    skip_invalid=False,
    allow_no_geometry=False,
    profile=None,
    geoparquet_version=None,
    repair_geometry=True,
    linearize_curves=True,
    max_angle_deg=None,
    memory_limit=None,
    encoding=None,
    force_2d=False,
):
    """Convert a vector file, CSV or Parquet to GeoParquet, Hilbert-sorted with a bbox by default.

    Alters geometry by default: ``repair_geometry`` repairs it, ``linearize_curves`` strokes arcs.
    """
    _validate_max_angle(max_angle_deg)
    validate_source_encoding(encoding, is_parquet=_is_parquet_file(input_file))
    configure_verbose(verbose)
    start_time = time.time()

    validate_profile_for_urls(profile, input_file, output_file)
    show_remote_read_message(input_file, verbose=False)
    input_url = _input_url(input_file, verbose)
    validate_output_path(output_file, verbose)
    # The write facade sees the staged path, so it cannot tell.
    if is_same_file_path(input_file, output_file):
        raise GeoParquetError(f"Cannot overwrite input file: {output_file}")

    progress(f"Converting {input_file}...")

    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_file))
    is_csv = _is_csv_file(input_file)
    is_parquet = _is_parquet_file(input_file)

    if is_parquet and is_partition_path(input_file):
        require_single_file(input_file, "convert")

    try:
        # Auto mode preserves a parquet input's GeoParquet version and upgrades
        # native-geo-only inputs to 2.0; the 1.1 default would strip native types.
        geoparquet_version = resolve_output_geoparquet_version(
            geoparquet_version, input_file=input_file if is_parquet else None, verbose=verbose
        )

        # A plain Parquet file with WKT or lat/lon columns converts as a CSV would. Its geometry
        # columns are read once here and handed to whichever path runs.
        parquet_geometry = detect_all_geometry_columns(input_file, verbose) if is_parquet else None
        parquet_tabular = (
            _detect_parquet_tabular_geometry(
                con,
                input_url,
                _carried_geometry_name(parquet_geometry),
                wkt_column,
                lat_column,
                lon_column,
                verbose,
            )
            if is_parquet
            else None
        )
        tabular = is_csv or parquet_tabular is not None

        effective_crs = _determine_effective_crs(
            input_file,
            crs,
            tabular,
            is_parquet,
            con,
            verbose,
            geometry_column=_carried_geometry_name(parquet_geometry),
        )
        if parquet_geometry and not tabular:
            _warn_about_all_srids(input_file, parquet_geometry["metadata"])
        if force_2d:
            # Same as the Arrow path: no Z, no vertical CRS component.
            effective_crs = horizontal_crs(effective_crs)

        # With --skip-hilbert, curves the pre-scan cannot see first fail at the write, so linearize
        # and convert once more. Each attempt derives its version and CRS from the outer values.
        def _convert_once(force_linearize):
            output_version = geoparquet_version
            output_crs = effective_crs
            if parquet_tabular is not None:
                query, bbox_covering_column, order_by, geometry_column = _convert_tabular_path(
                    con,
                    parquet_tabular,
                    crs,
                    skip_hilbert,
                    skip_invalid,
                    verbose,
                    geoparquet_version=geoparquet_version,
                    force_2d=force_2d,
                )
                geometry_info = _tabular_geometry_info(geometry_column)
            elif is_csv:
                query, bbox_covering_column, order_by, geometry_column = _convert_csv_path(
                    con,
                    input_url,
                    delimiter,
                    wkt_column,
                    lat_column,
                    lon_column,
                    crs,
                    skip_hilbert,
                    skip_invalid,
                    verbose,
                    geoparquet_version=geoparquet_version,
                    encoding=encoding,
                    force_2d=force_2d,
                )
                geometry_info = _tabular_geometry_info(geometry_column)
            else:
                query, geometry_info, bbox_covering_column, order_by = _convert_spatial_path(
                    con,
                    input_file,
                    skip_hilbert,
                    verbose,
                    is_parquet=is_parquet,
                    parquet_geometry=parquet_geometry,
                    layer=layer,
                    geoparquet_version=geoparquet_version,
                    linearize_curves=linearize_curves,
                    max_angle_deg=max_angle_deg,
                    force_linearize=force_linearize,
                    encoding=encoding,
                    force_2d=force_2d,
                )

            # No geometry detected — error unless explicitly allowed
            has_geometry = query is not None
            if not has_geometry:
                if not allow_no_geometry:
                    raise GeoParquetError(
                        "No geometry column detected in input file. "
                        "Expected a geometry column (e.g. 'geom', 'geometry', 'wkb_geometry', "
                        "'shape'), a WKT column, or latitude/longitude columns. "
                        "Name the columns with --lat-column/--lon-column or --wkt-column, "
                        "or use --allow-no-geometry to convert as plain Parquet without "
                        "GeoParquet metadata."
                    )

                # Error if Hilbert sorting was requested but no geometry found
                if not skip_hilbert:
                    raise GeoParquetError(
                        "Cannot apply Hilbert sorting - no geometry column found. "
                        "Use --skip-hilbert if you want to convert without spatial indexing."
                    )

                warn(
                    "No geometry column detected. "
                    "Converting as plain Parquet without GeoParquet metadata."
                )
                query = _build_plain_select_query(
                    input_url,
                    is_parquet=is_parquet,
                    is_csv=is_csv,
                    delimiter=delimiter,
                    encoding=encoding,
                    con=con,
                    layer=layer,
                )
                output_version = "parquet-geo-only"
                output_crs = None

            # Repair before the write strategy converts to WKB. ST_MakeValid never expands a
            # geometry's envelope, so a bbox computed upstream stays correct.
            if has_geometry:
                geom_col = geometry_info["primary"]
                # Only a Parquet input can declare non-planar edges, and they skip the planar
                # repair, which would corrupt spherical shapes.
                input_edges = (
                    collect_nonplanar_edges(input_file).get(geom_col) if is_parquet else None
                )
                query = repair_query_geometry(
                    con, query, geom_col, repair=repair_geometry, nonplanar_edges=input_edges
                )
                # Sort last: DuckDB keeps an ORDER BY in a COUNT subquery, so the repair count
                # would sort the whole input again, outside the write's memory limit.
                query = _apply_order(query, order_by)

                # An input `crs` spelling out the default never reaches `apply_output_crs` here, so
                # emit its note from the same helper.
                column_metadata = (geometry_info or {}).get("metadata", {})
                note_default_crs_normalized(column_metadata.get(geom_col, {}).get("crs"))
                # The primary's CRS is repaired above; a secondary's is copied from here.
                for name, entry in column_metadata.items():
                    declared = entry.get("crs")
                    if name != geom_col and declared and not is_default_crs(declared):
                        full = normalize_projjson_crs(declared, input_file)
                        entry["crs"] = horizontal_crs(full) if force_2d else full

            # The funnel carries sidecars under the same key policy as a
            # metadata-only rewrite; the composer rebuilds derived geo facts.

            # Declare a covering only for a column this conversion computed or the input's metadata
            # declared, never from a column name. strip_unsupported_covering drops it for 1.0.
            custom_metadata = (
                {"covering": {"bbox": build_bbox_covering(bbox_covering_column)}}
                if has_geometry and bbox_covering_column
                else None
            )

            from geoparquet_io.core.duckdb_metadata import get_kv_metadata

            write_parquet_with_metadata(
                con,
                query,
                written,
                original_metadata=get_kv_metadata(input_file) if is_parquet else None,
                rebuild_geo_metadata=True,
                custom_metadata=custom_metadata,
                compression=compression,
                compression_level=compression_level,
                row_group_rows=row_group_rows,
                row_group_size_mb=row_group_size_mb,
                verbose=verbose,
                profile=profile,
                geoparquet_version=output_version,
                input_crs=output_crs,
                geometry_info=geometry_info,
                # DuckDB demotes GEOGRAPHY to GEOMETRY and drops the edges declaration; the shared
                # write path restores it from this file.
                input_file=input_file if is_parquet and has_geometry and not tabular else None,
                memory_limit=memory_limit,
            )
            return has_geometry

        remote = is_remote_url(output_file)
        # Output that fails validation must not replace a file that is there.
        with nullcontext(output_file) if remote else atomic_write(output_file) as written:
            try:
                has_geometry = _convert_once(force_linearize=False)
            except Exception as e:
                if tabular or not _is_linearizable_curve_error(
                    e, is_parquet=is_parquet, linearize_curves=linearize_curves
                ):
                    raise
                # DuckDB raises the same string for curves and surface types, so do not claim curves.
                # Remove nothing at the output path: a file there may be the user's own.
                warn(
                    "Geometry DuckDB cannot read directly; linearizing the source and converting again"
                )
                has_geometry = _convert_once(force_linearize=True)
            # Reading a remote output back is a fetch the user did not ask for.
            result = _validate_output_metadata(written) if has_geometry and not remote else None
            if (failed := _failed_checks(result)) and os.path.exists(output_file):
                raise _invalid_output_error(failed, f"{output_file} is left as it was.")
        _report_conversion_results(output_file, start_time, has_geometry, result)

    except duckdb.IOException as e:
        con.close()
        error_msg = str(e)
        if is_remote_url(input_file):
            hints = get_remote_error_hint(e, input_file)
            raise RemoteAccessError(
                input_file, f"Failed to read remote file. {hints}. Original error: {error_msg}"
            ) from e
        raise GeoParquetError(f"Failed to read input file: {error_msg}") from e

    except duckdb.BinderException as e:
        con.close()
        raise GeometryError(f"Invalid geometry data: {str(e)}") from e

    except OSError as e:
        con.close()
        if e.errno == 28:  # ENOSPC
            raise GeoParquetError("Not enough disk space for output file") from e
        raise GeoParquetError(f"File system error: {str(e)}") from e

    except (InvalidParameterError, ValidationError):
        # Already says what is wrong; do not prefix "Conversion failed:".
        con.close()
        raise

    except Exception as e:
        con.close()
        raise _conversion_failure(e, input_file, layer, "Conversion failed") from e

    finally:
        con.close()


if __name__ == "__main__":
    convert_to_geoparquet()
