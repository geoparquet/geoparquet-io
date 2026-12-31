"""GeoJSON conversion for GeoParquet files."""

from __future__ import annotations

import codecs
import contextlib
import hashlib
import io
import mmap
import os
import re
import sys
from typing import IO, TYPE_CHECKING

from geoparquet_io.core.column_selection import same_column
from geoparquet_io.core.geometry_detection import (
    create_geometry_view,
    primary_geometry_column,
    require_geometry_column,
    resolve_geometry_column,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from typing import TextIO

    import duckdb

from geoparquet_io.core.crs_utils import (
    crs_is_explicitly_null,
    is_default_crs,
    source_crs_string,
    transform_source_label,
    warn_null_crs_once,
)
from geoparquet_io.core.duckdb_metadata import resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    describe_query,
    duckdb_capabilities,
    duckdb_type_contains_geometry,
    fetch_one,
    quote_identifier,
    sql_literal,
    sql_path,
    uses_aws_profile,
)
from geoparquet_io.core.exceptions import GeometryError, GeoParquetError
from geoparquet_io.core.geo_metadata import (
    sanitized_carried_geo,
    sanitized_carried_geo_of_file,
)
from geoparquet_io.core.geometry_repair import (
    repair_geometry_sql,
    require_planar_export_file,
)
from geoparquet_io.core.logging_config import configure_verbose, debug, info, success
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.remote import needs_httpfs
from geoparquet_io.core.streaming import is_stdin

# RFC 8142 record separator character
RS = "\x1e"


# WGS84 CRS identifier for RFC 7946 compliance
WGS84_CRS = "EPSG:4326"


#: How the export refusal names this format: RFC 7946 3.1.1 segments are Cartesian.
GEOJSON_EXPORT = "GeoJSON"


#: The number tokens DuckDB writes that JSON does not have. A JSON column keeps its own spelling.
_NON_FINITE = ("NaN", "Infinity")

#: One of those tokens, or a whole string, which may spell one and is left alone.
_STRING_OR_NON_FINITE = re.compile(
    r'"[^"\\]*(?:\\.[^"\\]*)*"|-?(?:nan|inf(?:inity)?)', re.IGNORECASE
)


#: One of those tokens, in lower case, where a value ends: not part of a word such as "finance".
_NON_FINITE_VALUE = re.compile(r"(?:nan|inf(?:inity)?)\s*[\],}]")


def _finite_json(text: str) -> str:
    """JSON text with NaN and infinities as null, at any depth."""
    folded = text.lower()
    if "nan" not in folded and "inf" not in folded or not _NON_FINITE_VALUE.search(folded):
        return text
    return _STRING_OR_NON_FINITE.sub(lambda m: m[0] if m[0].startswith('"') else "null", text)


def _has_non_finite_value(path: str) -> bool:
    """Whether a JSON file has a non-finite number where a value goes.
    Text such as ``"a, NaN, b"`` counts too, which costs time but nothing else.
    """
    value = re.compile(rb"[\[:,]\s*-?(?:nan|inf(?:inity)?)\s*[\],}]", re.IGNORECASE)
    with open(path, "rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as content:
        return value.search(content) is not None


def _finite_geojson_sql(geometry: str) -> str:
    """``geometry`` as GeoJSON text, in 2D if only Z or M is not finite, else ``null``.
    ``ST_AsGeoJSON`` of such a coordinate is empty text on DuckDB 1.5 and a bare token on 2.0.
    """
    usable = " AND ".join(f"NOT contains(t, '{token}')" for token in _NON_FINITE)
    # A one-item list, so the costly serialization is written, and runs, once.
    finite = [
        f"list_filter([ST_AsGeoJSON({shape})::VARCHAR], lambda t: t <> '' AND {usable})[1]"
        for shape in (geometry, f"ST_Force2D({geometry})")
    ]
    return f"COALESCE({', '.join(finite)}, 'null')"


def _encodes_utf8(stream: TextIO) -> bool:
    """Whether ``stream`` already writes UTF-8, under any spelling of the name."""
    name = getattr(stream, "encoding", None)
    if not name:
        return False
    try:
        return codecs.lookup(name).name == "utf-8"
    except LookupError:
        return False


@contextlib.contextmanager
def _utf8_stdout() -> Iterator[TextIO]:
    """Yield a UTF-8 text stream over stdout's buffer, since the console codec may not be UTF-8.
    Detach it afterwards, never close it, so ``sys.stdout`` is left as it was.
    """
    stream = sys.stdout
    buffer = getattr(stream, "buffer", None)
    if buffer is None or _encodes_utf8(stream):
        # Already UTF-8, or a stream with no binary layer to wrap (a StringIO
        # test double takes str directly and cannot raise an encoding error).
        yield stream
        return

    # Anything the caller already buffered belongs in front of our output, and
    # must go out under the codec it was written for.
    stream.flush()
    wrapper = io.TextIOWrapper(buffer, encoding="utf-8", newline="", write_through=True)
    try:
        yield wrapper
    finally:
        # A broken pipe is handled by the caller and must not resurface here;
        # detaching a wrapper whose buffer already went away raises ValueError.
        with contextlib.suppress(OSError, ValueError):
            wrapper.flush()
        with contextlib.suppress(ValueError):
            wrapper.detach()


def _needs_reprojection(source_crs: str | None) -> bool:
    """Check if reprojection to WGS84 is needed for RFC 7946 compliance."""
    return source_crs is not None and not is_default_crs(source_crs)


def _is_geometry_or_bbox(column: str, geometry_column: str) -> bool:
    """Whether ``column`` is the geometry or the bbox, which are not GeoJSON properties."""
    return same_column(column, geometry_column) or same_column(column, "bbox")


def _get_property_columns(
    con: duckdb.DuckDBPyConnection,
    source_ref: str,
    geometry_column: str,
) -> list[str]:
    """Get list of property columns (all columns except geometry and bbox)."""
    columns = [name for name, _ in describe_query(con, f"SELECT * FROM {source_ref}")]

    # Exclude geometry column and bbox
    return [col for col in columns if not _is_geometry_or_bbox(col, geometry_column)]


def _reprojected_source_ref(source_ref: str, quoted_geom: str, source_crs: str) -> str:
    """Wrap ``source_ref`` so every reader below sees WGS84 geometry.
    Repair must come after the transform, which can make a valid polygon invalid.
    """
    # source_crs comes straight out of a file's own geo metadata, so it can
    # be any free-form string -- escape it like every other SQL literal.
    source_crs_literal = sql_literal(source_crs)
    return (
        f"(SELECT * REPLACE ("
        f"ST_Transform({quoted_geom}, {source_crs_literal}, {sql_literal(WGS84_CRS)}) AS {quoted_geom}"
        f") FROM {source_ref} WHERE {quoted_geom} IS NOT NULL)"
    )


def _output_geometry_exprs(
    quoted_geom: str, precision: int, repair_geometry: bool
) -> tuple[str, str]:
    """The repaired geometry and its precision-reduced form, as SQL; both writers must share it.
    Repair comes first, so no self-intersection survives. A low precision may empty small shapes.
    """
    geom_for_output = quoted_geom
    if repair_geometry:
        # GEOS fails to repair a NaN or infinite X or Y, so such a shape is dropped here.
        geom_for_output = (
            f"CASE WHEN ST_IsValid({quoted_geom}) THEN {quoted_geom} "
            f"WHEN {_finite_geojson_sql(quoted_geom)} = 'null' THEN NULL "
            f"ELSE {repair_geometry_sql(quoted_geom)} END"
        )
    geom_with_precision = f"ST_ReducePrecision({geom_for_output}, pow(10, -{precision}))"
    return geom_for_output, geom_with_precision


def _build_feature_query(
    source_ref: str,
    geometry_column: str,
    property_columns: list[str],
    precision: int = 7,
    write_bbox: bool = False,
    id_field: str | None = None,
    source_crs: str | None = None,
    repair_geometry: bool = True,
) -> str:
    """Build SQL that outputs GeoJSON Feature strings, reprojecting from ``source_crs`` if given."""
    # Interpolated into SQL below. The Python API takes it from a free-form
    # format_options dict, so coerce rather than trust it.
    precision = int(precision)
    quoted_geom = quote_identifier(geometry_column)

    if source_crs:
        source_ref = _reprojected_source_ref(source_ref, quoted_geom, source_crs)

    # Shared with the native fast path, so both writers serialize the same geometry.
    geom_for_output, geom_with_precision = _output_geometry_exprs(
        quoted_geom, precision, repair_geometry
    )
    # Build properties expression
    if property_columns:
        prop_pairs = ", ".join(
            f"{quote_identifier(col)} := {quote_identifier(col)}" for col in property_columns
        )
        props_expr = f"to_json(struct_pack({prop_pairs}))"
    else:
        props_expr = "'{}'"

    geometry_json = _finite_geojson_sql(geom_with_precision)

    # Optional members are whole expressions joined by `||`, with no trailing separator:
    # a bare comma would split the SELECT into several columns.
    fragments = ['\'{"type":"Feature",\'']

    # DuckDB's `||` yields NULL if any operand is NULL, which would null the whole Feature.
    # Both optional members can be NULL or not finite, so each has an ELSE that omits it.
    if id_field:
        # RFC 7946 wants a string or a number here, never null. A regex, as DuckDB 2.0 answers
        # NOT IN from Parquet statistics, which leave out NaN.
        id_json = f"to_json({quote_identifier(id_field)})"
        fragments.append(
            f"CASE WHEN NOT regexp_full_match({id_json}::VARCHAR, '-?(nan|inf|infinity|null)', 'i') "
            f"""THEN '"id":' || {id_json} || ',' ELSE '' END"""
        )

    # Bbox coordinates honor the precision parameter via ROUND().
    if write_bbox:
        # Repair and precision can leave an EMPTY geometry, whose ST_XMin is NULL.
        # A geometry written as null gets no bbox either, though ST_XMin skips its NaN.
        bounds = [f"ST_{side}({geom_for_output})" for side in ("XMin", "YMin", "XMax", "YMax")]
        rounded = " || ',' || ".join(f"ROUND({bound}, {precision})" for bound in bounds)
        finite = " AND ".join(f"isfinite({bound})" for bound in bounds)
        fragments.append(
            f"CASE WHEN {geometry_json} <> 'null' AND {finite} "
            f"""THEN '"bbox":[' || {rounded} || '],' ELSE '' END"""
        )

    fragments += [
        "'\"geometry\":'",
        geometry_json,
        "',\"properties\":'",
        props_expr,
        "'}'",
    ]

    # Build complete Feature JSON using string concatenation
    joined = " ||\n            ".join(fragments)
    query = f"""
        SELECT
            {joined} AS feature
        FROM {source_ref}
        WHERE {quoted_geom} IS NOT NULL
    """

    return query


def _geometry_typed_property_columns(
    con: duckdb.DuckDBPyConnection,
    source_ref: str,
    property_columns: list[str],
) -> list[str]:
    """Property columns whose type is GEOMETRY, which the two writers render differently.
    Any such column keeps the conversion on the hand-built writer.
    """
    # Any depth, not only a top-level GEOMETRY: a STRUCT or LIST holding a
    # geometry is rendered differently by the two writers too.
    types = dict(describe_query(con, f"SELECT * FROM {source_ref}"))
    return [col for col in property_columns if duckdb_type_contains_geometry(types.get(col))]


def _native_feature_collection_to_file(
    con: duckdb.DuckDBPyConnection,
    source_ref: str,
    geometry_column: str,
    property_columns: list[str],
    output_path: str,
    precision: int,
    source_crs: str | None,
    repair_geometry: bool,
    *,
    verbose: bool = False,
) -> int | None:
    """Write a FeatureCollection file with DuckDB 2.0's native GeoJSON writer, returning the count.
    Must parse equal to the hand-built output. ``None`` means this build lacks ``FORMAT GEOJSON``.
    """
    import duckdb

    quoted_geom = quote_identifier(geometry_column)
    if source_crs:
        source_ref = _reprojected_source_ref(source_ref, quoted_geom, source_crs)
    _, geom_with_precision = _output_geometry_exprs(quoted_geom, precision, repair_geometry)
    select_list = ", ".join(
        [f"{geom_with_precision} AS {quoted_geom}"]
        + [quote_identifier(col) for col in property_columns]
    )
    copy_query = (
        f"COPY (SELECT {select_list} FROM {source_ref} WHERE {quoted_geom} IS NOT NULL) "
        f"TO {sql_path(output_path)} (FORMAT GEOJSON, ID_COLUMN '', "
        f"GEOMETRY_COLUMN {sql_literal(geometry_column)})"
    )
    debug(f"Native GeoJSON COPY: {copy_query}")
    with scoped_write_memory_limit(con, None, verbose):
        try:
            row = fetch_one(con.execute(copy_query))
        except (duckdb.CatalogException, duckdb.BinderException) as exc:
            # A bind-time refusal: this engine has no GEOJSON copy format, so
            # nothing was written and the hand-built writer still can.
            debug(f"Native GeoJSON COPY not taken ({exc}); using the hand-built writer")
            return None
    return int(row[0]) if row else 0


def _maybe_native_feature_collection(
    con: duckdb.DuckDBPyConnection,
    source_ref: str,
    geometry_column: str,
    property_columns: list[str],
    *,
    output_path: str | None,
    precision: int,
    write_bbox: bool,
    id_field: str | None,
    description: str | None,
    pretty: bool,
    source_crs: str | None,
    repair_geometry: bool,
    verbose: bool = False,
) -> int | None:
    """Take the native fast path when its output would be semantically identical.
    Returns the feature count, or ``None`` to stay on the hand-built writer.
    """
    if not output_path or pretty or description or id_field or write_bbox:
        return None
    # FORMAT GEOJSON arrived with DuckDB 2.0's spatial extension; on 1.x it is a binder error.
    if not duckdb_capabilities().native_geojson_writer:
        return None
    if _geometry_typed_property_columns(con, source_ref, property_columns):
        return None
    from geoparquet_io.core.file_utils import atomic_write

    with atomic_write(output_path, suffix=".geojson") as staged:
        count = _native_feature_collection_to_file(
            con,
            source_ref,
            geometry_column,
            property_columns,
            staged,
            int(precision),
            source_crs,
            repair_geometry,
            verbose=verbose,
        )
        if count is not None and _has_non_finite_value(staged):
            debug("The native writer wrote a number that is not JSON; using the hand-built writer")
            os.unlink(staged)  # nothing is published
            return None
    return count


def _feature_rows(con, query):
    """Drain serialized features in bounded batches, releasing the result on error."""
    from geoparquet_io.core.streaming import STREAM_BATCH_ROWS

    # Ordered parallel scans queue wide serialized geometries ahead of the
    # single Python consumer (6 GB RSS on a 406 MB stream); keep one producer.
    with (
        scoped_write_memory_limit(con, None, False, pinned={"threads": 1}),
        con.sql(query).to_arrow_reader(batch_size=STREAM_BATCH_ROWS) as reader,
    ):
        for batch in reader:
            yield from map(_finite_json, batch.column(0).to_pylist())


def _stream_to_stdout(
    con: duckdb.DuckDBPyConnection,
    query: str,
    rs: bool = True,
    pretty: bool = False,
) -> int:
    """Stream GeoJSONSeq features to stdout and return the count; ``rs`` adds record separators."""
    import json

    result = _feature_rows(con, query)
    count = 0

    # Keep the `with` inside the `try`: switching stdout to UTF-8 flushes the caller's buffer,
    # which raises if the reader is already gone, and only this handler should see that.
    try:
        with _utf8_stdout() as output:
            for row in result:
                if rs:
                    output.write(RS)

                if pretty:
                    # Parse and re-serialize with indentation
                    feature = json.loads(row)
                    output.write(_finite_json(json.dumps(feature, indent=2)))
                else:
                    output.write(row)

                output.write("\n")
                count += 1

            output.flush()
    except BrokenPipeError:
        # Downstream consumer closed the pipe early (e.g. `| head`). Redirect stdout to
        # devnull so the interpreter-shutdown flush does not re-raise.
        try:
            stdout_fd = sys.stdout.fileno()
        except (OSError, ValueError):
            return count
        devnull_fd = os.open(os.devnull, os.O_WRONLY)
        try:
            os.dup2(devnull_fd, stdout_fd)
        finally:
            os.close(devnull_fd)
    finally:
        result.close()

    return count


def _stream_feature_collection(
    con: duckdb.DuckDBPyConnection,
    query: str,
    description: str | None = None,
    pretty: bool = False,
    output_path: str | None = None,
) -> int:
    """Write a complete FeatureCollection to ``output_path`` or stdout if None; return the count."""
    import json
    import shutil
    import tempfile

    from geoparquet_io.core.file_utils import atomic_write

    # Stage stdout too: a query or encoding failure must publish no partial JSON.
    with contextlib.ExitStack() as stack:
        result = stack.enter_context(contextlib.closing(_feature_rows(con, query)))
        # Windows typeshed types TemporaryFile as a wrapper, not a TextIOWrapper.
        output: IO[str]
        if output_path:
            staged = stack.enter_context(atomic_write(output_path, suffix=".geojson"))
            output = stack.enter_context(open(staged, "w", encoding="utf-8", newline="\n"))
        else:
            output = stack.enter_context(
                tempfile.TemporaryFile(mode="w+", encoding="utf-8", newline="\n")
            )
        header: dict[str, object] = {"type": "FeatureCollection"}
        if description:
            header["description"] = description
        header["features"] = []
        # Keep json's exact separators, escaping and member order, including [].
        prefix = json.dumps(header, indent=2 if pretty else None)
        output.write(prefix[:-4] if pretty else prefix[:-3])
        count = 0
        for row in result:
            feature = json.loads(row)
            # Again: Python reads a JSON column's 1e999 as infinity.
            encoded = _finite_json(json.dumps(feature, indent=2 if pretty else None))
            if pretty:
                output.write(",\n" if count else "[\n")
                output.write("    " + encoded.replace("\n", "\n    "))
            else:
                output.write(", " if count else "[")
                output.write(encoded)
            count += 1
        if pretty:
            output.write("\n  ]\n}\n" if count else "[]\n}\n")
        else:
            output.write("]}\n" if count else "[]}\n")
        if not output_path:
            output.seek(0)
            with _utf8_stdout() as stdout:
                shutil.copyfileobj(output, stdout)
                stdout.flush()
    return count


#: A small allowance on the lon/lat range, for coordinates a float rounding put
#: just past 180 or 90.
_LONLAT_TOLERANCE = 1e-6

_GEOJSON_REMEDY = (
    "written as RFC 7946 GeoJSON. If the coordinates are projected, name their CRS first: "
    "`gpio convert reproject <input> <output> --src-crs <CRS> --dst-crs EPSG:4326`. "
    "To write the coordinates as they are, pass --keep-crs."
)


def _extent_of(source, geometry_column: str):
    """The declared block extent, else the bounds owner's measurement.
    GeometryError on an infinite coordinate, which would hide how far the others reach.
    """
    from geoparquet_io.core.geo_metadata import bbox_xy_or_none, bounds_of

    geo = (
        sanitized_carried_geo(source.schema.metadata)
        if hasattr(source, "schema")
        else sanitized_carried_geo_of_file(source)
    )
    declared = geo.get("columns", {}).get(geometry_column, {}).get("bbox")
    if (xy := bbox_xy_or_none(declared)) is not None:
        return xy
    return bounds_of(source, geometry_column)


def refuse_extent_outside_lonlat(
    input_path: str,
    geometry_column: str,
    table=None,
    *,
    name: str | None = None,
    remedy: str = _GEOJSON_REMEDY,
) -> None:
    """Refuse a lon/lat export of coordinates that are not lon/lat.
    For input that is not reprojected: an unknown CRS may hide projected coordinates.
    """
    try:
        extent = _extent_of(input_path if table is None else table, geometry_column)
    except GeometryError as e:
        raise GeometryError(f"{e} Until then it cannot be {remedy}") from e
    if extent is None:
        return
    xmin, ymin, xmax, ymax = extent
    tolerance = _LONLAT_TOLERANCE
    if (
        xmin < -180 - tolerance
        or xmax > 180 + tolerance
        or ymin < -90 - tolerance
        or ymax > 90 + tolerance
    ):
        raise GeoParquetError(
            f"The extent of {name or input_path} (x {xmin:g} to {xmax:g}, y {ymin:g} to {ymax:g}) lies "
            f"outside the lon/lat range, so it cannot be {remedy}"
        )


@uses_aws_profile
def convert_to_geojson_stream(
    input_path: str,
    output_path: str | None = None,
    rs: bool = True,
    precision: int = 7,
    write_bbox: bool = False,
    id_field: str | None = None,
    description: str | None = None,
    seq: bool = True,
    pretty: bool = False,
    verbose: bool = False,
    profile: str | None = None,
    keep_crs: bool = False,
    repair_geometry: bool = True,
) -> int:
    """Convert GeoParquet, or Arrow IPC from "-", to GeoJSONSeq on stdout or a GeoJSON file.
    Reprojects to WGS84 unless keep_crs; non-planar edges raise GeoParquetError before any output.
    """
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection

    configure_verbose(verbose)

    # Handle stdin input
    if is_stdin(input_path):
        return _convert_from_stream(
            output_path=output_path,
            rs=rs,
            precision=precision,
            write_bbox=write_bbox,
            id_field=id_field,
            description=description,
            seq=seq,
            pretty=pretty,
            verbose=verbose,
            keep_crs=keep_crs,
            repair_geometry=repair_geometry,
        )

    # Get safe URL for input
    input_url = resolve_rewrite_url(input_path, verbose)

    # --keep-crs writes the input coordinates, so the CRS is never resolved. Otherwise a CRS
    # that cannot be resolved raises rather than being written as lon/lat.
    source_crs = None if keep_crs else source_crs_string(input_path)
    needs_reproject = _needs_reprojection(source_crs)
    if needs_reproject:
        info(f"Reprojecting from {transform_source_label(source_crs)} to WGS84 (RFC 7946)")
        debug(f"Source CRS: {source_crs}, reprojecting to {WGS84_CRS}")

    # Create DuckDB connection
    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_path))

    try:
        source_ref = f"read_parquet({sql_path(input_url)})"

        # The file's declared primary wins, even beside a secondary column named `geometry`.
        geometry_column = resolve_geometry_column(input_path, con=con)
        require_planar_export_file(
            input_path, target=GEOJSON_EXPORT, geometry_column=geometry_column
        )
        debug(f"Using geometry column: {geometry_column}")
        if not keep_crs and not needs_reproject:
            refuse_extent_outside_lonlat(input_path, geometry_column)

        # Get property columns
        property_columns = _get_property_columns(con, source_ref, geometry_column)
        debug(f"Property columns: {', '.join(property_columns)}")

        # DuckDB reads WKB as BLOB in a file with no `geo` key. Decode it once here, so
        # the repair and serialization below see GEOMETRY.
        source_ref = create_geometry_view(con, source_ref, geometry_column, "__gpio_geojson_source")

        count = _maybe_native_feature_collection(
            con,
            source_ref,
            geometry_column,
            property_columns,
            output_path=output_path,
            precision=precision,
            write_bbox=write_bbox,
            id_field=id_field,
            description=description,
            pretty=pretty,
            source_crs=source_crs if needs_reproject else None,
            repair_geometry=repair_geometry,
            verbose=verbose,
        )
        if count is not None:
            success(f"Wrote {count:,} features to {output_path}")
            return count

        # Build and execute query (pass source_crs if reprojection needed)
        query = _build_feature_query(
            source_ref,
            geometry_column,
            property_columns,
            precision=precision,
            write_bbox=write_bbox,
            id_field=id_field,
            source_crs=source_crs if needs_reproject else None,
            repair_geometry=repair_geometry,
        )
        debug(f"Query: {query}")

        # File output: always write FeatureCollection
        if output_path:
            count = _stream_feature_collection(
                con, query, description, pretty, output_path=output_path
            )
            success(f"Wrote {count:,} features to {output_path}")
            return count

        # Streaming output: GeoJSONSeq or FeatureCollection to stdout
        if seq:
            return _stream_to_stdout(con, query, rs, pretty)
        else:
            return _stream_feature_collection(con, query, description, pretty)

    finally:
        con.close()


def _warn_on_explicit_null_crs(table, geometry_column: str) -> None:
    """Warn once per stream ``geo`` block whose column says ``"crs": null`` (unknown)."""
    metadata = table.schema.metadata or {}
    geo_meta = sanitized_carried_geo(metadata)
    columns = geo_meta.get("columns") if isinstance(geo_meta, dict) else None
    col_meta = columns.get(geometry_column) if isinstance(columns, dict) else None
    if col_meta is None or not crs_is_explicitly_null(col_meta):
        return
    digest = hashlib.sha1(metadata[b"geo"], usedforsecurity=False).hexdigest()
    warn_null_crs_once(f"table:{digest}")


def _convert_from_stream(
    output_path: str | None = None,
    rs: bool = True,
    precision: int = 7,
    write_bbox: bool = False,
    id_field: str | None = None,
    description: str | None = None,
    seq: bool = True,
    pretty: bool = False,
    verbose: bool = False,
    keep_crs: bool = False,
    repair_geometry: bool = True,
) -> int:
    """Convert Arrow IPC stream from stdin to GeoJSON and return the number of features written."""
    from geoparquet_io.core.file_utils import unlink_released_file
    from geoparquet_io.core.write_funnels import read_stdin_to_temp_file

    path = read_stdin_to_temp_file(verbose)
    try:
        import pyarrow.parquet as pq

        schema = pq.read_schema(path)
        geometry_column = require_geometry_column(
            primary_geometry_column(schema),
            f"the Arrow stream (columns: [{', '.join(schema.names)}])",
        )
        if keep_crs:
            _warn_on_explicit_null_crs(schema.empty_table(), geometry_column)
        return convert_to_geojson_stream(
            path,
            output_path=output_path,
            rs=rs,
            precision=precision,
            write_bbox=write_bbox,
            id_field=id_field,
            description=description,
            seq=seq,
            pretty=pretty,
            verbose=verbose,
            keep_crs=keep_crs,
            repair_geometry=repair_geometry,
        )
    finally:
        unlink_released_file(path)


def convert_to_geojson(
    input_path: str,
    output_path: str | None = None,
    rs: bool = True,
    precision: int = 7,
    write_bbox: bool = False,
    id_field: str | None = None,
    description: str | None = None,
    seq: bool = True,
    pretty: bool = False,
    verbose: bool = False,
    profile: str | None = None,
    keep_crs: bool = False,
    repair_geometry: bool = True,
) -> int:
    """Convert GeoParquet, or Arrow IPC from "-", to GeoJSON on stdout or in a file; count returned.
    Reprojects to WGS84 unless keep_crs; non-planar edges raise GeoParquetError.
    """
    return convert_to_geojson_stream(
        input_path=input_path,
        output_path=output_path,
        rs=rs,
        precision=precision,
        write_bbox=write_bbox,
        id_field=id_field,
        description=description,
        seq=seq,
        pretty=pretty,
        verbose=verbose,
        profile=profile,
        keep_crs=keep_crs,
        repair_geometry=repair_geometry,
    )
