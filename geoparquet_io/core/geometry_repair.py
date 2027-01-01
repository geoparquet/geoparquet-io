"""Invalid-geometry repair helpers and planar-math guards.

``ST_MakeValid`` needs a native ``GEOMETRY``, so repair before any ``ST_AsWKB`` conversion.
"""

from geoparquet_io.core.arrow_types import view_offset_type
from geoparquet_io.core.column_selection import find_column
from geoparquet_io.core.duckdb_utils import (
    as_wkb_sql,
    fetch_one,
    quote_identifier,
    reraise_interrupt,
    uses_aws_profile,
)
from geoparquet_io.core.edges import is_geodesic, is_nonplanar, require_planar_export
from geoparquet_io.core.exceptions import GeometryError
from geoparquet_io.core.geo_metadata import QuerySource, bounds_of
from geoparquet_io.core.geometry_detection import (
    resolve_geometry_column,
    resolve_geometry_read,
)
from geoparquet_io.core.logging_config import debug, warn


def _should_skip_nonplanar(geometry_column: str, nonplanar_edges, repair: bool) -> bool:
    """Whether the planar repair must be skipped for a non-planar column, even if requested.

    ``ST_MakeValid`` breaks a valid pole-enclosing ring into fragments. Unknown edges do not skip.
    """
    if not is_geodesic(nonplanar_edges):
        return False
    if not is_nonplanar(nonplanar_edges):
        debug(
            f"Column '{geometry_column}' declares unrecognized edges {nonplanar_edges!r}; "
            "treating it as planar for geometry repair"
        )
        return False
    if repair:
        warn(
            f"Skipping planar geometry repair for column '{geometry_column}': it declares "
            f"{nonplanar_edges!r} edges, and planar ST_MakeValid would corrupt shapes that "
            "are valid on the sphere (#1287). Explicit repair requests are skipped too; "
            "repair on the sphere is not supported yet."
        )
    else:
        debug(
            f"Planar validity count skipped for column '{geometry_column}': "
            f"it declares {nonplanar_edges!r} edges (#1287)"
        )
    return True


def nonplanar_edges_of_arrow_table(table, geometry_column: str) -> str | None:
    """The non-planar edges an Arrow table declares for one column, or ``None`` for planar."""
    from geoparquet_io.core.write_funnels import table_nonplanar_edges

    try:
        return table_nonplanar_edges(table, geometry_column, None).get(geometry_column)
    except Exception as e:  # noqa: BLE001 - detection must never break a pipeline
        debug(f"Could not read edges metadata from Arrow table: {e}")
    return None


def warn_planar_math(op: str, table, geometry_column: str | None) -> None:
    """Warn when ``op`` runs planar math on a column with non-planar edges.

    The operation still runs, and its answer is the planar one.
    """
    if not geometry_column:
        return
    _warn_planar_edges(op, geometry_column, nonplanar_edges_of_arrow_table(table, geometry_column))


def warn_planar_math_for_file(op: str, input_path: str, geometry_column: str | None = None) -> None:
    """The file-path twin of :func:`warn_planar_math`; defaults to the primary geometry column.

    Never breaks the command: a failure is a debug line, and stdin is skipped.
    """
    from geoparquet_io.core.streaming import is_stdin

    if not input_path or is_stdin(input_path):
        return
    try:
        from geoparquet_io.core.write_funnels import collect_nonplanar_edges

        column = resolve_geometry_column(input_path, geometry_column, required=False)
        edges = collect_nonplanar_edges(input_path).get(column) if column else None
    except Exception as e:  # noqa: BLE001 - detection must never break a pipeline
        reraise_interrupt(e)
        debug(f"Could not read the edges of {input_path}: {e}")
        return
    if column:
        _warn_planar_edges(op, column, edges)


def _export_input_files(input_path: str) -> list[str]:
    """Every footer an export must read, so a planar-first glob cannot hide rows."""
    from geoparquet_io.core.file_utils import (
        get_all_parquet_files,
        glob_matches,
        has_glob_pattern,
    )

    if has_glob_pattern(input_path):
        # Every match, not only `.parquet`: `*.pq` is a GeoParquet glob too.
        return glob_matches(input_path)
    return get_all_parquet_files(input_path)


@uses_aws_profile
def require_planar_export_file(
    input_path: str,
    *,
    target: str,
    geometry_column: str | None = None,
    profile: str | None = None,
) -> None:
    """Refuse a planar-only export of ``input_path`` before it writes anything.

    Reads every footer of a glob or directory, so no file can hide a non-planar declaration.
    """
    from geoparquet_io.core.write_funnels import collect_nonplanar_edges

    files = _export_input_files(input_path)
    edges = {
        column: algorithm
        for path in files
        for column, algorithm in collect_nonplanar_edges(path).items()
    }
    if not edges:
        return
    if geometry_column is None:
        geometry_column = resolve_geometry_column(files[0] if files else input_path, required=False)
    if geometry_column is None:
        return
    declared = find_column(geometry_column, edges, option_name="geometry_column")
    require_planar_export(target, geometry_column, None if declared is None else edges[declared])


def _warn_planar_edges(op: str, geometry_column: str, edges: str | None) -> None:
    if is_nonplanar(edges):
        warn(
            f"{op} uses planar math on '{geometry_column}', which has {edges} edges. "
            "The result is planar. Geodesic support is tracked in #1286 and #1289."
        )


def _warn_invalid(n: int, *, repaired: bool) -> None:
    """Emit a single warning describing invalid geometries found (no-op when n == 0)."""
    if n <= 0:
        return
    verb = "Repaired" if repaired else "Left unrepaired"
    noun = "geometry" if n == 1 else "geometries"
    suffix = "" if repaired else " (--no-repair-geometry)"
    warn(f"{verb} {n} invalid {noun}{suffix}")


def repair_geometry_sql(geom_expr: str) -> str:
    """Return a CASE-guarded ST_MakeValid wrap for a native GEOMETRY expression.

    Valid geometry is returned byte-identical and NULL is preserved.
    """
    return (
        f"CASE WHEN {geom_expr} IS NULL OR ST_IsValid({geom_expr}) "
        f"THEN {geom_expr} ELSE ST_MakeValid({geom_expr}) END"
    )


def _layered_invalid_count_sql(source_sql: str, parsed_expr: str) -> str:
    """COUNT of invalid geometries, layered to avoid a segfault in DuckDB <= 1.5.1.

    No guarantee; never merge the filters: https://github.com/duckdb/duckdb-spatial/issues/858
    """
    return (
        f"SELECT COUNT(*) FROM ("
        f"SELECT __g FROM (SELECT {parsed_expr} AS __g FROM {source_sql}) "
        f"WHERE __g IS NOT NULL"
        f") WHERE NOT ST_IsValid(__g)"
    )


def repair_query_geometry(
    con,
    query: str,
    geometry_column: str,
    *,
    repair: bool = True,
    nonplanar_edges: str | None = None,
) -> str:
    """Count, warn about and optionally repair invalid geometry in a query, keeping its encoding.

    Returns ``query`` unchanged with nothing to repair. ``nonplanar_edges`` skips count and repair.
    """
    if _should_skip_nonplanar(geometry_column, nonplanar_edges, repair):
        return query
    col = quote_identifier(geometry_column)
    try:
        read = resolve_geometry_read(con, f"({query})", geometry_column, relation=True)
    except Exception as e:
        reraise_interrupt(e)
        return query

    if read.native:
        # Native GEOMETRY: no decode needed; it cannot be a malformed-bytes case.
        parsed = col
        repaired_expr = repair_geometry_sql(parsed)
    elif read.kind == "wkb":
        # WKB-encoded: the owner's read yields NULL on malformed bytes so we
        # never crash the pipeline; such rows are passed through unchanged.
        parsed = read.shape_expr
        # Keep the AND-form (repair in THEN): the OR-form with ST_MakeValid in ELSE segfaults
        # the spatial extension of DuckDB <= 1.5.1 on some WKB.
        repaired_expr = (
            f"CASE WHEN {parsed} IS NOT NULL AND NOT ST_IsValid({parsed}) "
            f"THEN {as_wkb_sql(f'ST_MakeValid({parsed})')} ELSE {col} END"
        )
    else:
        # GeoArrow STRUCT or other encoding we don't repair in place.
        return query

    try:
        n = fetch_one(con.execute(_layered_invalid_count_sql(f"({query})", parsed)))[0]
    except Exception as e:
        reraise_interrupt(e)
        # Defensive: never let geometry repair break extraction.
        return query
    if repair and n:
        _refuse_unmeasurable(con, query, geometry_column)
    _warn_invalid(n, repaired=repair)
    if not repair or n == 0:
        return query
    return f"SELECT * REPLACE ({repaired_expr} AS {col}) FROM ({query})"


def _refuse_unmeasurable(con, query: str, geometry_column: str) -> None:
    """Raise GeometryError on an infinite coordinate, which crashes GEOS inside ``ST_MakeValid``.

    Any other failure to measure is ignored and leaves the repair as it was.
    """
    try:
        bounds_of(QuerySource(con, query), geometry_column)
    except GeometryError:
        raise
    except Exception as e:  # noqa: BLE001 - measuring is advisory here; the repair decides
        reraise_interrupt(e)
        debug(f"Could not measure {geometry_column!r} before repair: {e}")


def _repaired_rows(con, read):
    """The repaired WKB for each invalid row, NULL for every other row (one scan).

    Keep the AND-form CASE and the inner parse layer: other shapes segfault DuckDB <= 1.5.1.
    """
    return (
        con.sql(
            "SELECT CASE WHEN __g IS NOT NULL AND NOT ST_IsValid(__g) "
            f"THEN {as_wkb_sql('ST_MakeValid(__g)')} END AS __fixed "
            f"FROM (SELECT {read.expr} AS __g FROM _gpio_repair_src)"
        )
        .arrow()
        .read_all()
        .column(0)
    )


def _if_else_chunk(chunk, fixed):
    """``chunk`` with each row where ``fixed`` is non-NULL replaced by ``fixed``."""
    import pyarrow as pa
    import pyarrow.compute as pc

    extension = chunk.type if isinstance(chunk.type, pa.ExtensionType) else None
    storage = chunk.storage if extension is not None else chunk
    twin = view_offset_type(storage.type)
    work = storage.cast(twin) if twin else storage
    patched = pc.if_else(pc.is_valid(fixed), fixed.cast(work.type), work)
    if twin:
        patched = patched.cast(storage.type)
    return pa.ExtensionArray.from_storage(extension, patched) if extension else patched


def _patch_chunk(chunk, fixed) -> list:
    """Patch one chunk; halve it if the patched bytes overflow its offsets."""
    import pyarrow as pa

    try:
        return [_if_else_chunk(chunk, fixed.combine_chunks())]
    except (pa.ArrowInvalid, pa.ArrowCapacityError):
        if len(chunk) < 2:
            raise
        half = len(chunk) // 2
        return _patch_chunk(chunk.slice(0, half), fixed.slice(0, half)) + _patch_chunk(
            chunk.slice(half), fixed.slice(half)
        )


def _patch_repaired_rows(original, fixed):
    """``original`` with the non-NULL rows of ``fixed`` patched in, chunk by chunk.

    Never combine the column into one array: past 2 GiB that overflows its 32-bit offsets.
    """
    import pyarrow as pa

    chunks, offset = [], 0
    for chunk in original.chunks:
        piece = fixed.slice(offset, len(chunk))
        offset += len(chunk)
        if piece.null_count == len(chunk):
            chunks.append(chunk)
        else:
            chunks.extend(_patch_chunk(chunk, piece))
    return pa.chunked_array(chunks, type=original.type)


def repair_arrow_table_geometry(
    table,
    geometry_column: str,
    *,
    repair: bool = True,
    nonplanar_edges: str | None = None,
):
    """Count, warn of and optionally repair a table's WKB geometry; return ``(table, n_invalid)``.

    Valid rows keep their exact bytes. A column DuckDB cannot scan only warns.
    """
    if table.num_rows == 0 or geometry_column not in table.column_names:
        return table, 0
    if nonplanar_edges is None:
        nonplanar_edges = nonplanar_edges_of_arrow_table(table, geometry_column)
    if _should_skip_nonplanar(geometry_column, nonplanar_edges, repair):
        return table, 0

    import duckdb

    from geoparquet_io.core.duckdb_utils import get_duckdb_connection
    from geoparquet_io.core.geometry_detection import register_geometry_column

    con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
    try:
        read = register_geometry_column(con, "_gpio_repair_src", table, geometry_column)
        if read.kind not in ("wkb", "native"):
            return table, 0
        if not repair:
            # Keep the layered form: a single WHERE segfaults DuckDB <= 1.5.1 on NULL geometry rows.
            sql = _layered_invalid_count_sql("_gpio_repair_src", read.expr)
            n = fetch_one(con.execute(sql))[0]
            _warn_invalid(n, repaired=False)
            return table, n
        fixed = _repaired_rows(con, read)
    except duckdb.Error as exc:
        reraise_interrupt(exc)
        warn(f"Could not check geometry column {geometry_column!r} for invalid geometry: {exc}")
        return table, 0
    finally:
        con.close()

    n = len(fixed) - fixed.null_count
    if n == 0:
        return table, 0
    # Patch first, claim after: a failure here raises rather than reporting a
    # repair that never reached the table.
    idx = table.column_names.index(geometry_column)
    patched = _patch_repaired_rows(table.column(idx), fixed)
    repaired = table.set_column(idx, table.schema.field(idx), patched)
    _warn_invalid(n, repaired=True)
    return repaired, n
