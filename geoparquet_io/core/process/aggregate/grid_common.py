#!/usr/bin/env python3
"""Shared grid-cell aggregation engine for `gpio process aggregate <grid>`."""

from __future__ import annotations

import gc
from collections.abc import Mapping
from dataclasses import dataclass, replace

import duckdb
import pyarrow as pa

from geoparquet_io.core.arrow_geo_metadata import _detect_bbox_column_from_table
from geoparquet_io.core.bbox_structure import check_bbox_structure
from geoparquet_io.core.column_selection import find_column, fold, same_column
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.crs_utils import (
    crs_of,
)
from geoparquet_io.core.duckdb_metadata import resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    as_wkb_sql,
    describe_query,
    fetch_one,
    get_duckdb_connection,
    quote_identifier,
    register_arrow,
    sql_literal,
    sql_path,
    validate_where_clause,
    where_sql_fragment,
)
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.file_utils import has_glob_pattern, resolve_file_url
from geoparquet_io.core.geo_metadata import (
    QuerySource,
    bounds_of,
    is_bbox_struct_field,
    missing_bbox_struct_fields,
)
from geoparquet_io.core.geometry_detection import (
    BUILT_GEOMETRY_COLUMN,
    primary_geometry_column,
    require_geometry_column,
    resolve_geometry_column,
)
from geoparquet_io.core.geometry_repair import warn_planar_math, warn_planar_math_for_file
from geoparquet_io.core.index_ops import (
    IndexSpec,
    index_point,
    load_index,
    validate_index_resolution,
    validate_partition_arguments,
)
from geoparquet_io.core.logging_config import configure_verbose, debug, info, success, warn
from geoparquet_io.core.memory_limits import open_bounded_connection
from geoparquet_io.core.process.aggregate.common import (
    PCT_CELL_FUNC,
    VALID_OUT_GEOMETRY,
    MetricSpec,
    aggregate_source_relation,
    build_breakdown_pivot,
    build_metric_select,
    geometry_to_geom_expr,
    parse_breakdown_metric,
    resolve_metric_column_types,
    validate_agg_columns,
    validate_breakdown_metric,
    validate_metric_nodata,
)
from geoparquet_io.core.process.aggregate.options import BUCKET_POINT_GEOMETRY, AggregateOptions
from geoparquet_io.core.remote import needs_httpfs
from geoparquet_io.core.write_funnels import (
    collect_nonplanar_edges,
    table_nonplanar_edges,
    write_aggregate_table,
)


@dataclass(frozen=True)
class GridScheme:
    """Per-grid SQL fragments (``str.format`` templates) and parameters for the shared engine.
    ``cell_area_template`` is in square metres; empty means ``pct_cell`` is refused.
    """

    name: str
    spec: IndexSpec
    default_column: str
    key_template: str
    boundary_template: str
    latlng_template: str
    centroid_wkb_template: str
    cell_area_template: str = ""


# h3 wraps vertices into [-180, 180], tearing cells at the antimeridian; a5 runs past the range.
# Invariant: the written polygon is contiguous, simple and inside [-180, 180].
_NEEDS_SEAM_REPAIR = (
    "(ST_XMax({g}) - ST_XMin({g}) > 180.0 OR ST_XMin({g}) < -180.0 OR ST_XMax({g}) > 180.0)"
)

# The exterior ring as an open DOUBLE[2][] (the closing repeat is sliced off).
_CELL_RING = (
    "list_slice(list_transform(ST_Dump(ST_Points(ST_ExteriorRing({g}))), "
    "lambda p: [ST_X(p.geom), ST_Y(p.geom)]), 1, -2)"
)

# Unwrap each vertex relative to the PREVIOUS one. Relative to the first, a polar ring that
# was intact would be torn.
_UNWRAP_STEPS = (
    "list_transform({r}, lambda p, i: CASE WHEN i = 1 THEN 0.0 "
    "WHEN p[1] - {r}[i - 1][1] > 180.0 THEN -360.0 "
    "WHEN p[1] - {r}[i - 1][1] < -180.0 THEN 360.0 ELSE 0.0 END)"
)
_UNWRAP_RING = "list_transform({r}, lambda p, i: [p[1] + list_sum(list_slice({s}, 1, i)), p[2]])"

# Longitude winding of the closed ring, as a multiple of 360. Zero for an ordinary cell;
# plus or minus 360 for a ring around a pole, which needs an explicit seam.
_RING_WINDING = "(360.0 * round((({u})[-1][1] - ({u})[1][1]) / 360.0))"

_RING_LONS = "list_transform({r}, lambda p: p[1])"
_RING_LON_SPAN = "(list_max(" + _RING_LONS + ") - list_min(" + _RING_LONS + "))"

# The pole a ring encircles is the one its vertices sit next to.
_RING_POLE = "CASE WHEN list_avg(list_transform({r}, lambda p: p[2])) > 0 THEN 90.0 ELSE -90.0 END"

# Explicit seam for a pole-enclosing ring: run up to the pole, back along it, and down to
# the first vertex, so the ring closes in the plane with the polar cap included.
_POLE_SEAM_RING = (
    "list_concat({u}, [[{u}[1][1] + {w}, {u}[1][2]], "
    "[{u}[1][1] + {w}, " + _RING_POLE.format(r="{u}") + "], "
    "[{u}[1][1], " + _RING_POLE.format(r="{u}") + "], {u}[1]])"
)

# Slide the ring by whole turns so its westmost vertex lands in [-180, 180). Everything else
# is then below +540, so the cut needs only one eastern box.
_NORMALIZE_RING = (
    "list_transform({r}, lambda p: "
    "[p[1] - 360.0 * floor((list_min(" + _RING_LONS + ") + 180.0) / 360.0), p[2]])"
)

_MAKE_RING_POLYGON = (
    "ST_MakePolygon(ST_MakeLine(list_transform({r}, lambda p: ST_Point(p[1], p[2]))))"
)

# RFC 7946 section 3.1.9: cut at the antimeridian into a MultiPolygon. ST_CollectionExtract
# (..., 3) drops the line/point pieces left when a ring only grazes the seam.
_CUT_AT_ANTIMERIDIAN = (
    "ST_CollectionExtract(ST_Union("
    "ST_Intersection({g}, ST_MakeEnvelope(-180.0, -90.0, 180.0, 90.0)), "
    "ST_Translate(ST_Intersection({g}, ST_MakeEnvelope(180.0, -90.0, 540.0, 90.0)), -360.0, 0.0)"
    "), 3)"
)

# Internal column aliases. Input columns with these names are dropped from the SELECT *
# passthrough, so a user column can never shadow a generated one.
_RESERVED_INTERNAL = (
    "__geom",
    "__pt",
    "__key",
    "__bnd",
    "__ll",
    "__ring",
    "__uring",
    "__fring",
)

# --bucket-point mode keywords; any other value names an existing point column.
BUCKET_POINT_BBOX = "bbox"


def _relation_columns(con, relation: str) -> set[str]:
    """Column names exposed by ``relation``."""
    return {name for name, _ in describe_query(con, f"SELECT * FROM {relation}")}


def _without(columns: set[str], hidden) -> set[str]:
    """``columns`` less every spelling of the ``hidden`` names (an input ``__PT`` is ``__pt``)."""
    return {c for c in columns if not any(same_column(c, h) for h in hidden)}


def build_exclude_clause(
    con: duckdb.DuckDBPyConnection, relation: str, columns: tuple[str, ...]
) -> str:
    """An `` EXCLUDE (...)`` clause for the ``columns`` that exist in ``relation``, else empty."""
    cols = _relation_columns(con, relation)
    drop: list[str] = []
    for name in columns:
        # Every spelling that folds to the name: an input ``__PT`` must not shadow ``__pt``.
        for col in sorted(c for c in cols if same_column(c, name)):
            if col not in drop:
                drop.append(col)
    return f" EXCLUDE ({', '.join(quote_identifier(c) for c in drop)})" if drop else ""


def _validate_bucket_point_args(bucket_point: str, bbox_column: str | None) -> None:
    """Reject option combinations that would silently do the wrong thing."""
    if not bucket_point:
        raise InvalidParameterError(
            "bucket-point",
            "bucket point must be 'geometry', 'bbox', or the name of an existing "
            "point column; got an empty string",
        )
    if bbox_column and bucket_point != BUCKET_POINT_BBOX:
        raise InvalidParameterError(
            "bucket-point", "a bbox column only applies when the bucket point is 'bbox'"
        )


def _validate_bbox_struct_column(con, relation: str, bbox_column: str) -> None:
    """Ensure ``bbox_column`` exists in ``relation`` and is a bbox covering struct."""
    if (
        find_column(bbox_column, _relation_columns(con, relation), option_name="bbox-column")
        is None
    ):
        raise InvalidParameterError(
            "bbox-column", f"bbox column '{bbox_column}' not found in the input"
        )
    qbox = quote_identifier(bbox_column)
    try:
        fields = {name for name, _ in describe_query(con, f"SELECT {qbox}.* FROM {relation}")}
    except duckdb.Error:  # not a struct -- .* expansion does not bind
        fields = set()
    missing = missing_bbox_struct_fields(fields)
    if missing:
        raise InvalidParameterError(
            "bbox-column",
            f"column '{bbox_column}' is not a bbox covering struct: expected "
            f"xmin/ymin/xmax/ymax fields, missing {'/'.join(missing)}",
        )


def _validate_point_column(con, relation: str, bucket_point: str) -> None:
    """Ensure a point-column ``bucket_point`` names an existing column."""
    lowered = fold(bucket_point)
    if lowered in (BUCKET_POINT_BBOX, BUCKET_POINT_GEOMETRY):
        # Only a keyword spelled exactly gets here as a mode; any other
        # spelling would silently bind to a column of that name (a `bbox`).
        raise InvalidParameterError(
            "bucket-point",
            f"point column '{bucket_point}' not found in the input (mode keywords are "
            f"lowercase — did you mean '{lowered}'?); the bucket point must be "
            "'geometry', 'bbox', or the name of an existing point column",
        )
    if find_column(bucket_point, _relation_columns(con, relation), option_name="bucket-point"):
        return
    raise InvalidParameterError(
        "bucket-point",
        f"point column '{bucket_point}' not found in the input; the bucket "
        "point must be 'geometry', 'bbox', or the name of an existing point column",
    )


def bucket_point_expr(
    con: duckdb.DuckDBPyConnection,
    relation: str,
    geom_col: str | None,
    source_crs: dict | str | None,
    bucket_point: str,
    bbox_column: str | None,
    edges: Mapping[str, str] | None = None,
) -> tuple[str, tuple[str, ...]]:
    """Build ``(pt_expr, exclude_columns)``, the lon/lat keying point for a source relation.
    Bbox and point modes exclude the geometry column, so its chunks are never read.
    """
    _validate_bucket_point_args(bucket_point, bbox_column)
    if bucket_point == BUCKET_POINT_GEOMETRY:
        geom_col = require_geometry_column(geom_col, "the input")
        geom_expr = geometry_to_geom_expr(con, relation, geom_col)
        return index_point(geom_expr, source_crs, edges=(edges or {}).get(geom_col)), ()
    excluded = (geom_col,) if geom_col else ()
    if bucket_point == BUCKET_POINT_BBOX:
        if not bbox_column:
            raise InvalidParameterError(
                "bbox-column",
                "bucket point 'bbox' requires a bbox column name (none given or detected)",
            )
        _validate_bbox_struct_column(con, relation, bbox_column)
        # The bbox covering column is stored in the file's CRS, same as geometry.
        return index_point(None, source_crs, bbox_column), excluded
    # Any other value names an existing (point) geometry column. The point is a
    # no-op for points and keeps non-point columns keyable rather than erroring.
    _validate_point_column(con, relation, bucket_point)
    point_expr = geometry_to_geom_expr(con, relation, bucket_point)
    return index_point(point_expr, source_crs, edges=(edges or {}).get(bucket_point)), excluded


def cell_area_expr(scheme: GridScheme, resolution: int, cell_expr: str) -> str | None:
    """The grid's own area for a cell, in square metres, or None if it has none.
    Do not use ``ST_Area_Spheroid``: it returns NaN on these cell polygons.
    """
    if not scheme.cell_area_template:
        return None
    area = scheme.cell_area_template.format(cell=cell_expr, res=resolution)
    return f"CASE WHEN {cell_expr} IS NULL THEN NULL ELSE {area} END"


def needed_source_columns(
    metrics: list[MetricSpec],
    breakdown: str | None,
    breakdown_spec: MetricSpec | None,
) -> tuple[str, ...]:
    """The input columns an aggregation reads, besides its keying point, as the user spelled them.
    ``--where`` columns are absent: SQL evaluates WHERE before the select list.
    """
    wanted = [m.column for m in metrics]
    if breakdown:
        wanted.append(breakdown)
    if breakdown_spec:
        wanted.append(breakdown_spec.column)
    kept: list[str] = []
    for name in wanted:
        if any(same_column(name, other) for other in (*kept, *_RESERVED_INTERNAL)):
            continue
        kept.append(name)
    return tuple(kept)


def _resolve_column_names(available: set[str], wanted: tuple[str, ...]) -> list[str]:
    """``wanted`` as the relation spells them, dropping names it does not have.
    DuckDB folds identifiers over ASCII; the caller reports the missing names.
    """
    resolved: list[str] = []
    for name in wanted:
        match = find_column(name, sorted(available), option_name="column")
        if match is not None:
            resolved.append(match)
    return resolved


def source_select_list(
    con, relation: str, keep_columns: tuple[str, ...] | None, exclude: tuple[str, ...] = ()
) -> str:
    """The passthrough part of an aggregation's source SELECT, ending in ``", "``.
    ``keep_columns`` None keeps every column but ``exclude``; an empty sequence projects nothing.
    """
    if keep_columns is None:
        return f"*{build_exclude_clause(con, relation, exclude)}, "
    available = _without(_relation_columns(con, relation), exclude)
    return "".join(
        f"{quote_identifier(c)}, " for c in _resolve_column_names(available, keep_columns)
    )


def read_grid_source_sql(
    con,
    input_url: str,
    geom_col: str | None,
    source_crs=None,
    where: str | None = None,
    bucket_point: str = BUCKET_POINT_GEOMETRY,
    bbox_column: str | None = None,
    keep_columns: tuple[str, ...] | None = None,
    edges: Mapping[str, str] | None = None,
) -> str:
    """Source relation exposing the original columns plus a keying POINT ``__pt`` in lon/lat.
    A non-CRS84 ``source_crs`` is reprojected. The caller validates ``where``.
    """
    read_rel = aggregate_source_relation(input_url)
    pt_expr, exclude = bucket_point_expr(
        con, read_rel, geom_col, source_crs, bucket_point, bbox_column, edges
    )
    select_list = source_select_list(con, read_rel, keep_columns, (*exclude, *_RESERVED_INTERNAL))
    return f"SELECT {select_list}{pt_expr} AS __pt FROM {read_rel}{where_sql_fragment(where)}"


def build_grid_query(
    con,
    scheme: GridScheme,
    source_sql: str,
    resolution: int,
    cell_column: str,
    metric: str | None,
    breakdown: str | None,
    breakdown_limit: int,
    out_geometry: str,
    *,
    metric_nodata: str | None = None,
    breakdown_spec: MetricSpec | None = None,
    source_columns: set[str] | None = None,
) -> str:
    """Build the full grid aggregation SQL from a source relation exposing ``__pt``.
    ``source_columns`` is the input's full column set, for reporting a missing column.
    """
    bd_metric = breakdown_spec
    validate_breakdown_metric(breakdown, bd_metric)
    metrics, nodata_values = validate_metric_nodata(metric, metric_nodata, bd_metric)
    if metrics or breakdown or bd_metric:
        # Fail clearly, not with a DuckDB binder error, when a requested column does not exist.
        # Runs before type resolution so it reports as missing, not as non-numeric.
        cols = source_columns
        if cols is None:
            cols = {name for name, _ in describe_query(con, source_sql)}
        validate_agg_columns(cols, metrics, breakdown, bd_metric)
    # Resolve metric column types so sentinel literals match the column's precision (REAL vs
    # DOUBLE) and non-numeric columns, `pct_cell` included, fail up front.
    typed = metrics + ([bd_metric] if bd_metric else [])
    needs_types = bool(nodata_values) or any(m.func == PCT_CELL_FUNC for m in metrics)
    column_types = resolve_metric_column_types(con, source_sql, typed) if needs_types else None

    key_expr = scheme.key_template.format(pt="__pt", res=resolution)
    keyed_sql = f"SELECT *, {key_expr} AS __key FROM ({source_sql})"

    # Materialize the keyed relation once, so resolve_breakdown_values and the aggregation do
    # not key twice. The point is dropped: it is dead weight once the cell id exists.
    if breakdown:
        drop_pt = build_exclude_clause(con, f"({keyed_sql})", ("__pt",))
        con.execute(f"CREATE TEMP TABLE __agg_keyed AS SELECT *{drop_pt} FROM ({keyed_sql})")
        keyed_ref = "SELECT * FROM __agg_keyed"
    else:
        keyed_ref = keyed_sql

    agg_parts = [f"__key AS {quote_identifier(cell_column)}", "COUNT(*) AS count"]
    metric_select = build_metric_select(
        metrics,
        nodata_values=nodata_values,
        column_types=column_types,
        cell_area_expr=cell_area_expr(scheme, resolution, "__key"),
    )
    if metric_select:
        agg_parts.append(metric_select)
    agg_sql = f"SELECT {', '.join(agg_parts)} FROM ({keyed_ref}) GROUP BY __key"
    if breakdown:
        agg_sql = build_breakdown_pivot(
            con,
            keyed_ref,
            breakdown,
            breakdown_limit,
            aggregate_sql=agg_sql,
            key_expression="__key",
            key_column=cell_column,
            metrics=metrics,
            spec=bd_metric,
            nodata_values=nodata_values,
            column_types=column_types,
        )

    return wrap_grid_geometry(agg_sql, scheme, cell_column, out_geometry)


def _cell_boundary_sql(inner_sql: str, scheme: GridScheme, qcol: str) -> str:
    """Attach the per-cell boundary polygon ``__bnd``, NULL-guarded so a scheme's
    cell function is never called on the NULL cell id of the unassigned bucket."""
    boundary = scheme.boundary_template.format(cell=qcol)
    return (
        f"SELECT *, CASE WHEN {qcol} IS NULL THEN NULL ELSE {boundary} END AS __bnd "
        f"FROM ({inner_sql})"
    )


def _seam_repair_sql(base_sql: str) -> str:
    """Add the seam-repair intermediates for the rings that need one.
    Rings already contiguous and in range keep a NULL ``__ring`` and skip the work.
    """
    ring = (
        f"SELECT *, CASE WHEN {_NEEDS_SEAM_REPAIR.format(g='__bnd')} "
        f"THEN {_CELL_RING.format(g='__bnd')} END AS __ring FROM ({base_sql})"
    )
    unwrapped = (
        f"SELECT *, {_UNWRAP_RING.format(r='__ring', s=_UNWRAP_STEPS.format(r='__ring'))} "
        f"AS __uring FROM ({ring})"
    )
    # Unwrap only when it narrows the ring: a polar ring spans more than 180 degrees for real,
    # and shifting its vertices would widen it.
    guarded = (
        f"CASE WHEN {_RING_LON_SPAN.format(r='__uring')} < {_RING_LON_SPAN.format(r='__ring')} "
        f"THEN __uring ELSE __ring END"
    )
    winding = _RING_WINDING.format(u="__uring")
    closed = (
        f"CASE WHEN __ring IS NULL THEN NULL "
        f"WHEN {winding} <> 0.0 THEN {_POLE_SEAM_RING.format(u='__uring', w=winding)} "
        f"ELSE list_append({guarded}, ({guarded})[1]) END"
    )
    return (
        f"SELECT * EXCLUDE (__uring), {_NORMALIZE_RING.format(r=closed)} AS __fring "
        f"FROM ({unwrapped})"
    )


def _repaired_poly_wkb() -> str:
    """WKB of the cell polygon: the raw boundary, or the repaired ring, cut at
    the antimeridian into a MultiPolygon when it still crosses."""
    poly = _MAKE_RING_POLYGON.format(r="__fring")
    return (
        "CASE WHEN __bnd IS NULL THEN NULL "
        f"WHEN __ring IS NULL THEN {as_wkb_sql('__bnd')} "
        f"WHEN list_max({_RING_LONS.format(r='__fring')}) > 180.0 "
        f"THEN {as_wkb_sql(_CUT_AT_ANTIMERIDIAN.format(g=poly))} "
        f"ELSE {as_wkb_sql(poly)} END"
    )


def wrap_grid_geometry(
    agg_sql: str, scheme: GridScheme, cell_column: str, out_geometry: str
) -> str:
    """Add geometry/centroid columns derived from the grid cell id; a NULL cell gets NULLs.
    The polygon stays inside [-180, 180], as a MultiPolygon where the cell crosses the seam.
    """
    if out_geometry == "none":
        return agg_sql

    qcol = quote_identifier(cell_column)
    latlng = scheme.latlng_template.format(cell=qcol)
    centroid = (
        f"CASE WHEN {qcol} IS NULL THEN NULL "
        f"ELSE {scheme.centroid_wkb_template.format(ll='__ll')} END"
    )
    ll_sql = (
        f"SELECT *, CASE WHEN {qcol} IS NULL THEN NULL ELSE {latlng} END AS __ll FROM ({agg_sql})"
    )
    if out_geometry == "centroid":
        # No polygon is written, so the cell boundary is never built.
        return f"SELECT a.* EXCLUDE (__ll), {centroid} AS geometry FROM ({ll_sql}) a"

    poly = _repaired_poly_wkb()
    geom_cols = (
        f"{poly} AS geometry"
        if out_geometry == "polygon"
        else f"{poly} AS geometry, {centroid} AS centroid"
    )
    repaired = _seam_repair_sql(_cell_boundary_sql(ll_sql, scheme, qcol))
    return f"SELECT a.* EXCLUDE (__bnd, __ll, __ring, __fring), {geom_cols} FROM ({repaired}) a"


def _resolve_resolution(
    scheme,
    input_parquet,
    resolution,
    auto,
    target_per_cell,
    max_cells,
    verbose,
    where: str | None = None,
):
    """Resolve the explicit or auto resolution and validate against scheme bounds.
    ``where`` makes auto size the grid from the filtered row count.
    """
    from geoparquet_io.core.partition import auto_resolution as _auto_resolution

    spec = scheme.spec
    validate_partition_arguments(spec, resolution, auto=auto)
    if auto:
        resolution = _auto_resolution.calculate_auto_resolution(
            input_parquet,
            spec.name,
            target_rows_per_partition=target_per_cell,
            max_partitions=max_cells,
            verbose=verbose,
            where=where,
        )
        if verbose:
            debug(f"Auto-selected {scheme.name} resolution {resolution}")
    validate_index_resolution(scheme.spec, resolution)
    return resolution


def _resolve_bbox_column_for_file(
    input_parquet: str, bbox_column: str | None, verbose: bool
) -> str:
    """Return the bbox covering column to key from, auto-detecting when not given.
    PRIMARY geometry only: a secondary's bbox struct must never be keyed from here.
    """
    if bbox_column:
        return bbox_column
    detected = check_bbox_structure(input_parquet, verbose).get("bbox_column_name")
    if not detected:
        raise InvalidParameterError(
            "bucket-point",
            "bucket_point='bbox' requires a bbox covering column, but none was "
            "detected. Pass bbox_column or use bucket_point='geometry'.",
        )
    return detected


def _validate_bbox_column_in_table(table, bbox_column: str) -> str:
    """The table's own name for an explicit ``bbox_column``, which must be a bbox struct."""

    found = find_column(bbox_column, table.schema.names, option_name="bbox-column")
    if found is None:
        raise InvalidParameterError(
            "bbox-column", f"bbox column '{bbox_column}' not found in the table"
        )
    if not is_bbox_struct_field(table.schema.field(found)):
        raise InvalidParameterError(
            "bbox-column",
            f"column '{bbox_column}' is not a bbox covering struct with xmin/ymin/xmax/ymax fields",
        )
    return found


def _resolve_bbox_column_for_table(table, bbox_column: str | None) -> str:
    """Table-path variant of bbox column resolution (Arrow schema detection).
    PRIMARY geometry only: a secondary's bbox struct must never be keyed from here.
    """

    if bbox_column:
        return _validate_bbox_column_in_table(table, bbox_column)
    detected = _detect_bbox_column_from_table(table)
    if not detected:
        raise InvalidParameterError(
            "bucket-point",
            "bucket_point='bbox' requires a bbox covering column, but none was "
            "detected. Pass bbox_column or use bucket_point='geometry'.",
        )
    return detected


def _warn_files_missing_column(con, input_path: str, column: str) -> None:
    """Warn when a glob input has files that lack the keying ``column``; ``input_path`` is RAW.
    ``union_by_name`` NULLs it there, so those features silently land in the unassigned bucket.
    """
    if not has_glob_pattern(input_path):
        return
    col_lit = sql_literal(column)
    try:
        total, with_col = fetch_one(
            con.execute(
                f"SELECT count(DISTINCT file_name), "
                f"count(DISTINCT file_name) FILTER (WHERE name = {col_lit}) "
                f"FROM parquet_schema({sql_path(input_path)})"
            )
        )
    except duckdb.Error:  # pragma: no cover - best-effort diagnostics only
        return
    if total and with_col < total:
        warn(
            f"{total - with_col} of {total} input files lack column '{column}'; "
            f"their rows have no keying value and will be counted as unassigned"
        )


def _reject_folded_duplicates(con, input_parquet: str, requested: tuple[str, ...]) -> None:
    """Refuse a requested column that two physical columns of one file fold to.
    DuckDB binds both spellings to the first, so only the file's own schema shows the clash.
    """
    if not requested:
        return
    try:
        rows = con.execute(
            f"SELECT file_name, name FROM parquet_schema({sql_path(input_parquet)})"
        ).fetchall()
    except duckdb.Error:  # pragma: no cover - best-effort diagnostics only
        return
    by_file: dict[str, list[str]] = {}
    for file_name, name in rows:
        by_file.setdefault(file_name, []).append(name)
    for name in requested:
        for physical in by_file.values():
            find_column(name, physical, option_name="column")


def _validate_keying_columns_for_file(
    input_parquet: str,
    bucket_point: str,
    bbox_column: str | None,
    verbose: bool,
    requested: tuple[str, ...] = (),
) -> None:
    """Validate the bbox/point keying column against the file schema, before expensive work.
    Also warns when some files of a glob lack it, and refuses case-clashing ``requested`` columns.
    """
    if bucket_point == BUCKET_POINT_GEOMETRY and not requested:
        return
    input_url = resolve_file_url(input_parquet, verbose=False)
    relation = f"read_parquet({sql_path(input_url)}, hive_partitioning=false, union_by_name=true)"
    con = get_duckdb_connection(load_spatial=False, load_httpfs=needs_httpfs(input_parquet))
    try:
        _reject_folded_duplicates(con, input_url, requested)
        if bucket_point == BUCKET_POINT_GEOMETRY:
            return
        if bucket_point == BUCKET_POINT_BBOX and bbox_column:
            _validate_bbox_struct_column(con, relation, bbox_column)
            _warn_files_missing_column(con, input_parquet, bbox_column)
        elif bucket_point != BUCKET_POINT_BBOX:
            _validate_point_column(con, relation, bucket_point)
            _warn_files_missing_column(con, input_parquet, bucket_point)
    finally:
        con.close()


def _unassigned_reason(bucket_point: str, bbox_column: str | None) -> str:
    """Describe why rows had no keying point, per bucket-point mode.
    In bbox and point modes the geometry may be intact, so do not blame it.
    """
    if bucket_point == BUCKET_POINT_BBOX:
        return f"NULL '{bbox_column}' bbox value"
    if bucket_point != BUCKET_POINT_GEOMETRY:
        return f"NULL/empty '{bucket_point}' point"
    return "NULL/empty geometry"


def _validate_out_geometry(out_geometry: str) -> None:
    if out_geometry not in VALID_OUT_GEOMETRY:
        raise InvalidParameterError(
            "out_geometry",
            f"Invalid value '{out_geometry}'. Valid: {', '.join(sorted(VALID_OUT_GEOMETRY))}",
        )


def _result_geo_bbox(con, result) -> list[float] | None:
    """RFC 7946 bbox for a finished grid result, or None if it cannot be taken.
    A plain min/max over a cell cut at the antimeridian would read as global coverage.
    """
    # Measured on the caller's connection, under its memory settings.
    con.register("__agg_result", result)
    try:
        geometry = quote_identifier(BUILT_GEOMETRY_COLUMN)
        source = QuerySource(con, f"SELECT {geometry} FROM __agg_result")
        return bounds_of(source, BUILT_GEOMETRY_COLUMN, antimeridian=True)
    except duckdb.Error as exc:  # pragma: no cover - defensive
        debug(f"Could not compute an antimeridian-aware bbox: {exc}")
        return None
    finally:
        con.unregister("__agg_result")


def aggregate_grid_file(
    scheme: GridScheme,
    input_parquet: str,
    output_parquet: str,
    *,
    options: AggregateOptions | None = None,
    resolution: int | None = None,
    auto: bool = False,
    target_per_cell: int = 10000,
    max_cells: int = 500000,
    cell_column: str | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    geoparquet_version: str | None = None,
    verbose: bool = False,
    show_sql: bool = False,
) -> None:
    """Aggregate a GeoParquet file into grid cells. Writes the output file."""
    options = options or AggregateOptions()
    compression_level = resolve_codec(compression, compression_level, context="process").level
    configure_verbose(verbose)
    cell_column = cell_column or scheme.default_column
    _validate_out_geometry(options.out_geometry)
    if options.where:
        validate_where_clause(options.where)
    # Validate the parameter pairings before any expensive setup (--auto
    # scanning, CRS reads, connection + community-extension install).
    breakdown_spec = parse_breakdown_metric(options.breakdown_metric)
    validate_breakdown_metric(options.breakdown, breakdown_spec)
    metrics, _ = validate_metric_nodata(options.metric, options.metric_nodata, breakdown_spec)
    _validate_bucket_point_args(options.bucket_point, options.bbox_column)
    if options.bucket_point == BUCKET_POINT_BBOX:
        options = replace(
            options,
            bbox_column=_resolve_bbox_column_for_file(input_parquet, options.bbox_column, verbose),
        )
    needed = needed_source_columns(metrics, options.breakdown, breakdown_spec)
    _validate_keying_columns_for_file(
        input_parquet, options.bucket_point, options.bbox_column, verbose, needed
    )
    resolution = _resolve_resolution(
        scheme,
        input_parquet,
        resolution,
        auto,
        target_per_cell,
        max_cells,
        verbose,
        where=options.where,
    )

    # None when the input has no geometry column: the bbox and point-column
    # keying modes never read it (bucket_point_expr refuses it in geometry mode).
    geom_col = primary_geometry_column(input_parquet, verbose=verbose)
    keying = (geom_col, options.bucket_point, options.bbox_column)
    reads = None if options.where else (*needed, *keying)
    input_url = resolve_rewrite_url(input_parquet, verbose, reads=reads)
    if options.bucket_point == BUCKET_POINT_BBOX:
        warn_planar_math_for_file("aggregate", input_parquet, geom_col)
    edges = collect_nonplanar_edges(input_parquet)
    source_crs = crs_of(input_parquet, verbose, geometry_column=geom_col)

    con = open_bounded_connection(
        load_spatial=True, load_httpfs=True, memory_limit=options.memory_limit, verbose=verbose
    )
    try:
        load_index(con, scheme.spec, feature=f"{scheme.name} aggregation")
        con.execute("SET geometry_always_xy = true")

        # The columns a user may name in --metric/--breakdown. The narrowed source hides them, and
        # a missing column must be reported against the whole input.
        read_rel = aggregate_source_relation(input_url)
        _, hidden = bucket_point_expr(
            con, read_rel, geom_col, source_crs, options.bucket_point, options.bbox_column
        )
        input_columns = _without(_relation_columns(con, read_rel), (*hidden, *_RESERVED_INTERNAL))
        source_sql = read_grid_source_sql(
            con,
            input_url,
            geom_col,
            source_crs,
            where=options.where,
            bucket_point=options.bucket_point,
            bbox_column=options.bbox_column,
            keep_columns=needed,
            edges=edges,
        )
        final_sql = build_grid_query(
            con,
            scheme,
            source_sql,
            resolution,
            cell_column,
            options.metric,
            options.breakdown,
            options.breakdown_limit,
            options.out_geometry,
            metric_nodata=options.metric_nodata,
            breakdown_spec=breakdown_spec,
            source_columns=input_columns,
        )
        if show_sql or verbose:
            debug(final_sql)
        result = con.sql(final_sql).arrow().read_all()
        # The cells are keyed in lon/lat, so the output is geographic whatever the input CRS was,
        # and the antimeridian wrap form of the bbox is valid.
        geo_bbox = None if options.out_geometry == "none" else _result_geo_bbox(con, result)
    finally:
        con.close()
        # Release GDAL/spatial native handles before the next spatial connection
        # opens; leaked native state can segfault sibling xdist tests.
        gc.collect()

    # Report features that had no assignable cell (no keying point).
    ids = result.column(cell_column).to_pylist()
    if None in ids:
        unassigned = result.column("count")[ids.index(None)].as_py()
        info(
            f"{unassigned} features had no assignable {scheme.name} cell "
            f"({_unassigned_reason(options.bucket_point, options.bbox_column)})"
        )

    write_aggregate_table(
        result,
        output_parquet,
        options.out_geometry,
        compression=compression,
        compression_level=compression_level,
        geoparquet_version=geoparquet_version,
        verbose=verbose,
        geo_bbox=geo_bbox,
    )
    success(f"Aggregated to {result.num_rows} {scheme.name} cells -> {output_parquet}")


def aggregate_grid_table(
    scheme: GridScheme,
    table,
    *,
    resolution: int,
    options: AggregateOptions | None = None,
    cell_column: str | None = None,
    geometry_column: str | None = None,
) -> pa.Table:
    """Aggregate an in-memory Arrow table into grid cells. Returns a new Arrow table."""
    options = options or AggregateOptions()
    cell_column = cell_column or scheme.default_column
    _validate_out_geometry(options.out_geometry)
    if options.where:
        validate_where_clause(options.where)
    # Validate the parameter pairings before connection setup and extension install.
    breakdown_spec = parse_breakdown_metric(options.breakdown_metric)
    validate_breakdown_metric(options.breakdown, breakdown_spec)
    metrics, _ = validate_metric_nodata(options.metric, options.metric_nodata, breakdown_spec)
    _validate_bucket_point_args(options.bucket_point, options.bbox_column)
    if options.bucket_point == BUCKET_POINT_BBOX:
        options = replace(
            options, bbox_column=_resolve_bbox_column_for_table(table, options.bbox_column)
        )
    validate_index_resolution(scheme.spec, resolution)

    # None when the table has no geometry column: the bbox and point-column
    # keying modes never read it (bucket_point_expr refuses it in geometry mode).
    geom_col = resolve_geometry_column(table, geometry_column, where="the table", required=False)
    con = open_bounded_connection(
        load_spatial=True, load_httpfs=False, memory_limit=options.memory_limit
    )
    try:
        load_index(con, scheme.spec, feature=f"{scheme.name} aggregation")
        con.execute("SET geometry_always_xy = true")
        if options.bucket_point == BUCKET_POINT_BBOX:
            warn_planar_math("aggregate", table, geom_col)
        edges = table_nonplanar_edges(table, geom_col, None)
        needed = needed_source_columns(metrics, options.breakdown, breakdown_spec)
        keying = (geom_col, options.bucket_point, options.bbox_column)
        reads = None if options.where else (*needed, *keying)
        register_arrow(con, "__agg_input", table, reads=reads)
        source_crs = crs_of(table, geometry_column=geom_col)
        pt_expr, exclude = bucket_point_expr(
            con,
            "__agg_input",
            geom_col,
            source_crs,
            options.bucket_point,
            options.bbox_column,
            edges,
        )
        hidden = (*((geom_col,) if geom_col else ()), *exclude, *_RESERVED_INTERNAL)
        input_columns = _without(_relation_columns(con, "__agg_input"), hidden)
        select_list = source_select_list(
            con,
            "__agg_input",
            needed,
            hidden,
        )
        source_sql = f"SELECT {select_list}{pt_expr} AS __pt FROM __agg_input{where_sql_fragment(options.where)}"
        final_sql = build_grid_query(
            con,
            scheme,
            source_sql,
            resolution,
            cell_column,
            options.metric,
            options.breakdown,
            options.breakdown_limit,
            options.out_geometry,
            metric_nodata=options.metric_nodata,
            breakdown_spec=breakdown_spec,
            source_columns=input_columns,
        )
        return con.sql(final_sql).arrow().read_all()
    finally:
        con.close()
        # Release GDAL/spatial native handles before the next spatial connection
        # opens; leaked native state can segfault sibling xdist tests.
        gc.collect()
