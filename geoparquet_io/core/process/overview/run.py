#!/usr/bin/env python3
"""Orchestration for `gpio process overview`: build coarser aggregate levels."""

from __future__ import annotations

import math
import os
from collections.abc import Sequence
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.column_selection import matching_columns
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.duckdb_utils import (
    fetch_one,
    quote_identifier,
    register_arrow,
    sql_path,
)
from geoparquet_io.core.edges import PLANAR, representative_point_sql
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.file_utils import handle_output_overwrite, resolve_file_url
from geoparquet_io.core.geo_metadata import (
    QuerySource,
    bounds_of,
    sanitized_carried_geo_of_file,
)
from geoparquet_io.core.geometry_detection import BUILT_GEOMETRY_COLUMN
from geoparquet_io.core.geometry_repair import warn_planar_math_for_file
from geoparquet_io.core.index_ops import get_index_spec, load_index
from geoparquet_io.core.logging_config import configure_verbose, debug, success
from geoparquet_io.core.logging_config import info as log_info
from geoparquet_io.core.process.aggregate.common import (
    geometry_to_geom_expr,
)
from geoparquet_io.core.process.overview.detect import (
    ADMIN_SCHEME,
    GRID_SCHEMES,
    AggregateInfo,
    aggregate_connection,
    detect_aggregate_info,
)
from geoparquet_io.core.process.overview.levels import (
    DEFAULT_MAX_TILE_KB,
    MAX_PROBE_ZOOM,
    Band,
    estimate_bytes_per_cell,
    probe_worst_tile_counts,
    select_bands,
)
from geoparquet_io.core.process.overview.rollup import (
    admin_parent_expr,
    build_level_sql,
    validate_level,
    with_input_bbox,
)
from geoparquet_io.core.remote import is_http_url, parquet_source
from geoparquet_io.core.write_funnels import write_aggregate_table


def overview_output_path(
    input_parquet: str, scheme: str, level: int | str, output_dir: str | None = None
) -> str:
    """Sibling path for one overview level, without an http(s) URL's query.

    ``cells.parquet`` -> ``cells_r7.parquet``; ``by.parquet`` -> ``by_country.parquet``.
    """
    path = Path(input_parquet.partition("?")[0] if is_http_url(input_parquet) else input_parquet)
    directory = Path(output_dir) if output_dir else path.parent
    suffix = path.suffix or ".parquet"
    if scheme == ADMIN_SCHEME:
        return str(directory / f"{path.stem}_{level}{suffix}")
    return str(directory / f"{path.stem}_r{level}{suffix}")


def parse_levels(levels: str | Sequence[int | str], info: AggregateInfo) -> list[int | str]:
    """Normalize an explicit ``levels`` parameter (comma string or list)."""
    if isinstance(levels, str):
        raw: list = [part.strip() for part in levels.split(",") if part.strip()]
    else:
        raw = list(levels)
    if not raw:
        raise InvalidParameterError("levels", "no levels given")
    parsed = [validate_level(info, level) for level in raw]
    if len(set(parsed)) != len(parsed):
        raise InvalidParameterError("levels", f"duplicate levels in {parsed}")
    if info.scheme == ADMIN_SCHEME:
        return parsed
    return sorted(parsed)


def _grid_cells_probe_sql(info: AggregateInfo, source_sql: str, level: int) -> str:
    """One lon/lat row per distinct level-``level`` parent cell of a grid input."""
    qcol = quote_identifier(info.cell_column)
    if level == info.base_level:
        parent = qcol
    else:
        parent = GRID_SCHEMES[info.scheme].spec.parent_template.format(cell=qcol, level=level)
    scheme = GRID_SCHEMES[info.scheme]
    lonlat = scheme.latlng_template.format(cell="__parent")
    lon, lat = ("__ll[1]", "__ll[2]") if scheme.spec.longitude_first else ("__ll[2]", "__ll[1]")
    return (
        f"SELECT {lon} AS lon, {lat} AS lat FROM ("
        f"SELECT {lonlat} AS __ll FROM ("
        f"SELECT DISTINCT {parent} AS __parent FROM ({source_sql}) "
        f"WHERE {qcol} IS NOT NULL))"
    )


def _admin_cells_probe_sql(con, info: AggregateInfo, source_sql: str, level: str) -> str:
    """One lon/lat row per admin bucket at ``level`` ('region' base or 'country')."""
    if info.out_geometry == "none":
        raise InvalidParameterError(
            "levels",
            "cannot auto-select admin overview zoom bands for an aggregate "
            "without geometry; pass explicit levels",
        )
    qcol = quote_identifier(info.cell_column)
    geom_expr = geometry_to_geom_expr(con, f"({source_sql})", BUILT_GEOMETRY_COLUMN)
    centroids = (
        f"SELECT {qcol}, ST_X(__c) AS lon, ST_Y(__c) AS lat FROM ("
        f"SELECT {qcol}, {representative_point_sql(geom_expr, PLANAR)} AS __c FROM ({source_sql}) "
        f"WHERE geometry IS NOT NULL AND {qcol} != 'unassigned')"
    )
    if level == "region":
        return f"SELECT lon, lat FROM ({centroids})"
    # Circular mean of longitudes: antimeridian-spanning countries (US, RU,
    # FJ, NZ) must probe near +/-180, not at the naive AVG(lon) near lon 0.
    lon_expr = "degrees(atan2(AVG(sin(radians(lon))), AVG(cos(radians(lon)))))"
    return (
        f"SELECT {lon_expr} AS lon, AVG(lat) AS lat FROM ({centroids}) "
        f"GROUP BY {admin_parent_expr(info.cell_column)}"
    )


def plan_bands(
    con,
    source_sql: str,
    info: AggregateInfo,
    levels: list[int | str] | None = None,
    max_tile_kb: int = DEFAULT_MAX_TILE_KB,
    bytes_per_cell: float | None = None,
    verbose: bool = False,
    max_probe_zoom: int | None = None,
) -> list[Band]:
    """Probe worst-tile cell counts and select zoom bands for the pyramid.

    ``levels`` must be validated, coarse-to-fine, without the base. ``max_probe_zoom`` caps bands.
    """
    if info.scheme == ADMIN_SCHEME:
        candidates: list[int | str] = ["country", "region"]
    elif levels is not None:
        candidates = [*levels, info.base_level]
    else:
        scheme = GRID_SCHEMES[info.scheme]
        candidates = [*range(scheme.spec.min_resolution, int(info.base_level)), info.base_level]

    bpc = bytes_per_cell or estimate_bytes_per_cell(info.num_attributes, info.out_geometry)
    probe_zoom = MAX_PROBE_ZOOM if max_probe_zoom is None else max(0, max_probe_zoom)
    load_index(con, get_index_spec("quadkey"))
    worst: dict[int | str, dict[int, int]] = {}
    for level in candidates:
        if info.scheme == ADMIN_SCHEME:
            cells_sql = _admin_cells_probe_sql(con, info, source_sql, str(level))
        else:
            cells_sql = _grid_cells_probe_sql(info, source_sql, int(level))
        worst[level] = probe_worst_tile_counts(con, cells_sql, max_zoom=probe_zoom)
    bands = select_bands(worst, candidates, bpc, max_tile_kb)
    if verbose:
        debug(f"Estimated {bpc:.0f} bytes/cell; selected bands: {bands}")
    return bands


def _auto_levels(
    con,
    source_sql: str,
    info: AggregateInfo,
    max_tile_kb: int,
    bytes_per_cell: float | None,
    verbose: bool,
) -> list[int | str]:
    """Auto-select the overview levels to build, ``[]`` when the base already fits the budget.

    A geometry-less admin aggregate cannot be probed and uses its only coarser level.
    """
    if info.scheme == ADMIN_SCHEME and info.out_geometry == "none":
        return ["country"]
    bands = plan_bands(
        con,
        source_sql,
        info,
        max_tile_kb=max_tile_kb,
        bytes_per_cell=bytes_per_cell,
        verbose=verbose,
    )
    return [band.level for band in bands if band.level != info.base_level]


def _write_overview(
    table: pa.Table,
    out_path: str,
    info: AggregateInfo,
    compression: str | None,
    compression_level: int | None,
    gpq_version: str | None,
    verbose: bool,
    geo_bbox: list[float] | None = None,
    input_modified_ns: int = 0,
) -> None:
    write_aggregate_table(
        table,
        out_path,
        info.out_geometry,
        compression=compression,
        compression_level=compression_level,
        geoparquet_version=gpq_version,
        verbose=verbose,
        geo_bbox=geo_bbox,
    )
    # atomic_write can date the input ahead of the clock; its overview must not look older.
    written = os.stat(out_path)
    if written.st_mtime_ns < input_modified_ns:
        os.utime(out_path, ns=(written.st_atime_ns, input_modified_ns))


def _overview_geo_bbox(con, table: pa.Table, info: AggregateInfo) -> list[float] | None:
    """RFC 7946 bbox for one rolled-up level, wrap form included.

    A parent cell can be cut at the antimeridian. On failure the bbox is left to the writer.
    """
    if info.out_geometry == "none":
        return None
    # Measured on the caller's connection, under its memory settings.
    con.register("__overview_result", table)
    try:
        source = QuerySource(con, "SELECT geometry FROM __overview_result")
        return bounds_of(source, BUILT_GEOMETRY_COLUMN, antimeridian=True)
    except duckdb.Error as exc:  # pragma: no cover - defensive
        debug(f"Could not compute an antimeridian-aware bbox: {exc}")
        return None
    finally:
        con.unregister("__overview_result")


def create_overviews(
    input_parquet: str,
    *,
    levels: str | list[int | str] | None = None,
    max_tile_kb: int = DEFAULT_MAX_TILE_KB,
    bytes_per_cell: float | None = None,
    cell_column: str | None = None,
    scheme: str | None = None,
    output_dir: str | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    geoparquet_version: str | None = None,
    force: bool = False,
    verbose: bool = False,
    show_sql: bool = False,
    memory_limit: str | None = None,
) -> list[tuple[int | str, str]]:
    """Build coarser overview levels from a `gpio process aggregate` output.

    Returns ``(level, output_path)`` pairs, coarse to fine. ``max_tile_kb`` drives auto selection.
    """
    compression_level = resolve_codec(compression, compression_level, context="process").level
    configure_verbose(verbose)
    # The rollup unions and centroids cells on the plane, so a non-planar input still
    # runs but gets a planar answer.
    warn_planar_math_for_file("overview", input_parquet)
    with aggregate_connection(input_parquet, verbose, memory_limit) as (con, relation):
        info = detect_aggregate_info(
            con, relation, cell_column, scheme, sanitized_carried_geo_of_file(input_parquet)
        )
        target_levels = _plan_levels(
            con, relation, info, levels, max_tile_kb, bytes_per_cell, verbose
        )
        if not target_levels:
            log_info("Base level fits the tile budget at every zoom; no overview levels needed")
            return []
        outputs = [
            overview_output_path(input_parquet, info.scheme, level, output_dir)
            for level in target_levels
        ]
        _refuse_existing(outputs, force)
        return _build_levels(
            con,
            relation,
            info,
            target_levels,
            outputs,
            compression=compression,
            compression_level=compression_level,
            geoparquet_version=geoparquet_version,
            verbose=verbose,
            show_sql=show_sql,
            input_modified_ns=_modified_ns(input_parquet),
            memory_limit=memory_limit,
        )


def _plan_levels(
    con, relation: str, info: AggregateInfo, levels, max_tile_kb, bytes_per_cell, verbose
) -> list[int | str]:
    """The coarser levels to build: the user's list, or the tile-budget probe."""
    if levels is not None:
        return parse_levels(levels, info)
    return _auto_levels(
        con, f"SELECT * FROM {relation}", info, max_tile_kb, bytes_per_cell, verbose
    )


def _refuse_existing(paths: list[str], force: bool) -> None:
    """Refuse to silently overwrite files the user did not name one by one
    (the --force gate gpio pmtiles pyramid shares, through the one owner)."""
    for path in paths:
        handle_output_overwrite(path, force, flag="--force")


def _modified_ns(input_parquet: str) -> int:
    """When the input was last modified; 0 for a URL or a glob. Ask before reading its rows."""
    try:
        return os.stat(input_parquet).st_mtime_ns
    except OSError:
        return 0


def _build_levels(
    con,
    relation: str,
    info: AggregateInfo,
    target_levels: list[int | str],
    outputs: list[str],
    *,
    compression: str | None,
    compression_level: int | None,
    geoparquet_version: str | None,
    verbose: bool,
    show_sql: bool,
    input_modified_ns: int = 0,
    memory_limit: str | None = None,
) -> list[tuple[int | str, str]]:
    """Roll the input up to each level and write it as a sibling file."""
    source_sql = f"SELECT * FROM {relation}"
    for out_path in outputs:
        Path(out_path).parent.mkdir(parents=True, exist_ok=True)
    # Averages lack per-metric non-NULL counts: an intermediate count would
    # give NULL children weight at the next level. Keep those on the base.
    composable = info.scheme != ADMIN_SCHEME and not any(
        col.func == "avg" for col in info.rollup_columns
    )
    jobs = list(zip(target_levels, outputs, strict=True))
    if composable:
        jobs.sort(key=lambda job: int(job[0]), reverse=True)
    try:
        for index, (level, out_path) in enumerate(jobs):
            sql = build_level_sql(con, info, source_sql, level, memory_limit=memory_limit)
            if show_sql or verbose:
                debug(sql)
            table = with_input_bbox(con.sql(sql).arrow().read_all(), info.bbox_field)
            _write_overview(
                table,
                out_path,
                info,
                compression,
                compression_level,
                geoparquet_version,
                verbose,
                geo_bbox=_overview_geo_bbox(con, table, info),
                input_modified_ns=input_modified_ns,
            )
            success(f"Wrote level {level} overview ({table.num_rows} rows) -> {out_path}")
            if composable and index + 1 < len(jobs):
                register_arrow(con, "__overview_previous", table)
                source_sql = "SELECT * FROM __overview_previous"
    finally:
        if composable:
            con.unregister("__overview_previous")
    return list(zip(target_levels, outputs, strict=True))


def create_overview_file(
    input_parquet: str,
    overview_out: str,
    *,
    levels: str | list[int | str] | None = None,
    cell_detail: float | None = None,
    explicit_gsd: str | list[float] | None = None,
    max_tile_kb: int = DEFAULT_MAX_TILE_KB,
    bytes_per_cell: float | None = None,
    cell_column: str | None = None,
    scheme: str | None = None,
    output_dir: str | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    geoparquet_version: str | None = None,
    force: bool = False,
    verbose: bool = False,
    show_sql: bool = False,
    memory_limit: str | None = None,
) -> str:
    """Build the level ladder and assemble it into one overview GeoParquet.

    Every requested level is kept. A level's ``gsd`` (metres) is its cell width / ``cell_detail``.
    """
    compression_level = resolve_codec(compression, compression_level, context="process").level
    from geoparquet_io.core.process.overview.overview_file import (
        DEFAULT_CELL_DETAIL,
        LevelInput,
        write_overview_file,
    )

    configure_verbose(verbose)
    cell_detail = DEFAULT_CELL_DETAIL if cell_detail is None else cell_detail
    if not (math.isfinite(cell_detail) and cell_detail > 0):
        raise InvalidParameterError("cell_detail", f"must be a positive number, got {cell_detail}")
    gsds_wanted = _parse_explicit_gsd(explicit_gsd)
    _refuse_overview_out(input_parquet, overview_out, force, geoparquet_version)

    with aggregate_connection(input_parquet, verbose, memory_limit) as (con, relation):
        info = detect_aggregate_info(
            con, relation, cell_column, scheme, sanitized_carried_geo_of_file(input_parquet)
        )
        target_levels = _plan_levels(
            con, relation, info, levels, max_tile_kb, bytes_per_cell, verbose
        )
        if gsds_wanted is not None and len(gsds_wanted) != len(target_levels) + 1:
            raise InvalidParameterError(
                "gsd",
                f"expected {len(target_levels) + 1} GSD value(s) -- one per built level "
                f"({len(target_levels)}) plus the base -- got {len(gsds_wanted)}",
            )
        if gsds_wanted is None and info.out_geometry == "none":
            raise InvalidParameterError(
                "gsd",
                "this aggregate carries no geometry, so cell widths cannot be measured; "
                "pass --gsd with one value per level plus the base",
            )
        outputs = [
            overview_output_path(input_parquet, info.scheme, level, output_dir)
            for level in target_levels
        ]
        _refuse_existing(outputs, force)
        built = _build_levels(
            con,
            relation,
            info,
            target_levels,
            outputs,
            compression=compression,
            compression_level=compression_level,
            geoparquet_version=geoparquet_version,
            verbose=verbose,
            show_sql=show_sql,
            input_modified_ns=_modified_ns(input_parquet),
            memory_limit=memory_limit,
        )
        # Coarse first: the built ladder, then the base, which is the input
        # itself and always the finest (OVERVIEWS_SPEC 4.2).
        paths = [*(path for _, path in built), input_parquet]
        gsds = gsds_wanted or _measured_gsds(con, paths, cell_detail)

    write_overview_file(
        [LevelInput(path=p, gsd=g) for p, g in zip(paths, gsds, strict=True)],
        overview_out,
        geoparquet_version=geoparquet_version,
        compression=compression,
        compression_level=compression_level,
        verbose=verbose,
        memory_limit=memory_limit,
    )
    success(f"Wrote {overview_out} with {len(paths)} level(s)")
    return overview_out


def _refuse_overview_out(
    input_parquet: str, overview_out: str, force: bool, geoparquet_version: str | None
) -> None:
    """Refuse output that is the input, exists without ``force``, or shadows a ``level`` column.
    Also a version with no place for the bbox covering the format requires.
    """
    if geoparquet_version in ("1.0", "parquet-geo-only"):
        raise InvalidParameterError(
            "geoparquet_version",
            f"{geoparquet_version} cannot declare the bbox covering an overview file needs; "
            "use 1.1 or 2.0",
        )
    handle_output_overwrite(overview_out, force, input_parquet, flag="--force")
    with parquet_source(input_parquet) as source:
        names = matching_columns("level", pq.read_schema(source).names)
    if names:
        raise InvalidParameterError(
            "input",
            f"{input_parquet} already has a column named {names[0]!r}; an overview file's "
            "`level` column would shadow it in reader predicates (OVERVIEWS_SPEC 4.1). "
            "Rename the source column first.",
        )


def _measured_gsds(con, paths: list[str], cell_detail: float) -> list[float]:
    """Each level's GSD, in metres, from the median width of its own cells.

    Do not derive it from extent and count: that is cell spacing, far too large for sparse cells.
    """
    from geoparquet_io.core.process.overview.overview_file import METERS_PER_DEGREE

    gsds: list[float] = []
    for path in paths:
        url = resolve_file_url(path)
        row = fetch_one(
            con.execute(
                "SELECT median(ST_XMax(geometry) - ST_XMin(geometry)), "
                "median(ST_YMax(geometry) - ST_YMin(geometry)) "
                f"FROM read_parquet({sql_path(url)}) WHERE geometry IS NOT NULL"
            )
        )
        dx, dy = (float(v or 0.0) for v in (row or (0.0, 0.0)))
        width_m = math.sqrt(dx * dy) * METERS_PER_DEGREE
        if not width_m > 0:
            raise InvalidParameterError(
                "gsd", f"could not measure a cell width in {path}; pass --gsd explicitly"
            )
        gsds.append(width_m / cell_detail)
    if any(gsds[i] >= gsds[i - 1] for i in range(1, len(gsds))):
        raise InvalidParameterError(
            "gsd",
            f"measured cell widths do not shrink coarse->fine ({gsds}); pass --gsd explicitly",
        )
    return gsds


def _parse_explicit_gsd(spec: str | list[float] | None) -> list[float] | None:
    """An explicit, strictly decreasing GSD ladder in metres, which overrides measured sizing.

    The caller checks the count once the levels are known.
    """
    if spec is None:
        return None
    try:
        values = (
            [float(part) for part in spec.split(",") if part.strip()]
            if isinstance(spec, str)
            else [float(v) for v in spec]
        )
    except (TypeError, ValueError):
        raise InvalidParameterError(
            "gsd", f"expected comma-separated metres (e.g. 2000,800,300), got {spec!r}"
        ) from None
    if not values or any(not (math.isfinite(v) and v > 0) for v in values):
        raise InvalidParameterError("gsd", f"GSDs must be positive metres, got {values}")
    if any(values[i] >= values[i - 1] for i in range(1, len(values))):
        raise InvalidParameterError("gsd", f"GSDs must be strictly decreasing, got {values}")
    return values
