#!/usr/bin/env python3

"""Auto-resolution calculation for spatial partitioning."""

from __future__ import annotations

from geoparquet_io.core.crs_utils import source_crs_string
from geoparquet_io.core.duckdb_utils import (
    fetch_one,
    get_duckdb_connection,
    sql_path,
    uses_aws_profile,
    validate_where_clause,
    where_sql_fragment,
)
from geoparquet_io.core.file_utils import resolve_file_url
from geoparquet_io.core.geometry_detection import (
    primary_geometry_column,
    require_geometry_column,
    resolve_geometry_read,
)
from geoparquet_io.core.index_ops import (
    calculate_index_resolution,
    file_key_inputs,
    get_index_spec,
    index_point,
    load_index,
)
from geoparquet_io.core.logging_config import debug, info, warn
from geoparquet_io.core.remote import needs_httpfs

# Sampling a multiple of the target partition count keeps cells well-populated, so the
# sampled cell count is a good estimate. The ceiling bounds the probe's cost.
_PROBE_OVERSAMPLE = 100
_PROBE_MIN_SAMPLE = 50_000
_PROBE_MAX_SAMPLE = 500_000


def _count_query(url: str, where: str | None) -> str:
    """``COUNT(*)`` over ``url``, with any WHERE clause nested in a subquery.

    The nesting is a safety boundary: DuckDB's ``execute()`` runs multi-statement strings.
    """
    if not where:
        return f"SELECT COUNT(*) FROM {sql_path(url)}"
    return (
        f"SELECT COUNT(*) FROM (SELECT 1 FROM {sql_path(url)}"
        f"{where_sql_fragment(where)}) AS __filtered"
    )


@uses_aws_profile
def _get_total_row_count(
    input_parquet: str,
    verbose: bool = False,
    profile: str | None = None,
    where: str | None = None,
) -> int:
    """Get the number of rows in a Parquet file that match ``where``."""

    input_url = resolve_file_url(input_parquet, verbose)

    # Create connection inside try block to ensure cleanup on any error
    con = None
    try:
        con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_parquet))

        result = fetch_one(con.execute(_count_query(input_url, where)))
        return result[0] if result else 0
    finally:
        if con is not None:
            con.close()


def _geom_sql(con, url: str, geom_col: str) -> str:
    """Return a GEOMETRY-typed SQL expression for ``geom_col`` in ``url``.

    A WKB column is decoded, and a malformed value is NULL.
    """
    return resolve_geometry_read(con, sql_path(url), geom_col, relation=True).shape_expr


def _probe_distinct_cell_counts(
    con,
    url: str,
    index_type: str,
    point: str,
    sample_clause: str,
    resolutions: list[int],
    where: str | None = None,
) -> list[int]:
    """Count distinct non-empty cells per resolution over a bounded sample.

    Use reservoir, not block, sampling (rows may be sorted), and nest ``where`` beneath the sample.
    """
    filtered = f"(SELECT {point} AS c FROM {sql_path(url)}{where_sql_fragment(where)})"
    sample_cte = f"SELECT ST_X(c) AS lon, ST_Y(c) AS lat FROM {filtered}{sample_clause}"
    spec = get_index_spec(index_type)
    if spec.prefix_partition:
        # A level-r quadkey is the length-r prefix of a finer one, so compute the finest once
        # per row and take substrings.
        max_res = resolutions[-1]
        cols = ", ".join(
            f"COUNT(DISTINCT substr(qk, 1, {r})) AS c{i}" for i, r in enumerate(resolutions)
        )
        query = (
            f"WITH sample AS ({sample_cte}), "
            f"keyed AS (SELECT {spec.expression('lon', 'lat', max_res)} AS qk "
            f"FROM sample WHERE lon IS NOT NULL AND lat IS NOT NULL) "
            f"SELECT {cols} FROM keyed"
        )
    else:
        cols = ", ".join(
            f"COUNT(DISTINCT {spec.expression('lon', 'lat', r)}) AS c{i}"
            for i, r in enumerate(resolutions)
        )
        query = (
            f"WITH sample AS ({sample_cte}) SELECT {cols} FROM sample "
            f"WHERE lon IS NOT NULL AND lat IS NOT NULL"
        )
    return list(fetch_one(con.execute(query)))


def _select_closest_resolution(
    resolutions: list[int], counts: list[int], target_partitions: float
) -> int:
    """Resolution whose distinct cell count is closest to the target.

    The strict comparison keeps the coarsest resolution among ties.
    """
    best_res = resolutions[0]
    best_diff: float | None = None
    for res, count in zip(resolutions, counts, strict=False):
        diff = abs(count - target_partitions)
        if best_diff is None or diff < best_diff:
            best_diff = diff
            best_res = res
    return best_res


@uses_aws_profile
def _probe_extent_resolution(
    input_parquet: str,
    spatial_index_type: str,
    target_partitions: float,
    min_resolution: int,
    max_resolution: int,
    total_rows: int,
    verbose: bool = False,
    profile: str | None = None,
    where: str | None = None,
    use_centroid: bool = False,
) -> int | None:
    """Pick the resolution whose non-empty cell count, from a sample, best matches the target.

    Returns None if the data cannot be probed, so the caller uses the global estimate.
    """

    url = resolve_file_url(input_parquet, verbose)
    resolutions = list(range(min_resolution, max_resolution + 1))
    con = None
    try:
        con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_parquet))
        # Ensure ST_Transform (CRS-aware probing) emits lon/lat order.
        con.execute("SET geometry_always_xy = true;")
        spec = get_index_spec(spatial_index_type)
        load_index(con, spec)

        geom_col = require_geometry_column(
            primary_geometry_column(input_parquet, verbose=verbose), input_parquet
        )
        # Key each row the way the driver will: the same CRS, the same edges and the same
        # bbox-midpoint decision.
        source_crs = source_crs_string(input_parquet, verbose, geom_col)
        edges, bbox_col, _advice = file_key_inputs(
            spec, input_parquet, geom_col, source_crs, use_centroid, verbose
        )
        # With a bbox the probe reads no geometry: a shape cut at +/-180 counts for one wrong cell.
        geom_sql = None if bbox_col else _geom_sql(con, url, geom_col)
        point = index_point(geom_sql, source_crs, bbox_col, edges)

        sample_size = min(
            total_rows,
            _PROBE_MAX_SAMPLE,
            max(int(target_partitions * _PROBE_OVERSAMPLE), _PROBE_MIN_SAMPLE),
        )
        # Skip the reservoir sample (a full scan) when the file already fits the
        # budget; otherwise draw a uniform sample of sample_size rows.
        sample_clause = "" if sample_size >= total_rows else f" USING SAMPLE {sample_size} ROWS"
        counts = _probe_distinct_cell_counts(
            con, url, spatial_index_type, point, sample_clause, resolutions, where
        )
    except Exception as e:
        # Warn without --verbose too: the global formula gives a wrong but plausible resolution.
        warn(f"Extent-aware probe unavailable ({e}); using global estimate")
        return None
    finally:
        if con is not None:
            con.close()

    # All-zero counts mean the sample held no usable geometry. Treat that as a probe failure,
    # or the coarsest resolution would be chosen silently.
    if not any(counts):
        warn("Extent-aware probe found no non-empty cells; using global estimate")
        return None

    resolution = _select_closest_resolution(resolutions, counts, target_partitions)
    if verbose:
        cell_count = counts[resolutions.index(resolution)]
        info(
            f"{spatial_index_type} extent-aware resolution: {resolution} "
            f"(~{cell_count} non-empty cells, target ~{target_partitions:.0f} partitions)"
        )
    return resolution


def calculate_auto_resolution(
    input_parquet: str,
    spatial_index_type: str,
    target_rows_per_partition: int,
    max_partitions: int = 10000,
    min_resolution: int | None = None,
    max_resolution: int | None = None,
    verbose: bool = False,
    profile: str | None = None,
    where: str | None = None,
    use_centroid: bool = False,
) -> int:
    """Calculate the 'h3', 'quadkey', 'a5' or 's2' resolution for a target partition size.

    ``use_centroid`` must match the partition's own setting. ValueError on bad parameters.
    """
    # Validate parameters
    if target_rows_per_partition <= 0:
        raise ValueError(
            f"target_rows_per_partition must be a positive integer, got {target_rows_per_partition}"
        )

    if max_partitions <= 0:
        raise ValueError(f"max_partitions must be a positive integer, got {max_partitions}")

    # Validate here: callers of this shared entry point may pass a clause straight through.
    if where:
        validate_where_clause(where)

    if verbose:
        debug(f"Calculating auto-resolution for {spatial_index_type}...")

    # Get total row count
    total_rows = _get_total_row_count(input_parquet, verbose, profile, where=where)

    if verbose:
        debug(f"Total rows: {total_rows:,}")

    if total_rows == 0:
        # Name the filter when there is one: the file may be full of rows and
        # only the clause empty-handed, which "no rows" alone would misattribute.
        if where:
            raise ValueError(
                f'No rows match the --where filter "{where}", so there is nothing to size '
                "the resolution on. Check the clause, or pass an explicit resolution."
            )
        raise ValueError("Input file has no rows")

    spec = get_index_spec(spatial_index_type)

    def probe(target, minimum, maximum):
        return _probe_extent_resolution(
            input_parquet=input_parquet,
            spatial_index_type=spatial_index_type,
            target_partitions=target,
            min_resolution=minimum,
            max_resolution=maximum,
            total_rows=total_rows,
            verbose=verbose,
            profile=profile,
            where=where,
            use_centroid=use_centroid,
        )

    return calculate_index_resolution(
        spec,
        total_rows,
        target_rows_per_partition,
        max_partitions,
        min_resolution,
        max_resolution,
        verbose,
        probe=probe,
    )
