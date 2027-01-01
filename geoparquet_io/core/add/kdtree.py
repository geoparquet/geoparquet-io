#!/usr/bin/env python3

from __future__ import annotations

import os

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.arrow_geo_metadata import with_stated_type_crs
from geoparquet_io.core.column_selection import unique_name
from geoparquet_io.core.common import get_parquet_metadata
from geoparquet_io.core.crs_utils import column_is_geographic
from geoparquet_io.core.duckdb_metadata import resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    fetch_one,
    get_duckdb_connection,
    planar_view,
    query_schema,
    quote_identifier,
    sql_path,
)
from geoparquet_io.core.edges import PLANAR, representative_point_sql
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.file_utils import (
    handle_output_overwrite,
    resolve_file_url,
    scratch_file,
    unlink_released_file,
)
from geoparquet_io.core.geometry_detection import (
    primary_geometry_column,
    require_geometry_column,
    resolve_geometry_column,
    resolve_geometry_read,
)
from geoparquet_io.core.geometry_repair import warn_planar_math, warn_planar_math_for_file
from geoparquet_io.core.logging_config import (
    configure_verbose,
    debug,
    info,
    progress,
    success,
    warn,
)
from geoparquet_io.core.parquet_writer import WriteOptions
from geoparquet_io.core.partition.reader import require_single_file
from geoparquet_io.core.remote import (
    display_path,
    needs_httpfs,
)
from geoparquet_io.core.sizing import bytes_to_mb
from geoparquet_io.core.stream_io import file_stream_metadata, write_output
from geoparquet_io.core.streaming import is_stdin, should_stream_output
from geoparquet_io.core.write_funnels import read_stdin_to_temp_file, write_parquet_with_metadata

#: Rows per partition when neither `--partitions` nor `--auto` is given. The Python API's
#: ``target_rows`` shares it, so `auto=True` matches the CLI.
DEFAULT_KDTREE_TARGET_ROWS = 120000

#: Wording shared by every KD-tree front door, so the same mistake reads the same
#: way whether it was made through the CLI, `ops` or `Table`.
ITERATIONS_CONFLICT = "cannot specify both iterations and auto"
ITERATIONS_MISSING = "must specify either iterations or auto"


def _file_size_mb(path: str) -> float:
    """Size of ``path`` in MB, or 0.0 when it cannot be stat'd (e.g. a URL)."""
    try:
        return bytes_to_mb(os.path.getsize(path))
    except OSError:
        return 0.0


def require_iterations_or_auto(
    iterations: int | None, auto_target_rows: int | tuple[str, int] | None
) -> None:
    """Raise InvalidParameterError unless exactly one of the two is given; never guess a size."""
    if iterations is not None and auto_target_rows is not None:
        raise InvalidParameterError("auto", ITERATIONS_CONFLICT)
    if iterations is None and auto_target_rows is None:
        raise InvalidParameterError("iterations", ITERATIONS_MISSING)


def resolve_auto_iterations(
    total_count: int,
    auto_target_rows: int | tuple[str, int],
    file_size_mb: float,
    verbose: bool = False,
    announce: bool = True,
) -> int:
    """Return the splits (``2 ** result`` partitions) for ``N`` rows or a ``(mode, value)`` pair.
    Raises InvalidParameterError on a non-positive target, or "mb" with an unknown file size.
    """
    if isinstance(auto_target_rows, tuple):
        mode, value = auto_target_rows
    else:
        mode, value = "rows", auto_target_rows

    if value <= 0:
        raise InvalidParameterError("target_rows", f"must be positive, got {value}")

    if mode == "mb":
        if file_size_mb <= 0:
            raise InvalidParameterError(
                "auto",
                "cannot size partitions from a MB target: the input's file size "
                "is unknown; use a rows target instead",
            )
        # Rows that fit in the target size: (total_rows * target_mb) / file_mb
        target_rows = max(1, int((total_count * value) / file_size_mb))
        target_desc = f"{value:,.1f} MB"
    else:
        target_rows = value
        target_desc = f"{value:,} rows"

    iterations = _find_optimal_iterations(total_count, target_rows, verbose)

    if announce:
        partition_count = 2**iterations
        avg_rows = total_count / partition_count
        avg_mb = file_size_mb / partition_count
        info(
            f"Auto-selected {partition_count} partitions (avg ~{avg_rows:,.0f} rows, "
            f"~{avg_mb:,.1f} MB/partition, target: {target_desc})"
        )

    return iterations


def _find_optimal_iterations(total_rows, target_rows, verbose=False):
    """
    Find optimal iteration count to get closest to target_rows per partition.

    Uses adaptive search: tests iterations until we start moving away from target.
    """
    best_iterations = None
    best_distance = float("inf")

    # Test iterations from 1 to 20
    for i in range(1, 21):
        partitions = 2**i
        avg_rows_per_partition = total_rows / partitions
        distance = abs(avg_rows_per_partition - target_rows)

        if distance < best_distance:
            best_distance = distance
            best_iterations = i
        elif distance > best_distance * 1.5:
            # We're moving away from target significantly, stop
            break

    return best_iterations


def _centroid_sql(con, input_path, geom_col) -> str:
    """The centroid of ``geom_col`` in the RAW ``input_path``.
    ``ST_Centroid`` binds neither a BLOB nor a GeoArrow struct, so both go through the read's expr.
    """
    read = resolve_geometry_read(con, sql_path(input_path), geom_col, relation=True)
    lonlat = column_is_geographic(input_path, geom_col)
    return representative_point_sql(read.expr, PLANAR, lonlat=lonlat)


def _build_sampling_query(
    input_path, geom_col, kdtree_column_name, iterations, sample_size, con, verbose=False
):
    """Build a query that computes KD-tree splits on a sample, then applies them with CTEs.
    ``input_path`` and ``kdtree_column_name`` are RAW: they are escaped here, exactly once.
    """
    centroid = _centroid_sql(con, input_path, geom_col)
    # Phase 1: Compute boundaries from sample
    # We need to capture the actual boundary value used at each split
    boundaries_query = f"""
        WITH RECURSIVE kdtree_sample(iteration, x, y, partition_id, split_value) AS (
            SELECT
                0 AS iteration,
                ST_X({centroid}) AS x,
                ST_Y({centroid}) AS y,
                '0' AS partition_id,
                NULL::DOUBLE AS split_value
            FROM {sql_path(input_path)} USING SAMPLE {sample_size} ROWS

            UNION ALL

            SELECT
                iteration + 1 AS iteration,
                x,
                y,
                IF(
                    IF(MOD(iteration, 2) = 0, x, y) < APPROX_QUANTILE(
                        IF(MOD(iteration, 2) = 0, x, y),
                        0.5
                    ) OVER (
                        PARTITION BY partition_id
                    ),
                    partition_id || '0',
                    partition_id || '1'
                ) AS partition_id,
                APPROX_QUANTILE(
                    IF(MOD(iteration, 2) = 0, x, y),
                    0.5
                ) OVER (
                    PARTITION BY partition_id
                ) AS split_value
            FROM kdtree_sample
            WHERE
                iteration < {iterations}
        )
        SELECT DISTINCT
            iteration,
            partition_id,
            split_value
        FROM kdtree_sample
        WHERE iteration > 0 AND split_value IS NOT NULL
        ORDER BY iteration, partition_id
    """

    # Execute to get boundaries
    boundaries_result = con.execute(boundaries_query).fetchall()

    # {(iteration, partition_id): split_value}. partition_id is the NEW partition after the split;
    # strip its last character to get the parent.
    boundaries = {}
    for iteration, partition_id, split_value in boundaries_result:
        parent_partition = partition_id[:-1] if len(partition_id) > 0 else ""
        # Only store one boundary per (iteration, parent) - they should all be the same
        if (iteration, parent_partition) not in boundaries:
            boundaries[(iteration, parent_partition)] = split_value

    # Phase 2: Build iterative query that applies boundaries
    if verbose:
        debug("Step 2/2: Building query to apply boundaries to full dataset...")
    # Build series of CTEs, one per iteration
    cte_parts = []

    # CTE 0: Load data with coordinates and initialize partition to '0'
    cte_parts.append(f"""
        data_with_coords AS (
            SELECT *,
                ST_X({centroid}) AS _kdtree_x,
                ST_Y({centroid}) AS _kdtree_y,
                '0' AS _kdtree_partition
            FROM {sql_path(input_path)}
        )
    """)

    # CTEs 1..iterations: For each iteration, append '0' or '1' based on boundary
    for i in range(1, iterations + 1):
        if verbose:
            debug(f"  Iteration {i}/{iterations}...")
        prev_cte = f"iter_{i - 1}" if i > 1 else "data_with_coords"
        current_cte = f"iter_{i}"

        # Dimension to check: x if (i-1) is even, y if odd
        dim_col = "_kdtree_x" if (i - 1) % 2 == 0 else "_kdtree_y"

        # Build CASE statement for all possible parent partitions at this iteration
        # Get all unique parent partitions that could exist at iteration i-1
        possible_parents = set()
        for iter_num, parent in boundaries.keys():
            if iter_num == i:
                possible_parents.add(parent)

        if not possible_parents:
            # If no boundaries found (shouldn't happen), just append '0'
            case_logic = "_kdtree_partition || '0'"
        else:
            # Build CASE statement
            case_parts = []
            for parent in sorted(possible_parents):
                split_val = boundaries.get((i, parent))
                if split_val is not None:
                    case_parts.append(
                        f"WHEN _kdtree_partition = '{parent}' AND {dim_col} < {split_val} THEN _kdtree_partition || '0'"
                    )
                    case_parts.append(
                        f"WHEN _kdtree_partition = '{parent}' AND {dim_col} >= {split_val} THEN _kdtree_partition || '1'"
                    )

            # Default: append '0' (shouldn't reach here but safety)
            case_logic = f"CASE {' '.join(case_parts)} ELSE _kdtree_partition || '0' END"

        cte_parts.append(f"""
        {current_cte} AS (
            SELECT * EXCLUDE(_kdtree_partition),
                {case_logic} AS _kdtree_partition
            FROM {prev_cte}
        )
        """)

    # Final SELECT
    if verbose:
        debug("  Query built, executing on full dataset...")
    final_cte = f"iter_{iterations}"
    cte_sql = ",\n".join(cte_parts)

    full_query = f"""
        WITH {cte_sql}
        SELECT * EXCLUDE(_kdtree_x, _kdtree_y, _kdtree_partition),
            _kdtree_partition AS {quote_identifier(kdtree_column_name)}
        FROM {final_cte}
    """

    return full_query


def _build_exact_query(input_path, geom_col, kdtree_column_name, iterations, con):
    """Build a query that splits on every row; https://duckdb.org/2024/09/09/spatial-extension.html
    ``input_path`` and ``kdtree_column_name`` are RAW: they are escaped here, exactly once.
    """
    centroid = _centroid_sql(con, input_path, geom_col)
    columns = query_schema(con, f"SELECT * FROM {sql_path(input_path)}").names
    row_id = quote_identifier(unique_name("_kdtree_row_id", columns))
    return f"""
        WITH RECURSIVE kdtree(iteration, x, y, partition_id, row_id) AS (
            SELECT
                0 AS iteration,
                ST_X({centroid}) AS x,
                ST_Y({centroid}) AS y,
                '0' AS partition_id,
                ROW_NUMBER() OVER () AS row_id
            FROM {sql_path(input_path)}

            UNION ALL

            SELECT
                iteration + 1 AS iteration,
                x,
                y,
                IF(
                    IF(MOD(iteration, 2) = 0, x, y) < APPROX_QUANTILE(
                        IF(MOD(iteration, 2) = 0, x, y),
                        0.5
                    ) OVER (
                        PARTITION BY partition_id
                    ),
                    partition_id || '0',
                    partition_id || '1'
                ) AS partition_id,
                row_id
            FROM kdtree
            WHERE
                iteration < {iterations}
        ),
        kdtree_final AS (
            SELECT row_id, partition_id
            FROM kdtree
            WHERE iteration = {iterations}
        ),
        original_with_rownum AS (
            SELECT *, ROW_NUMBER() OVER () AS {row_id}
            FROM {sql_path(input_path)}
        )
        SELECT original_with_rownum.* EXCLUDE ({row_id}),
            kdtree_final.partition_id AS {quote_identifier(kdtree_column_name)}
        FROM original_with_rownum
        JOIN kdtree_final ON original_with_rownum.{row_id} = kdtree_final.row_id
    """


def _build_query(
    input_path, geom_col, kdtree_column_name, iterations, sample_size, con, verbose=False
):
    """The KD-tree query: exact when ``sample_size`` is None, else split on a sample."""
    if sample_size is None:
        if verbose:
            debug(f"Computing KD-tree partitions (exact mode: {iterations} iterations)...")
            debug("  This will process the full dataset recursively...")
        return _build_exact_query(input_path, geom_col, kdtree_column_name, iterations, con)
    if verbose:
        debug(f"Step 1/2: Computing split boundaries from {sample_size:,} sample points...")
    return _build_sampling_query(
        input_path, geom_col, kdtree_column_name, iterations, sample_size, con, verbose
    )


def add_kdtree_table(
    table: pa.Table,
    kdtree_column_name: str = "kdtree_cell",
    iterations: int | None = None,
    sample_size: int = 100000,
    geometry_column: str | None = None,
    auto_target_rows: int | tuple[str, int] | None = None,
) -> pa.Table:
    """Add a KD-tree cell ID column to an Arrow Table.
    Takes exactly one of iterations (1-20) and auto_target_rows, else InvalidParameterError.
    """
    require_iterations_or_auto(iterations, auto_target_rows)

    # Validate before the table is serialized to a temp file.
    if iterations is not None and not 1 <= iterations <= 20:
        raise InvalidParameterError("iterations", f"must be between 1 and 20, got {iterations}")

    # Find geometry column
    geom_col = resolve_geometry_column(table, geometry_column, where="the table")

    # Write table to a scratch copy for processing (kdtree needs file access)
    with scratch_file() as temp_path:
        # DuckDB reads a GEOGRAPHY column back as planar GEOMETRY, so the temp
        # copy is the planar view and the result gets the input's edges back.
        warn_planar_math("add_kdtree", table, geom_col)
        view, registered = planar_view(table, "kdtree_input")
        pq.write_table(with_stated_type_crs(view), temp_path)
        resolve_rewrite_url(temp_path, label="the table")

        if iterations is None:
            # An in-memory table has no file, so the temp copy's size stands in for the input's.
            # The resolver only returns 1-20, so no range check is needed here.
            iterations = resolve_auto_iterations(
                table.num_rows,
                auto_target_rows,
                _file_size_mb(temp_path),
            )

        # Process using file-based mode
        con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
        try:
            # Build query using sampling approach
            query = _build_sampling_query(
                temp_path, geom_col, kdtree_column_name, iterations, sample_size, con, verbose=False
            )

            result = con.sql(query).arrow().read_all()

            # Preserve metadata
            if table.schema.metadata:
                result = result.replace_schema_metadata(table.schema.metadata)

            return registered.restore_types(result)
        finally:
            con.close()


def add_kdtree_column(
    input_parquet: str,
    output_parquet: str | None = None,
    kdtree_column_name: str = "kdtree_cell",
    iterations: int | None = None,
    dry_run: bool = False,
    verbose: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    force: bool = False,
    sample_size: int | None = 100000,
    auto_target_rows: int | tuple[str, int] | None = None,
    profile: str | None = None,
    geoparquet_version: str | None = None,
    overwrite: bool = False,
    memory_limit: str | None = None,
    *,
    report: bool = True,
) -> None:
    """Add a KD-tree cell ID column (2^iterations partitions) to a file or an Arrow IPC stream.
    Splits come from a sample unless `sample_size` is None (exact, O(n x iterations)).
    """
    configure_verbose(verbose)

    require_iterations_or_auto(iterations, auto_target_rows)

    warn_planar_math_for_file("add_kdtree", input_parquet)

    # Check for streaming mode (stdin input or stdout output)
    is_streaming = is_stdin(input_parquet) or should_stream_output(output_parquet)

    write = WriteOptions.pick(locals())
    if is_streaming and not dry_run:
        _add_kdtree_streaming(
            input_parquet,
            output_parquet,
            kdtree_column_name,
            iterations,
            verbose,
            write,
            sample_size,
            auto_target_rows=auto_target_rows,
        )
        return

    handle_output_overwrite(output_parquet, overwrite, input_parquet)

    # Check for partition input (not supported)
    require_single_file(input_parquet, "add kdtree")

    # RAW path: shown to the user in the dry-run header, and escaped at each SQL boundary.
    input_path = resolve_rewrite_url(input_parquet, verbose)

    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_parquet))

    total_count = fetch_one(con.execute(f"SELECT COUNT(*) FROM {sql_path(input_path)}"))[0]

    # Auto-compute iterations if requested
    if iterations is None:
        iterations = resolve_auto_iterations(
            total_count,
            auto_target_rows,
            _file_size_mb(input_parquet),
            verbose=verbose,
            announce=verbose or not dry_run,
        )

    # Validate iterations
    if not 1 <= iterations <= 20:
        raise InvalidParameterError("iterations", f"must be between 1 and 20, got {iterations}")

    # Get geometry column for the SQL expression
    geom_col = require_geometry_column(
        primary_geometry_column(input_parquet, verbose=verbose), input_parquet
    )

    con.close()

    # Note: With approximate mode (default), large datasets are handled efficiently in O(n)

    # KD-tree needs a full table scan with a recursive CTE, so add_computed_column cannot do it.

    # Reconnect for actual processing
    input_path = resolve_file_url(input_parquet, verbose)

    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_parquet))

    if not dry_run and auto_target_rows is None:
        # Only print if we haven't already printed in auto mode
        partition_count = 2**iterations
        mode_str = "exact" if sample_size is None else f"approx (sample: {sample_size:,})"
        progress(
            f"Processing {total_count:,} features with {partition_count} partitions ({mode_str})..."
        )

    query = _build_query(
        input_path, geom_col, kdtree_column_name, iterations, sample_size, con, verbose
    )

    # Prepare KD-tree metadata for GeoParquet spec
    partition_count = 2**iterations
    kdtree_metadata = {
        "covering": {
            "kdtree": {
                "column": kdtree_column_name,
                "iterations": iterations,
                "partitions": partition_count,
            }
        }
    }

    if dry_run:
        warn("\n=== DRY RUN MODE - SQL Commands that would be executed ===\n")
        display_input = display_path(input_path)
        display_output = display_path(output_parquet)
        info(f"-- Input: {display_input}")
        info(f"-- Output: {display_output}")
        info(f"-- Column: {kdtree_column_name}")
        info(f"-- Partitions: {partition_count}")
        progress("")
        progress(query)
        return

    # Get metadata before processing

    metadata, _ = get_parquet_metadata(input_parquet, verbose)

    # Execute the query and write output
    if verbose:
        debug("Writing output file...")
    write_parquet_with_metadata(
        con,
        query,
        output_parquet,
        original_metadata=metadata,
        custom_metadata=kdtree_metadata,
        verbose=verbose,
        # The rows are the input's, so auto mode resolves the output version from the input
        # file: a native-geo-only input has no `geo` key to read it from.
        input_file=input_parquet,
        **write.funnel_kwargs(),
    )

    con.close()

    if report and not dry_run:
        success(
            f"Added KD-tree column '{kdtree_column_name}' ({partition_count} partitions) to: {output_parquet}"
        )


def _add_kdtree_streaming(
    input_path: str,
    output_path: str | None,
    kdtree_column_name: str,
    iterations: int | None,
    verbose: bool,
    write: WriteOptions,
    sample_size: int | None,
    auto_target_rows: int | tuple[str, int] | None = None,
) -> None:
    """Handle streaming input/output for add_kdtree."""
    # Suppress verbose when streaming to stdout
    if should_stream_output(output_path):
        verbose = False

    temp_input_file = None
    try:
        # If reading from stdin, write to temp file first
        if is_stdin(input_path):
            temp_input_file = read_stdin_to_temp_file(verbose)
            working_file = temp_input_file
        else:
            working_file = input_path

        # Process the file
        working_path = resolve_rewrite_url(working_file, verbose)
        con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(working_file))

        try:
            # Find geometry column
            geom_col = require_geometry_column(
                primary_geometry_column(working_file, verbose=verbose), working_file
            )

            if iterations is None:
                # The byte size only feeds the report: a streaming input may be a URL
                # with no size to stat.
                total_count = fetch_one(
                    con.execute(f"SELECT COUNT(*) FROM {sql_path(working_path)}")
                )[0]
                iterations = resolve_auto_iterations(
                    total_count,
                    auto_target_rows,
                    _file_size_mb(working_file),
                    verbose=verbose,
                    announce=verbose,
                )

            # Validate iterations
            if not 1 <= iterations <= 20:
                raise InvalidParameterError(
                    "iterations", f"must be between 1 and 20, got {iterations}"
                )

            if verbose:
                debug(f"Computing KD-tree partitions ({iterations} iterations)...")

            query = _build_query(
                working_path, geom_col, kdtree_column_name, iterations, sample_size, con, verbose
            )

            # Get metadata from input
            from geoparquet_io.core.common import get_parquet_metadata

            if should_stream_output(output_path):
                metadata = file_stream_metadata(con, working_file)
            else:
                metadata, _ = get_parquet_metadata(working_file, verbose=False)

            # Write output
            write_output(
                con,
                query,
                output_path,
                original_metadata=metadata,
                geometry_column=geom_col,
                verbose=verbose,
                **write.funnel_kwargs(),
            )
        finally:
            con.close()

        if not should_stream_output(output_path):
            partition_count = 2**iterations
            success(
                f"Added KD-tree column '{kdtree_column_name}' ({partition_count} partitions) to: {output_path}"
            )
    finally:
        # Clean up temp file
        unlink_released_file(temp_input_file)


if __name__ == "__main__":
    add_kdtree_column()
