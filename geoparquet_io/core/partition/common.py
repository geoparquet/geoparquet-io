#!/usr/bin/env python3

import os
import re
import shutil
from contextlib import contextmanager

from geoparquet_io.core.common import get_parquet_metadata
from geoparquet_io.core.duckdb_metadata import get_row_count, resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    fetch_one,
    fetch_rows,
    get_duckdb_connection,
    query_schema,
    quote_identifier,
    uses_aws_profile,
)
from geoparquet_io.core.exceptions import PartitionError
from geoparquet_io.core.file_utils import get_all_parquet_files, resolve_file_url
from geoparquet_io.core.logging_config import debug, error, info, progress, warn
from geoparquet_io.core.parquet_writer import WriteOptions, resolve_output_geoparquet_version
from geoparquet_io.core.partition.reader import build_read_parquet_expr
from geoparquet_io.core.partition.staging import (
    PartitionWriteOptions,
    check_output_collision,
    create_staging_dir,
    finalize_partition_file,
    iter_staging_partitions,
    make_partition_aliases,
    run_partitioned_copy,
)
from geoparquet_io.core.remote import (
    needs_httpfs,
    remote_write_context,
    show_remote_read_message,
    upload_if_remote,
)
from geoparquet_io.core.sizing import bytes_to_mb


class PartitionAnalysisError(PartitionError):
    """Raised when partition analysis detects a problematic strategy."""

    pass


#: DuckDB's wording when ``geo`` metadata declares a geometry column without the required
#: ``geometry_types`` list. DuckDB refuses to open such a file at all.
_MISSING_GEOMETRY_TYPES_RE = re.compile(
    r"Geoparquet column '(?P<column>[^']*)' does not have geometry types"
)


#: The directory value Hive, Spark and DuckDB read as a NULL key.
HIVE_NULL_VALUE = "__HIVE_DEFAULT_PARTITION__"
#: The file name for rows with a NULL key. ``sanitize_filename`` never ends a real value in ``_``,
#: and Spark and pyarrow skip a file whose name starts with one.
NULL_PARTITION_STEM = "HIVE_DEFAULT_PARTITION__"


@contextmanager
def readable_geoparquet(input_parquet: str):
    """Translate DuckDB's refusal to open a GeoParquet file without ``geometry_types``.
    Other errors propagate. ``preview_partition`` and ``ensure_index_column`` are not covered.
    """
    try:
        yield
    except Exception as exc:
        match = _MISSING_GEOMETRY_TYPES_RE.search(str(exc))
        if match is None:
            raise
        raise PartitionError(
            f"Cannot read {input_parquet}: its GeoParquet metadata describes column "
            f"'{match.group('column')}' without the required \"geometry_types\" list, "
            "and DuckDB refuses to read a file that omits it. Rewrite the file with a "
            "writer that emits it; `gpio check spec` reports the full set of "
            "specification problems."
        ) from exc


def sanitize_filename(value: str) -> str:
    """Sanitize a string for use in a filename, replacing special characters with underscores."""
    # Replace problematic characters with underscores
    # Keep alphanumeric, dash, underscore, and period
    sanitized = re.sub(r"[^a-zA-Z0-9._-]", "_", value)
    # Remove leading/trailing underscores and dots
    sanitized = sanitized.strip("_.")
    # Collapse multiple underscores
    sanitized = re.sub(r"_+", "_", sanitized)
    # Never return an empty name (e.g. value was "." / ".." / all-special): an
    # empty filename would become ".parquet" and silently collide with others.
    return sanitized or "_empty"


def calculate_partition_stats(output_folder: str, num_partitions: int) -> tuple[float, float]:
    """Calculate (total_size_mb, avg_size_mb) of created partitions."""
    total_size_bytes = sum(os.path.getsize(f) for f in get_all_parquet_files(output_folder))
    total_size_mb = bytes_to_mb(total_size_bytes)
    avg_size_mb = total_size_mb / num_partitions if num_partitions > 0 else 0
    return total_size_mb, avg_size_mb


def raise_if_no_rows(input_parquet: str) -> None:
    """Stop cleanly when the input has no rows at all; DuckDB's aggregates over it are all NULL.
    Fails open: if the row count cannot be read, the normal code path reports the problem.
    """

    try:
        row_count = get_row_count(input_parquet)
    except Exception:
        return

    if row_count == 0:
        # No path in the message: with a piped input it would name the spooled
        # temp file, not anything the caller would recognise.
        raise PartitionError("Input has no rows to partition")


def _calculate_size_estimates(file_size_bytes, total_rows, min_rows, max_rows, avg_rows):
    """Calculate partition size estimates based on file size and row distribution.
    Aggregates are ``None`` for a zero-row input or an all-NULL column, so each is coerced.
    """
    if file_size_bytes and total_rows:
        bytes_per_row = file_size_bytes / total_rows
        return (
            int((min_rows or 0) * bytes_per_row),
            int((max_rows or 0) * bytes_per_row),
            int((avg_rows or 0) * bytes_per_row),
        )
    else:
        # Fallback if we can't get file size - assume 1KB per row
        return (min_rows or 0) * 1000, (max_rows or 0) * 1000, (avg_rows or 0) * 1000


def _check_partition_errors(
    partition_count,
    avg_rows,
    avg_size_mb,
    imbalance_ratio,
    median_rows,
    max_rows,
    max_partitions,
    min_rows_per_partition,
    min_partition_size_mb,
    max_imbalance_ratio,
):
    """Check for blocking partition strategy errors."""
    errors = []

    if partition_count > max_partitions:
        errors.append(
            f"Pathological partitioning: {partition_count:,} partitions exceeds maximum of {max_partitions:,}. "
            f"This will create too many small files with poor performance."
        )

    if avg_rows < min_rows_per_partition:
        errors.append(
            f"Tiny partitions: Average of {avg_rows:,} rows per partition is below minimum of {min_rows_per_partition:,}. "
            f"This will result in poor I/O performance and excessive file overhead."
        )

    if avg_size_mb < min_partition_size_mb:
        errors.append(
            f"Tiny partition files: Average size of {avg_size_mb:.3f} MB is below minimum of {min_partition_size_mb:.3f} MB. "
            f"These tiny files will have poor I/O performance."
        )

    if imbalance_ratio > max_imbalance_ratio:
        errors.append(
            f"Extreme imbalance: Largest partition ({max_rows:,} rows) is {imbalance_ratio:.1f}x the median ({median_rows:,} rows). "
            f"This indicates a data quality issue or wrong partition key choice."
        )

    return errors


def _check_partition_warnings(
    partition_count,
    avg_rows,
    imbalance_ratio,
    largest_partition_pct,
    warn_partition_count,
    warn_min_rows,
    warn_imbalance_ratio,
    max_imbalance_ratio,
    min_rows_per_partition,
):
    """Check for partition strategy warnings."""
    warnings = []

    if warn_imbalance_ratio <= imbalance_ratio < max_imbalance_ratio:
        warnings.append(
            f"Moderate imbalance: Largest partition is {imbalance_ratio:.1f}x the median. "
            f"This might be expected (e.g., some regions are larger) but worth noting."
        )

    if warn_partition_count <= partition_count:
        warnings.append(
            f"Many partitions: Creating {partition_count:,} partitions. Not broken but getting unwieldy."
        )

    if min_rows_per_partition <= avg_rows < warn_min_rows:
        warnings.append(
            f"Small partitions: Average of {avg_rows:,} rows per partition is below recommended {warn_min_rows:,}. "
            f"Suboptimal but might be intentional for your use case."
        )

    if largest_partition_pct > 50:
        warnings.append(
            f"Single partition dominates: One partition contains {largest_partition_pct:.1f}% of all data. "
            f"This might defeat the purpose of partitioning."
        )

    return warnings


def analyze_partition_strategy(
    input_parquet: str,
    column_name: str,
    column_prefix_length: int | None = None,
    max_partitions: int = 10000,
    min_rows_per_partition: int = 100,
    min_partition_size_mb: float = 0.001,  # 1KB
    max_imbalance_ratio: float = 1000.0,
    warn_imbalance_ratio: float = 100.0,
    warn_partition_count: int = 1000,
    warn_min_rows: int = 10000,
    verbose: bool = False,
) -> dict:
    """Analyze a partition strategy before execution and return its statistics.
    Raises PartitionAnalysisError on blocking issues. Sizes are estimates, not measurements.
    """
    raise_if_no_rows(input_parquet)

    # Show remote read message
    show_remote_read_message(input_parquet, verbose)

    input_url = resolve_file_url(input_parquet, verbose)

    # Create DuckDB connection with httpfs if needed
    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_parquet))

    # Build the column expression for partitioning
    if column_prefix_length is not None:
        column_expr = f"LEFT({quote_identifier(column_name)}, {column_prefix_length})"
    else:
        column_expr = quote_identifier(column_name)

    if verbose:
        debug("\n📊 Analyzing partition strategy...")

    # Calculate comprehensive statistics in one query
    stats_query = f"""
        WITH partition_stats AS (
            SELECT
                {column_expr} as partition_value,
                COUNT(*) as row_count
            FROM {build_read_parquet_expr(input_url)}
            GROUP BY partition_value
        )
        SELECT
            COUNT(*) as partition_count,
            SUM(row_count) as total_rows,
            MIN(row_count) as min_rows,
            MAX(row_count) as max_rows,
            AVG(row_count)::BIGINT as avg_rows,
            MEDIAN(row_count)::BIGINT as median_rows
        FROM partition_stats
    """

    try:
        with readable_geoparquet(input_parquet):
            result = fetch_one(con.execute(stats_query))
    finally:
        con.close()

    # Get approximate file size for estimation
    try:
        import os

        file_size_bytes = os.path.getsize(input_parquet)
    except Exception:
        file_size_bytes = 0

    # Unpack results
    partition_count, total_rows, min_rows, max_rows, avg_rows, median_rows = result

    # Estimate size based on file size and row distribution
    min_size_bytes, max_size_bytes, avg_size_bytes = _calculate_size_estimates(
        file_size_bytes, total_rows, min_rows, max_rows, avg_rows
    )

    # Calculate derived metrics
    imbalance_ratio = max_rows / median_rows if median_rows > 0 else 0
    largest_partition_pct = (max_rows / total_rows * 100) if total_rows > 0 else 0
    avg_size_mb = bytes_to_mb(avg_size_bytes)
    max_size_mb = bytes_to_mb(max_size_bytes)

    # Check for errors and warnings
    errors = _check_partition_errors(
        partition_count,
        avg_rows,
        avg_size_mb,
        imbalance_ratio,
        median_rows,
        max_rows,
        max_partitions,
        min_rows_per_partition,
        min_partition_size_mb,
        max_imbalance_ratio,
    )

    warnings = _check_partition_warnings(
        partition_count,
        avg_rows,
        imbalance_ratio,
        largest_partition_pct,
        warn_partition_count,
        warn_min_rows,
        warn_imbalance_ratio,
        max_imbalance_ratio,
        min_rows_per_partition,
    )

    # Generate recommendations
    recommendations = _generate_recommendations(
        partition_count=partition_count,
        total_rows=total_rows,
        avg_rows=avg_rows,
        max_rows=max_rows,
        avg_size_mb=avg_size_mb,
        imbalance_ratio=imbalance_ratio,
        column_prefix_length=column_prefix_length,
    )

    # Build result dictionary
    analysis = {
        "partition_count": partition_count,
        "total_rows": total_rows,
        "row_stats": {
            "min": min_rows,
            "max": max_rows,
            "avg": avg_rows,
        },
        "size_stats": {
            "min_mb": bytes_to_mb(min_size_bytes),
            "max_mb": max_size_mb,
            "avg_mb": avg_size_mb,
        },
        "imbalance_ratio": imbalance_ratio,
        "largest_partition_pct": largest_partition_pct,
        "warnings": warnings,
        "errors": errors,
        "recommendations": recommendations,
    }

    # Display analysis if verbose
    if verbose or warnings or errors or recommendations:
        _display_partition_analysis(analysis, column_name, column_prefix_length)

    # Raise error if blocking conditions found
    if errors:
        error_msg = "\n\n".join([f"❌ {err}" for err in errors])
        error_msg += "\n\nUse --force to override this check if you're certain about this partitioning strategy."
        raise PartitionAnalysisError(error_msg)

    return analysis


def _generate_recommendations(
    partition_count: int,
    total_rows: int,
    avg_rows: int,
    max_rows: int,
    avg_size_mb: float,
    imbalance_ratio: float,
    column_prefix_length: int | None = None,
) -> list:
    """Generate actionable recommendations based on partition analysis."""
    recommendations = []

    # Very small dataset - not worth partitioning
    if total_rows < 1000:
        recommendations.append(
            f"Dataset is very small ({total_rows:,} rows). "
            "Partitioning is not recommended - use as a single file for better performance."
        )
        return recommendations

    # Too many tiny files - suggest not partitioning or using fewer partitions
    if partition_count > 1000 and avg_rows < 10000:
        recommendations.append(
            "Consider NOT partitioning this dataset - you'll create many small files with poor performance. "
            "Alternative: Use the data as a single file with spatial indexing (bbox column)."
        )

    # Large partitions - suggest more granular partitioning
    if column_prefix_length is not None and avg_rows > 1000000:
        recommendations.append(
            f"Partitions are very large ({avg_rows:,} avg rows). "
            f"Consider using more granular partitioning (e.g., higher resolution/iterations) "
            f"for smaller, more manageable partitions."
        )

    # Very large max partition - suggest hierarchical partitioning
    if max_rows > 10000000 and imbalance_ratio > 5:
        recommendations.append(
            "Largest partition is very large and imbalanced. "
            "Consider hierarchical partitioning: partition by a coarser key first (e.g., country/region), "
            "then by spatial partitioning within each partition."
        )

    # Moderate number of reasonable-sized partitions - good strategy
    if 10 <= partition_count <= 500 and 10000 <= avg_rows <= 5000000:
        recommendations.append(
            "This looks like a reasonable partitioning strategy. "
            f"You'll create {partition_count} partitions with ~{avg_rows:,} rows each."
        )

    # Too few partitions - might not be worth it
    if partition_count < 5 and total_rows > 1000000:
        recommendations.append(
            f"Only {partition_count} partitions for {total_rows:,} rows. "
            "Consider using more granular partitioning (e.g., higher resolution/iterations or prefix partitioning)."
        )

    # Suggest hierarchical for specific cases
    if partition_count > 5000:
        recommendations.append(
            f"Too many partitions ({partition_count:,}). Consider hierarchical approach: "
            f"first partition by a coarser key (e.g., region/country), then by finer spatial partitioning within each."
        )

    return recommendations


def _display_partition_analysis(
    analysis: dict, column_name: str, column_prefix_length: int | None
) -> None:
    """Display partition analysis results in a formatted way."""
    partition_desc = f"'{column_name}'"
    if column_prefix_length is not None:
        partition_desc = f"first {column_prefix_length} character(s) of {partition_desc}"

    progress(f"\nAnalyzing partition strategy for {partition_desc}...")
    progress(f"  Partitions: {analysis['partition_count']:,}")
    progress(f"  Total rows: {analysis['total_rows']:,}")

    # Row distribution
    stats = analysis["row_stats"]
    progress(
        f"  Rows per partition: min={stats['min']:,}, max={stats['max']:,}, avg={stats['avg']:,}"
    )

    # Size estimates
    size = analysis["size_stats"]
    if size["avg_mb"] >= 0.01:
        progress(
            f"  Estimated size per partition: min={size['min_mb']:.2f}MB, max={size['max_mb']:.2f}MB, avg={size['avg_mb']:.2f}MB"
        )

    # Balance metrics
    progress(
        f"  Imbalance: {analysis['imbalance_ratio']:.1f}x (largest/median), {analysis['largest_partition_pct']:.1f}% in largest"
    )

    # Recommendations
    if analysis.get("recommendations"):
        progress("\nRecommendations:")
        for rec in analysis["recommendations"]:
            info(f"  💡 {rec}")

    # Warnings
    if analysis["warnings"]:
        progress("\nWarnings:")
        for warning in analysis["warnings"]:
            warn(f"  {warning}")

    # Errors
    if analysis["errors"]:
        progress("\nErrors:")
        for error_msg in analysis["errors"]:
            error(f"  {error_msg}")


def preview_partition(
    input_parquet: str,
    column_name: str,
    column_prefix_length: int | None = None,
    limit: int = 15,
    verbose: bool = False,
) -> dict:
    """Preview the partitions that would be created, without creating them; returns statistics."""
    raise_if_no_rows(input_parquet)

    # Show remote read message
    show_remote_read_message(input_parquet, verbose)

    input_url = resolve_file_url(input_parquet, verbose)

    # Create DuckDB connection with httpfs if needed
    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_parquet))

    # Build the column expression for partitioning
    if column_prefix_length is not None:
        column_expr = f"LEFT({quote_identifier(column_name)}, {column_prefix_length})"
        partition_description = f"first {column_prefix_length} character(s) of '{column_name}'"
    else:
        column_expr = quote_identifier(column_name)
        partition_description = f"'{column_name}'"

    # Get partition counts
    query = f"""
        SELECT
            {column_expr} as partition_value,
            COUNT(*) as record_count
        FROM {build_read_parquet_expr(input_url)}
        GROUP BY partition_value
        ORDER BY record_count DESC
    """

    # fetch_rows reads a TIMESTAMPTZ column as UTC and makes it aware with
    # zoneinfo. fetchall() would need pytz for it.
    all_partitions = fetch_rows(con, query)

    con.close()

    # Calculate total records
    total_records = sum(row[1] for row in all_partitions)

    # Display preview
    progress(f"\nPartition Preview for {partition_description}:")
    progress(f"Total partitions: {len(all_partitions)}")
    progress(f"Total records: {total_records:,}")
    progress("\nPartitions (sorted by record count):")
    progress(f"{'Partition Value':<30} {'Records':>15} {'Percentage':>12}")
    progress("-" * 60)

    # Show up to 'limit' partitions
    for i, (partition_value, count) in enumerate(all_partitions):
        if i >= limit:
            break
        percentage = (count / total_records) * 100
        label = "NULL" if partition_value is None else str(partition_value)
        progress(f"{label:<30} {count:>15,} {percentage:>11.2f}%")

    # Show summary if there are more partitions
    if len(all_partitions) > limit:
        remaining_count = len(all_partitions) - limit
        remaining_records = sum(row[1] for row in all_partitions[limit:])
        remaining_pct = (remaining_records / total_records) * 100
        progress("-" * 60)
        progress(
            f"... and {remaining_count} more partition(s) with {remaining_records:,} records ({remaining_pct:.2f}%)"
        )
        progress("\nUse --preview-limit to show more partitions")

    null_rows = sum(count for value, count in all_partitions if value is None)
    if null_rows:
        warn(f"{null_rows:,} row(s) have no value in '{column_name}'; they get their own partition")

    return {
        "total_partitions": len(all_partitions),
        "total_records": total_records,
        "partitions": all_partitions,
    }


def _run_partition_analysis(
    input_parquet, column_name, column_prefix_length, skip_analysis, force, verbose
):
    """Run partition analysis if enabled."""
    if skip_analysis:
        return

    try:
        analyze_partition_strategy(
            input_parquet=input_parquet,
            column_name=column_name,
            column_prefix_length=column_prefix_length,
            verbose=verbose,
        )
    except PartitionAnalysisError as e:
        if not force:
            raise PartitionError(str(e)) from e
        if verbose:
            warn("\n⚠️  Forcing partition creation despite analysis warnings/errors...")


def _build_column_expression(column_name, column_prefix_length):
    """Build column expression for partitioning."""
    if column_prefix_length is not None:
        column_expr = f"LEFT({quote_identifier(column_name)}, {column_prefix_length})"
        partition_description = f"first {column_prefix_length} characters of {column_name}"
    else:
        column_expr = quote_identifier(column_name)
        partition_description = column_name
    return column_expr, partition_description


def _build_staging_select(
    input_url, column_name, column_prefix_length, keep_partition_column, aliases
):
    """Build the SELECT for the single partitioned COPY, keyed by (is NULL, value).
    PARTITION_BY drops the aliased keys from the files, so the original column is kept separately.
    """
    qcol = quote_identifier(column_name)
    if column_prefix_length is not None:
        pexpr = f"LEFT({qcol}, {column_prefix_length})"
    else:
        pexpr = qcol

    projection = "*" if keep_partition_column else f"* EXCLUDE ({qcol})"

    # A level of its own keeps a string that spells DuckDB's NULL directory out of that directory.
    keys = f"{pexpr} IS NULL AS {aliases[0]}, {pexpr} AS {aliases[1]}"
    return f"SELECT {projection}, {keys} FROM {build_read_parquet_expr(input_url)}"


def _determine_output_path(
    actual_output, partition_value, column_name, column_prefix_length, hive, filename_prefix
):
    """Determine output path for partition."""
    if partition_value is None:
        safe_value, stem = HIVE_NULL_VALUE, NULL_PARTITION_STEM
    else:
        safe_value = stem = sanitize_filename(str(partition_value))
    filename = f"{filename_prefix}_{stem}.parquet" if filename_prefix else f"{stem}.parquet"

    if hive:
        if column_prefix_length is not None:
            folder_name = f"{column_name}_prefix={safe_value}"
        else:
            folder_name = f"{column_name}={safe_value}"
        write_folder = os.path.join(actual_output, folder_name)
        os.makedirs(write_folder, exist_ok=True)
        output_filename = os.path.join(write_folder, filename)
    else:
        write_folder = actual_output
        output_filename = os.path.join(write_folder, filename)

    return output_filename


@uses_aws_profile
def partition_by_column(
    input_parquet: str,
    output_folder: str,
    column_name: str,
    column_prefix_length: int | None = None,
    hive: bool = False,
    overwrite: bool = False,
    verbose: bool = False,
    keep_partition_column: bool = True,
    force: bool = False,
    skip_analysis: bool = False,
    filename_prefix: str | None = None,
    write: WriteOptions | None = None,
) -> int:
    """Partition a GeoParquet file by column values (local or remote); returns partitions written.
    Row order is not kept. NULLs get a partition; values sanitizing to one filename raise.
    """
    write = write or WriteOptions()
    # Stop before touching the output: --skip-analysis/--force must not get past this either.
    raise_if_no_rows(input_parquet)

    # Show remote read message
    show_remote_read_message(input_parquet, verbose)

    input_url = resolve_rewrite_url(input_parquet, verbose)

    # Run partition analysis unless skipped
    _run_partition_analysis(
        input_parquet, column_name, column_prefix_length, skip_analysis, force, verbose
    )

    with remote_write_context(output_folder, is_directory=True, verbose=verbose) as (
        actual_output,
        is_remote,
    ):
        # Get metadata before processing
        metadata, _ = get_parquet_metadata(input_parquet, verbose)

        # Create DuckDB connection with httpfs if needed
        con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_parquet))
        try:
            _, partition_description = _build_column_expression(column_name, column_prefix_length)
            if verbose:
                debug(f"Partitioning by {partition_description} in a single pass...")

            # Aliases that cannot collide with an input column. With --skip-analysis this is the
            # first DuckDB read, and it runs before the output directory exists.
            with readable_geoparquet(input_parquet):
                input_cols = query_schema(
                    con, f"SELECT * FROM {build_read_parquet_expr(input_url)}"
                ).names
            aliases = make_partition_aliases(2, input_cols)

            # Create output directory
            os.makedirs(actual_output, exist_ok=True)
            if verbose:
                debug(f"Created output directory: {actual_output}")

            # Resolved once, from the file this run reads: it is the witness for the CRS and edges
            # the staging file cannot carry.
            write_options = PartitionWriteOptions(
                geoparquet_version=resolve_output_geoparquet_version(
                    write.geoparquet_version, input_file=input_parquet, verbose=verbose
                ),
                input_file=input_parquet,
                write=write,
            )

            # One COPY ... PARTITION_BY scan fills a staging dir, then each staging partition is
            # rewritten into its final file with correct per-partition metadata.
            staging_dir = create_staging_dir(actual_output)
            partition_count = 0
            seen_outputs: dict[str, str] = {}
            try:
                select_sql = _build_staging_select(
                    input_url, column_name, column_prefix_length, keep_partition_column, aliases
                )
                run_partitioned_copy(
                    con, select_sql, aliases, staging_dir, verbose, write.memory_limit
                )

                for (is_null, key), partition_dir in iter_staging_partitions(staging_dir):
                    value = None if is_null == "true" else key
                    output_filename = _determine_output_path(
                        actual_output,
                        value,
                        column_name,
                        column_prefix_length,
                        hive,
                        filename_prefix,
                    )
                    check_output_collision(seen_outputs, output_filename, value)
                    if finalize_partition_file(
                        con,
                        partition_dir,
                        output_filename,
                        metadata,
                        overwrite,
                        verbose,
                        write_options,
                    ):
                        partition_count += 1
                        if value is None:
                            warn(
                                f"{get_row_count(output_filename):,} row(s) have no value in "
                                f"'{column_name}'; they are in "
                                f"{os.path.relpath(output_filename, actual_output)}"
                            )
                    # Incremental cleanup caps peak staging disk at ~one partition.
                    shutil.rmtree(partition_dir, ignore_errors=True)
            finally:
                shutil.rmtree(staging_dir, ignore_errors=True)
        finally:
            con.close()

        # Upload to remote if needed
        if is_remote:
            if verbose:
                debug(f"\nUploading {partition_count} partition files to {output_folder}...")

            upload_if_remote(
                actual_output,
                output_folder,
                profile=write.remote.profile,
                is_directory=True,
                verbose=verbose,
            )

        return partition_count
