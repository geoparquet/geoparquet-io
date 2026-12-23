"""Core inspect functionality for GeoParquet files."""

from geoparquet_io.core.duckdb_metadata import get_compression_stats, get_usable_columns
from geoparquet_io.core.duckdb_utils import (
    get_duckdb_connection,
    uses_aws_profile,
)
from geoparquet_io.core.inspect_utils import (
    extract_file_info,
    extract_geo_info,
    extract_partition_summary,
    format_json_output,
    format_markdown_output,
    format_partition_json_output,
    format_partition_markdown_output,
    format_partition_terminal_output,
    format_terminal_output,
    get_column_statistics,
    get_preview_data,
)
from geoparquet_io.core.metadata_utils import (
    format_all_metadata,
    format_geoparquet_metadata,
    format_parquet_geo_metadata,
    format_parquet_metadata_enhanced,
    format_row_group_geo_stats,
)
from geoparquet_io.core.partition.reader import get_partition_info
from geoparquet_io.core.remote import (
    needs_httpfs,
    validate_profile_for_urls,
)


def _build_columns_info(usable_columns: list[dict], primary_geom_col: str | None) -> list[dict]:
    """Build a list of column info dicts with name, type and is_geometry flag."""
    return [
        {
            "name": col["name"],
            "type": col["type"],
            # Exact: both are resolved names (DuckDB's described spelling, the
            # geo block's), and a read case twin is renamed (geom, GEOM_1).
            "is_geometry": col["name"] == primary_geom_col,
        }
        for col in usable_columns
    ]


@uses_aws_profile
def inspect_summary(
    parquet_file: str,
    check_all_files: bool = False,
    profile: str | None = None,
) -> dict:
    """Get a file's file_info, geo_info and columns_info.

    ``check_all_files`` adds a partition_summary aggregated over a partitioned dataset.
    """

    validate_profile_for_urls(profile, parquet_file)

    partition_info = get_partition_info(parquet_file, verbose=False)

    if partition_info["is_partition"] and check_all_files:
        all_files = partition_info["all_files"]
        if not all_files:
            raise ValueError("No parquet files found in partition")

        partition_summary = extract_partition_summary(all_files, verbose=False)
        first_file = partition_info["first_file"]

        # load_spatial=None: metadata-only connection, spatial only where DuckDB's core lacks
        # GEOMETRY.
        con = get_duckdb_connection(load_spatial=None, load_httpfs=needs_httpfs(first_file))
        try:
            geo_info = extract_geo_info(first_file, con=con)
            usable_columns = get_usable_columns(first_file, con=con)
            primary_geom_col = geo_info.get("primary_column")
            columns_info = _build_columns_info(usable_columns, primary_geom_col)
        finally:
            con.close()

        return {
            "is_partition": True,
            "partition_summary": partition_summary,
            "geo_info": geo_info,
            "columns_info": columns_info,
        }

    file_to_inspect = parquet_file
    partition_notice = None
    if partition_info["is_partition"]:
        file_to_inspect = partition_info["first_file"]
        partition_notice = (
            f"Inspecting first file (of {partition_info['file_count']} total). "
            "Use --check-all to aggregate all files."
        )

    # load_spatial=None: metadata-only connection, spatial only where DuckDB's core lacks
    # GEOMETRY.
    con = get_duckdb_connection(load_spatial=None, load_httpfs=needs_httpfs(file_to_inspect))
    try:
        file_info = extract_file_info(file_to_inspect, con=con)
        geo_info = extract_geo_info(file_to_inspect, con=con)
        usable_columns = get_usable_columns(file_to_inspect, con=con)
        primary_geom_col = geo_info.get("primary_column")
        columns_info = _build_columns_info(usable_columns, primary_geom_col)
    finally:
        con.close()

    return {
        "is_partition": partition_info["is_partition"],
        "partition_notice": partition_notice,
        "file_info": file_info,
        "geo_info": geo_info,
        "columns_info": columns_info,
    }


def format_summary_output(
    result: dict,
    json_output: bool = False,
    markdown_output: bool = False,
) -> str | None:
    """Return the summary as JSON or Markdown, or print it to the terminal and return None."""
    if result.get("is_partition") and "partition_summary" in result:
        if json_output:
            return format_partition_json_output(
                result["partition_summary"], result["geo_info"], result["columns_info"]
            )
        elif markdown_output:
            return format_partition_markdown_output(
                result["partition_summary"], result["geo_info"], result["columns_info"]
            )
        else:
            format_partition_terminal_output(
                result["partition_summary"], result["geo_info"], result["columns_info"]
            )
            return None

    if json_output:
        return format_json_output(
            result["file_info"], result["geo_info"], result["columns_info"], None, None
        )
    elif markdown_output:
        return format_markdown_output(
            result["file_info"], result["geo_info"], result["columns_info"], None, None, None
        )
    else:
        format_terminal_output(
            result["file_info"], result["geo_info"], result["columns_info"], None, None, None
        )
        return None


@uses_aws_profile
def inspect_preview(
    parquet_file: str,
    count: int = 10,
    mode: str = "head",
    profile: str | None = None,
) -> dict:
    """Get preview data for a GeoParquet file; ``mode`` is "head" or "tail"."""

    validate_profile_for_urls(profile, parquet_file)

    partition_info = get_partition_info(parquet_file, verbose=False)
    file_to_inspect = parquet_file
    partition_notice = None

    if partition_info["is_partition"]:
        file_to_inspect = partition_info["first_file"]
        partition_notice = f"Previewing first file (of {partition_info['file_count']} total)."

    # load_spatial=None: metadata-only connection, spatial only where DuckDB's core lacks
    # GEOMETRY.
    con = get_duckdb_connection(load_spatial=None, load_httpfs=needs_httpfs(file_to_inspect))
    try:
        file_info = extract_file_info(file_to_inspect, con=con)
        geo_info = extract_geo_info(file_to_inspect, con=con)
        usable_columns = get_usable_columns(file_to_inspect, con=con)
        primary_geom_col = geo_info.get("primary_column")
        columns_info = _build_columns_info(usable_columns, primary_geom_col)
    finally:
        con.close()

    head_val = count if mode == "head" else None
    tail_val = count if mode == "tail" else None
    preview_table, preview_mode = get_preview_data(file_to_inspect, head=head_val, tail=tail_val)

    return {
        "is_partition": partition_info["is_partition"],
        "partition_notice": partition_notice,
        "file_info": file_info,
        "geo_info": geo_info,
        "columns_info": columns_info,
        "preview_table": preview_table,
        "preview_mode": preview_mode,
    }


def format_preview_output(
    result: dict,
    json_output: bool = False,
    markdown_output: bool = False,
    max_columns: int | None = None,
    no_truncate: bool = False,
) -> str | None:
    """Return the preview as JSON or Markdown, or print it to the terminal and return None.

    ``max_columns`` and ``no_truncate`` apply to the terminal only.
    """
    if json_output:
        return format_json_output(
            result["file_info"],
            result["geo_info"],
            result["columns_info"],
            result["preview_table"],
            None,
        )
    elif markdown_output:
        return format_markdown_output(
            result["file_info"],
            result["geo_info"],
            result["columns_info"],
            result["preview_table"],
            result["preview_mode"],
            None,
        )
    else:
        format_terminal_output(
            result["file_info"],
            result["geo_info"],
            result["columns_info"],
            result["preview_table"],
            result["preview_mode"],
            None,
            max_columns=max_columns,
            no_truncate=no_truncate,
        )
        return None


@uses_aws_profile
def inspect_stats(
    parquet_file: str,
    profile: str | None = None,
) -> dict:
    """Get a file's file_info, geo_info, columns_info and column statistics."""

    validate_profile_for_urls(profile, parquet_file)

    partition_info = get_partition_info(parquet_file, verbose=False)
    file_to_inspect = parquet_file
    partition_notice = None

    if partition_info["is_partition"]:
        file_to_inspect = partition_info["first_file"]
        partition_notice = (
            f"Showing stats for first file (of {partition_info['file_count']} total)."
        )

    # load_spatial=None: metadata-only connection, spatial only where DuckDB's core lacks
    # GEOMETRY.
    con = get_duckdb_connection(load_spatial=None, load_httpfs=needs_httpfs(file_to_inspect))
    try:
        file_info = extract_file_info(file_to_inspect, con=con)
        geo_info = extract_geo_info(file_to_inspect, con=con)
        usable_columns = get_usable_columns(file_to_inspect, con=con)
        primary_geom_col = geo_info.get("primary_column")
        columns_info = _build_columns_info(usable_columns, primary_geom_col)
    finally:
        con.close()

    statistics = get_column_statistics(file_to_inspect, columns_info)
    compression_stats = get_compression_stats(file_to_inspect)

    return {
        "is_partition": partition_info["is_partition"],
        "partition_notice": partition_notice,
        "file_info": file_info,
        "geo_info": geo_info,
        "columns_info": columns_info,
        "statistics": statistics,
        "compression_stats": compression_stats,
    }


def format_stats_output(
    result: dict,
    json_output: bool = False,
    markdown_output: bool = False,
) -> str | None:
    """Return the stats as JSON or Markdown, or print them to the terminal and return None."""
    compression_stats = result.get("compression_stats")

    if json_output:
        return format_json_output(
            result["file_info"],
            result["geo_info"],
            result["columns_info"],
            None,
            result["statistics"],
            compression_stats=compression_stats,
        )
    elif markdown_output:
        return format_markdown_output(
            result["file_info"],
            result["geo_info"],
            result["columns_info"],
            None,
            None,
            result["statistics"],
            compression_stats=compression_stats,
        )
    else:
        format_terminal_output(
            result["file_info"],
            result["geo_info"],
            result["columns_info"],
            None,
            None,
            result["statistics"],
            compression_stats=compression_stats,
        )
        return None


def display_metadata(
    parquet_file: str,
    parquet: bool = False,
    geoparquet: bool = False,
    parquet_geo: bool = False,
    row_groups: int | None = None,
    json_output: bool = False,
    geo_stats: bool = False,
) -> None:
    """Display metadata for a GeoParquet file.

    ``row_groups=None`` shows one row group, or all of them with ``geo_stats``.
    """

    if geo_stats:
        format_row_group_geo_stats(parquet_file, json_output, row_groups)
        return

    # For regular metadata display, default to showing 1 row group
    effective_row_groups = row_groups if row_groups is not None else 1

    # Count how many specific flags were set
    specific_flags = sum([parquet, geoparquet, parquet_geo])

    if specific_flags == 0:
        # Show all sections
        format_all_metadata(parquet_file, json_output, effective_row_groups)
    elif specific_flags > 1:
        # Multiple specific flags - show each requested section
        if parquet:
            format_parquet_metadata_enhanced(parquet_file, json_output, effective_row_groups)
        if parquet_geo:
            format_parquet_geo_metadata(parquet_file, json_output, effective_row_groups)
        if geoparquet:
            format_geoparquet_metadata(parquet_file, json_output)
    else:
        # Single specific flag
        if parquet:
            format_parquet_metadata_enhanced(parquet_file, json_output, effective_row_groups)
        elif geoparquet:
            format_geoparquet_metadata(parquet_file, json_output)
        elif parquet_geo:
            format_parquet_geo_metadata(parquet_file, json_output, effective_row_groups)
