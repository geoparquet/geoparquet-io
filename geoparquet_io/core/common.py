"""Residue of a split module: Parquet metadata and computed columns. Add nothing here."""

import pyarrow.parquet as pq

from geoparquet_io.core.column_selection import has_column
from geoparquet_io.core.duckdb_metadata import get_usable_column_names, resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    _DuckDBSchemaWrapper,
    computed_column_query,
    fetch_one,
    get_duckdb_connection,
    load_community_extension,
    sql_path,
)
from geoparquet_io.core.exceptions import (
    GeoParquetError,
    InvalidParameterError,
)
from geoparquet_io.core.file_utils import (
    atomic_write,
    get_first_parquet_file,
    is_partition_path,
)
from geoparquet_io.core.geo_metadata import bbox_struct_sql, build_bbox_covering
from geoparquet_io.core.geoarrow_encoding import with_parquet_crs
from geoparquet_io.core.geometry_detection import (
    file_geometry_value_sql,
    primary_geometry_column,
    require_geometry_column,
)
from geoparquet_io.core.logging_config import (
    debug,
    info,
    progress,
    success,
    warn,
)
from geoparquet_io.core.parquet_writer import WriteOptions
from geoparquet_io.core.remote import (
    display_path,
    is_remote_url,
    needs_httpfs,
)
from geoparquet_io.core.write_funnels import write_parquet_with_metadata


def should_skip_bbox(geoparquet_version):
    """Whether this GeoParquet version needs no bbox column.

    True for 2.0 and parquet-geo-only, whose native geo types have row group statistics.
    """
    return geoparquet_version in ("2.0", "parquet-geo-only", "1.1-geoarrow")


def get_parquet_metadata(parquet_file, verbose=False):
    """Return ``(kv_metadata dict, PyArrow schema)`` for a Parquet file.

    For a directory or glob, reads the first file only.
    """

    from geoparquet_io.core.duckdb_metadata import get_kv_metadata

    # For partitions, use first file for metadata
    file_to_check = parquet_file
    if is_partition_path(parquet_file):
        first_file = get_first_parquet_file(parquet_file)
        if first_file:
            file_to_check = first_file

    # Get key-value metadata (returns dict like {b'geo': b'...'})
    kv_metadata = get_kv_metadata(file_to_check)

    # Get PyArrow schema for backward compatibility
    # (some code uses schema.field(i).name patterns)
    if is_remote_url(file_to_check):
        # For remote files, use a DuckDB-based approach to read schema
        from geoparquet_io.core.duckdb_metadata import get_schema_info

        schema_info = get_schema_info(file_to_check)
        # Create a simple object that mimics PyArrow schema for basic usage
        schema = _DuckDBSchemaWrapper(schema_info)
    else:
        # Close before returning: callers replace this file, and Windows refuses while it is open.
        with pq.ParquetFile(file_to_check) as pf:
            schema = with_parquet_crs(pf.schema_arrow, file_to_check)

    if verbose and kv_metadata:
        debug("\nParquet metadata key-value pairs:")
        for key, value in kv_metadata.items():
            key_str = key.decode("utf-8") if isinstance(key, bytes) else key
            debug(f"{key_str}: {value}")

    return kv_metadata, schema


def add_computed_column(
    input_parquet,
    output_parquet,
    column_name,
    sql_expression,
    extensions=None,
    dry_run=False,
    verbose=False,
    compression=None,
    compression_level=None,
    row_group_size_mb=None,
    row_group_rows=None,
    dry_run_description=None,
    custom_metadata=None,
    profile=None,
    replace_column=None,
    geoparquet_version=None,
    memory_limit: str | None = None,
    *,
    from_clause: str | None = None,
    connection_setup=None,
    report_count: bool = True,
    progress_message: str | None = None,
):
    """Add a SQL-derived column through the shared file write funnel.

    ``replace_column`` is excluded from the copy. A dry run prints the SQL without writing.
    """
    # RAW path: the dry-run header shows it, and all SQL escapes it through sql_path.
    input_path = resolve_rewrite_url(input_parquet, verbose)

    # For the dry-run header only (no SQL here reads it), so None stays None.
    geom_col = primary_geometry_column(input_parquet, verbose=verbose)

    source = from_clause or f"read_parquet({sql_path(input_path)})"

    if dry_run:
        warn("\n=== DRY RUN MODE - SQL Commands that would be executed ===\n")
        display_input = display_path(input_path)
        display_output = display_path(output_parquet)
        info(f"-- Input file: {display_input}")
        info(f"-- Output file: {display_output}")
        info(f"-- Geometry column: {geom_col}")
        info(f"-- New column: {column_name}")
        if dry_run_description:
            info(f"-- Description: {dry_run_description}")
        progress("")

    # Check if column already exists (skip in dry-run or when replacing)
    if not dry_run:
        from geoparquet_io.core.geo_metadata import _with_rebuilt_bbox_covering
        from geoparquet_io.core.index_ops import ensure_index_column

        if not replace_column:
            ensure_index_column(None, input_parquet, column_name, None, reject_existing=True)

        # Get metadata before processing
        metadata, _ = get_parquet_metadata(input_parquet, verbose)
        if replace_column:
            # Only a bbox column is ever replaced, and the new one bounds the primary alone.
            metadata = _with_rebuilt_bbox_covering(metadata, geom_col, replace_column)

        if verbose:
            if replace_column:
                debug(f"Replacing column '{replace_column}' with '{column_name}'...")
            else:
                debug(f"Adding column '{column_name}'...")

    # Create DuckDB connection with httpfs if needed
    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_parquet))
    # Ensure ST_Transform (used by CRS-aware grid keying) emits lon/lat order.
    con.execute("SET geometry_always_xy = true;")

    if connection_setup is not None:
        connection_setup(con)

    if extensions:
        for ext in extensions:
            if verbose and not dry_run:
                debug(f"Loading DuckDB extension: {ext}")
            load_community_extension(con, ext)

    # Get total count (skip in dry-run)
    if not dry_run and report_count:
        total_count = fetch_one(con.execute(f"SELECT COUNT(*) FROM {source}"))[0]
        progress(f"Processing {total_count:,} features...")

    query = computed_column_query(source, column_name, sql_expression, replace_column)

    if dry_run:
        from geoparquet_io.core.compression import print_copy_dry_run
        from geoparquet_io.core.parquet_writer import resolve_row_group_rows_for_query

        rows = resolve_row_group_rows_for_query(con, query, row_group_rows, row_group_size_mb)
        info("-- Main query:")
        print_copy_dry_run(query, output_parquet, compression, compression_level, rows)
        info("-- This query creates a new parquet file with the computed column added")
        covering = (custom_metadata or {}).get("covering")
        if covering:
            info(f"-- The covering metadata is set to: {covering}")
        else:
            info("-- The covering metadata is updated only if the output has a bbox column")
        con.close()
        return

    if progress_message:
        progress(progress_message)

    if verbose:
        debug(f"Creating column '{column_name}'...")

    # Close deterministically: the caller may os.replace() the input right after this, which
    # Windows refuses while a reader holds it.
    write = WriteOptions.pick(locals())
    try:
        write_parquet_with_metadata(
            con,
            query,
            output_parquet,
            original_metadata=metadata,
            custom_metadata=custom_metadata,
            verbose=verbose,
            # The precondition: the query above is `SELECT *` plus one computed
            # column, so the rows this write reads are `input_parquet`'s own.
            input_file=input_parquet,
            **write.funnel_kwargs(),
        )
    finally:
        con.close()


def add_bbox(parquet_file, bbox_column_name="bbox", verbose=False):
    """Add a bbox struct column to a GeoParquet file in place; returns True.

    Raises an error if the bbox column already exists or the operation fails.
    """

    # Check if column already exists (as a query can name it)
    if has_column(get_usable_column_names(parquet_file), bbox_column_name):
        raise InvalidParameterError(
            "bbox_column_name",
            f"Column '{bbox_column_name}' already exists in the file. "
            f"Please choose a different name.",
        )

    geom_col = primary_geometry_column(parquet_file, verbose=verbose)
    geom_col = require_geometry_column(geom_col, parquet_file)  # the SQL needs one

    if verbose:
        debug(f"Adding bbox column for geometry column: {geom_col}")
    sql_expression = bbox_struct_sql(file_geometry_value_sql(parquet_file, geom_col), geom_col)

    try:
        # Declare the covering explicitly: this statement computed the column from the geometry,
        # so the claim holds here. strip_unsupported_covering drops it for 1.0 output.
        bbox_covering = {"covering": {"bbox": build_bbox_covering(bbox_column_name)}}

        # Staged beside the file and moved over it (file_utils.atomic_write).
        with atomic_write(parquet_file) as staged:
            add_computed_column(
                input_parquet=parquet_file,
                output_parquet=staged,
                column_name=bbox_column_name,
                sql_expression=sql_expression,
                extensions=None,
                dry_run=False,
                verbose=verbose,
                compression=None,
                compression_level=None,
                row_group_size_mb=None,
                row_group_rows=None,
                dry_run_description=None,
                custom_metadata=bbox_covering,
            )

        if verbose:
            success(f"Successfully added bbox column '{bbox_column_name}'")

        return True

    except Exception as e:
        raise GeoParquetError(f"Failed to add bbox: {str(e)}") from e
