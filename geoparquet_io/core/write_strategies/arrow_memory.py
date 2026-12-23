"""Arrow in-memory write strategy: load the whole dataset, then write once."""

from __future__ import annotations

from typing import TYPE_CHECKING

from geoparquet_io.core.arrow_geo_metadata import (
    _apply_geoparquet_metadata,
    _normalize_arrow_large_types,
)
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.duckdb_utils import (
    _get_query_columns,
    variant_export_guard,
)
from geoparquet_io.core.logging_config import configure_verbose, debug
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.parquet_writer import apply_output_kv_metadata, write_arrow_table
from geoparquet_io.core.write_strategies.base import BaseWriteStrategy, wkb_export_query

if TYPE_CHECKING:
    import duckdb
    import pyarrow as pa


class ArrowMemoryStrategy(BaseWriteStrategy):
    """Write by loading the full Arrow table in memory, then writing once.

    Memory grows with the dataset, so use it only for files that fit in RAM.
    """

    name = "in-memory"
    description = "Load entire dataset into memory, apply metadata, write once"
    supports_streaming = False
    supports_remote = True

    def write_from_query(
        self,
        con: duckdb.DuckDBPyConnection,
        query: str,
        output_path: str,
        geometry_column: str,
        original_metadata: dict | None,
        geoparquet_version: str,
        compression: str | None,
        compression_level: int | None,
        row_group_size_mb: int | None,
        row_group_rows: int | None,
        input_crs: dict | None,
        verbose: bool,
        custom_metadata: dict | None = None,
        geometry_info: dict | None = None,
        extra_kv_metadata: dict[str, str] | None = None,
        memory_limit: str | None = None,
    ) -> None:
        """Write query results to GeoParquet using in-memory Arrow approach.

        ``memory_limit`` bounds only the query's materialization; pyarrow does the write.
        """

        configure_verbose(verbose)
        self._validate_output_path(output_path)

        query_columns = _get_query_columns(con, query)
        has_geometry = geometry_column in query_columns

        codec = resolve_codec(compression, compression_level, context="write", verbose=verbose)
        compression, compression_level, compression_desc = (
            codec.name,
            codec.level,
            codec.description,
        )

        if verbose:
            debug(f"Writing output with {compression_desc} compression (in-memory strategy)...")
            debug(f"Using GeoParquet version: {geoparquet_version}")

        if has_geometry:
            final_query = wkb_export_query(con, query, geometry_column)
        else:
            final_query = query
            if verbose:
                debug(
                    f"Geometry column '{geometry_column}' not in query - writing as regular Parquet"
                )

        if verbose:
            debug("Fetching query results as Arrow table...")

        # DuckDB 1.5 has no Arrow type for VARIANT, so `.arrow()` fails on one. The guard names
        # the column instead of letting the bare OSError out.
        with (
            scoped_write_memory_limit(con, memory_limit, verbose),
            variant_export_guard(con, final_query, strategy=ArrowMemoryStrategy.name),
        ):
            table = con.sql(final_query).arrow().read_all()

        table = _normalize_arrow_large_types(table)

        if verbose:
            debug(f"Fetched {table.num_rows:,} rows, {len(table.column_names)} columns")

        if has_geometry:
            table = _apply_geoparquet_metadata(
                table,
                geometry_column=geometry_column,
                geoparquet_version=geoparquet_version,
                original_metadata=original_metadata,
                input_crs=input_crs,
                custom_metadata=custom_metadata,
                verbose=verbose,
                geometry_info=geometry_info,
            )

        table = apply_output_kv_metadata(table, geoparquet_version, extra_kv_metadata)

        write_arrow_table(
            table,
            output_path,
            compression=compression,
            compression_level=compression_level,
            row_group_rows=row_group_rows,
            row_group_size_mb=row_group_size_mb,
            geoparquet_version=geoparquet_version,
            geometry_column=geometry_column,
            verbose=verbose,
            extra_kv_metadata=extra_kv_metadata,
        )

    def write_from_table(
        self,
        table: pa.Table,
        output_path: str,
        geometry_column: str,
        geoparquet_version: str,
        compression: str | None,
        compression_level: int | None,
        row_group_size_mb: int | None,
        row_group_rows: int | None,
        verbose: bool,
        input_crs: dict | None = None,
        custom_metadata: dict | None = None,
        extra_kv_metadata: dict[str, str] | None = None,
        original_metadata: dict | None = None,
        memory_limit: str | None = None,
    ) -> None:
        """Write Arrow table to GeoParquet file.

        Pure pyarrow: no DuckDB runs, so ``memory_limit`` has nothing to bound.
        """

        configure_verbose(verbose)
        self._validate_output_path(output_path)

        codec = resolve_codec(compression, compression_level, context="write", verbose=verbose)
        compression, compression_level, compression_desc = (
            codec.name,
            codec.level,
            codec.description,
        )

        if verbose:
            debug(f"Writing {table.num_rows:,} rows with {compression_desc} compression...")

        table = _normalize_arrow_large_types(table)

        has_geometry = geometry_column in table.column_names
        if has_geometry:
            table = _apply_geoparquet_metadata(
                table,
                geometry_column=geometry_column,
                geoparquet_version=geoparquet_version,
                original_metadata=original_metadata,
                input_crs=input_crs,
                custom_metadata=custom_metadata,
                verbose=verbose,
            )

        # Keep this after the `has_geometry` branch, so a table whose geometry was projected away
        # cannot write a carried `geo` key under parquet-geo-only.
        table = apply_output_kv_metadata(table, geoparquet_version, extra_kv_metadata)

        write_arrow_table(
            table,
            output_path,
            compression=compression,
            compression_level=compression_level,
            row_group_rows=row_group_rows,
            row_group_size_mb=row_group_size_mb,
            geoparquet_version=geoparquet_version,
            geometry_column=geometry_column,
            verbose=verbose,
            extra_kv_metadata=extra_kv_metadata,
        )
