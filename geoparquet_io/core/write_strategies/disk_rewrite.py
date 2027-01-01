"""Disk rewrite write strategy: DuckDB COPY, then a PyArrow pass that adds geo metadata."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.arrow_geo_metadata import table_geometry_info
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.duckdb_utils import (
    get_duckdb_connection,
    register_arrow,
    sql_path,
)
from geoparquet_io.core.file_utils import scratch_file, unlink_released_file
from geoparquet_io.core.geo_metadata import (
    GeoBlockOptions,
    QuerySource,
    compose_geo_block,
    geometry_stats_of,
    missing_geometry_types,
    sanitized_carried_geo,
    with_geo_key,
)
from geoparquet_io.core.geoarrow_encoding import native_wkb_type
from geoparquet_io.core.geometry_detection import create_geometry_view
from geoparquet_io.core.logging_config import configure_verbose, debug, progress
from geoparquet_io.core.memory_limits import scan_memory_limit, scoped_write_memory_limit
from geoparquet_io.core.parquet_writer import (
    apply_output_kv_metadata,
    output_schema_metadata,
    regroup,
    resolve_output_geoparquet_version,
    resolve_row_group_rows_for_write,
    write_arrow_table,
)
from geoparquet_io.core.remote import remote_write_context, upload_if_remote
from geoparquet_io.core.write_strategies.arrow_streaming import to_geoarrow_column
from geoparquet_io.core.write_strategies.base import (
    BaseWriteStrategy,
    geoarrow_encoding_of,
    native_geometry_crs,
    with_declared_primary_encoding,
    wkb_export_query,
    written_block_encoding,
)

if TYPE_CHECKING:
    import duckdb


def _native_geometry_schema(schema: pa.Schema, native_crs: dict[str, dict | None]) -> pa.Schema:
    """Retype the given geometry columns as ``geoarrow.wkb``, leaving the rest alone.

    ``pa.schema`` starts with no metadata, so reattach the source's: callers read KV keys off it.
    """
    fields = [
        pa.field(field.name, native_wkb_type(native_crs[field.name]), nullable=field.nullable)
        if field.name in native_crs
        else field
        for field in schema
    ]
    return pa.schema(fields, metadata=schema.metadata)


def _to_native_geometry(column: pa.ChunkedArray, target_type) -> pa.ChunkedArray:
    """Encode one WKB column as ``target_type``, chunk by chunk.

    Passing ``target_type`` on keeps a zero-chunk column typed and restores a dropped CRS.
    """
    return pa.chunked_array(
        [to_geoarrow_column(chunk, target_type) for chunk in column.chunks], type=target_type
    )


def _conform_row_group(table: pa.Table, schema: pa.Schema, native_crs: dict[str, dict | None]):
    """Give one row group the output schema, converting its native geometry columns."""
    if not native_crs:
        return table.replace_schema_metadata(schema.metadata)
    columns = [
        _to_native_geometry(table.column(index), field.type)
        if field.name in native_crs
        else table.column(index)
        for index, field in enumerate(schema)
    ]
    # Built against the output schema, so the field's type -- and the CRS that
    # `WkbType.__eq__` ignores -- is what reaches the writer.
    return pa.Table.from_arrays(columns, schema=schema)


class DiskRewriteStrategy(BaseWriteStrategy):
    """Write with DuckDB, then rewrite the file with PyArrow to add geo metadata.

    Memory usage is bounded by one row group.
    """

    name = "disk-rewrite"
    description = "Full file rewrite (reliable, memory-efficient via row groups)"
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
        compression: str,
        compression_level: int,
        row_group_size_mb: int | None,
        row_group_rows: int | None,
        input_crs: dict | None,
        verbose: bool,
        custom_metadata: dict | None = None,
        geometry_info: dict | None = None,
        extra_kv_metadata: dict[str, str] | None = None,
        memory_limit: str | None = None,
    ) -> None:
        """Write query results to GeoParquet using DuckDB COPY then PyArrow rewrite.

        ``memory_limit`` bounds every DuckDB statement; the rewrite is pyarrow's.
        """

        configure_verbose(verbose)

        # DuckDB COPY TO sizes row groups by row count, so translate an MB target into rows. That
        # samples the query, which must be memory-bounded too.
        resolved_row_group_rows = resolve_row_group_rows_for_write(
            con, query, row_group_rows, row_group_size_mb, memory_limit, verbose
        )

        # Handle non-geo queries: write plain Parquet without geo metadata
        if geometry_column is None:
            self._write_plain_parquet_from_query(
                con,
                query,
                output_path,
                compression,
                compression_level,
                verbose,
                resolved_row_group_rows,
                memory_limit=memory_limit,
            )
            return

        codec = resolve_codec(compression, compression_level, context="write", verbose=verbose)

        with (
            scratch_file(prefix="gpio_disk_rewrite_") as temp_path,
            remote_write_context(output_path, verbose=verbose) as (final_path, is_remote),
        ):
            # Every DuckDB statement of the write runs under its cap: the stats
            # scan, the COPY, and the geometry-type scans the composer runs.
            with scoped_write_memory_limit(con, memory_limit, verbose):
                if verbose:
                    debug("Computing bbox and geometry types via SQL...")
                final_query = wkb_export_query(con, query, geometry_column)

                copy_options = ["FORMAT PARQUET", *codec.duckdb_copy_options()]
                if resolved_row_group_rows:
                    copy_options.append(f"ROW_GROUP_SIZE {resolved_row_group_rows}")
                copy_query = f"""
                    COPY ({final_query})
                    TO {sql_path(temp_path)}
                    ({", ".join(copy_options)})
                """

                if verbose:
                    debug(f"Writing via DuckDB COPY TO with {codec.name} compression...")

                # Phase one is a COPY of the whole, possibly sorted query, so bound its memory.
                con.execute(copy_query)

                if verbose:
                    # Close before leaving the block: the file is `os.unlink`ed below, and Windows
                    # refuses to delete a file with an open handle.
                    with pq.ParquetFile(temp_path) as pf:
                        debug(
                            f"DuckDB wrote {pf.metadata.num_rows:,} rows, "
                            f"{pf.metadata.num_row_groups} row groups"
                        )

                scan_limit = scan_memory_limit(con, memory_limit)
                stats = geometry_stats_of(temp_path, geometry_column, memory_limit=scan_limit)
                bbox, geometry_types = stats.bbox, stats.geometry_types

                # The composer declares a conventional bbox column the output carries, and drops a
                # carried covering over an illegal struct.
                measured = {"geometry_types": geometry_types}
                if bbox is not None:
                    measured["bbox"] = bbox
                geo_meta = compose_geo_block(
                    QuerySource(con, query, original_metadata),
                    GeoBlockOptions(
                        geometry_column=geometry_column,
                        version=geoparquet_version,
                        custom_metadata=custom_metadata,
                        encoding=written_block_encoding(geoparquet_version),
                        crs=input_crs,
                        stats={geometry_column: measured},
                        geometry_info=geometry_info,
                        measure_missing=lambda block: missing_geometry_types(
                            temp_path, block, memory_limit=scan_limit
                        ),
                        verbose=verbose,
                    ),
                )

            # 2.0 and parquet-geo-only require a native Parquet GEOMETRY type; 1.x forbids it.
            # parquet-geo-only must drop the block: DuckDB refuses its null version.
            native_crs = native_geometry_crs(
                geoparquet_version, geo_meta, geometry_column, geometry_info
            )
            if verbose and native_crs:
                debug(f"Writing native Parquet GEOMETRY types for {sorted(native_crs)}")

            self._rewrite_with_metadata(
                input_path=temp_path,
                output_path=final_path,
                geo_meta=None if geoparquet_version == "parquet-geo-only" else geo_meta,
                compression=codec.name,
                compression_level=codec.level,
                verbose=verbose,
                extra_kv_metadata=extra_kv_metadata,
                row_group_rows=resolved_row_group_rows,
                native_geometry_crs=native_crs,
            )

            unlink_released_file(temp_path)

            if is_remote:
                upload_if_remote(final_path, output_path, is_directory=False, verbose=verbose)

    def write_from_table(
        self,
        table: pa.Table,
        output_path: str,
        geometry_column: str,
        geoparquet_version: str,
        compression: str,
        compression_level: int,
        row_group_size_mb: int | None,
        row_group_rows: int | None,
        verbose: bool,
        input_crs: dict | None = None,
        custom_metadata: dict | None = None,
        extra_kv_metadata: dict[str, str] | None = None,
        original_metadata: dict | None = None,
        memory_limit: str | None = None,
    ) -> None:
        """Write Arrow table to GeoParquet using temporary file and rewrite."""

        configure_verbose(verbose)

        # Read before the facade below, which drops `geo` under parquet-geo-only: this is what
        # says which columns are geometry. The facade must run before the non-geo early return.
        carried_geo = sanitized_carried_geo(table.schema.metadata)
        table = apply_output_kv_metadata(table, geoparquet_version, extra_kv_metadata)

        # Non-geo tables: write plain Parquet without geo metadata.
        if geometry_column is None:
            with remote_write_context(output_path, is_directory=False, verbose=verbose) as (
                local_path,
                is_remote,
            ):
                write_arrow_table(
                    table,
                    local_path,
                    compression=compression,
                    compression_level=compression_level,
                    row_group_rows=row_group_rows,
                    row_group_size_mb=row_group_size_mb,
                    geoparquet_version=geoparquet_version,
                    geometry_column=None,
                    verbose=verbose,
                    extra_kv_metadata=extra_kv_metadata,
                )
                if is_remote:
                    upload_if_remote(local_path, output_path, is_directory=False, verbose=verbose)
            return

        # Auto mode: the facade decides from the table's own schema.
        effective_version = resolve_output_geoparquet_version(
            geoparquet_version, table=table, verbose=verbose
        )

        con = get_duckdb_connection(load_httpfs=False)
        try:
            register_arrow(con, "input_table", table)

            # The view decodes a WKB BLOB to GEOMETRY and leaves a column that already registers
            # as GEOMETRY as it is.
            source = create_geometry_view(con, "input_table", geometry_column)
            query = f"SELECT * FROM {source}"

            self._write_table_query(
                con,
                query,
                locals(),
                geoparquet_version=effective_version,
                # The table's own schema names a block-less table's secondaries and the
                # primary's native encoding.
                geometry_info=with_declared_primary_encoding(
                    table_geometry_info(table, geometry_column, carried_geo),
                    geometry_column,
                    geoarrow_encoding_of(table.schema, geometry_column, carried_geo),
                ),
            )
        finally:
            con.close()

    def _write_plain_parquet_from_query(
        self,
        con: duckdb.DuckDBPyConnection,
        query: str,
        output_path: str,
        compression: str,
        compression_level: int | None,
        verbose: bool,
        row_group_rows: int | None = None,
        memory_limit: str | None = None,
    ) -> None:
        """Write plain Parquet (no geo metadata) from a query.

        DuckDB takes a compression level for ZSTD only; GZIP and BROTLI use DuckDB's own.
        """
        codec = resolve_codec(compression, compression_level, context="write")

        with remote_write_context(output_path, verbose=verbose) as (local_path, is_remote):
            copy_options = ["FORMAT PARQUET", *codec.duckdb_copy_options()]
            if row_group_rows:
                copy_options.append(f"ROW_GROUP_SIZE {row_group_rows}")

            copy_query = f"""
                COPY ({query})
                TO {sql_path(local_path)}
                ({", ".join(copy_options)})
            """

            if verbose:
                debug(f"Writing plain Parquet with {codec.name} compression...")
            with scoped_write_memory_limit(con, memory_limit, verbose):
                con.execute(copy_query)

            if is_remote:
                upload_if_remote(local_path, output_path, is_directory=False, verbose=verbose)

    def _rewrite_with_metadata(
        self,
        input_path: str,
        output_path: str,
        geo_meta: dict | None,
        compression: str,
        compression_level: int | None,
        verbose: bool,
        extra_kv_metadata: dict[str, str] | None = None,
        row_group_rows: int | None = None,
        native_geometry_crs: dict[str, dict | None] | None = None,
    ) -> None:
        """Rewrite a file with geo metadata, regrouping rows to ``row_group_rows``.

        ``geo_meta`` must be None for parquet-geo-only: DuckDB rejects a block with a null version.
        """
        native_crs = native_geometry_crs or {}

        pf = pq.ParquetFile(input_path)
        try:
            self._write_rewritten_row_groups(
                pf,
                output_path,
                geo_meta,
                compression,
                compression_level,
                verbose,
                extra_kv_metadata,
                row_group_rows,
                native_crs,
            )
        finally:
            # The caller unlinks `input_path` as soon as this returns, and
            # Windows refuses to delete a file this process still has open.
            pf.close()

    def _write_rewritten_row_groups(
        self,
        pf: pq.ParquetFile,
        output_path: str,
        geo_meta: dict | None,
        compression: str,
        compression_level: int | None,
        verbose: bool,
        extra_kv_metadata: dict[str, str] | None,
        row_group_rows: int | None,
        native_crs: dict[str, dict | None],
    ) -> None:
        """Write the already-open source file out again, one row group at a time."""

        schema = _native_geometry_schema(pf.schema_arrow, native_crs)

        # No serialized descriptor of the input's schema, and no `geo` key without `geo_meta`.
        # Generated geo wins over a caller's explicit geo.
        metadata = dict(schema.metadata or {})
        if geo_meta is not None:
            metadata = with_geo_key(metadata, geo_meta)
        new_meta = output_schema_metadata(
            metadata,
            None if geo_meta is not None else "parquet-geo-only",
            extra_kv_metadata,
        )
        new_schema = schema.with_metadata(new_meta)

        if verbose:
            progress(f"Rewriting with geo metadata ({pf.metadata.num_row_groups} row groups)...")

        writer_kwargs = resolve_codec(
            compression, compression_level, context="write"
        ).pyarrow_kwargs()
        from geoparquet_io.core.parquet_writer import without_geometry_dictionary

        # parquet-geo-only has no block, so `native_crs` is what names its columns.
        writer_kwargs = without_geometry_dictionary(
            writer_kwargs, new_schema, set((geo_meta or {}).get("columns") or native_crs)
        )

        num_source_groups = pf.metadata.num_row_groups

        with pq.ParquetWriter(output_path, new_schema, **writer_kwargs) as writer:
            # No sizing request: keep the source's row-group shape, one for one.
            if not row_group_rows:
                for i in range(num_source_groups):
                    writer.write_table(
                        _conform_row_group(pf.read_row_group(i), new_schema, native_crs)
                    )
                    if verbose and (i + 1) % 10 == 0:
                        debug(f"Rewrote {i + 1}/{num_source_groups} row groups...")
            else:
                # Cut into whole target groups (the facade's one regrouper).
                def conformed():
                    for i in range(num_source_groups):
                        yield _conform_row_group(pf.read_row_group(i), new_schema, native_crs)
                        if verbose and (i + 1) % 10 == 0:
                            debug(f"Rewrote {i + 1}/{num_source_groups} row groups...")

                for group in regroup(conformed(), row_group_rows):
                    writer.write_table(group, row_group_size=row_group_rows)
