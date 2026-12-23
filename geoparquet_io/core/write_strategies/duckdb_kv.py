"""DuckDB KV_METADATA write strategy."""

from __future__ import annotations

import json

import duckdb
import pyarrow as pa

from geoparquet_io.core.arrow_geo_metadata import (
    _canonicalize_wkb_columns,
    table_geometry_info,
)
from geoparquet_io.core.compression import ResolvedCodec, resolve_codec
from geoparquet_io.core.crs_utils import _wrap_query_with_crs as _common_wrap_query_with_crs
from geoparquet_io.core.crs_utils import is_default_crs, is_unknown_type_crs
from geoparquet_io.core.duckdb_utils import (
    _wrap_query_with_blob_conversion,
    build_kv_metadata_clause,
    describe_query,
    geom_from_wkb_sql,
    quote_identifier,
    register_arrow,
    sql_literal,
    sql_path,
)
from geoparquet_io.core.file_utils import scratch_path, unlink_released_file
from geoparquet_io.core.geo_metadata import (
    NATIVE_GEOMETRY_VERSIONS,
    GeoBlockOptions,
    QuerySource,
    compose_geo_block,
    geo_key_value,
    geometry_stats_of,
    geometry_types_of,
    missing_geometry_types,
    sanitized_carried_geo,
)
from geoparquet_io.core.geometry_detection import GeometryRead
from geoparquet_io.core.logging_config import configure_verbose, debug
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.parquet_writer import (
    output_schema_metadata,
    resolve_output_geoparquet_version,
    resolve_row_group_rows_for_write,
)
from geoparquet_io.core.remote import is_remote_url, upload_if_remote
from geoparquet_io.core.write_strategies.base import (
    BaseWriteStrategy,
    geoarrow_encoding_of,
    resolve_geometry_columns,
    type_crs_for,
    with_declared_primary_encoding,
    wrap_query_with_secondary_crs,
    written_block_encoding,
)


def _wrap_query_with_crs(
    query: str,
    geometry_column: str,
    input_crs: dict | str | None,
    geoparquet_version: str | None = None,
) -> str:
    """Wrap query with ST_SetCRS() — delegates to the shared helper in crs_utils."""

    return _common_wrap_query_with_crs(query, geometry_column, input_crs, geoparquet_version)


def _native_typed_query(
    con: duckdb.DuckDBPyConnection,
    query: str,
    geometry_column: str,
    geo_meta: dict,
    input_crs: dict | str | None,
    geoparquet_version: str,
) -> str:
    """``query`` with every geometry column typed with the CRS ``geo_meta`` gives it.
    An unknown CRS is typed ``srid:0``, never left bare.
    """
    columns = geo_meta.get("columns") or {}
    type_crs = input_crs
    primary_type_crs = type_crs_for(columns.get(geometry_column))
    if type_crs is None or is_unknown_type_crs(primary_type_crs):
        type_crs = primary_type_crs
    typed = _wrap_query_with_crs(query, geometry_column, type_crs, geoparquet_version)
    return wrap_query_with_secondary_crs(con, typed, columns, geometry_column, geoparquet_version)


def _plain_wkb_for_secondary_columns(
    table, geometry_column: str, verbose: bool, geometry_info: dict | None = None
):
    """Give every NON-primary geometry column the canonical plain-WKB carrier.
    DuckDB registers a geoarrow.wkb field as GEOMETRY, and a native type is illegal below 2.0.
    """

    carried_geo = sanitized_carried_geo(table.schema.metadata)
    secondaries = resolve_geometry_columns(geometry_column, geometry_info, carried_geo) - {
        geometry_column
    }
    if not secondaries:
        return table
    return _canonicalize_wkb_columns(
        table, sorted(secondaries), verbose, native_columns={geometry_column}
    )


def _table_query_with_native_geometry(
    con, table, geometry_column: str, geometry_info: dict | None, geoparquet_version: str
) -> str:
    """``SELECT`` over the registered ``input_table`` with its WKB columns made GEOMETRY.
    Only a BLOB is decoded: ST_GeomFromWKB on any other type is a binder error.
    """
    replacements = []
    columns = [geometry_column]
    if geoparquet_version in NATIVE_GEOMETRY_VERSIONS:
        columns += list((geometry_info or {}).get("secondary") or ())
    metadata = (geometry_info or {}).get("metadata") or {}
    types = dict(describe_query(con, "SELECT * FROM input_table"))
    for name in columns:
        if name not in table.schema.names or GeometryRead.for_type(name, types[name]).kind != "wkb":
            continue
        ident = quote_identifier(name)
        expr = geom_from_wkb_sql(ident)
        crs = type_crs_for(metadata.get(name)) if name != geometry_column else None
        if is_unknown_type_crs(crs):
            expr = f"ST_SetCRS({expr}, {sql_literal(crs)})"
        elif isinstance(crs, dict) and crs and not is_default_crs(crs):
            expr = f"ST_SetCRS({expr}, {sql_literal(json.dumps(crs))})"
        replacements.append(f"{expr} AS {ident}")
    if not replacements:
        return "SELECT * FROM input_table"
    return f"SELECT * REPLACE ({', '.join(replacements)}) FROM input_table"


def _build_copy_options(
    codec: ResolvedCodec,
    row_group_rows: int | None,
    geo_meta_json: str | None = None,
    extra_kv_metadata: dict[str, str] | None = None,
    *,
    geoparquet_version: str,
) -> list[str]:
    """Build COPY TO options list.
    Codec clauses come from the owner, so an unset ZSTD level is gpio's 15, not DuckDB's 3.
    """
    options = ["FORMAT PARQUET", *codec.duckdb_copy_options(), "GEOPARQUET_VERSION 'NONE'"]
    metadata = output_schema_metadata(
        {"geo": geo_meta_json} if geo_meta_json else None,
        geoparquet_version,
        extra_kv_metadata,
    )
    kv_pairs = {key.decode(): value.decode() for key, value in (metadata or {}).items()}
    # Preserve COPY's established footer order: sidecars, then generated geo.
    if "geo" in kv_pairs:
        kv_pairs["geo"] = kv_pairs.pop("geo")
    kv_clause = build_kv_metadata_clause(kv_pairs)
    if kv_clause:
        options.append(kv_clause)
    if row_group_rows:
        options.append(f"ROW_GROUP_SIZE {row_group_rows}")
    return options


class DuckDBKVStrategy(BaseWriteStrategy):
    """Use DuckDB COPY TO with native KV_METADATA for geo metadata."""

    name = "duckdb-kv"
    description = "DuckDB streaming write with native metadata support"
    supports_streaming = True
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
        memory_limit: str | None = None,
        defer_stats: bool = False,
        geometry_info: dict | None = None,
        extra_kv_metadata: dict[str, str] | None = None,
    ) -> None:
        """Write query results to GeoParquet using DuckDB COPY TO with KV_METADATA."""

        configure_verbose(verbose)
        self._validate_output_path(output_path)

        codec = resolve_codec(compression, compression_level, context="write")

        # DuckDB COPY TO sizes row groups by row count, so translate any MB target into rows. The
        # sample runs under the write's cap, before the strategy's scope below.
        row_group_rows = resolve_row_group_rows_for_write(
            con, query, row_group_rows, row_group_size_mb, memory_limit, verbose
        )

        # Handle non-geo queries: write plain Parquet without geo metadata
        if geometry_column is None:
            self._write_plain_parquet_from_query(
                con,
                query,
                output_path,
                codec,
                row_group_rows,
                verbose,
                extra_kv_metadata,
                memory_limit=memory_limit,
            )
            return

        is_remote = is_remote_url(output_path)
        local_path = self._get_local_path(output_path, is_remote)

        try:
            with scoped_write_memory_limit(
                con, memory_limit, verbose, pinned=self._PINNED_SETTINGS
            ):
                if geoparquet_version == "parquet-geo-only":
                    self._write_parquet_geo_only(
                        con,
                        query,
                        local_path,
                        geometry_column,
                        codec,
                        row_group_rows,
                        input_crs,
                        output_path,
                        verbose,
                        extra_kv_metadata=extra_kv_metadata,
                        original_metadata=original_metadata,
                        geometry_info=geometry_info,
                    )
                else:
                    self._write_with_geo_metadata(
                        con,
                        query,
                        local_path,
                        geometry_column,
                        geoparquet_version,
                        codec,
                        row_group_rows,
                        original_metadata,
                        input_crs,
                        custom_metadata,
                        output_path,
                        verbose,
                        geometry_info,
                        extra_kv_metadata=extra_kv_metadata,
                        defer_stats=defer_stats,
                    )

                if is_remote:
                    upload_if_remote(local_path, output_path, is_directory=False, verbose=verbose)

        finally:
            if is_remote:
                unlink_released_file(local_path)

    #: ``threads = 1`` is required for memory control in DuckDB and keeps rows in order.
    #: ``preserve_insertion_order = false`` lets COPY flush row groups, not buffer it all.
    _PINNED_SETTINGS = {"threads": 1, "preserve_insertion_order": False}

    def _get_local_path(self, output_path: str, is_remote: bool) -> str:
        """Get local path for writing (temp file if remote)."""
        if is_remote:
            return scratch_path()
        return output_path

    def _write_parquet_geo_only(
        self,
        con: duckdb.DuckDBPyConnection,
        query: str,
        local_path: str,
        geometry_column: str,
        codec: ResolvedCodec,
        row_group_rows: int | None,
        input_crs: dict | None,
        output_path: str,
        verbose: bool,
        extra_kv_metadata: dict[str, str] | None = None,
        original_metadata: dict | None = None,
        geometry_info: dict | None = None,
    ) -> None:
        """Write parquet-geo-only format (no geo metadata)."""
        if verbose:
            debug("Writing parquet-geo-only (no geo metadata)...")

        # DuckDB 1.5+ writes native Parquet geometry directly. The block is built, never written, to
        # type every geometry column: an untyped secondary would read as OGC:CRS84.
        geo_meta = compose_geo_block(
            QuerySource(con, query, original_metadata),
            GeoBlockOptions(
                geometry_column=geometry_column,
                version="parquet-geo-only",
                covering=None,
                crs=input_crs,
                geometry_info=geometry_info,
            ),
        )
        final_query = _native_typed_query(
            con, query, geometry_column, geo_meta, input_crs, "parquet-geo-only"
        )

        copy_options = _build_copy_options(
            codec,
            row_group_rows,
            extra_kv_metadata=extra_kv_metadata,
            geoparquet_version="parquet-geo-only",
        )
        copy_query = f"COPY ({final_query}) TO {sql_path(local_path)} ({', '.join(copy_options)})"
        con.execute(copy_query)

    def _write_with_geo_metadata(
        self,
        con: duckdb.DuckDBPyConnection,
        query: str,
        local_path: str,
        geometry_column: str,
        geoparquet_version: str,
        codec: ResolvedCodec,
        row_group_rows: int | None,
        original_metadata: dict | None,
        input_crs: dict | None,
        custom_metadata: dict | None,
        output_path: str,
        verbose: bool,
        geometry_info: dict | None = None,
        extra_kv_metadata: dict[str, str] | None = None,
        defer_stats: bool = False,
    ) -> None:
        """Write with geo metadata (v1.0, v1.1, v2.0)."""

        # The carried stats stand; the ones the block lacks are measured from
        # the query (one scan per column) inside the one composition.
        geo_meta = compose_geo_block(
            QuerySource(con, query, original_metadata),
            GeoBlockOptions(
                geometry_column=geometry_column,
                version=geoparquet_version,
                custom_metadata=custom_metadata,
                encoding=written_block_encoding(geoparquet_version),
                crs=input_crs,
                geometry_info=geometry_info,
                measure_missing=(
                    (lambda block: missing_geometry_types(None, block))
                    if defer_stats
                    else lambda block: self._missing_stats(
                        con, query, geometry_column, block, verbose
                    )
                ),
                stats={geometry_column: {"geometry_types": []}} if defer_stats else None,
                verbose=verbose,
            ),
        )

        # v1.x: cast EVERY geometry column to BLOB, or DuckDB writes a native GEOMETRY type, which
        # is invalid there. v2.0: keep GEOMETRY with its CRS.
        if geoparquet_version in ("1.0", "1.1"):
            secondary_columns = resolve_geometry_columns(
                geometry_column, geometry_info, geo_meta
            ) - {geometry_column}
            final_query = _wrap_query_with_blob_conversion(
                query, geometry_column, con, secondary_columns=sorted(secondary_columns)
            )
        else:
            final_query = _native_typed_query(
                con, query, geometry_column, geo_meta, input_crs, geoparquet_version
            )

        copy_options = _build_copy_options(
            codec,
            row_group_rows,
            geo_key_value(geo_meta),
            extra_kv_metadata,
            geoparquet_version=geoparquet_version,
        )
        copy_query = f"COPY ({final_query}) TO {sql_path(local_path)} ({', '.join(copy_options)})"

        if verbose:
            debug(f"Writing via DuckDB COPY TO with {codec.name} compression...")
        con.execute(copy_query)

    def _missing_stats(
        self,
        con: duckdb.DuckDBPyConnection,
        query: str,
        geometry_column: str,
        geo_meta: dict,
        verbose: bool,
    ) -> dict[str, dict]:
        """The bbox/geometry_types each geometry column's block entry lacks, measured in one scan.
        An empty ``geometry_types`` is a gap. A secondary that is a plain BLOB cannot be measured.
        """
        columns = geo_meta["columns"]
        stats = {}
        primary = self._measure_gaps(con, query, geometry_column, columns[geometry_column], verbose)
        if primary:
            stats[geometry_column] = primary
        gaps = sorted(
            name
            for name, meta in columns.items()
            if name != geometry_column and isinstance(meta, dict)
            if not meta.get("geometry_types")
        )
        if not gaps:
            return stats
        column_types = dict(describe_query(con, query))
        for name in gaps:
            type_ = column_types.get(name, "")
            if GeometryRead.for_type(name, type_ or None).kind in ("native", "geoarrow"):
                measured = self._measure_gaps(con, query, name, columns[name], verbose)
                if measured:
                    stats[name] = measured
        return stats

    @staticmethod
    def _measure_gaps(con, query: str, column: str, col_meta: dict, verbose: bool) -> dict:
        """``column``'s missing bbox and/or geometry_types, from one scan."""
        need_bbox = "bbox" not in col_meta
        need_types = not col_meta.get("geometry_types")
        if not (need_bbox or need_types):
            return {}

        if verbose:
            debug("Computing bbox/geometry types via SQL...")
        source = QuerySource(con, query)
        if not need_bbox:
            return {"geometry_types": geometry_types_of(source, column)}
        stats = geometry_stats_of(source, column)
        measured = {"bbox": stats.bbox} if stats.bbox else {}
        if need_types:
            measured["geometry_types"] = stats.geometry_types
        return measured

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
        """Write Arrow table to GeoParquet using DuckDB COPY TO with KV_METADATA."""
        from geoparquet_io.core.duckdb_utils import get_duckdb_connection

        configure_verbose(verbose)
        self._validate_output_path(output_path)

        # Handle non-geo tables: write plain Parquet without geo metadata
        if geometry_column is None:
            self._write_plain_parquet_from_table(
                table,
                output_path,
                resolve_codec(compression, compression_level, context="write"),
                row_group_rows,
                verbose,
                extra_kv_metadata,
                memory_limit=memory_limit,
            )
            return

        # Auto mode: the facade decides from the table's own schema.
        effective_version = resolve_output_geoparquet_version(
            geoparquet_version, table=table, verbose=verbose
        )

        # Name the secondaries from the table's own schema and geo key, and strip them here: the
        # COPY would write a `geoarrow.wkb` column as native GEOMETRY, wrong in a 1.x file.
        geometry_info = table_geometry_info(
            table, geometry_column, sanitized_carried_geo(table.schema.metadata)
        )

        if effective_version == "1.1-geoarrow":
            # The encoding the table's own block declares for the primary, which passes through
            # untouched at this version.
            geometry_info = with_declared_primary_encoding(
                geometry_info,
                geometry_column,
                geoarrow_encoding_of(
                    table.schema, geometry_column, sanitized_carried_geo(table.schema.metadata)
                ),
            )

        if effective_version in ("1.0", "1.1"):
            table = _plain_wkb_for_secondary_columns(
                table, geometry_column, verbose, geometry_info=geometry_info
            )

        con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
        try:
            register_arrow(con, "input_table", table)

            # Convert WKB bytes to GEOMETRY for proper spatial processing.
            query = _table_query_with_native_geometry(
                con, table, geometry_column, geometry_info, effective_version
            )

            self._write_table_query(
                con,
                query,
                locals(),
                geoparquet_version=effective_version,
                geometry_info=geometry_info,
            )
        finally:
            con.close()

    def _write_plain_parquet_from_table(
        self,
        table: pa.Table,
        output_path: str,
        codec: ResolvedCodec,
        row_group_rows: int | None,
        verbose: bool,
        extra_kv_metadata: dict[str, str] | None = None,
        memory_limit: str | None = None,
    ) -> None:
        """Write plain Parquet (no geo metadata) from an Arrow table, keeping its sidecar keys.
        Cannot reuse ``_build_copy_options``: GEOPARQUET_VERSION needs spatial, which is not loaded.
        """
        from geoparquet_io.core.duckdb_utils import get_duckdb_connection

        is_remote = is_remote_url(output_path)
        local_path = self._get_local_path(output_path, is_remote)

        con = get_duckdb_connection(load_spatial=False, load_httpfs=False)
        try:
            register_arrow(con, "input_table", table)

            options = ["FORMAT PARQUET", *codec.duckdb_copy_options()]
            kv_clause = build_kv_metadata_clause(extra_kv_metadata)
            if kv_clause:
                options.append(kv_clause)
            if row_group_rows:
                options.append(f"ROW_GROUP_SIZE {row_group_rows}")

            copy_query = f"COPY input_table TO {sql_path(local_path)} ({', '.join(options)})"

            if verbose:
                debug(f"Writing plain Parquet with {codec.name} compression...")
            with scoped_write_memory_limit(con, memory_limit, verbose):
                con.execute(copy_query)

            if is_remote:
                upload_if_remote(local_path, output_path, is_directory=False, verbose=verbose)

        finally:
            con.close()
            if is_remote:
                unlink_released_file(local_path)

    def _write_plain_parquet_from_query(
        self,
        con: duckdb.DuckDBPyConnection,
        query: str,
        output_path: str,
        codec: ResolvedCodec,
        row_group_rows: int | None,
        verbose: bool,
        extra_kv_metadata: dict[str, str] | None = None,
        memory_limit: str | None = None,
    ) -> None:
        """Write plain Parquet (no geo metadata) from a query, keeping the input's sidecar keys.
        The COPY is bounded by ``memory_limit``, else the ceiling-based default.
        """

        is_remote = is_remote_url(output_path)
        local_path = self._get_local_path(output_path, is_remote)

        try:
            options = ["FORMAT PARQUET", *codec.duckdb_copy_options()]
            kv_clause = build_kv_metadata_clause(extra_kv_metadata)
            if kv_clause:
                options.append(kv_clause)
            if row_group_rows:
                options.append(f"ROW_GROUP_SIZE {row_group_rows}")

            copy_query = f"COPY ({query}) TO {sql_path(local_path)} ({', '.join(options)})"

            if verbose:
                debug(f"Writing plain Parquet with {codec.name} compression...")
            with scoped_write_memory_limit(con, memory_limit, verbose):
                con.execute(copy_query)

            if is_remote:
                upload_if_remote(local_path, output_path, is_directory=False, verbose=verbose)

        finally:
            if is_remote:
                unlink_released_file(local_path)
