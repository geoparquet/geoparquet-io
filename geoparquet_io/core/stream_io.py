#!/usr/bin/env python3
"""Unified I/O abstraction for file and stream modes."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import ExitStack, contextmanager
from typing import TYPE_CHECKING
from uuid import uuid4

import pyarrow as pa

from geoparquet_io.core.column_selection import refuse_case_twins
from geoparquet_io.core.common import get_parquet_metadata
from geoparquet_io.core.crs_utils import (
    PARQUET_UNKNOWN_CRS,
    crs_of,
    entry_crs_is_unknown,
    transform_source_crs,
)
from geoparquet_io.core.duckdb_metadata import get_column_names, input_label, resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    _wrap_query_with_wkb_conversion,
    describe_query,
    get_duckdb_connection,
    query_schema,
    quote_identifier,
)
from geoparquet_io.core.edges import declared_edges
from geoparquet_io.core.file_utils import get_first_parquet_file, is_partition_path
from geoparquet_io.core.geo_metadata import (
    QuerySource,
    backfill_derived_stats,
    compose_carried_geo,
    prune_geo_metadata_to_columns,
    sanitized_carried_geo,
    strip_derived_stats,
)
from geoparquet_io.core.geoarrow_encoding import stated_crs, with_parquet_crs
from geoparquet_io.core.geometry_detection import (
    _query_with_native_geometry,
    create_geometry_view,
    native_geometry_types_from_query,
    primary_geometry_column,
)
from geoparquet_io.core.logging_config import progress, warn
from geoparquet_io.core.parquet_writer import (
    WriteOptions,
    resolve_output_geoparquet_version,
)
from geoparquet_io.core.partition.reader import build_read_parquet_expr
from geoparquet_io.core.remote import needs_httpfs
from geoparquet_io.core.streaming import (
    STREAM_BATCH_ROWS,
    apply_geoarrow_extension_type,
    apply_metadata_to_table,
    is_stdin,
    should_stream_output,
    validate_output,
    write_arrow_stream,
)
from geoparquet_io.core.write_funnels import (
    _stream_input_metadata,
    collect_nonplanar_edges,
    declared_nonplanar_edges,
    read_stdin_to_temp_file,
    write_parquet_with_metadata,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    import duckdb


@contextmanager
def open_input(
    path: str,
    con: duckdb.DuckDBPyConnection | None = None,
    verbose: bool = False,
    *,
    stream_output: bool = False,
    preserve_wkb: bool = False,
    allow_schema_diff: bool = False,
    reads: Callable[[list[str]], list[str]] | None = None,
) -> Iterator[tuple[str, dict | None, bool, duckdb.DuckDBPyConnection]]:
    """Open a file or stdin ("-"), yielding (source_reference, metadata, is_streaming, connection).
    A stream is spooled to scratch Parquet. ``reads`` picks the used columns (default: all).
    """
    if is_stdin(path):
        yield from _open_stdin_input(con, verbose, preserve_wkb=preserve_wkb, reads=reads)
    else:
        yield from _open_file_input(
            path,
            con,
            verbose,
            stream_output=stream_output,
            allow_schema_diff=allow_schema_diff,
            reads=reads,
        )


def _open_stdin_input(
    con: duckdb.DuckDBPyConnection | None,
    verbose: bool,
    *,
    preserve_wkb: bool = False,
    reads: Callable[[list[str]], list[str]] | None = None,
) -> Iterator[tuple[str, dict | None, bool, duckdb.DuckDBPyConnection]]:
    """Handle streaming input from stdin."""
    from geoparquet_io.core.file_utils import unlink_released_file

    path = read_stdin_to_temp_file(verbose)
    try:
        for source, metadata, _, connection in _open_file_input(
            path, con, verbose, stream_output=True, reads=reads
        ):
            geom_col = primary_geometry_column(
                describe_query(connection, f"SELECT * FROM {source}"),
                geo=sanitized_carried_geo(metadata),
            )
            if geom_col and not preserve_wkb:
                source = create_geometry_view(connection, source, geom_col)
            yield source, metadata, True, connection
    finally:
        unlink_released_file(path)


def _open_file_input(
    path: str,
    con: duckdb.DuckDBPyConnection | None,
    verbose: bool,
    *,
    stream_output: bool = False,
    allow_schema_diff: bool = False,
    reads: Callable[[list[str]], list[str]] | None = None,
) -> Iterator[tuple[str, dict | None, bool, duckdb.DuckDBPyConnection]]:
    """Handle file-based input."""
    import geoarrow.pyarrow  # noqa: F401 - retain native geo field descriptions

    if not reads:
        resolve_rewrite_url(path)
    file_metadata, schema = get_parquet_metadata(path, verbose=verbose)
    if reads:
        # Even two twins that are not read: such a file is refused whole, as for a file output.
        refuse_case_twins(get_column_names(get_first_parquet_file(path) or path), input_label(path))

    lifetime = ExitStack()
    created_connection = con is None
    if created_connection:
        if stream_output:
            from geoparquet_io.core.memory_limits import (
                _MATERIALIZED_BYTES_PER_THREAD,
                scoped_bounded_connection,
            )

            con = lifetime.enter_context(
                scoped_bounded_connection(
                    load_spatial=True,
                    load_httpfs=needs_httpfs(path),
                    preserve_insertion_order=True,
                    per_thread=_MATERIALIZED_BYTES_PER_THREAD,
                )
            )
        else:
            con = lifetime.enter_context(
                get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(path))
            )

    try:
        source = build_read_parquet_expr(path, allow_schema_diff=allow_schema_diff, verbose=verbose)
        if reads:
            described = describe_query(con, f"SELECT * FROM {source}")
            resolve_rewrite_url(path, reads=reads([name for name, _ in described]))
        if stream_output:
            witness = get_first_parquet_file(path) if is_partition_path(path) else path
            file_metadata = _file_stream_metadata(con, source, witness, schema, file_metadata)
            if is_partition_path(path):
                file_metadata = strip_derived_stats(file_metadata)
        yield source, file_metadata, False, con
    finally:
        if created_connection:
            lifetime.close()


def file_stream_metadata(con, path: str) -> dict:
    """The metadata of an IPC stream of the file at ``path``, for a command that opens it itself."""
    import geoarrow.pyarrow  # noqa: F401 - retain native geo field descriptions

    metadata, schema = get_parquet_metadata(path)
    return _file_stream_metadata(con, build_read_parquet_expr(path), path, schema, metadata)


def _file_stream_metadata(con, source, path, schema, metadata) -> dict:
    """Expose a file's field descriptions only when it becomes an IPC stream."""
    if isinstance(schema, pa.Schema):
        described = pa.Table.from_batches([], schema=schema)
    else:
        # This zero-row result carries each CRS; the file reader supplies the edges, which DuckDB
        # does not understand. No source geometry rows are materialized.
        described = pa.Table.from_batches([], schema=query_schema(con, f"SELECT * FROM {source}"))
        for name, edges in collect_nonplanar_edges(path).items():
            described = apply_geoarrow_extension_type(described, name, edges=edges)
        described = with_parquet_crs(described, path)
    return _stream_input_metadata(described.replace_schema_metadata(metadata))


def write_output(
    con: duckdb.DuckDBPyConnection,
    query: str,
    output_path: str | None,
    original_metadata: dict | None = None,
    geometry_column: str | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    verbose: bool = False,
    profile: str | None = None,
    custom_metadata: dict | None = None,
    geoparquet_version: str | None = None,
    extra_kv_metadata: dict[str, str] | None = None,
    memory_limit: str | None = None,
    *,
    preserve_wkb: bool = False,
    input_file: str | None = None,
    invalidate_derived_stats: bool = False,
) -> pa.Table | None:
    """Write query results to a file, or to stdout for "-" or a pipe with no output_path.
    Returns a zero-row table after streaming, else None. ``memory_limit`` is for files only.
    """
    validate_output(output_path)

    output_schema = describe_query(con, query)
    original_metadata = prune_geo_metadata_to_columns(
        original_metadata, [name for name, _ in output_schema], repoint_primary=True
    )
    carried = sanitized_carried_geo(original_metadata)
    geometry_column = primary_geometry_column(
        output_schema,
        geo=carried,
        preferred=geometry_column,
    )

    if should_stream_output(output_path):
        if invalidate_derived_stats:
            original_metadata = strip_derived_stats(original_metadata)
        # --write-memory governs final Parquet output; internal stats snapshots
        # follow the connection's existing memory and spill policy.
        if memory_limit is not None:
            warn(
                "--write-memory is ignored when streaming to stdout "
                "(it only applies to file outputs)."
            )
        return _write_stream_output(
            con,
            query,
            original_metadata,
            geometry_column,
            custom_metadata,
            preserve_wkb=preserve_wkb,
        )
    else:
        _write_file_output(
            con,
            query,
            output_path,
            original_metadata,
            compression,
            compression_level,
            row_group_size_mb,
            row_group_rows,
            verbose,
            profile,
            custom_metadata,
            geoparquet_version,
            extra_kv_metadata,
            memory_limit,
            geometry_column=geometry_column,
            input_file=input_file,
            invalidate_derived_stats=invalidate_derived_stats,
        )
        return None


def _write_stream_output(
    con: duckdb.DuckDBPyConnection,
    query: str,
    original_metadata: dict | None,
    geometry_column: str | None,
    custom_metadata: dict | None = None,
    *,
    preserve_wkb: bool = False,
) -> pa.Table:
    """Write output as an Arrow IPC stream to stdout, with geoarrow extension types."""
    carried = sanitized_carried_geo(original_metadata)

    # Convert geometry to WKB (DuckDB's Arrow export uses native format)
    native_columns = native_geometry_types_from_query(con, query)
    stream_query = _wrap_query_with_wkb_conversion(query, list(native_columns))

    # Resolve field metadata without holding data. Stats and rows must describe
    # the same selection even for random(), sampling and unordered LIMIT.
    schema = query_schema(con, stream_query)
    if not carried:
        description = schema.empty_table().replace_schema_metadata(original_metadata)
        for name in dict.fromkeys([*native_columns, geometry_column]):
            if name is not None and name in schema.names:
                description = apply_geoarrow_extension_type(description, name, None)
        original_metadata = _stream_input_metadata(
            description,
            version=resolve_output_geoparquet_version(
                None,
                original_metadata=original_metadata,
                table=description.select(list(native_columns)),
            ),
        )
        carried = sanitized_carried_geo(original_metadata)
    needs_stats = any(
        name in schema.names and (not entry.get("geometry_types") or "bbox" not in entry)
        for name, entry in carried.get("columns", {}).items()
        if isinstance(entry, dict)
    )
    with _stream_selection(con, query, needs_stats) as query:
        table = pa.Table.from_batches([], schema=schema)

        # Convert WKB binary to geoarrow extension type for streaming
        # This enables native geometry performance in downstream operations
        columns = carried.get("columns", {})
        geometry_columns = dict.fromkeys([*native_columns, *columns, geometry_column])
        column_models = {}
        for name in geometry_columns:
            if name is None or name not in table.column_names:
                continue
            crs = crs_of(table.replace_schema_metadata(original_metadata), geometry_column=name)
            if entry_crs_is_unknown(columns.get(name)):
                crs = PARQUET_UNKNOWN_CRS
            # State the default: a reader takes a GeoArrow type without a CRS as unknown.
            crs = stated_crs(crs)
            entry = columns.get(name)
            edges = declared_edges(entry)
            column_models[name] = (crs, edges)
            table = apply_geoarrow_extension_type(
                table, name, crs, edges=edges, preserve_wkb=preserve_wkb
            )

        # As on the file path: prune entries for projected-away columns, recompute stats, compose
        # the block. DuckDB refuses to read a file whose `geo` lacks `geometry_types`.
        if original_metadata:
            original_metadata = backfill_derived_stats(
                original_metadata,
                QuerySource(
                    con, _query_with_native_geometry(con, query, columns, native_output=True)
                ),
            )
            # A stream takes no version option: auto mode, the facade's answer.
            version = resolve_output_geoparquet_version(None, original_metadata=original_metadata)
            original_metadata = compose_carried_geo(
                original_metadata, table.schema, version, custom_metadata=custom_metadata
            )
            table = apply_metadata_to_table(table, original_metadata)

        output_schema = table.schema
        stream_query = _wrap_query_with_wkb_conversion(query, list(native_columns))
        reader = con.sql(stream_query).to_arrow_reader(batch_size=STREAM_BATCH_ROWS)
        try:

            def batches():
                for batch in reader:
                    chunk = pa.Table.from_batches([batch])
                    for name, (crs, edges) in column_models.items():
                        chunk = apply_geoarrow_extension_type(
                            chunk, name, crs, edges=edges, preserve_wkb=preserve_wkb
                        )
                    yield from chunk.cast(output_schema).to_batches()

            write_arrow_stream(pa.RecordBatchReader.from_batches(output_schema, batches()))
        finally:
            reader.close()
        return table


@contextmanager
def _stream_selection(con, query, needs_stats):
    """Freeze rows once when schema statistics need a replayable selection."""
    if not needs_stats:
        yield query
        return
    snapshot = quote_identifier(f"__gpio_stream_{uuid4().hex}")
    # Keep native geometry for the stats owner; only exported batches need WKB.
    con.execute(f"CREATE TEMP TABLE {snapshot} AS {query}").fetchall()
    try:
        yield f"SELECT * FROM {snapshot}"
    finally:
        con.execute(f"DROP TABLE {snapshot}").fetchall()


def _write_file_output(
    con: duckdb.DuckDBPyConnection,
    query: str,
    output_path: str,
    original_metadata: dict | None,
    compression: str,
    compression_level: int | None,
    row_group_size_mb: float | None,
    row_group_rows: int | None,
    verbose: bool,
    profile: str | None,
    custom_metadata: dict | None,
    geoparquet_version: str | None,
    extra_kv_metadata: dict[str, str] | None = None,
    memory_limit: str | None = None,
    *,
    geometry_column: str | None = None,
    input_file: str | None = None,
    invalidate_derived_stats: bool = False,
) -> None:
    """Write output to Parquet file.
    With ``geoparquet_version`` None, the funnel decides it from ``original_metadata``.
    """
    write_parquet_with_metadata(
        con,
        query,
        output_path,
        original_metadata=original_metadata,
        geometry_info={"primary": geometry_column} if geometry_column else None,
        compression=compression,
        compression_level=compression_level,
        row_group_size_mb=row_group_size_mb,
        row_group_rows=row_group_rows,
        custom_metadata=custom_metadata,
        verbose=verbose,
        profile=profile,
        geoparquet_version=geoparquet_version,
        extra_kv_metadata=extra_kv_metadata,
        memory_limit=memory_limit,
        input_file=input_file,
        invalidate_derived_stats=invalidate_derived_stats,
    )


def _build_transform_query(
    transform_query_fn, source, con, input_path, metadata, is_stream, *, input_aware=False
):
    """Call the query builder with ``(source, con)``, plus CRS, edges, metadata if ``input_aware``.
    The CRS is resolved only for an input-aware builder, since an unresolvable one raises.
    """
    if not input_aware:
        return transform_query_fn(source, con)
    input_source = (
        query_schema(con, f"SELECT * FROM {source}").with_metadata(metadata)
        if is_stream
        else input_path
    )
    source_crs = transform_source_crs(crs_of(input_source))
    edges = input_nonplanar_edges(input_path, metadata, is_stream)
    return transform_query_fn(source, con, source_crs, edges, metadata)


def input_nonplanar_edges(input_path: str, metadata: dict | None, is_stream: bool) -> dict:
    """``{column: edges}`` for an ``open_input`` input's non-planar columns.
    Read from the file when there is one, otherwise from the stream's own block.
    """
    return declared_nonplanar_edges(None if is_stream else input_path, metadata)


def execute_transform(
    input_path: str,
    output_path: str | None,
    transform_query_fn: Callable[..., str],
    verbose: bool = False,
    dry_run: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    profile: str | None = None,
    custom_metadata: dict | None = None,
    geoparquet_version: str | None = None,
    extra_kv_metadata: dict[str, str] | None = None,
    memory_limit: str | None = None,
    input_aware: bool = False,
) -> pa.Table | None:
    """Run an input->transform->output pipeline over files or streams.
    Returns a zero-row table after streaming, else None. ``memory_limit`` is for files only.
    """

    # Suppress verbose when streaming to stdout (would corrupt the stream)
    if should_stream_output(output_path):
        verbose = False

    write = WriteOptions.pick(locals())
    with open_input(
        input_path, verbose=verbose, stream_output=should_stream_output(output_path)
    ) as (source, metadata, is_stream, con):
        # Detect the input's CRS once so the query fn can reproject non-CRS84 input. A stream's CRS
        # comes from its schema metadata, not from a file.
        query = _build_transform_query(
            transform_query_fn,
            source,
            con,
            input_path,
            metadata,
            is_stream,
            input_aware=input_aware,
        )

        if dry_run:
            warn("\n=== DRY RUN MODE - SQL that would be executed ===\n")
            progress(query)
            return None

        # Execute and write output
        return write_output(
            con,
            query,
            output_path,
            original_metadata=metadata,
            verbose=verbose,
            custom_metadata=custom_metadata,
            extra_kv_metadata=extra_kv_metadata,
            **write.funnel_kwargs(),
        )
