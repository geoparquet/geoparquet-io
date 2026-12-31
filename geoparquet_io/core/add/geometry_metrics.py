#!/usr/bin/env python3

"""Add geodesic area (m²) and perimeter (m) columns to GeoParquet files.

DuckDB's spheroid functions need lon/lat degrees and return NaN for projected metres.
"""

from __future__ import annotations

import functools
import json

from geoparquet_io.core.common import (
    add_computed_column,
    get_parquet_metadata,
)
from geoparquet_io.core.constants import VECOREL_METRICS_SCHEMA, build_collection_metadata
from geoparquet_io.core.crs_utils import (
    crs_of,
    transform_geom_sql,
)
from geoparquet_io.core.duckdb_utils import describe_query, quote_identifier, uses_aws_profile
from geoparquet_io.core.file_utils import atomic_write, handle_output_overwrite, scratch_file
from geoparquet_io.core.geo_metadata import sanitized_carried_geo
from geoparquet_io.core.geometry_detection import (
    primary_geometry_column,
    require_geometry_column,
)
from geoparquet_io.core.logging_config import success
from geoparquet_io.core.parquet_footer import patch_or_rewrite
from geoparquet_io.core.parquet_writer import WriteOptions
from geoparquet_io.core.partition.reader import require_single_file
from geoparquet_io.core.stream_io import execute_transform
from geoparquet_io.core.streaming import is_stdin, should_stream_output
from geoparquet_io.core.write_funnels import rewrite_footer_kv

AREA_COLUMN = "metrics:area"
PERIMETER_COLUMN = "metrics:perimeter"


def _metric_exprs(geom_sql: str) -> tuple[str, str]:
    """``(area, perimeter)`` SQL over a lon/lat geometry expression."""
    return (
        f"CAST(ST_Area_Spheroid({geom_sql}) AS FLOAT)",
        f"CAST(ST_Perimeter_Spheroid({geom_sql}) AS FLOAT)",
    )


def _build_vecorel_metadata(
    existing_metadata: dict | None = None,
) -> dict[str, str]:
    """Build Vecorel collection metadata with geometry-metrics schema URL."""
    return build_collection_metadata([VECOREL_METRICS_SCHEMA], existing_metadata)


def add_geometry_metrics(
    input_parquet: str,
    output_parquet: str | None = None,
    vecorel: bool = True,
    dry_run: bool = False,
    verbose: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    profile: str | None = None,
    geoparquet_version: str | None = None,
    overwrite: bool = False,
    show_sql: bool = False,
    memory_limit: str | None = None,
) -> None:
    """Add geodesic area (m²) and perimeter (m) columns to a GeoParquet file.

    A non-default CRS is transformed to OGC:CRS84 first; ``crs: null`` warns and reads as lon/lat.
    """
    is_streaming = is_stdin(input_parquet) or should_stream_output(output_parquet)

    write = WriteOptions.pick(locals())
    if is_streaming and not dry_run:
        handle_output_overwrite(output_parquet, overwrite, input_parquet)
        _add_metrics_streaming(
            input_parquet,
            output_parquet,
            vecorel,
            verbose,
            write,
        )
        return

    _add_metrics_file_based(
        input_parquet,
        output_parquet,
        vecorel,
        dry_run,
        verbose,
        write,
        overwrite,
        show_sql,
    )


def _add_metrics_streaming(
    input_path,
    output_path,
    vecorel,
    verbose,
    write: WriteOptions,
) -> None:
    """Handle streaming input/output for geometry metrics."""

    if should_stream_output(output_path):
        verbose = False

    def make_query(source: str, con, source_crs: str | None, edges, metadata) -> str:
        # The owner over the source's typed columns and the carried block: a
        # native geometry column answers whatever its name.
        described = describe_query(con, f"SELECT * FROM {source}")
        geom_col = require_geometry_column(
            primary_geometry_column(described, geo=sanitized_carried_geo(metadata)),
            "the input stream",
        )

        # `source_crs` is the input's CRS as an AUTH:CODE string, read by
        # execute_transform from the file or the stream's geo metadata.
        area, perimeter = _metric_exprs(transform_geom_sql(quote_identifier(geom_col), source_crs))
        return (
            f"SELECT *, {area} AS {quote_identifier(AREA_COLUMN)}, "
            f"{perimeter} AS {quote_identifier(PERIMETER_COLUMN)} "
            f"FROM {source}"
        )

    extra_kv = _build_vecorel_metadata() if vecorel else None

    execute_transform(
        input_path,
        output_path,
        make_query,
        verbose=verbose,
        input_aware=True,
        extra_kv_metadata=extra_kv,
        **write.funnel_kwargs(),
    )

    if not should_stream_output(output_path):
        success(f"Added geometry metrics to: {output_path}")


@uses_aws_profile
def _add_metrics_file_based(
    input_parquet,
    output_parquet,
    vecorel,
    dry_run,
    verbose,
    write: WriteOptions,
    overwrite,
    show_sql,
) -> None:
    """Handle file-based geometry metrics addition — two passes via add_computed_column."""
    # remove=False: the output is staged and replaced only on success.
    handle_output_overwrite(output_parquet, overwrite, input_parquet)
    require_single_file(input_parquet, "add geometry-metrics")

    geom_col = require_geometry_column(
        primary_geometry_column(input_parquet, verbose=verbose), input_parquet
    )

    # RAW path: crs_of escapes its own argument.
    source_crs = crs_of(input_parquet, verbose, geometry_column=geom_col)
    area_expr, perimeter_expr = _metric_exprs(
        transform_geom_sql(quote_identifier(geom_col), source_crs)
    )

    if dry_run:
        from geoparquet_io.core.logging_config import info

        info("Dry run — SQL expressions that would be computed:")
        info(f"  {AREA_COLUMN}: {area_expr}")
        info(f"  {PERIMETER_COLUMN}: {perimeter_expr}")
        return

    # Pass 1 writes area to a scratch copy, pass 2 perimeter into the staged output. The
    # Vecorel steps finish before publishing, so a failure leaves the destination as it was.
    with scratch_file() as temp_file, atomic_write(output_parquet) as staged:
        add_computed_column(
            input_parquet,
            temp_file,
            column_name=AREA_COLUMN,
            sql_expression=area_expr,
            verbose=verbose,
            **write.funnel_kwargs(),
        )
        add_computed_column(
            temp_file,
            staged,
            column_name=PERIMETER_COLUMN,
            sql_expression=perimeter_expr,
            verbose=verbose,
            **write.funnel_kwargs(),
        )

        # These rewrite the file in place, so they must be handed the caller's resolved
        # write settings: their own defaults would undo its codec and level.
        if vecorel:
            from geoparquet_io.core.constants import ensure_vecorel_columns

            _add_vecorel_metadata_to_file(staged, verbose, write)
            ensure_vecorel_columns(
                staged,
                verbose,
                compression=write.compression,
                compression_level=write.compression_level,
            )

    success(f"Added {AREA_COLUMN} and {PERIMETER_COLUMN} to: {output_parquet}")


def _add_vecorel_metadata_to_file(parquet_file: str, verbose: bool, write: WriteOptions) -> None:
    """Add the Vecorel ``collection`` key to the file this command just wrote.

    A footer that cannot be patched is rewritten, so ``write`` must carry the codec and row groups.
    """
    metadata, _ = get_parquet_metadata(parquet_file, verbose=False)
    extra_kv = _build_vecorel_metadata(metadata)

    # Check if vecorel metadata already present (from preservation)
    if metadata:
        existing = metadata.get("collection") or metadata.get(b"collection")
        if existing:
            try:
                parsed = json.loads(existing if isinstance(existing, str) else existing.decode())
                if VECOREL_METRICS_SCHEMA in parsed.get("schemas", {}).get("default", []):
                    return
            except (json.JSONDecodeError, AttributeError):
                pass

    patch_or_rewrite(
        parquet_file,
        extra_kv,
        rewrite=functools.partial(rewrite_footer_kv, write=write),
        verbose=verbose,
    )
