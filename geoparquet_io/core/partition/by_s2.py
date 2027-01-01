#!/usr/bin/env python3

"""Partition GeoParquet files by S2 cell IDs."""

from __future__ import annotations

from geoparquet_io.core.constants import (
    DEFAULT_S2_COLUMN_NAME,
)
from geoparquet_io.core.index_ops import get_index_spec, partition_index
from geoparquet_io.core.parquet_writer import WriteOptions

SPEC = get_index_spec("s2")


def partition_by_s2(
    input_parquet: str,
    output_folder: str,
    s2_column_name: str = DEFAULT_S2_COLUMN_NAME,
    level: int | None = None,
    hive: bool = False,
    overwrite: bool = False,
    preview: bool = False,
    preview_limit: int = 15,
    verbose: bool = False,
    keep_s2_column: bool | None = None,
    force: bool = False,
    skip_analysis: bool = False,
    filename_prefix: str | None = None,
    profile: str | None = None,
    geoparquet_version: str | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    memory_limit: str | None = None,
    auto: bool = False,
    target_rows: int = 100000,
    max_partitions: int = 10000,
) -> int | None:
    """Partition a GeoParquet file by S2 cells into a directory; ``"-"`` reads stdin.

    ``level`` is required unless ``auto``, which derives it from ``target_rows``.
    """
    write = WriteOptions.pick(locals())
    return partition_index(
        SPEC,
        input_parquet,
        output_folder,
        s2_column_name,
        level,
        hive,
        overwrite,
        preview,
        preview_limit,
        verbose,
        keep_s2_column,
        force,
        skip_analysis,
        filename_prefix,
        write,
        auto,
        target_rows,
        max_partitions,
    )
