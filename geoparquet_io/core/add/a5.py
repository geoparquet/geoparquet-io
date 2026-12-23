#!/usr/bin/env python3

from __future__ import annotations

import pyarrow as pa

from geoparquet_io.core.constants import DEFAULT_A5_COLUMN_NAME
from geoparquet_io.core.index_ops import IndexSpec, add_index_column, add_index_table
from geoparquet_io.core.parquet_writer import WriteOptions


def _get_resolution_size(resolution):
    """Get approximate cell size for a given A5 resolution."""
    sizes = {
        0: "42.5M km²",
        1: "10.6M km²",
        2: "2.7M km²",
        3: "666K km²",
        4: "167K km²",
        5: "41.7K km²",
        6: "10.4K km²",
        7: "2,600 km²",
        8: "650 km²",
        9: "163 km²",
        10: "40.7 km²",
        11: "10.2 km²",
        12: "2.5 km²",
        13: "630 m²",
        14: "158 m²",
        15: "39.4 m²",
        16: "9.9 m²",
        17: "2.5 m²",
        18: "616 mm²",
        19: "154 mm²",
        20: "38.5 mm²",
        21: "9.6 mm²",
        22: "2.4 mm²",
        23: "0.6 mm²",
        24: "0.15 mm²",
        25: "38 μm²",
        26: "9.5 μm²",
        27: "2.4 μm²",
        28: "0.6 μm²",
        29: "0.15 μm²",
        30: "37 nm²",
    }
    return sizes.get(resolution, f"resolution {resolution}")


def _cell_expression(lon, lat, resolution):
    return f"""a5_lonlat_to_cell(
        {lon},
        {lat},
        {resolution}
    )"""


SPEC = IndexSpec(
    "a5",
    DEFAULT_A5_COLUMN_NAME,
    0,
    30,
    _cell_expression,
    6,
    4,
    "a5",
    _get_resolution_size,
    resolution_function="a5_get_resolution",
    parent_template="a5_cell_to_parent({cell}, {level})",
    longitude_first=True,
    default_resolution=15,
    label="A5",
    cell_integer=True,
    column_option="--a5-name",
)


def add_a5_table(
    table: pa.Table,
    a5_column_name: str = DEFAULT_A5_COLUMN_NAME,
    resolution: int = SPEC.default_resolution,
    geometry_column: str | None = None,
) -> pa.Table:
    """Add an A5 cell ID column (resolution 0-30) to an Arrow Table."""
    return add_index_table(SPEC, table, a5_column_name, resolution, geometry_column)


def add_a5_column(
    input_parquet: str,
    output_parquet: str | None = None,
    a5_column_name: str = DEFAULT_A5_COLUMN_NAME,
    a5_resolution: int = SPEC.default_resolution,
    dry_run: bool = False,
    verbose: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    profile: str | None = None,
    geoparquet_version: str | None = None,
    overwrite: bool = False,
    memory_limit: str | None = None,
) -> None:
    """Add an A5 cell ID column (UBIGINT, from geometry centroids) to a GeoParquet file.
    "-" reads stdin or writes stdout; an output of None streams when stdout is piped.
    """
    write = WriteOptions.pick(locals())
    return add_index_column(
        SPEC,
        input_parquet,
        output_parquet,
        a5_column_name,
        a5_resolution,
        dry_run,
        verbose,
        write,
        overwrite,
    )
