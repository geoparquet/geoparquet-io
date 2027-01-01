#!/usr/bin/env python3

from __future__ import annotations

import math

import mercantile
import pyarrow as pa

from geoparquet_io.core.constants import DEFAULT_QUADKEY_COLUMN_NAME, DEFAULT_QUADKEY_RESOLUTION
from geoparquet_io.core.crs_utils import (
    crs_of,
    get_crs_display_name,
    is_geographic,
    is_projected,
)
from geoparquet_io.core.duckdb_utils import register_shared_function
from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.geo_metadata import _non_finite_error
from geoparquet_io.core.index_ops import IndexSpec, add_index_column, add_index_table
from geoparquet_io.core.logging_config import (
    debug,
)
from geoparquet_io.core.parquet_writer import WriteOptions


def _validate_crs(source, geom_col: str, verbose: bool, source_description: str = "data") -> None:
    """Refuse a projected source when no index transform is available."""
    crs_info = crs_of(source, geometry_column=geom_col, quiet=True)
    if is_projected(crs_info):
        crs_name = get_crs_display_name(crs_info)
        raise GeoParquetError(
            f"Quadkeys require geographic coordinates (lat/lon), but this {source_description} "
            f"uses a projected CRS: {crs_name}\n\n"
            f"Reproject to WGS84 first using:\n"
            f"  gpio convert reproject <input> <output> --dst-crs EPSG:4326"
        )

    if verbose and is_geographic(crs_info):
        debug("CRS validated as geographic (lat/lon coordinates)")


def _get_resolution_size(resolution):
    return f"resolution {resolution}"


def _cell_expression(lon, lat, resolution):
    return f"lat_lon_to_quadkey({lat}, {lon}, {resolution})"


#: Past Web Mercator's edge, short of the pole mercantile cannot take.
_POLE_SAFE_LAT = 89.9


def _lat_lon_to_quadkey(lat: float, lon: float, level: int) -> str | None:
    """Convert latitude and longitude to a quadkey string using mercantile.

    mercantile raises at a pole, so latitude is held to 89.9, which keys to the same edge row.
    """
    if lat is None or lon is None:
        return None
    if math.isnan(lat) or math.isnan(lon):
        return None
    if not math.isfinite(lat) or not math.isfinite(lon):
        raise _non_finite_error(None, repr((lon, lat)))
    lat = max(-_POLE_SAFE_LAT, min(_POLE_SAFE_LAT, lat))
    tile = mercantile.tile(lon, lat, level)
    return mercantile.quadkey(tile)


def register_quadkey_udf(con) -> None:
    """Register :func:`_lat_lon_to_quadkey` as ``lat_lon_to_quadkey(lat, lon, level)``.

    Every path that keys a quadkey in SQL must use it, so all share one latitude bound.
    """
    register_shared_function(
        con,
        "lat_lon_to_quadkey",
        _lat_lon_to_quadkey,
        ["DOUBLE", "DOUBLE", "INTEGER"],
        "VARCHAR",
        null_handling="special",
    )


SPEC = IndexSpec(
    "quadkey",
    DEFAULT_QUADKEY_COLUMN_NAME,
    0,
    23,
    _cell_expression,
    1,
    4,
    None,
    _get_resolution_size,
    default_resolution=DEFAULT_QUADKEY_RESOLUTION,
    label="quadkey",
    column_option="--quadkey-column",
    register=register_quadkey_udf,
    bbox_midpoint=True,
    crs_validator=_validate_crs,
    prefix_partition=True,
    coerce_resolution=True,
    display_unit="zoom level",
    multiple_files=True,
    report_count=False,
)


def add_quadkey_table(
    table: pa.Table,
    quadkey_column_name: str = DEFAULT_QUADKEY_COLUMN_NAME,
    resolution: int = SPEC.default_resolution,
    use_centroid: bool = False,
    geometry_column: str | None = None,
) -> pa.Table:
    """Add a quadkey column (zoom 0-23) to an Arrow Table.

    Raises ValueError for a bad resolution and GeoParquetError for a projected CRS.
    """
    return add_index_table(
        SPEC, table, quadkey_column_name, resolution, geometry_column, use_centroid=use_centroid
    )


def add_quadkey_column(
    input_parquet: str,
    output_parquet: str | None = None,
    quadkey_column_name: str = DEFAULT_QUADKEY_COLUMN_NAME,
    resolution: int = SPEC.default_resolution,
    use_centroid: bool = False,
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
    allow_schema_diff: bool = False,
    hive_input: bool | None = None,
) -> None:
    """Add a quadkey column (zoom 0-23) to a GeoParquet file or Arrow IPC stream (``"-"``).

    Keys the bbox midpoint if there is a bbox column, else the centroid; ``use_centroid`` forces it.
    """
    write = WriteOptions.pick(locals())
    return add_index_column(
        SPEC,
        input_parquet,
        output_parquet,
        quadkey_column_name,
        resolution,
        dry_run,
        verbose,
        write,
        overwrite,
        use_centroid=use_centroid,
        allow_schema_diff=allow_schema_diff,
        hive_input=hive_input,
    )
