"""Pure functions for GeoParquet transformations.
Most accept and return PyArrow Tables, so they compose with other Arrow-based workflows.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa

from geoparquet_io.api._deprecation import deprecated_alias as _deprecated_alias
from geoparquet_io.core import index_ops
from geoparquet_io.core.add.a5 import add_a5_table
from geoparquet_io.core.add.bbox import add_bbox_table
from geoparquet_io.core.add.bbox_metadata import add_bbox_metadata_table
from geoparquet_io.core.add.h3 import add_h3_table
from geoparquet_io.core.add.kdtree import DEFAULT_KDTREE_TARGET_ROWS, add_kdtree_table
from geoparquet_io.core.add.quadkey import add_quadkey_table
from geoparquet_io.core.add.s2 import add_s2_table
from geoparquet_io.core.add.stac_metadata import DEFAULT_STAC_GEOPARQUET_VERSION
from geoparquet_io.core.add.stac_metadata import add_stac_metadata as _add_stac_metadata_file
from geoparquet_io.core.add.stac_metadata import add_stac_metadata_table as _add_stac_metadata_table
from geoparquet_io.core.arrow_geo_metadata import with_stated_type_crs as _with_stated_type_crs
from geoparquet_io.core.carto import CARTO_REQUEST_TIMEOUT
from geoparquet_io.core.extract import extract_table
from geoparquet_io.core.file_utils import scratch_path as _scratch_path
from geoparquet_io.core.file_utils import unlink_released_file as _unlink_released_file
from geoparquet_io.core.geoarrow_encoding import (
    with_parquet_crs as _with_parquet_crs,
)
from geoparquet_io.core.hilbert_order import hilbert_order_table
from geoparquet_io.core.http_retry import DEFAULT_TIMEOUT
from geoparquet_io.core.iceberg import write_iceberg_table
from geoparquet_io.core.process.aggregate.grid_common import BUCKET_POINT_GEOMETRY
from geoparquet_io.core.reproject import reproject_table
from geoparquet_io.core.sort_by_column import sort_by_column_table
from geoparquet_io.core.sort_quadkey import sort_by_quadkey_table
from geoparquet_io.core.str_order import DEFAULT_STR_TILE_SIZE, str_order_table
from geoparquet_io.core.wfs import DEFAULT_WFS_PAGE_SIZE

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from geoparquet_io.core.preview import BboxFilterPreview


def _path_str(value: str | Path) -> str:
    """Normalize a path argument to the ``str`` the core modules are typed for."""
    return str(value)


def _opt_path_str(value: str | Path | None) -> str | None:
    """``_path_str`` for an optional path argument, passing ``None`` through."""
    return None if value is None else str(value)


def add_bbox(
    table: pa.Table,
    column_name: str = "bbox",
    geometry_column: str | None = None,
) -> pa.Table:
    """
    Add a bounding box struct column to a table.

    Args:
        table: Input PyArrow Table
        column_name: Name for the bbox column (default: 'bbox')
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        New table with bbox column added
    """
    return add_bbox_table(
        table,
        bbox_column_name=column_name,
        geometry_column=geometry_column,
    )


def add_bbox_metadata(
    table: pa.Table,
    bbox_column: str | None = None,
    geometry_column: str | None = None,
) -> pa.Table:
    """Add bbox covering metadata for an existing bbox column, as `gpio add bbox-metadata`.
    It writes the `covering` key only, so a table read from plain Parquet is refused.

    Args:
        table: Input PyArrow Table, carrying GeoParquet `geo` metadata
        bbox_column: Existing bbox column (None: the covering's column, else 'bbox' for the primary)
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        New table whose `geo` metadata carries the covering key

    Raises:
        GeoParquetError: If the table carries no GeoParquet metadata
        ValueError: If the geometry or bbox column is missing, or the declared version predates 1.1
    """
    return add_bbox_metadata_table(
        table,
        bbox_column=bbox_column,
        geometry_column=geometry_column,
    )


def add_stac_metadata(
    parquet_file: str | Path,
    collection: dict | str | Path,
    *,
    version: str = DEFAULT_STAC_GEOPARQUET_VERSION,
    output_file: str | Path | None = None,
    overwrite: bool = False,
) -> None:
    """Write a Collection to a file's `stac-geoparquet` footer key, as `gpio add stac-metadata`.
    Other collections there are kept, and the data pages are copied verbatim if the footer allows.

    Args:
        parquet_file: Path to a local Parquet file, modified in place unless `output_file` is given.
        collection: A STAC Collection dict, or a path to a JSON file with one.
        version: stac-geoparquet spec version, "1.0.0" (holds just one Collection) or "1.1.0"
        output_file: Where to write the result instead of over the input
        overwrite: Replace `output_file` if it already exists

    Raises:
        GeoParquetError: On a remote path, an existing output, or a bad version or Collection
    """
    _add_stac_metadata_file(
        str(parquet_file),
        collection,
        version=version,
        output_file=str(output_file) if output_file is not None else None,
        overwrite=overwrite,
    )


def add_stac_metadata_table(
    table: pa.Table,
    collection: dict | str | Path,
    *,
    version: str = DEFAULT_STAC_GEOPARQUET_VERSION,
) -> pa.Table:
    """Set the `stac-geoparquet` key on an in-memory table's schema metadata.
    Every other metadata key is kept, and so are other collections already under this one.

    Args:
        table: Input PyArrow Table
        collection: A STAC Collection dict, or a path to a JSON file with one
        version: stac-geoparquet spec version, "1.0.0" or "1.1.0"

    Returns:
        New table carrying the key. The columns are untouched.

    Raises:
        GeoParquetError: If the version or the Collection is refused
    """
    return _add_stac_metadata_table(table, collection, version=version)


def add_quadkey(
    table: pa.Table,
    column_name: str = "quadkey",
    resolution: int = index_ops.get_index_spec("quadkey").default_resolution,
    use_centroid: bool = False,
    geometry_column: str | None = None,
) -> pa.Table:
    """
    Add a quadkey column based on geometry location.

    Args:
        table: Input PyArrow Table
        column_name: Name for the quadkey column (default: 'quadkey')
        resolution: Quadkey zoom level 0-23 (default: 13)
        use_centroid: Force centroid even if bbox exists
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        New table with quadkey column added
    """
    return add_quadkey_table(
        table,
        quadkey_column_name=column_name,
        resolution=resolution,
        use_centroid=use_centroid,
        geometry_column=geometry_column,
    )


def add_geometry_metrics(
    table: pa.Table,
    vecorel: bool = True,
) -> pa.Table:
    """Add geodesic area (m²) and perimeter (m) columns, computed on the WGS84 spheroid.
    The columns are named metrics:area and metrics:perimeter.

    Args:
        table: Input PyArrow Table
        vecorel: Add Vecorel schema metadata (default: True)

    Returns:
        New table with geometry metrics added
    """
    from geoparquet_io.core.add.geometry_metrics import (
        add_geometry_metrics as _add_geometry_metrics,
    )

    return _file_round_trip(table, _add_geometry_metrics, vecorel=vecorel)


def add_admin_divisions(
    table: pa.Table,
    *,
    dataset: str = "gaul",
    levels: list[str] | None = None,
    vecorel: bool = False,
    prefix: str | None = None,
) -> pa.Table:
    """Add administrative division columns via spatial join.

    Args:
        table: Input PyArrow Table
        dataset: Boundaries dataset ("gaul", "overture"); the default matches the CLI.
        levels: Admin levels to add (e.g., ["country", "region"]). None adds every level it has.
        vecorel: Output Vecorel-compliant columns (default: False)
        prefix: Column name prefix. None uses the dataset's name; "admin" gives ``admin:country``.

    Returns:
        New table with admin division columns added
    """
    from geoparquet_io.core.add.admin_divisions import add_admin_divisions_multi
    from geoparquet_io.core.admin_datasets import default_admin_levels

    if vecorel:
        dataset = "overture"
        levels = ["country", "region"]

    return _file_round_trip(
        table,
        add_admin_divisions_multi,
        dataset_name=dataset,
        levels=levels or default_admin_levels(dataset),
        vecorel=vecorel,
        prefix=prefix,
        verbose=False,
    )


def sort_hilbert(
    table: pa.Table,
    geometry_column: str | None = None,
) -> pa.Table:
    """
    Reorder table rows using Hilbert curve ordering.

    Args:
        table: Input PyArrow Table
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        New table with rows reordered by Hilbert curve
    """
    return hilbert_order_table(
        table,
        geometry_column=geometry_column,
    )


def sort_str(
    table: pa.Table,
    geometry_column: str | None = None,
    tile_size: int = DEFAULT_STR_TILE_SIZE,
) -> pa.Table:
    """Reorder table rows using Sort-Tile-Recursive packing.

    Args:
        table: Input PyArrow Table
        geometry_column: Geometry column name (auto-detected if None)
        tile_size: Roughly the rows per row group you intend; it only sets the number of X strips.

    Returns:
        New table with rows reordered into spatially compact tiles
    """
    return str_order_table(
        table,
        geometry_column=geometry_column,
        tile_size=tile_size,
    )


def extract(
    table: pa.Table,
    columns: list[str] | None = None,
    exclude_columns: list[str] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    where: str | None = None,
    limit: int | None = None,
    geometry_column: str | None = None,
    repair_geometry: bool = True,
) -> pa.Table:
    """Extract columns and rows with optional filtering.

    Args:
        table: Input PyArrow Table
        columns: Columns to include (None = all)
        exclude_columns: Columns to exclude
        bbox: Bounding box filter (xmin, ymin, xmax, ymax)
        where: SQL WHERE clause
        limit: Maximum rows to return
        geometry_column: Geometry column name (auto-detected if None)
        repair_geometry: Repair invalid geometry with ST_MakeValid (default: True)

    Returns:
        Filtered table. Excluding every geometry column also drops its ``geo`` metadata.

    Raises:
        InvalidParameterError: On an unknown column, one in both lists, or ``bbox`` without geometry
    """
    return extract_table(
        table,
        columns=columns,
        exclude_columns=exclude_columns,
        bbox=bbox,
        where=where,
        limit=limit,
        geometry_column=geometry_column,
        repair_geometry=repair_geometry,
    )


def add_h3(
    table: pa.Table,
    column_name: str = "h3_cell",
    resolution: int = index_ops.get_index_spec("h3").default_resolution,
    geometry_column: str | None = None,
) -> pa.Table:
    """
    Add an H3 cell column based on geometry location.

    Args:
        table: Input PyArrow Table
        column_name: Name for the H3 column (default: 'h3_cell')
        resolution: H3 resolution level 0-15 (default: 9)
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        New table with H3 column added
    """
    return add_h3_table(
        table,
        h3_column_name=column_name,
        resolution=resolution,
        geometry_column=geometry_column,
    )


def add_a5(
    table: pa.Table,
    column_name: str = "a5_cell",
    resolution: int = index_ops.get_index_spec("a5").default_resolution,
    geometry_column: str | None = None,
) -> pa.Table:
    """
    Add an A5 cell column based on geometry location.

    Args:
        table: Input PyArrow Table
        column_name: Name for the A5 column (default: 'a5_cell')
        resolution: A5 resolution level 0-30 (default: 15)
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        New table with A5 column added
    """
    return add_a5_table(
        table,
        a5_column_name=column_name,
        resolution=resolution,
        geometry_column=geometry_column,
    )


def aggregate_a5(
    table,
    resolution: int,
    metric: str | None = None,
    breakdown: str | None = None,
    breakdown_limit: int = 20,
    out_geometry: str = "polygon",
    geometry_column: str | None = None,
    where: str | None = None,
    metric_nodata: str | None = None,
    bucket_point: str = BUCKET_POINT_GEOMETRY,
    bbox_column: str | None = None,
    breakdown_metric: str | None = None,
    memory_limit: str | None = None,
) -> pa.Table:
    """Aggregate an Arrow table into A5 grid cells with per-cell statistics.

    Args:
        table: Input PyArrow Table with geometry column
        resolution: A5 resolution level 0-30
        metric: "func:column" such as "sum:area", or "pct_cell:<column>" for percent of cell covered
        breakdown: Column name to pivot into per-category count columns
        breakdown_limit: Max number of breakdown categories (default: 20)
        out_geometry: Output geometry type: "polygon", "centroid", "both", or "none"
        geometry_column: Geometry column name (auto-detected if None)
        where: DuckDB WHERE clause filtering input rows before aggregation
        metric_nodata: NoData value(s) read as NULL in metric columns, e.g. "-999" or "-999,-9999"
        bucket_point: Keying point: "geometry" (centroid, default), "bbox" (center), or a column
        bbox_column: Bbox covering column for bucket_point="bbox" (auto-detected when omitted)
        breakdown_metric: What a breakdown column holds: 'count' (default) or 'sum|min|max:col'
        memory_limit: DuckDB memory limit, e.g. "8GB" (default: half the process's memory ceiling)

    Returns:
        New PyArrow Table with one row per A5 cell
    """
    from geoparquet_io.core.process.aggregate.by_a5 import aggregate_a5_table
    from geoparquet_io.core.process.aggregate.options import AggregateOptions

    return aggregate_a5_table(
        table,
        resolution=resolution,
        options=AggregateOptions.pick(locals()),
        geometry_column=geometry_column,
    )


def aggregate_h3(
    table,
    resolution: int,
    metric: str | None = None,
    breakdown: str | None = None,
    breakdown_limit: int = 20,
    out_geometry: str = "polygon",
    geometry_column: str | None = None,
    where: str | None = None,
    metric_nodata: str | None = None,
    bucket_point: str = BUCKET_POINT_GEOMETRY,
    bbox_column: str | None = None,
    breakdown_metric: str | None = None,
    memory_limit: str | None = None,
) -> pa.Table:
    """Aggregate an Arrow table into H3 grid cells with per-cell statistics.

    Args:
        table: Input PyArrow Table with geometry column
        resolution: H3 resolution level 0-15
        metric: "func:column" such as "sum:area", or "pct_cell:<column>" for percent of cell covered
        breakdown: Column name to pivot into per-category count columns
        breakdown_limit: Max number of breakdown categories (default: 20)
        out_geometry: Output geometry type: "polygon", "centroid", "both", or "none"
        geometry_column: Geometry column name (auto-detected if None)
        where: DuckDB WHERE clause filtering input rows before aggregation
        metric_nodata: NoData value(s) read as NULL in metric columns, e.g. "-999" or "-999,-9999"
        bucket_point: Keying point: "geometry" (centroid, default), "bbox" (center), or a column
        bbox_column: Bbox covering column for bucket_point="bbox" (auto-detected when omitted)
        breakdown_metric: What a breakdown column holds: 'count' (default) or 'sum|min|max:col'
        memory_limit: DuckDB memory limit, e.g. "8GB" (default: half the process's memory ceiling)

    Returns:
        New PyArrow Table with one row per H3 cell
    """
    from geoparquet_io.core.process.aggregate.by_h3 import aggregate_h3_table
    from geoparquet_io.core.process.aggregate.options import AggregateOptions

    return aggregate_h3_table(
        table,
        resolution=resolution,
        options=AggregateOptions.pick(locals()),
        geometry_column=geometry_column,
    )


def aggregate_admin(
    table: pa.Table,
    level: str = "country",
    metric: str | None = None,
    breakdown: str | None = None,
    breakdown_limit: int = 20,
    out_geometry: str = "polygon",
    where: str | None = None,
    metric_nodata: str | None = None,
    bucket_point: str = BUCKET_POINT_GEOMETRY,
    bbox_column: str | None = None,
    breakdown_metric: str | None = None,
    memory_limit: str | None = None,
) -> pa.Table:
    """Aggregate an Arrow table into administrative regions with per-region statistics.

    Args:
        table: Input PyArrow Table with geometry column
        level: Admin level to aggregate by ("country", "region", "subregion")
        metric: Aggregation metric, e.g. "sum:area" or "avg:value" (``pct_cell`` is grids only)
        breakdown: Column name to pivot into per-category count columns
        breakdown_limit: Max number of breakdown categories (default: 20)
        out_geometry: Output geometry type: "polygon", "centroid", "both", or "none"
        where: DuckDB WHERE clause filtering input rows before aggregation
        metric_nodata: NoData value(s) read as NULL in metric columns, e.g. "-999" or "-999,-9999"
        bucket_point: Join point: "geometry" (centroid, default), "bbox" (center), or a point column
        bbox_column: Bbox covering column for bucket_point="bbox" (auto-detected when omitted)
        breakdown_metric: What a breakdown column holds: 'count' (default) or 'sum|min|max:col'
        memory_limit: DuckDB memory limit, e.g. "8GB" (default: half the process's memory ceiling)

    Returns:
        New PyArrow Table with one row per admin region
    """
    from geoparquet_io.core.process.aggregate.by_admin import aggregate_by_admin

    return _file_round_trip(
        table,
        aggregate_by_admin,
        level=level,
        metric=metric,
        breakdown=breakdown,
        breakdown_limit=breakdown_limit,
        out_geometry=out_geometry,
        where=where,
        metric_nodata=metric_nodata,
        bucket_point=bucket_point,
        bbox_column=bbox_column,
        breakdown_metric=breakdown_metric,
        memory_limit=memory_limit,
    )


def create_overview_file(
    input_parquet: str | Path,
    overview_out: str | Path,
    *,
    levels: str | list[int | str] | None = None,
    cell_detail: float | None = None,
    explicit_gsd: str | list[float] | None = None,
    max_tile_kb: int = 500,
    bytes_per_cell: float | None = None,
    cell_column: str | None = None,
    scheme: str | None = None,
    output_dir: str | Path | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    geoparquet_version: str | None = None,
    force: bool = False,
    verbose: bool = False,
    show_sql: bool = False,
    memory_limit: str | None = None,
) -> str:
    """Assemble an aggregate's levels into one overview GeoParquet, tagged by a ``level`` column.
    ``tylertoo export-pmtiles`` tiles it in one pass; the per-level sibling files are written too.

    Args:
        input_parquet: Path to a `gpio process aggregate` output.
        overview_out: Path for the assembled overview GeoParquet.
        levels: Coarser levels to build (comma string or list). Default: fit ``max_tile_kb``.
        cell_detail: Cell width in GSD units (default 4). Larger serves each level at a finer zoom.
        explicit_gsd: Decreasing GSDs in metres, one per level plus base. Overrides ``cell_detail``.
        max_tile_kb: Tile-size budget (KB) driving auto level selection.
        bytes_per_cell: Override the estimated compressed bytes per cell.
        cell_column: Cell id column when auto-detection fails.
        scheme: Bucketing scheme (a5/h3/admin) when inference is ambiguous.
        output_dir: Directory for the per-level sibling files (default: beside the input).
        compression: Parquet compression codec (default ZSTD).
        compression_level: Optional compression level. Unset ZSTD uses 9.
        geoparquet_version: GeoParquet spec version to write.
        force: Overwrite an existing ``overview_out`` or sibling file.
        memory_limit: DuckDB memory limit, e.g. "8GB" (default: half the process's memory ceiling).
        verbose: Enable verbose debug logging.
        show_sql: Log the rollup SQL.

    Returns:
        The path written.
    """
    input_parquet = _path_str(input_parquet)
    overview_out = _path_str(overview_out)
    output_dir = _opt_path_str(output_dir)

    from geoparquet_io.core.process.overview.run import (
        create_overview_file as _create_overview_file,
    )

    return _create_overview_file(
        input_parquet,
        overview_out,
        levels=levels,
        cell_detail=cell_detail,
        explicit_gsd=explicit_gsd,
        max_tile_kb=max_tile_kb,
        bytes_per_cell=bytes_per_cell,
        cell_column=cell_column,
        scheme=scheme,
        output_dir=output_dir,
        compression=compression,
        compression_level=compression_level,
        geoparquet_version=geoparquet_version,
        force=force,
        verbose=verbose,
        show_sql=show_sql,
        memory_limit=memory_limit,
    )


def create_overviews(
    input_parquet: str | Path,
    *,
    levels: str | list[int | str] | None = None,
    max_tile_kb: int = 500,
    bytes_per_cell: float | None = None,
    cell_column: str | None = None,
    scheme: str | None = None,
    output_dir: str | Path | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    geoparquet_version: str | None = None,
    force: bool = False,
    verbose: bool = False,
    show_sql: bool = False,
    memory_limit: str | None = None,
) -> list[tuple[int | str, str]]:
    """Build coarser overview levels from an aggregate GeoParquet file, one sibling file per level.
    Counts, sums, mins and maxes roll up exactly; averages do only if the metric had no NULLs.

    Args:
        input_parquet: Path to a `gpio process aggregate` output
        levels: Explicit levels (comma string or list; admin: "country"). Default: fit max_tile_kb
        max_tile_kb: Tile-size budget in KB for auto level selection (default: 500)
        bytes_per_cell: Override the estimated compressed bytes per cell
        cell_column: Cell id column when auto-detection fails
        scheme: Bucketing scheme (a5/h3/admin) when ambiguous, e.g. H3 ids stored as integers
        output_dir: Directory for overview files (default: beside the input)
        compression: Parquet compression codec (default: ZSTD)
        compression_level: Optional compression level. Unset ZSTD uses 9
        geoparquet_version: GeoParquet version to write
        force: Overwrite existing overview output files
        verbose: Enable verbose output
        show_sql: Log the rollup SQL
        memory_limit: DuckDB memory limit, e.g. "8GB" (default: half the process's memory ceiling)

    Returns:
        List of (level, output_path) tuples, coarse to fine
    """
    input_parquet = _path_str(input_parquet)
    output_dir = _opt_path_str(output_dir)

    from geoparquet_io.core.process.overview import create_overviews as _create_overviews

    return _create_overviews(
        input_parquet,
        levels=levels,
        max_tile_kb=max_tile_kb,
        bytes_per_cell=bytes_per_cell,
        cell_column=cell_column,
        scheme=scheme,
        output_dir=output_dir,
        compression=compression,
        compression_level=compression_level,
        geoparquet_version=geoparquet_version,
        force=force,
        verbose=verbose,
        show_sql=show_sql,
        memory_limit=memory_limit,
    )


def add_kdtree(
    table: pa.Table,
    column_name: str = "kdtree_cell",
    iterations: int | None = None,
    sample_size: int = 100000,
    geometry_column: str | None = None,
    *,
    auto: bool = False,
    target_rows: int = DEFAULT_KDTREE_TARGET_ROWS,
) -> pa.Table:
    """Add a KD-tree cell column based on geometry location, as `gpio add kdtree`.
    Pass ``iterations``, or ``auto=True`` to size the tree from the row count.

    Args:
        table: Input PyArrow Table
        column_name: Name for the KD-tree column (default: 'kdtree_cell')
        iterations: Recursive splits 1-20, giving ``2 ** iterations`` cells
        sample_size: Number of points to sample for boundaries (default: 100000)
        geometry_column: Geometry column name (auto-detected if None)
        auto: Size the tree from the row count (default: False); excludes ``iterations``
        target_rows: Target rows per cell when ``auto=True`` (default: 120000)

    Returns:
        New table with KD-tree column added

    Raises:
        InvalidParameterError: If both ``iterations`` and ``auto`` were given, or neither was
    """
    return add_kdtree_table(
        table,
        kdtree_column_name=column_name,
        iterations=iterations,
        sample_size=sample_size,
        geometry_column=geometry_column,
        auto_target_rows=("rows", target_rows) if auto else None,
    )


def add_s2(
    table: pa.Table,
    column_name: str = "s2_cell",
    level: int = index_ops.get_index_spec("s2").default_resolution,
    geometry_column: str | None = None,
) -> pa.Table:
    """Add an S2 cell column based on geometry location.
    Cells are computed from geometry centroids and stored as hex tokens.

    Args:
        table: Input PyArrow Table
        column_name: Name for the S2 column (default: 's2_cell')
        level: S2 level 0-30 (default: 13, ~1.2 km² cells)
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        New table with S2 column added
    """
    return add_s2_table(
        table,
        s2_column_name=column_name,
        level=level,
        geometry_column=geometry_column,
    )


def sort_column(
    table: pa.Table,
    column: str | list[str],
    descending: bool = False,
) -> pa.Table:
    """
    Sort table rows by the specified column(s).

    Args:
        table: Input PyArrow Table
        column: Column name or list of column names to sort by
        descending: Sort in descending order (default: False)

    Returns:
        New table with rows sorted by the column(s)
    """
    return sort_by_column_table(
        table,
        columns=column,
        descending=descending,
    )


def sort_quadkey(
    table: pa.Table,
    column_name: str = "quadkey",
    resolution: int = index_ops.get_index_spec("quadkey").default_resolution,
    use_centroid: bool = False,
    remove_column: bool = False,
) -> pa.Table:
    """
    Sort table rows by quadkey column.

    If the quadkey column doesn't exist, it will be auto-added.

    Args:
        table: Input PyArrow Table
        column_name: Name of the quadkey column (default: 'quadkey')
        resolution: Quadkey resolution for auto-adding (0-23, default: 13)
        use_centroid: Use geometry centroid when auto-adding
        remove_column: Remove the quadkey column after sorting

    Returns:
        New table with rows sorted by quadkey
    """
    return sort_by_quadkey_table(
        table,
        quadkey_column_name=column_name,
        resolution=resolution,
        use_centroid=use_centroid,
        remove_quadkey_column=remove_column,
    )


def reproject(
    table: pa.Table,
    target_crs: str = "EPSG:4326",
    source_crs: str | None = None,
    geometry_column: str | None = None,
    assume_crs84: bool = False,
) -> pa.Table:
    """Reproject geometry to a different coordinate reference system.

    Args:
        table: Input PyArrow Table
        target_crs: Target CRS (default: EPSG:4326)
        source_crs: Source CRS. If None, detected from metadata.
        geometry_column: Geometry column name (auto-detected if None)
        assume_crs84: Treat an unknown/null input CRS as OGC:CRS84 (no coordinate change).

    Returns:
        New table with reprojected geometry
    """
    return reproject_table(
        table,
        target_crs=target_crs,
        source_crs=source_crs,
        geometry_column=geometry_column,
        assume_crs84=assume_crs84,
    )


# Partitioning writes a directory, so these take a table plus an output directory and return the
# same stats dict as the `Table` methods.


def _partition(
    table: pa.Table,
    output_dir: str | Path,
    method: str,
    geometry_column: str | None,
    **kwargs,
) -> dict:
    """Delegate to the matching ``Table.partition_by_*`` method.
    `Table` is imported inside: a module-level import would be circular.
    """
    from geoparquet_io.api.table import Table

    wrapper = Table(table, geometry_column=geometry_column)
    stats: dict = getattr(wrapper, method)(output_dir, **kwargs)
    return stats


def partition_by_h3(
    table: pa.Table,
    output_dir: str | Path,
    *,
    resolution: int | None = None,
    auto: bool = False,
    target_rows: int = 100000,
    max_partitions: int = 10000,
    compression: str | None = None,
    hive: bool = False,
    keep_h3_column: bool | None = None,
    overwrite: bool = False,
    geometry_column: str | None = None,
) -> dict:
    """Partition a table into a directory of files split by H3 cell, as `gpio partition h3`.
    Pass a ``resolution``, or ``auto=True`` to size one from the data.

    Args:
        table: Input PyArrow Table with a geometry column
        output_dir: Output directory path
        resolution: H3 resolution level 0-15. Required unless ``auto=True``
        auto: Calculate the resolution from the data (default: False); excludes ``resolution``
        target_rows: Target rows per partition when ``auto=True`` (default: 100000)
        max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
        compression: Compression codec (default: ZSTD)
        hive: Use Hive-style ``h3_cell=value/`` directories (default: False)
        keep_h3_column: Keep the generated ``h3_cell`` column. None (default) follows ``hive``
        overwrite: Overwrite an existing output directory
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
    """
    return _partition(
        table,
        output_dir,
        "partition_by_h3",
        geometry_column,
        resolution=resolution,
        auto=auto,
        target_rows=target_rows,
        max_partitions=max_partitions,
        compression=compression,
        hive=hive,
        keep_h3_column=keep_h3_column,
        overwrite=overwrite,
    )


def partition_by_a5(
    table: pa.Table,
    output_dir: str | Path,
    *,
    resolution: int | None = None,
    auto: bool = False,
    target_rows: int = 100000,
    max_partitions: int = 10000,
    compression: str | None = None,
    hive: bool = False,
    keep_a5_column: bool | None = None,
    overwrite: bool = False,
    geometry_column: str | None = None,
) -> dict:
    """Partition a table into a directory of files split by A5 cell, as `gpio partition a5`.
    Pass a ``resolution``, or ``auto=True`` to size one from the data.

    Args:
        table: Input PyArrow Table with a geometry column
        output_dir: Output directory path
        resolution: A5 resolution level 0-30. Required unless ``auto=True``
        auto: Calculate the resolution from the data (default: False); excludes ``resolution``
        target_rows: Target rows per partition when ``auto=True`` (default: 100000)
        max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
        compression: Compression codec (default: ZSTD)
        hive: Use Hive-style ``a5_cell=value/`` directories (default: False)
        keep_a5_column: Keep the generated ``a5_cell`` column. None (default) follows ``hive``
        overwrite: Overwrite an existing output directory
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
    """
    return _partition(
        table,
        output_dir,
        "partition_by_a5",
        geometry_column,
        resolution=resolution,
        auto=auto,
        target_rows=target_rows,
        max_partitions=max_partitions,
        compression=compression,
        hive=hive,
        keep_a5_column=keep_a5_column,
        overwrite=overwrite,
    )


def partition_by_s2(
    table: pa.Table,
    output_dir: str | Path,
    *,
    level: int | None = None,
    auto: bool = False,
    target_rows: int = 100000,
    max_partitions: int = 10000,
    compression: str | None = None,
    hive: bool = False,
    keep_s2_column: bool | None = None,
    overwrite: bool = False,
    geometry_column: str | None = None,
) -> dict:
    """Partition a table into a directory of files split by S2 cell, as `gpio partition s2`.
    Pass a ``level``, or ``auto=True`` to size one from the data.

    Args:
        table: Input PyArrow Table with a geometry column
        output_dir: Output directory path
        level: S2 level 0-30 (13 is ~1.2 km² cells). Required unless ``auto=True``
        auto: Calculate the level from the data (default: False); excludes ``level``
        target_rows: Target rows per partition when ``auto=True`` (default: 100000)
        max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
        compression: Compression codec (default: ZSTD)
        hive: Use Hive-style ``s2_cell=value/`` directories (default: False)
        keep_s2_column: Keep the generated ``s2_cell`` column. None (default) follows ``hive``
        overwrite: Overwrite an existing output directory
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
    """
    return _partition(
        table,
        output_dir,
        "partition_by_s2",
        geometry_column,
        level=level,
        auto=auto,
        target_rows=target_rows,
        max_partitions=max_partitions,
        compression=compression,
        hive=hive,
        keep_s2_column=keep_s2_column,
        overwrite=overwrite,
    )


def partition_by_quadkey(
    table: pa.Table,
    output_dir: str | Path,
    *,
    resolution: int | None = None,
    partition_resolution: int | None = None,
    auto: bool = False,
    target_rows: int = 100000,
    max_partitions: int = 10000,
    compression: str | None = None,
    hive: bool = False,
    keep_quadkey_column: bool | None = None,
    overwrite: bool = False,
    geometry_column: str | None = None,
) -> dict:
    """Partition a table into a directory of files split by quadkey, as `gpio partition quadkey`.
    Pass both ``resolution`` and ``partition_resolution``, or ``auto=True`` to size them.

    Args:
        table: Input PyArrow Table with a geometry column
        output_dir: Output directory path
        resolution: Quadkey resolution for sorting (0-23). Required unless ``auto=True``
        partition_resolution: Resolution for partition boundaries (0-23), also required without auto
        auto: Calculate both resolutions from the data (default: False); excludes the two above
        target_rows: Target rows per partition when ``auto=True`` (default: 100000)
        max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
        compression: Compression codec (default: ZSTD)
        hive: Use Hive-style ``quadkey=value/`` directories (default: False)
        keep_quadkey_column: Keep the generated ``quadkey`` column. None (default) follows ``hive``
        overwrite: Overwrite an existing output directory
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
    """
    return _partition(
        table,
        output_dir,
        "partition_by_quadkey",
        geometry_column,
        resolution=resolution,
        partition_resolution=partition_resolution,
        auto=auto,
        target_rows=target_rows,
        max_partitions=max_partitions,
        compression=compression,
        hive=hive,
        keep_quadkey_column=keep_quadkey_column,
        overwrite=overwrite,
    )


def partition_by_kdtree(
    table: pa.Table,
    output_dir: str | Path,
    *,
    iterations: int | None = None,
    auto: bool = False,
    target_rows: int = DEFAULT_KDTREE_TARGET_ROWS,
    hive: bool = False,
    keep_kdtree_column: bool | None = None,
    overwrite: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    geometry_column: str | None = None,
) -> dict:
    """Partition a table into ``2 ** iterations`` balanced files, as `gpio partition kdtree`.
    Pass ``iterations`` or ``auto=True``, unless the table already has a ``kdtree_cell`` column.

    Args:
        table: Input PyArrow Table with a geometry column
        output_dir: Output directory path
        iterations: Number of KD-tree splits. Required unless ``auto=True``
        auto: Size the tree from the row count (default: False); excludes ``iterations``
        target_rows: Target rows per partition when ``auto=True`` (default: 120000)
        hive: Use Hive-style ``kdtree_cell=value/`` directories (default: False)
        keep_kdtree_column: Keep the ``kdtree_cell`` column. None (default) follows ``hive``
        overwrite: Overwrite an existing output directory
        compression: Compression codec (default: ZSTD)
        compression_level: Compression level. None lets the codec pick its own
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files

    Raises:
        InvalidParameterError: If ``iterations`` and ``auto`` are both given, or missing if needed
    """
    return _partition(
        table,
        output_dir,
        "partition_by_kdtree",
        geometry_column,
        iterations=iterations,
        auto=auto,
        target_rows=target_rows,
        hive=hive,
        keep_kdtree_column=keep_kdtree_column,
        overwrite=overwrite,
        compression=compression,
        compression_level=compression_level,
    )


def partition_by_string(
    table: pa.Table,
    output_dir: str | Path,
    column: str,
    *,
    chars: int | None = None,
    hive: bool = False,
    overwrite: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    geometry_column: str | None = None,
) -> dict:
    """Partition a table into files split by a string column, as `gpio partition string`.

    Args:
        table: Input PyArrow Table
        output_dir: Output directory path
        column: Column name to partition by
        chars: Use the first N characters as the partition key (None: the whole value)
        hive: Use Hive-style ``column=value/`` directories (default: False)
        overwrite: Overwrite an existing output directory
        compression: Compression codec (default: ZSTD)
        compression_level: Compression level. None lets the codec pick its own
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
    """
    return _partition(
        table,
        output_dir,
        "partition_by_string",
        geometry_column,
        column=column,
        chars=chars,
        hive=hive,
        overwrite=overwrite,
        compression=compression,
        compression_level=compression_level,
    )


def partition_by_admin(
    table: pa.Table,
    output_dir: str | Path,
    *,
    dataset: str = "gaul",
    levels: list[str] | None = None,
    hive: bool = False,
    overwrite: bool = False,
    vecorel: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    geometry_column: str | None = None,
) -> dict:
    """Partition a table into a directory of files split by administrative boundaries.
    Mirrors `gpio partition admin`; it downloads the boundaries dataset on first use.

    Args:
        table: Input PyArrow Table with a geometry column
        output_dir: Output directory path
        dataset: Boundaries dataset ("gaul", "overture", or a custom URL)
        levels: Admin levels, e.g. ["country", "department"] for GAUL. Defaults to ["country"]
        hive: Use Hive-style ``level=value/`` directories (default: False)
        overwrite: Overwrite an existing output directory
        vecorel: Emit Vecorel columns; forces Overture with country,region levels (default: False)
        compression: Compression codec (default: ZSTD)
        compression_level: Compression level. None lets the codec pick its own
        geometry_column: Geometry column name (auto-detected if None)

    Returns:
        ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
    """
    return _partition(
        table,
        output_dir,
        "partition_by_admin",
        geometry_column,
        dataset=dataset,
        levels=levels,
        hive=hive,
        overwrite=overwrite,
        vecorel=vecorel,
        compression=compression,
        compression_level=compression_level,
    )


# Sub-partitioning a directory: each file over the threshold is split into a sibling
# `<file>_<index>/`. One function per index, named after its `gpio partition` command.


def _parse_min_size(min_size: str | int) -> int:
    """Bytes from either the CLI's '100MB' spelling or a plain byte count."""
    from geoparquet_io.core.exceptions import InvalidParameterError
    from geoparquet_io.core.sizing import parse_size_string

    if isinstance(min_size, bool) or not isinstance(min_size, (str, int)):
        raise InvalidParameterError(
            "min_size", f"expected a size string or byte count, got {min_size!r}"
        )
    if isinstance(min_size, int):
        if min_size < 0:
            raise InvalidParameterError("min_size", f"byte count cannot be negative: {min_size}")
        return min_size
    try:
        parsed = parse_size_string(min_size)
    except ValueError as exc:
        raise InvalidParameterError("min_size", str(exc)) from None
    if parsed is None:
        # parse_size_string answers None for a blank string; refuse it here, before it reaches the
        # size comparison in core.
        raise InvalidParameterError(
            "min_size", f"expected a size string or byte count, got {min_size!r}"
        )
    return parsed


def _sub_partition(
    directory: str | Path,
    partition_type: str,
    *,
    min_size: str | int,
    resolution: int | None = None,
    level: int | None = None,
    partition_resolution: int | None = None,
    use_centroid: bool = False,
    auto: bool = False,
    target_rows: int = 100000,
    max_partitions: int = 10000,
    in_place: bool = False,
    preview: bool = False,
    hive: bool = False,
    overwrite: bool = False,
    force: bool = False,
    skip_analysis: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    verbose: bool = False,
    column_name: str | None = None,
    output_dir: str | Path | None = None,
) -> dict:
    """Shared body of the four `sub_partition_by_*` functions: validate, run, raise on failures."""
    # `Path` is a TYPE_CHECKING-only import in this module, so the runtime one is
    # aliased rather than shadowing the annotation name.
    from pathlib import Path as _Path

    from geoparquet_io.core import sub_partition as core_sub_partition
    from geoparquet_io.core.exceptions import InvalidParameterError, PartitionError
    from geoparquet_io.core.parquet_writer import WriteOptions

    if not _Path(directory).is_dir():
        raise InvalidParameterError(
            "directory",
            f"not a directory: {directory}. Sub-partitioning walks a directory of "
            f"parquet files; use ops.partition_by_{partition_type}() to partition "
            "a single table.",
        )

    offending = core_sub_partition.offending_single_file_only_options(
        partition_type,
        column_name,
        None if output_dir is None else str(output_dir),
        column_label="column_name",
        output_label="output_dir",
    )
    if offending:
        raise InvalidParameterError(
            offending[0],
            core_sub_partition.single_file_only_option_message(partition_type, offending),
        )

    min_size_bytes = _parse_min_size(min_size)

    if preview:
        # The CLI's --preview branch plans and stops before any resolution is
        # needed, so a preview without resolution/auto must succeed here too.
        return {
            "preview": True,
            "candidates": core_sub_partition.plan_sub_partition(
                str(directory), partition_type, min_size_bytes
            ),
            "processed": 0,
            "skipped": 0,
            "errors": [],
        }

    from geoparquet_io.core.index_ops import get_index_spec, validate_partition_arguments

    spec = get_index_spec(partition_type)
    try:
        validate_partition_arguments(
            spec, resolution if resolution is not None else level, partition_resolution, auto
        )
    except InvalidParameterError as exc:
        message = (
            exc.reason.replace("--partition-resolution", "partition_resolution=<int>")
            .replace(f"--{spec.unit}", f"{spec.unit}=<int>")
            .replace("--auto", "auto=True")
        )
        raise InvalidParameterError(exc.param_name, message) from exc

    candidates = core_sub_partition.plan_sub_partition(
        str(directory), partition_type, min_size_bytes
    )

    result = core_sub_partition.sub_partition_directory(
        directory=str(directory),
        partition_type=partition_type,
        min_size_bytes=min_size_bytes,
        resolution=resolution,
        level=level,
        partition_resolution=partition_resolution,
        use_centroid=use_centroid,
        in_place=in_place,
        hive=hive,
        overwrite=overwrite,
        verbose=verbose,
        force=force,
        skip_analysis=skip_analysis,
        write=WriteOptions(compression=compression, compression_level=compression_level),
        auto=auto,
        target_rows=target_rows,
        max_partitions=max_partitions,
    )

    run = {"preview": False, "candidates": candidates, **result}
    if run["errors"]:
        # Per-file failures are collected, not raised, so a partial run must raise here or it reads
        # as a complete one.
        failed = len(run["errors"])
        detail = "\n".join(f"  {err['file']}: {err['error']}" for err in run["errors"])
        raise PartitionError(
            f"{failed} of {failed + run['processed']} file(s) failed to sub-partition "
            f"by {partition_type}:\n{detail}",
            result=run,
        )
    return run


def sub_partition_by_h3(
    directory: str | Path,
    *,
    min_size: str | int,
    resolution: int | None = None,
    auto: bool = False,
    target_rows: int = 100000,
    max_partitions: int = 10000,
    in_place: bool = False,
    preview: bool = False,
    hive: bool = False,
    overwrite: bool = False,
    force: bool = False,
    skip_analysis: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    verbose: bool = False,
    column_name: str | None = None,
    output_dir: str | Path | None = None,
) -> dict:
    """Split every file in a directory over ``min_size`` into a sibling ``<file>_h3/`` directory.
    Mirrors `gpio partition h3 <dir>/ --min-size`. Pass a ``resolution``, or ``auto=True``.

    Args:
        directory: Directory of parquet files, searched recursively
        min_size: Size threshold -- ``'100MB'`` or a byte count
        resolution: H3 resolution level 0-15. Required unless ``auto=True``
        auto: Size the resolution from each file (default: False)
        target_rows: Target rows per partition when ``auto=True`` (default: 100000)
        max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
        in_place: Delete each original once its sub-partitions hold every row (default: False)
        preview: List the candidate files and stop, writing and deleting nothing
        hive: Use Hive-style ``h3_cell=value/`` directories (default: False)
        overwrite: Overwrite existing output directories
        force: Partition even when the analysis warns
        skip_analysis: Skip the partition strategy analysis
        compression: Compression codec (default: ZSTD)
        compression_level: Compression level. None uses the ZSTD default of 15
        verbose: Log each file as it is processed
        column_name: Rejected unless it is the default ``h3_cell``; partition one file to set it
        output_dir: Rejected -- output directories are derived per file

    Returns:
        dict with ``processed``, ``skipped``, ``errors``, ``candidates`` and ``preview``

    Raises:
        InvalidParameterError: On a non-directory, bad ``min_size``, no resolution, or bad option
        PartitionError: If any file failed to sub-partition; ``result`` carries the run dict
    """
    return _sub_partition(
        directory,
        "h3",
        min_size=min_size,
        resolution=resolution,
        auto=auto,
        target_rows=target_rows,
        max_partitions=max_partitions,
        in_place=in_place,
        preview=preview,
        hive=hive,
        overwrite=overwrite,
        force=force,
        skip_analysis=skip_analysis,
        compression=compression,
        compression_level=compression_level,
        verbose=verbose,
        column_name=column_name,
        output_dir=output_dir,
    )


def sub_partition_by_a5(
    directory: str | Path,
    *,
    min_size: str | int,
    resolution: int | None = None,
    auto: bool = False,
    target_rows: int = 100000,
    max_partitions: int = 10000,
    in_place: bool = False,
    preview: bool = False,
    hive: bool = False,
    overwrite: bool = False,
    force: bool = False,
    skip_analysis: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    verbose: bool = False,
    column_name: str | None = None,
    output_dir: str | Path | None = None,
) -> dict:
    """Split every file in a directory over ``min_size`` into a sibling ``<file>_a5/`` directory.
    Mirrors `gpio partition a5 <dir>/ --min-size`. Pass a ``resolution``, or ``auto=True``.

    Args:
        directory: Directory of parquet files, searched recursively
        min_size: Size threshold -- ``'100MB'`` or a byte count
        resolution: A5 resolution level 0-30. Required unless ``auto=True``
        auto: Size the resolution from each file (default: False)
        target_rows: Target rows per partition when ``auto=True`` (default: 100000)
        max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
        in_place: Delete each original once its sub-partitions hold every row (default: False)
        preview: List the candidate files and stop, writing and deleting nothing
        hive: Use Hive-style ``a5_cell=value/`` directories (default: False)
        overwrite: Overwrite existing output directories
        force: Partition even when the analysis warns
        skip_analysis: Skip the partition strategy analysis
        compression: Compression codec (default: ZSTD)
        compression_level: Compression level. None uses the ZSTD default of 15
        verbose: Log each file as it is processed
        column_name: Rejected unless it is the default ``a5_cell``; partition one file to set it
        output_dir: Rejected -- output directories are derived per file

    Returns:
        dict with ``processed``, ``skipped``, ``errors``, ``candidates`` and ``preview``

    Raises:
        InvalidParameterError: On a non-directory, bad ``min_size``, no resolution, or bad option
        PartitionError: If any file failed to sub-partition; ``result`` carries the run dict
    """
    return _sub_partition(
        directory,
        "a5",
        min_size=min_size,
        resolution=resolution,
        auto=auto,
        target_rows=target_rows,
        max_partitions=max_partitions,
        in_place=in_place,
        preview=preview,
        hive=hive,
        overwrite=overwrite,
        force=force,
        skip_analysis=skip_analysis,
        compression=compression,
        compression_level=compression_level,
        verbose=verbose,
        column_name=column_name,
        output_dir=output_dir,
    )


def sub_partition_by_quadkey(
    directory: str | Path,
    *,
    min_size: str | int,
    resolution: int | None = None,
    partition_resolution: int | None = None,
    use_centroid: bool = False,
    auto: bool = False,
    target_rows: int = 100000,
    max_partitions: int = 10000,
    in_place: bool = False,
    preview: bool = False,
    hive: bool = False,
    overwrite: bool = False,
    force: bool = False,
    skip_analysis: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    verbose: bool = False,
    column_name: str | None = None,
    output_dir: str | Path | None = None,
) -> dict:
    """Split every file in a directory over ``min_size`` into a sibling ``<file>_quadkey/``.
    Pass both resolutions (partition no higher than column), or ``auto=True`` to size them.

    Args:
        directory: Directory of parquet files, searched recursively
        min_size: Size threshold -- ``'100MB'`` or a byte count
        resolution: Quadkey resolution 0-23 the cell column is built at
        partition_resolution: Prefix length 0-23 to split on. Required with ``resolution``
        use_centroid: Use the geometry centroid when adding the quadkey column
        auto: Size both resolutions from each file (default: False)
        target_rows: Target rows per partition when ``auto=True`` (default: 100000)
        max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
        in_place: Delete each original once its sub-partitions hold every row (default: False)
        preview: List the candidate files and stop, writing and deleting nothing
        hive: Use Hive-style ``quadkey=value/`` directories (default: False)
        overwrite: Overwrite existing output directories
        force: Partition even when the analysis warns
        skip_analysis: Skip the partition strategy analysis
        compression: Compression codec (default: ZSTD)
        compression_level: Compression level. None uses the ZSTD default of 15
        verbose: Log each file as it is processed
        column_name: Rejected unless it is the default ``quadkey``; partition one file to set it
        output_dir: Rejected -- output directories are derived per file

    Returns:
        dict with ``processed``, ``skipped``, ``errors``, ``candidates`` and ``preview``

    Raises:
        InvalidParameterError: On a non-directory, bad ``min_size``, no resolution, or bad option
        PartitionError: If any file failed to sub-partition; ``result`` carries the run dict
    """
    return _sub_partition(
        directory,
        "quadkey",
        min_size=min_size,
        resolution=resolution,
        partition_resolution=partition_resolution,
        use_centroid=use_centroid,
        auto=auto,
        target_rows=target_rows,
        max_partitions=max_partitions,
        in_place=in_place,
        preview=preview,
        hive=hive,
        overwrite=overwrite,
        force=force,
        skip_analysis=skip_analysis,
        compression=compression,
        compression_level=compression_level,
        verbose=verbose,
        column_name=column_name,
        output_dir=output_dir,
    )


def sub_partition_by_s2(
    directory: str | Path,
    *,
    min_size: str | int,
    level: int | None = None,
    auto: bool = False,
    target_rows: int = 100000,
    max_partitions: int = 10000,
    in_place: bool = False,
    preview: bool = False,
    hive: bool = False,
    overwrite: bool = False,
    force: bool = False,
    skip_analysis: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    verbose: bool = False,
    column_name: str | None = None,
    output_dir: str | Path | None = None,
) -> dict:
    """Split every file in a directory over ``min_size`` into S2 sub-partitions.
    Mirrors `gpio partition s2 <dir>/ --min-size`. Pass a ``level``, or ``auto=True``.

    Args:
        directory: Directory of parquet files, searched recursively
        min_size: Size threshold -- ``'100MB'`` or a byte count
        level: S2 level 0-30. Required unless ``auto=True``
        auto: Size the level from each file (default: False)
        target_rows: Target rows per partition when ``auto=True`` (default: 100000)
        max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
        in_place: Delete each original once its sub-partitions hold every row (default: False)
        preview: List the candidate files and stop, writing and deleting nothing
        hive: Use Hive-style ``s2_cell=value/`` directories (default: False)
        overwrite: Overwrite existing output directories
        force: Partition even when the analysis warns
        skip_analysis: Skip the partition strategy analysis
        compression: Compression codec (default: ZSTD)
        compression_level: Compression level. None uses the ZSTD default of 15
        verbose: Log each file as it is processed
        column_name: Rejected unless it is the default ``s2_cell``; partition one file to set it
        output_dir: Rejected -- output directories are derived per file

    Returns:
        dict with ``processed``, ``skipped``, ``errors``, ``candidates`` and ``preview``

    Raises:
        ExtensionUnavailableError: If the DuckDB community extension for S2 is unavailable
        InvalidParameterError: On a non-directory, bad ``min_size``, no level, or a refused option
        PartitionError: If any file failed to sub-partition; ``result`` carries the run dict
    """
    return _sub_partition(
        directory,
        "s2",
        min_size=min_size,
        level=level,
        auto=auto,
        target_rows=target_rows,
        max_partitions=max_partitions,
        in_place=in_place,
        preview=preview,
        hive=hive,
        overwrite=overwrite,
        force=force,
        skip_analysis=skip_analysis,
        compression=compression,
        compression_level=compression_level,
        verbose=verbose,
        column_name=column_name,
        output_dir=output_dir,
    )


def from_bigquery(
    table_id: str | None = None,
    *,
    sql: str | None = None,
    project: str | None = None,
    credentials_file: str | Path | None = None,
    where: str | None = None,
    bbox: str | None = None,
    bbox_mode: str = "auto",
    bbox_threshold: int = 500000,
    limit: int | None = None,
    columns: list[str] | None = None,
    exclude_columns: list[str] | None = None,
    geography_column: str | None = None,
    geometry_format: str = "wkt",
    edges: str | None = None,
    repair_geometry: bool = True,
) -> pa.Table:
    """Read a BigQuery table, view or query; native GEOGRAPHY columns get spherical edges.
    A view runs as a query job billed by bytes scanned, so filter it: a large result can fail.

    Args:
        table_id: Fully qualified BigQuery table ID (project.dataset.table). Omit it with ``sql``.
        sql: One GoogleSQL SELECT/WITH to read instead; excludes column and filter options
        project: GCP project ID (overrides project in table_id if set; required with ``sql``)
        credentials_file: Path to service account JSON file
        where: SQL WHERE clause in BigQuery syntax; on a view, only bare names and '...' strings
        bbox: Bounding box for spatial filter as "minx,miny,maxx,maxy"
        bbox_mode: Filtering mode - "auto" (default), "server", or "local"
        bbox_threshold: Row count threshold for auto mode (default: 500000)
        limit: Maximum rows to extract
        columns: Columns to include (None or [] = all; a blank entry raises)
        exclude_columns: Columns to exclude (a blank entry raises)
        geography_column: Geometry column. Native GEOGRAPHY is detected; name a VARCHAR one to parse
        geometry_format: Format of VARCHAR geometry ("wkt" or "geojson")
        edges: One of ``edges.EDGES``. Default "spherical" for GEOGRAPHY, "planar" for VARCHAR.

    Returns:
        PyArrow Table with BigQuery data

    Raises:
        FileNotFoundError: If credentials_file doesn't exist
        RuntimeError: If BigQuery query fails
    """
    credentials_file = _opt_path_str(credentials_file)

    from geoparquet_io.core.column_selection import join_column_list
    from geoparquet_io.core.extract_bigquery import extract_bigquery

    # Check inside the join: [""] joins to "", which the core reads as "option not given" and
    # widens the request to every column.
    include_cols = join_column_list(columns, "columns")
    exclude_cols = join_column_list(exclude_columns, "exclude_columns")

    source = table_id if table_id is not None else "the sql query"

    # Validate bbox_mode
    valid_bbox_modes = {"auto", "server", "local"}
    if bbox_mode not in valid_bbox_modes:
        raise ValueError(
            f"Invalid bbox_mode '{bbox_mode}' for {source!r}. "
            f"Must be one of: {', '.join(sorted(valid_bbox_modes))}"
        )

    # Validate bbox_threshold
    if not isinstance(bbox_threshold, int) or bbox_threshold < 0:
        raise ValueError(
            f"Invalid bbox_threshold '{bbox_threshold}' for {source!r}. Must be an integer >= 0."
        )

    # Get PyArrow table (don't write to file)
    arrow_table = extract_bigquery(
        table_id=table_id,
        output_parquet=None,  # Return table instead of writing
        sql=sql,
        project=project,
        credentials_file=credentials_file,
        where=where,
        bbox=bbox,
        bbox_mode=bbox_mode,
        bbox_threshold=bbox_threshold,
        limit=limit,
        include_cols=include_cols,
        exclude_cols=exclude_cols,
        geography_column=geography_column,
        geometry_format=geometry_format,
        edges=edges,
        verbose=False,
        repair_geometry=repair_geometry,
    )

    if arrow_table is None:
        raise RuntimeError(f"Failed to read from BigQuery: {table_id or sql}")

    return arrow_table


#: The deprecated spelling of ``from_bigquery``: it warns once per process and is kept for one
#: minor release.
read_bigquery = _deprecated_alias(from_bigquery, old="ops.read_bigquery", new="ops.from_bigquery")


def convert_to_geojson(
    table: pa.Table,
    output_path: str | Path | None = None,
    rs: bool = True,
    precision: int = 7,
    write_bbox: bool = False,
    id_field: str | None = None,
    repair_geometry: bool = True,
) -> str | None:
    """Convert a GeoParquet table to GeoJSON, in a file or streamed to stdout.

    Args:
        table: Input PyArrow Table with geometry column
        output_path: Output file path, or None to stream to stdout
        rs: Include RFC 8142 record separators (streaming mode only)
        precision: Coordinate decimals (default 7 per RFC 7946); low values can collapse geometries
        write_bbox: Include bbox property for each feature
        id_field: Field to use as feature 'id' member

    Returns:
        Output path if writing to file, None if streaming to stdout
    """
    output_path = _opt_path_str(output_path)

    from pathlib import Path

    from geoparquet_io.core.geojson_stream import (
        convert_to_geojson as convert_to_geojson_impl,
    )

    if not isinstance(table, pa.Table):
        raise TypeError(f"Expected pa.Table, got {type(table).__name__}")

    # Write table to temp parquet file for processing
    temp_input = Path(_scratch_path(prefix="gpio_geojson_"))

    try:
        import pyarrow.parquet as pq

        pq.write_table(_with_stated_type_crs(table), str(temp_input))

        # Call core function
        convert_to_geojson_impl(
            input_path=str(temp_input),
            output_path=output_path,
            rs=rs,
            precision=precision,
            write_bbox=write_bbox,
            id_field=id_field,
            repair_geometry=repair_geometry,
        )

        return output_path

    finally:
        # Clean up temp file
        _unlink_released_file(temp_input)


def _file_round_trip(
    table: pa.Table,
    func,
    **kwargs,
) -> pa.Table:
    """Run func(input_parquet, output_parquet, **kwargs) on an in-memory table, via temp files."""
    from pathlib import Path

    import pyarrow.parquet as pq

    temp_input = Path(_scratch_path(prefix="gpio_in_"))
    temp_output = Path(_scratch_path(prefix="gpio_out_"))

    try:
        pq.write_table(_with_stated_type_crs(table), str(temp_input))
        func(
            input_parquet=str(temp_input),
            output_parquet=str(temp_output),
            **kwargs,
        )
        return _with_parquet_crs(pq.read_table(str(temp_output)), str(temp_output))
    finally:
        for f in (temp_input, temp_output):
            _unlink_released_file(f)


def _table_to_temp_parquet_and_convert(
    table: pa.Table,
    output_path: str | Path,
    writer_func,
    prefix: str,
    **writer_kwargs,
) -> str:
    """Write *table* to a temp parquet file, run *writer_func* on it, and return the output path.
    Raises ``TypeError`` if *table* is not a PyArrow Table.
    """
    output_path = _path_str(output_path)

    from pathlib import Path

    if not isinstance(table, pa.Table):
        raise TypeError(f"Expected pa.Table, got {type(table).__name__}")
    from geoparquet_io.core.extract import refuse_cli_only_geometry_forms

    refuse_cli_only_geometry_forms(writer_kwargs.get("geometry"))

    # Write table to temp parquet file for processing
    temp_input = Path(_scratch_path(prefix=f"gpio_{prefix}_"))

    try:
        import pyarrow.parquet as pq

        pq.write_table(_with_stated_type_crs(table), str(temp_input))

        # Call writer function
        writer_func(
            input_path=str(temp_input),
            output_path=output_path,
            verbose=False,
            **writer_kwargs,
        )

        return output_path

    finally:
        # Clean up temp file
        _unlink_released_file(temp_input)


def convert_to_geopackage(
    table: pa.Table,
    output_path: str | Path,
    overwrite: bool = False,
    layer_name: str | None = None,
    bbox: str | tuple[float, float, float, float] | None = None,
    geometry: str | None = None,
    where: str | None = None,
    use_first_geometry: bool = False,
) -> str:
    """Convert a GeoParquet table to GeoPackage format, with a spatial index.

    Args:
        table: Input PyArrow Table with geometry column
        output_path: Output file path (must be local, not cloud URL)
        overwrite: Overwrite existing file (default: False)
        layer_name: Layer name in GeoPackage (default: the output file stem)
        bbox: Bounding box filter, (xmin, ymin, xmax, ymax) or "xmin,ymin,xmax,ymax"
        geometry: Geometry filter: GeoJSON or WKT text, or @filepath
        where: DuckDB WHERE clause for filtering rows
        use_first_geometry: Use the first geometry when ``geometry`` is a multi-feature collection

    Returns:
        Output path
    """
    from geoparquet_io.core.format_writers import write_geopackage

    return _table_to_temp_parquet_and_convert(
        table,
        output_path,
        write_geopackage,
        "geopackage",
        overwrite=overwrite,
        layer_name=layer_name,
        bbox=bbox,
        geometry=geometry,
        where=where,
        use_first_geometry=use_first_geometry,
    )


def convert_to_flatgeobuf(
    table: pa.Table,
    output_path: str | Path,
    bbox: str | tuple[float, float, float, float] | None = None,
    geometry: str | None = None,
    where: str | None = None,
    use_first_geometry: bool = False,
) -> str:
    """Convert a GeoParquet table to FlatGeobuf format, with a spatial index.

    Args:
        table: Input PyArrow Table with geometry column
        output_path: Output file path (must be local, not cloud URL)
        bbox: Bounding box filter, (xmin, ymin, xmax, ymax) or "xmin,ymin,xmax,ymax"
        geometry: Geometry filter: GeoJSON or WKT text, or @filepath
        where: DuckDB WHERE clause for filtering rows
        use_first_geometry: Use the first geometry when ``geometry`` is a multi-feature collection

    Returns:
        Output path
    """
    from geoparquet_io.core.format_writers import write_flatgeobuf

    return _table_to_temp_parquet_and_convert(
        table,
        output_path,
        write_flatgeobuf,
        "flatgeobuf",
        bbox=bbox,
        geometry=geometry,
        where=where,
        use_first_geometry=use_first_geometry,
    )


def convert_to_csv(
    table: pa.Table,
    output_path: str | Path,
    include_wkt: bool = True,
    include_bbox: bool = True,
    bbox: str | tuple[float, float, float, float] | None = None,
    geometry: str | None = None,
    where: str | None = None,
    use_first_geometry: bool = False,
) -> str:
    """Convert a GeoParquet table to CSV format, with geometry as WKT text.
    Complex types (STRUCT, LIST, MAP) are JSON-encoded.

    Args:
        table: Input PyArrow Table with geometry column
        output_path: Output file path (must be local, not cloud URL)
        include_wkt: Include WKT geometry column (default: True)
        include_bbox: Include bbox column if present (default: True)
        bbox: Bounding box filter, (xmin, ymin, xmax, ymax) or "xmin,ymin,xmax,ymax"
        geometry: Geometry filter: GeoJSON or WKT text, or @filepath
        where: DuckDB WHERE clause for filtering rows
        use_first_geometry: Use the first geometry when ``geometry`` is a multi-feature collection

    Returns:
        Output path
    """
    from geoparquet_io.core.format_writers import write_csv

    return _table_to_temp_parquet_and_convert(
        table,
        output_path,
        write_csv,
        "csv",
        include_wkt=include_wkt,
        include_bbox=include_bbox,
        bbox=bbox,
        geometry=geometry,
        where=where,
        use_first_geometry=use_first_geometry,
    )


def convert_to_shapefile(
    table: pa.Table,
    output_path: str | Path,
    overwrite: bool = False,
    encoding: str = "UTF-8",
) -> str:
    """Convert a GeoParquet table to Shapefile format, as .shp, .shx, .dbf and .prj files.
    Shapefiles cut column names to 10 characters, stop at 2GB and support few data types.

    Args:
        table: Input PyArrow Table with geometry column
        output_path: Output file path (must be local, not cloud URL)
        overwrite: Overwrite existing file (default: False)
        encoding: Character encoding (default: 'UTF-8')

    Returns:
        Output path
    """
    from geoparquet_io.core.format_writers import write_shapefile

    return _table_to_temp_parquet_and_convert(
        table,
        output_path,
        write_shapefile,
        "shapefile",
        overwrite=overwrite,
        encoding=encoding,
    )


def from_arcgis(
    service_url: str,
    token: str | None = None,
    where: str = "1=1",
    bbox: tuple[float, float, float, float] | None = None,
    include_cols: str | None = None,
    exclude_cols: str | None = None,
    limit: int | None = None,
    max_workers: int = 1,
    output_crs: str | None = None,
    max_allowable_offset: float | None = None,
    repair_geometry: bool = True,
    timeout: float = DEFAULT_TIMEOUT,
    # `ops` signatures are positional-or-keyword, so append new parameters last: one inserted
    # mid-signature silently re-maps positional calls.
    batch_size: int | None = None,
) -> pa.Table:
    """Fetch ArcGIS Feature Service as a PyArrow Table, with server-side filtering.

    Args:
        service_url: ArcGIS Feature Service URL with layer ID
        token: Optional authentication token
        where: SQL WHERE clause to filter features (default: "1=1" = all)
        bbox: Bounding box filter (xmin, ymin, xmax, ymax) in WGS84
        include_cols: Comma-separated column names to include (server-side)
        exclude_cols: Comma-separated column names to exclude (client-side)
        limit: Maximum number of features to return
        max_workers: Number of concurrent requests (1 = sequential, 2-3 recommended)
        output_crs: 'native' for the layer's own CRS, or an EPSG code. None (default) gives WGS84.
        max_allowable_offset: Server-side geometry generalization tolerance, in output-CRS units
        timeout: Per-request HTTP timeout in seconds (default 60). Raise it for large geometries.
        batch_size: Features per page. None uses the server's maximum, up to 2000; lower on errors.

    Returns:
        PyArrow Table with WKB geometry column
    """
    from geoparquet_io.core.arcgis import ArcGISAuth, arcgis_to_table

    auth = ArcGISAuth(token=token) if token else None
    return arcgis_to_table(
        service_url,
        auth=auth,
        where=where,
        bbox=bbox,
        include_cols=include_cols,
        exclude_cols=exclude_cols,
        limit=limit,
        batch_size=batch_size,
        max_workers=max_workers,
        output_crs=output_crs,
        max_allowable_offset=max_allowable_offset,
        verbose=False,
        repair_geometry=repair_geometry,
        timeout=timeout,
    )


def from_wfs(
    service_url: str,
    typename: str,
    version: str = "auto",
    bbox: tuple[float, float, float, float] | None = None,
    limit: int | None = None,
    max_workers: int = 1,
    page_size: int = DEFAULT_WFS_PAGE_SIZE,
    axis_order: str = "auto",
    strict_crs: bool = False,
    auto_tile: bool = True,
    repair_geometry: bool = True,
    sort_by: str | None = None,
) -> pa.Table:
    """Fetch WFS layer as PyArrow Table.
    For very large datasets (1M+ features), use max_workers > 1 for parallel pagination.

    Args:
        service_url: WFS service URL
        typename: Feature type name (e.g., 'cities' or 'ns:cities')
        version: WFS version ('2.0.0', '1.1.0', '1.0.0'). Default 'auto' tries them in that order.
        bbox: Filter (xmin, ymin, xmax, ymax), x,y, in the requested CRS. It is not reprojected.
        limit: Maximum features to fetch
        max_workers: Parallel requests for large datasets (default: 1)
        page_size: Features per page when using parallel mode (default: 100000)
        axis_order: How the x,y bbox is sent: 'auto', 'xy', or 'latlon' (e.g. for ArcGIS WFS)
        strict_crs: Fail when the server returns another CRS. False (default) warns and uses it.
        auto_tile: Tile when the server caps responses (default: True). False warns if truncated.
        sort_by: Attribute to order pages by; a unique one is safest (default: the first one)

    Returns:
        PyArrow Table with geometry column
    """
    from geoparquet_io.core.wfs import wfs_to_table

    return wfs_to_table(
        service_url,
        typename,
        version=version,
        bbox=bbox,
        limit=limit,
        max_workers=max_workers,
        page_size=page_size,
        axis_order=axis_order,
        strict_crs=strict_crs,
        auto_tile=auto_tile,
        repair_geometry=repair_geometry,
        sort_by=sort_by,
    )


def from_wfs_layers(
    service_url: str,
    typenames: list[str],
    output_dir: str | Path,
    version: str = "auto",
    bbox: tuple[float, float, float, float] | None = None,
    limit: int | None = None,
    max_workers: int = 1,
    page_size: int = DEFAULT_WFS_PAGE_SIZE,
    parallel_layers: int = 1,
    axis_order: str = "auto",
    strict_crs: bool = False,
    auto_tile: bool = True,
    skip_hilbert: bool = False,
    skip_bbox: bool = False,
    compression: str | None = None,
    overwrite: bool = False,
    repair_geometry: bool = True,
    sort_by: str | None = None,
) -> dict[str, str]:
    """Extract multiple WFS layers in parallel, one GeoParquet file per typename in a directory.

    Args:
        service_url: WFS service URL
        typenames: List of layer typenames to extract
        output_dir: Directory to write output files
        version: WFS version ('auto', '2.0.0', '1.1.0', '1.0.0'). Default 'auto'
        bbox: Optional bounding box filter (xmin, ymin, xmax, ymax) applied to all layers
        limit: Maximum features per layer
        max_workers: Per-layer pagination workers (default: 1)
        page_size: Features per page (default: 100000)
        parallel_layers: Number of layers to extract concurrently (default: 1)
        axis_order: Bbox axis order ('auto', 'xy', 'latlon'), as in from_wfs
        strict_crs: If True, fail when the server returns a different CRS than requested
        auto_tile: Tile when the server caps responses (default: True). False warns if truncated.
        sort_by: Attribute to order pages by; a unique one is safest (default: the first one)
        skip_hilbert: Skip Hilbert curve sorting (default: False)
        skip_bbox: Skip adding bbox column (default: False)
        compression: Compression algorithm (default: 'ZSTD')
        overwrite: Overwrite existing files (default: False)

    Returns:
        Dict mapping typename to output file path (only successful extractions)
    """
    from geoparquet_io.core.wfs import convert_wfs_layers_to_directory

    results = convert_wfs_layers_to_directory(
        service_url=service_url,
        typenames=typenames,
        output_dir=output_dir,
        parallel_layers=parallel_layers,
        max_workers=max_workers,
        page_size=page_size,
        version=version,
        bbox=bbox,
        limit=limit,
        axis_order=axis_order,
        strict_crs=strict_crs,
        skip_hilbert=skip_hilbert,
        skip_bbox=skip_bbox,
        compression=compression,
        overwrite=overwrite,
        auto_tile=auto_tile,
        repair_geometry=repair_geometry,
        sort_by=sort_by,
    )
    # Convert Path to str for simpler API
    return {k: str(v) for k, v in results.items()}


def from_carto(
    url: str,
    table_name: str,
    where: str | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    limit: int | None = None,
    include_cols: str | None = None,
    exclude_cols: str | None = None,
    api_key: str | None = None,
    timeout: float = CARTO_REQUEST_TIMEOUT,
    repair_geometry: bool = True,
    geometry: bool | None = None,
) -> pa.Table:
    """Fetch Carto SQL API table as PyArrow Table, with filters pushed to the server.
    The geometry column 'the_geom' is renamed to 'geometry'.

    Args:
        url: Carto SQL API URL, or base domain (e.g., 'https://phl.carto.com')
        table_name: Name of the table to query
        where: SQL WHERE clause for filtering
        bbox: Filter (xmin, ymin, xmax, ymax) in WGS84. Ignored for geometry-less tables.
        limit: Maximum rows to fetch
        include_cols: Comma-separated columns to include
        exclude_cols: Comma-separated columns to exclude
        api_key: API key for authenticated requests (or set CARTO_API_KEY env var)
        timeout: Request timeout in seconds (default: ``carto.CARTO_REQUEST_TIMEOUT``)
        repair_geometry: Repair invalid geometry with ST_MakeValid (default: True)
        geometry: None (default) auto-detects; True forces geometry; False forces tabular

    Returns:
        PyArrow Table, with GeoParquet metadata only for a geometry table
    """
    from geoparquet_io.core.carto import carto_to_table

    return carto_to_table(
        url=url,
        table_name=table_name,
        where=where,
        bbox=bbox,
        limit=limit,
        include_cols=include_cols,
        exclude_cols=exclude_cols,
        api_key=api_key,
        timeout=timeout,
        repair_geometry=repair_geometry,
        geometry=geometry,
    )


def get_row_group_geo_stats(parquet_file: str | Path) -> list[dict]:
    """Get per-row-group geo_bbox statistics from a GeoParquet file.
    Reads native Parquet geo stats, or bbox column statistics when there are none.

    Args:
        parquet_file: Path to the parquet file

    Returns:
        Dicts with row_group_id, num_rows, xmin, ymin, xmax, ymax; empty if there are no geo stats
    """
    parquet_file = _path_str(parquet_file)

    from geoparquet_io.core.bbox_structure import check_bbox_structure
    from geoparquet_io.core.duckdb_metadata import get_file_metadata, get_row_group_bbox_stats
    from geoparquet_io.core.metadata_utils import (
        _get_num_rows_per_row_group,
        _merge_row_counts,
    )

    # Native geo stats first (GeoParquet 2.0 / parquet-geo-only), then the bbox column.
    rg_stats, _source = get_row_group_bbox_stats(
        parquet_file,
        bbox_column=lambda: check_bbox_structure(parquet_file).get("bbox_column_name"),
    )

    if not rg_stats:
        return []

    file_meta = get_file_metadata(parquet_file)
    num_rows_per_rg = _get_num_rows_per_row_group(parquet_file, file_meta)

    return _merge_row_counts(rg_stats, num_rows_per_rg)


def preview_bbox_filter(
    parquet_file: str | Path,
    bbox: Sequence[float],
    geometry_column: str | None = None,
) -> BboxFilterPreview:
    """Preview the row groups a bbox-filtered read would touch, from the Parquet footer alone.

    Args:
        parquet_file: Path or URL of the (Geo)Parquet file
        bbox: Query bounds as (xmin, ymin, xmax, ymax) in the file's CRS
        geometry_column: Geometry column whose native statistics to read (auto-detected if None)

    Returns:
        A ``BboxFilterPreview``; check ``has_estimate`` before using ``est_rows`` or ``est_bytes``

    Raises:
        InvalidParameterError: If ``bbox`` is not four ordered, finite numbers; on an unknown column
    """
    parquet_file = _path_str(parquet_file)

    from geoparquet_io.core.preview import preview_bbox_filter as _preview_bbox_filter

    return _preview_bbox_filter(parquet_file, bbox, geometry_column=geometry_column)


def compression_stats(path: str | Path) -> list[dict]:
    """Get per-column compression ratios for a Parquet file.
    Each dict has column_name, compression, compressed_bytes, uncompressed_bytes and ratio.

    Args:
        path: Path or URL to the Parquet file

    Returns:
        List of dicts ordered by compressed_bytes descending; ratio is uncompressed / compressed
    """
    from geoparquet_io.core.duckdb_metadata import get_compression_stats

    return get_compression_stats(str(path))


def explain_analyze(
    file_path: str | Path,
    query: str | None = None,
) -> dict:
    """Run EXPLAIN ANALYZE on a DuckDB query against a Parquet file.
    Shows per-operator timing, cardinality, filter pushdown and row group pruning.

    Args:
        file_path: Path to the input Parquet file.
        query: SQL where ``{file}`` is the quoted path. Default: SELECT * FROM read_parquet({file}).

    Returns:
        Dictionary with operators, timing, and analysis results.
    """
    file_path = _path_str(file_path)

    from geoparquet_io.core.benchmark import explain_analyze as _explain_analyze

    return _explain_analyze(
        file_path=file_path,
        query=query,
    )


def create_pmtiles(
    input_path: str | Path,
    output_path: str | Path,
    *,
    backend: str = "tylertoo",
    tylertoo_args: list[str] | None = None,
    layer: str | None = None,
    min_zoom: int | None = None,
    max_zoom: int | None = None,
    bbox: str | None = None,
    where: str | None = None,
    include_cols: str | None = None,
    precision: int | None = None,
    verbose: bool = False,
    profile: str | None = None,
    src_crs: str | None = None,
    attribution: str | None = None,
    layer_by_column: str | None = None,
    simplify_only_low_zooms: bool | None = None,
    no_simplification_of_shared_nodes: bool | None = None,
    no_tile_size_limit: bool | None = None,
    drop_densest_as_needed: bool | None = None,
    maximum_tile_bytes: int | None = None,
    force: bool = False,
    repair_geometry: bool | None = None,
    temporary_directory: str | Path | None = None,
    chunks: str | None = None,
) -> None:
    """Create PMTiles using bundled tylertoo (default) or optional tippecanoe.
    ``backend="tippecanoe"`` needs tippecanoe in PATH.

    Args:
        input_path: Path to input GeoParquet file
        output_path: Path for output PMTiles file
        backend: tylertoo (default, pre-1.0) or tippecanoe (legacy defaults).
        tylertoo_args: Native tylertoo arguments, appended unchanged; no extra positional paths.
        layer: Layer name in PMTiles (defaults to output filename)
        min_zoom: Minimum zoom level (optional)
        max_zoom: Maximum zoom (tylertoo: 14; tippecanoe: auto-detected when omitted)
        bbox: Bounding box filter as "minx,miny,maxx,maxy" in the file's CRS, or lon/lat with src_crs
        where: SQL WHERE clause for filtering; sees geometry in the same CRS as bbox
        include_cols: Comma-separated list of columns to include
        precision: Tippecanoe-only coordinate precision (None resolves to 6).
        verbose: Enable verbose output
        profile: AWS profile name for S3 files
        src_crs: Source CRS for reprojection to WGS84
        attribution: Attribution HTML for the tiles
        layer_by_column: Split tiles into layers grouped by the values of this column
        simplify_only_low_zooms: Tippecanoe only (None resolves to True).
        no_simplification_of_shared_nodes: Preserve shared borders. None: only tippecanoe does.
        no_tile_size_limit: True removes every cap, False keeps them. None: only tylertoo caps.
        drop_densest_as_needed: Tippecanoe only (None resolves to True). Needs a size limit.
        maximum_tile_bytes: Compressed cap per tile; beats no_tile_size_limit. tylertoo also caps raw size.
        force: Pass --force to overwrite the output file if it already exists.
        chunks: Tippecanoe only. Tile an ``NxM`` grid and join it. Needs ``max_zoom``, no ``bbox``.
        temporary_directory: Existing directory for scratch files (default: the OS temp directory)

    Raises:
        TippecanoeNotFoundError: If backend is tippecanoe and it is not in PATH
        ValueError: If paths contain shell metacharacters
        GeoParquetError: If the output is also an input, or undeclared coordinates are not lon/lat
        RuntimeError: If any subprocess fails or writes no archive
    """
    input_path = _path_str(input_path)
    output_path = _path_str(output_path)
    temporary_directory = _opt_path_str(temporary_directory)

    from geoparquet_io.core.duckdb_utils import get_active_s3_config, s3_config_scope
    from geoparquet_io.core.pmtiles import create_pmtiles_from_geoparquet
    from geoparquet_io.core.remote import resolve_s3_config

    # Exported AWS_* settings, under whatever scope the caller already opened.
    with s3_config_scope({**resolve_s3_config(), **get_active_s3_config()}):
        create_pmtiles_from_geoparquet(
            input_path=input_path,
            output_path=output_path,
            backend=backend,
            tylertoo_args=tylertoo_args,
            layer=layer,
            min_zoom=min_zoom,
            max_zoom=max_zoom,
            bbox=bbox,
            where=where,
            include_cols=include_cols,
            precision=precision,
            verbose=verbose,
            profile=profile,
            src_crs=src_crs,
            attribution=attribution,
            layer_by_column=layer_by_column,
            simplify_only_low_zooms=simplify_only_low_zooms,
            no_simplification_of_shared_nodes=no_simplification_of_shared_nodes,
            no_tile_size_limit=no_tile_size_limit,
            drop_densest_as_needed=drop_densest_as_needed,
            maximum_tile_bytes=maximum_tile_bytes,
            force=force,
            repair_geometry=repair_geometry,
            temporary_directory=temporary_directory,
            chunks=chunks,
        )


def create_pmtiles_pyramid(
    input_path: str | Path,
    output_path: str | Path,
    *,
    backend: str = "tylertoo",
    levels: str | list[int | str] | None = None,
    bands: str | None = None,
    max_tile_kb: int = 500,
    bytes_per_cell: float | None = None,
    layer_mode: str = "grouped",
    include_features: bool = False,
    features_source: str | Path | None = None,
    features_min_zoom: int | None = None,
    max_zoom: int | None = None,
    attribution: str | None = None,
    force: bool = False,
    verbose: bool = False,
    temporary_directory: str | Path | None = None,
    memory_limit: str | None = None,
) -> None:
    """Create a banded multi-level PMTiles pyramid from an aggregate file.
    Existing overview siblings are reused and missing levels built.

    Args:
        input_path: Path to a `gpio process aggregate` output (GeoParquet)
        output_path: Path for the output PMTiles archive
        backend: "tylertoo" (default), or "tippecanoe", which needs tippecanoe and tile-join in PATH
        levels: Overview levels (comma string or list; admin: "country"). Default: fit max_tile_kb
        bands: Zoom bands as level:minzoom, e.g. "5:0,8:6"; excludes levels and bytes_per_cell
        max_tile_kb: Tile-size budget in KB for band selection (default: 500); unused with bands
        bytes_per_cell: Override the estimated compressed bytes per cell
        layer_mode: "single", "grouped" (default), or "per-level"
        include_features: Append the original features as the final zoom band
        features_source: GeoParquet source for the features band
        features_min_zoom: First zoom of the features band (default: base band max zoom + 1)
        max_zoom: Last aggregate zoom. Default: h3 level + 4, a5 level, admin 10; tippecanoe guesses
        attribution: Attribution HTML for the tiles
        force: Overwrite the output archive if it exists
        verbose: Enable verbose output
        temporary_directory: Existing directory for scratch files (default: the OS temp directory)
        memory_limit: DuckDB memory limit, e.g. "2GB" (default: half the memory ceiling)

    Raises:
        TippecanoeNotFoundError: If backend is tippecanoe and it is not in PATH
        TileJoinNotFoundError: If backend is tippecanoe and tile-join is not in PATH
        RuntimeError: If a tiler or tile-join run fails
    """
    input_path = _path_str(input_path)
    output_path = _path_str(output_path)
    features_source = _opt_path_str(features_source)
    temporary_directory = _opt_path_str(temporary_directory)

    from geoparquet_io.core.duckdb_utils import get_active_s3_config, s3_config_scope
    from geoparquet_io.core.pmtiles_pyramid import (
        create_pmtiles_pyramid as _create_pmtiles_pyramid,
    )
    from geoparquet_io.core.remote import resolve_s3_config

    with s3_config_scope({**resolve_s3_config(), **get_active_s3_config()}):
        _create_pmtiles_pyramid(
            input_path,
            output_path,
            backend=backend,
            levels=levels,
            bands=bands,
            max_tile_kb=max_tile_kb,
            bytes_per_cell=bytes_per_cell,
            layer_mode=layer_mode,
            include_features=include_features,
            features_source=features_source,
            features_min_zoom=features_min_zoom,
            max_zoom=max_zoom,
            attribution=attribution,
            force=force,
            verbose=verbose,
            temporary_directory=temporary_directory,
            memory_limit=memory_limit,
        )


def simplify(
    table: pa.Table,
    tolerance: float,
    coverage: bool = False,
    preserve_topology: bool = True,
    simplify_boundary: bool = True,
    threads: int | None = None,
    geometry_column: str | None = None,
    drop_empty: bool = False,
    simplify_crs: str | None = None,
    verbose: bool = False,
) -> pa.Table:
    """Simplify a table's geometries with coarsen (GEOS-identical Rust).
    Requires the ``simplify`` extra (``pip install 'geoparquet-io[simplify]'``).

    Args:
        table: Input PyArrow Table with a WKB geometry column
        tolerance: Simplification tolerance, in the geometry's CRS units
        coverage: Treat the input as a polygonal coverage: shared edges stay shared, with no gaps
        preserve_topology: Keep geometries valid while simplifying (plain mode)
        simplify_boundary: Also simplify the coverage's outer boundary (coverage mode)
        threads: Worker threads for coarsen (default: let the library decide)
        geometry_column: Geometry column (defaults to the carried primary)
        drop_empty: Drop rows whose geometry is empty after simplification (default: keep and warn)
        simplify_crs: CRS to simplify in (tolerance in its units), then back; 'auto-utm' picks one
        verbose: Whether to print verbose output

    Returns:
        New PyArrow Table with simplified geometries and refreshed metadata
    """
    from geoparquet_io.core.process.simplify import simplify_table

    return simplify_table(
        table,
        tolerance,
        coverage=coverage,
        preserve_topology=preserve_topology,
        simplify_boundary=simplify_boundary,
        threads=threads,
        geometry_column=geometry_column,
        drop_empty=drop_empty,
        simplify_crs=simplify_crs,
        verbose=verbose,
    )


def polygonize(
    input_raster: str | Path,
    band: int = 1,
    values: list[float] | None = None,
    value_column: str = "value",
    nodata: float | None = None,
    use_mask: bool = True,
    verbose: bool = False,
    repair_geometry: bool = True,
) -> pa.Table:
    """Polygonize a categorical raster band into a GeoParquet-ready table.
    Requires the ``raster`` extra; its contourrs dependency needs Python >= 3.12.

    Args:
        input_raster: Path to the raster (anything rasterio can open)
        band: Raster band to polygonize (default: 1)
        values: Pixel values to keep (default: every class)
        value_column: Name of the class attribute column (default: 'value')
        nodata: Nodata value to exclude (default: the raster's own tag)
        use_mask: Honor the raster's mask/nodata (default: True)
        verbose: Whether to print verbose output
        repair_geometry: Repair contourrs' self-touching rings (default: True; can be slow)

    Returns:
        PyArrow Table with one feature per contiguous class region
    """
    input_raster = _path_str(input_raster)

    from geoparquet_io.core.process.raster.polygonize import polygonize_raster

    return polygonize_raster(
        input_raster,
        band=band,
        values=values,
        value_column=value_column,
        nodata=nodata,
        use_mask=use_mask,
        repair_geometry=repair_geometry,
        verbose=verbose,
    )


def contour(
    input_raster: str | Path,
    levels: list[float] | None = None,
    interval: float | None = None,
    base: float = 0.0,
    band: int = 1,
    nodata: float | None = None,
    use_mask: bool = True,
    min_column: str = "min",
    max_column: str = "max",
    verbose: bool = False,
) -> pa.Table:
    """Extract filled contour bands from an elevation raster band.
    Requires the ``raster`` extra; its contourrs dependency needs Python >= 3.12.

    Args:
        input_raster: Path to the raster (anything rasterio can open)
        levels: Explicit break values (e.g. [0, 100, 250]); or use interval
        interval: Breaks every N units from ``base`` across the band's range; excludes levels
        base: Offset for interval breaks (default: 0.0)
        band: Raster band to contour (default: 1)
        nodata: Nodata value to exclude (default: the raster's own tag)
        use_mask: Honor the raster's mask/nodata (default: True)
        min_column: Column name for each band's lower break (default: 'min')
        max_column: Column name for each band's upper break (default: 'max')
        verbose: Whether to print verbose output

    Returns:
        PyArrow Table with one feature per contour band polygon
    """
    input_raster = _path_str(input_raster)

    from geoparquet_io.core.process.raster.contour import contour_raster

    return contour_raster(
        input_raster,
        levels=levels,
        interval=interval,
        base=base,
        band=band,
        nodata=nodata,
        use_mask=use_mask,
        min_column=min_column,
        max_column=max_column,
        verbose=verbose,
    )


def convert_to_iceberg(
    input_path: str | Path,
    output_dir: str | Path,
    *,
    overwrite: bool = False,
    verbose: bool = False,
    location: str | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    target_file_size_mb: float | None = None,
) -> None:
    """Convert a GeoParquet file to a catalog-free Apache Iceberg v3 table, one snapshot per call.
    Needs DuckDB >= 2.0, since 1.5.x writes a corrupt table; an error in the COPY itself propagates.

    Args:
        input_path: One GeoParquet file, or a quoted glob of files with one schema; not a directory
        output_dir: The table's local root directory; must not exist unless ``overwrite=True``
        overwrite: Replace an existing Iceberg table (default: False); other directories are refused
        verbose: Log the write's memory-limit decisions (default: False)
        location: URL or path to put in the metadata before you upload; needs the ``iceberg`` extra
        compression: ZSTD, GZIP, BROTLI, LZ4, SNAPPY or UNCOMPRESSED. None writes ZSTD
        compression_level: Codec level; None takes this path's own default, 9 for ZSTD
        row_group_size_mb: APPROXIMATE row-group MB, as rows in memory. None: DuckDB's own default
        target_file_size_mb: APPROXIMATE MB per data file. None writes one file, so no file pruning

    Raises:
        GeoParquetError: On a refused input, output, location, DuckDB version, edges or CRS
        OptionalDependencyError: ``location`` was given and fastavro is not installed
    """
    write_iceberg_table(
        _path_str(input_path),
        _path_str(output_dir),
        overwrite=overwrite,
        verbose=verbose,
        location=location,
        compression=compression,
        compression_level=compression_level,
        row_group_size_mb=row_group_size_mb,
        target_file_size_mb=target_file_size_mb,
    )
