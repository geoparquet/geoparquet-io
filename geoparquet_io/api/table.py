"""
Fluent Table API for GeoParquet transformations.

Provides a chainable API for common GeoParquet operations:

    gpio.read('input.parquet') \\
        .add_bbox() \\
        .add_quadkey(resolution=12) \\
        .sort_hilbert() \\
        .write('output.parquet')
"""

from __future__ import annotations

import dataclasses
import os
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.api._deprecation import deprecated_alias as _deprecated_alias
from geoparquet_io.core.add.kdtree import (
    DEFAULT_KDTREE_TARGET_ROWS,
    ITERATIONS_CONFLICT,
    require_iterations_or_auto,
)
from geoparquet_io.core.add.stac_metadata import DEFAULT_STAC_GEOPARQUET_VERSION
from geoparquet_io.core.check_bbox_values import DEFAULT_BBOX_SAMPLE_ROWS
from geoparquet_io.core.check_options import (
    DEFAULT_SPATIAL_LIMIT_ROWS,
    DEFAULT_SPATIAL_SAMPLE_PAIRS,
    CheckOptions,
)
from geoparquet_io.core.check_parquet_structure import CheckProfile
from geoparquet_io.core.edges import edges_of, state_edges
from geoparquet_io.core.file_utils import get_all_parquet_files, scratch_path, unlink_released_file
from geoparquet_io.core.geometry_detection import BUILT_GEOMETRY_COLUMN
from geoparquet_io.core.http_retry import DEFAULT_TIMEOUT
from geoparquet_io.core.index_ops import get_index_spec, validate_partition_arguments
from geoparquet_io.core.logging_config import warn
from geoparquet_io.core.parquet_writer import WriteOptions
from geoparquet_io.core.process.aggregate.grid_common import BUCKET_POINT_GEOMETRY
from geoparquet_io.core.remote import RemoteOptions, remote_options_from_keywords
from geoparquet_io.core.str_order import DEFAULT_STR_TILE_SIZE
from geoparquet_io.core.wfs import DEFAULT_WFS_PAGE_SIZE
from geoparquet_io.core.write_funnels import write_geoparquet_table

if TYPE_CHECKING:
    from pathlib import Path

    from geoparquet_io.api.check import CheckResult


def _run_partition_with_temp_file(
    table: pa.Table,
    geometry_column: str | None,
    core_fn,
    output_dir: str | Path,
    *,
    temp_prefix: str = "gpio_partition",
    core_kwargs: dict,
    compression: str | None = None,
    compression_level: int | None = None,
) -> dict:
    """
    Run a partition operation using a temporary file.

    Handles temp file creation, writing, partition function call, and cleanup.

    The core partition functions disagree on what they return -- an ``int``
    partition count (admin), ``None`` (kdtree, string), nothing the cell-index
    ones promise -- so the core result is not passed through. Every
    ``Table.partition_by_*`` method gets the same dict from here, counted off
    the output directory (#822).

    Args:
        table: The PyArrow table to partition
        geometry_column: Name of geometry column
        core_fn: The partition core function to call
        output_dir: Output directory path
        temp_prefix: Prefix for the temp file name
        core_kwargs: Keyword arguments for the core function
        compression: Compression codec
        compression_level: Compression level (None lets the codec pick its own)

    Returns:
        ``{'output_dir': str, 'file_count': int, 'hive': bool}`` -- the output
        directory, the number of ``.parquet`` files written under it, and
        whether they are laid out Hive-style.
    """
    from pathlib import Path as PathLib

    temp_input = PathLib(scratch_path(prefix=f"{temp_prefix}_"))

    try:
        write_geoparquet_table(
            table,
            str(temp_input),
            geometry_column=geometry_column,
            compression=compression,
            compression_level=compression_level,
        )

        core_fn(
            input_parquet=str(temp_input),
            output_folder=str(output_dir),
            **core_kwargs,
            verbose=False,
        )

        output_path = PathLib(output_dir)
        parquet_files = get_all_parquet_files(str(output_path))
        return {
            "output_dir": str(output_path),
            "file_count": len(parquet_files),
            "hive": core_kwargs.get("hive", False),
        }
    finally:
        unlink_released_file(temp_input)


def _calculate_bounds_from_table(
    table: pa.Table,
    geometry_column: str | None,
) -> tuple[float, float, float, float] | None:
    """``(xmin, ymin, xmax, ymax)`` of an in-memory table's geometry, or None.

    Measured by the one bounds owner (``geo_metadata.bounds_of``) on the Arrow
    path, so a GeoArrow WKB extension column reads like plain WKB (#1292). None
    when there is no geometry column or nothing to measure; an infinite
    coordinate raises ``GeometryError`` there, as on every other path.
    """
    from geoparquet_io.core.exceptions import GeometryError
    from geoparquet_io.core.geo_metadata import bounds_of

    if geometry_column is None or geometry_column not in table.column_names:
        return None
    try:
        bbox = bounds_of(table, geometry_column)
    except GeometryError:
        raise
    except Exception:
        return None
    return None if bbox is None else (bbox[0], bbox[1], bbox[2], bbox[3])


def _surviving_geometry_column(current: str | None, result: pa.Table) -> str | None:
    """Which geometry column a projected table should report, if any.

    A column projection can drop the geometry column the Table was pointing at
    (#731). The column it still has is kept; otherwise the owner answers over
    what survived (#1367) -- the carried block's primary (``extract_table`` has
    already re-pointed it at a survivor), then any declared column, then the
    schema -- and ``None`` when nothing is left, the state ``read()`` reports
    for a plain Parquet file.
    """
    if current is not None and current in result.column_names:
        return current
    from geoparquet_io.core.geometry_detection import primary_geometry_column

    return primary_geometry_column(result)


def read(path: str | Path, **kwargs) -> Table:
    """
    Read a GeoParquet file into a Table.

    This is the main entry point for the fluent API.

    Args:
        path: Path to GeoParquet file
        **kwargs: Additional arguments passed to pyarrow.parquet.read_table

    Returns:
        Table: Fluent Table wrapper for chaining operations

    Example:
        >>> import geoparquet_io as gpio
        >>> table = gpio.read('data.parquet')
        >>> table.add_bbox().write('output.parquet')
    """
    # Registers the GeoArrow extension types, so a native Parquet GEOMETRY /
    # GEOGRAPHY column arrives as `geoarrow.wkb` carrying its own CRS and edges
    # rather than bare `binary`. Process-global, so it is done here rather than
    # relied on: without it a DuckDB-written native secondary column was
    # invisible to the write, and left out of `geo.columns` (#1175).
    import geoarrow.pyarrow  # noqa: F401

    from geoparquet_io.core.parquet_writer import resolve_output_geoparquet_version

    arrow_table = pq.read_table(str(path), **kwargs)
    table = Table(arrow_table)
    # CLI-parity auto-version hint (todo 043): remember the file-based decision
    # so write() picks the same version the CLI would for this input, even when
    # native geometry columns were demoted to plain binary by pq.read_table.
    table._auto_version_hint = resolve_output_geoparquet_version(None, input_file=str(path))
    # Remember the file this Table is a view of, so `check_*` and `validate()`
    # measure it rather than a re-write of its rows (#1060). A projected or
    # filtered read is not a view of the file, so it gets no source.
    if not _SHAPE_CHANGING_READ_KWARGS & kwargs.keys():
        table._remember_source(str(path))
    return table


#: ``pq.read_table`` arguments after which the Table no longer holds the file's rows.
_SHAPE_CHANGING_READ_KWARGS = frozenset({"columns", "filters", "schema"})


def read_partition(
    path: str | Path,
    *,
    hive_input: bool | None = None,
    allow_schema_diff: bool = False,
    remote: RemoteOptions | None = None,
    s3_endpoint: str | None = None,
    s3_region: str | None = None,
    s3_use_ssl: bool = True,
    aws_profile: str | None = None,
) -> Table:
    """
    Read a Hive-partitioned GeoParquet dataset.

    Supports reading from:
    - Hive-partitioned directories (e.g., `output/quadkey=0123/data.parquet`)
    - Glob patterns (e.g., `data/quadkey=*/*.parquet`)
    - Flat directories containing multiple parquet files

    Args:
        path: Path to partition root directory or glob pattern
        hive_input: Explicitly enable/disable hive partitioning. None = auto-detect.
        allow_schema_diff: If True, allow merging schemas across files with
                           different columns (uses DuckDB union_by_name)
        remote: How the dataset's object store is reached, as one
                :class:`gpio.RemoteOptions` (AWS profile, S3 endpoint, region,
                SSL). The same object the writers and ``Table.upload`` take.
        s3_endpoint: **Deprecated** (#1436), removed in the next minor release:
                use ``remote=gpio.RemoteOptions(s3_endpoint=...)``.
        s3_region: **Deprecated** (#1436): use
                ``remote=gpio.RemoteOptions(s3_region=...)``.
        s3_use_ssl: **Deprecated** (#1436): use
                ``remote=gpio.RemoteOptions(s3_use_ssl=...)``. ``True`` is this
                signature's default, so only ``False`` counts as asked for.
        aws_profile: **Deprecated** (#1436): use
                ``remote=gpio.RemoteOptions(profile=...)``.

    Returns:
        Table containing all partition data combined

    Example:
        >>> import geoparquet_io as gpio
        >>> table = gpio.read_partition('partitioned_output/')
        >>> table = gpio.read_partition('data/quadkey=*/*.parquet')
        >>> table = gpio.read_partition(
        ...     's3://bucket/dataset/', remote=gpio.RemoteOptions(profile='my-aws')
        ... )
    """
    from geoparquet_io.core.duckdb_utils import (
        _wrap_query_with_wkb_conversion,
        describe_query,
        duckdb_type_is_geometry,
        get_duckdb_connection,
        s3_config_scope,
    )
    from geoparquet_io.core.geometry_detection import primary_geometry_column
    from geoparquet_io.core.partition.reader import build_read_parquet_expr
    from geoparquet_io.core.remote import needs_httpfs

    remote = remote_options_from_keywords(
        "read_partition",
        remote,
        aws_profile=aws_profile,
        s3_endpoint=s3_endpoint,
        s3_region=s3_region,
        s3_use_ssl=s3_use_ssl,
    )
    s3_config = remote.resolved()
    path_str = str(path)
    expr = build_read_parquet_expr(
        path_str,
        allow_schema_diff=allow_schema_diff,
        hive_input=hive_input,
    )

    with s3_config_scope(s3_config):
        con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(path_str))
        try:
            query = f"SELECT * FROM {expr}"
            for name, type_ in describe_query(con, query):
                # A CRS-typed GEOMETRY crosses Arrow with its CRS; only a bare one is wrapped.
                if duckdb_type_is_geometry(type_, allow_crs=False):
                    query = _wrap_query_with_wkb_conversion(query, name)

            arrow_table = con.sql(query).arrow().read_all()
        finally:
            con.close()

    # Detect geometry column from the combined table
    geometry_column = primary_geometry_column(arrow_table)

    return Table(arrow_table, geometry_column=geometry_column)


def convert(
    path: str | Path,
    *,
    geometry_column: str = BUILT_GEOMETRY_COLUMN,
    wkt_column: str | None = None,
    lat_column: str | None = None,
    lon_column: str | None = None,
    delimiter: str | None = None,
    skip_invalid: bool = False,
    profile: str | None = None,
    remote: RemoteOptions | None = None,
    layer: str | None = None,
    repair_geometry: bool = True,
    linearize_curves: bool = True,
    max_angle_deg: float | None = None,
    encoding: str | None = None,
    force_2d: bool = False,
) -> Table:
    """
    Convert a geospatial file to a Table.

    Supports: GeoPackage, GeoJSON, Shapefile, FlatGeobuf, FileGDB, CSV/TSV (with WKT or lat/lon).
    Unlike the CLI convert command, this does NOT apply Hilbert sorting by default.
    Chain .sort_hilbert() explicitly if you want spatial ordering.

    Args:
        path: Path to input file (local or S3 URL)
        geometry_column: Requested name for the geometry column (default:
               'geometry'). It is a *request*, and the returned Table carries
               the name actually used. A tabular source (WKT or lat/lon columns)
               honours it, because it aliases the geometry it builds -- unless a
               carried source column already has that name, in which case the
               built one moves aside to ``<name>_1``. A spatial source cannot
               honour it: both of its reads alias ``ST_AsWKB(...) AS geometry``,
               so the Table comes back with ``geometry`` (#1176).
        wkt_column: For CSV or a Parquet file with no geometry column:
               column containing WKT geometry
        lat_column: For CSV or a Parquet file with no geometry column:
               latitude column (auto-detected if not specified)
        lon_column: For CSV or a Parquet file with no geometry column:
               longitude column (auto-detected if not specified)
        delimiter: For CSV: field delimiter (auto-detected if not specified)
        skip_invalid: Skip invalid geometries instead of erroring
        profile: **Deprecated** (#1436), removed in the next minor release: use
               ``remote=gpio.RemoteOptions(profile=...)``. Still honoured, with
               a warning once per process.
        remote: How the source's object store is reached, as one
               :class:`gpio.RemoteOptions` (AWS profile, S3 endpoint, region,
               SSL).
        layer: Layer name for multi-layer formats (GeoPackage, FileGDB). If not specified,
               reads the first/default layer.
        linearize_curves: Stroke curved geometries (CircularString..MultiSurface) into
               their linear equivalents when DuckDB cannot parse them (default: True,
               mirroring repair_geometry). False raises an actionable error instead.
        max_angle_deg: Maximum angular step per stroked arc segment in degrees
               (default: 4.0, GDAL's OGR_ARC_STEPSIZE default).
        encoding: Source text encoding, e.g. ``CP932`` for a Shift_JIS
               shapefile DBF without ``.cpg`` or ``ISO-8859-1`` for a Latin-1
               CSV. A shapefile's ``.cpg`` or DBF language driver id is used
               when this is None. Text that is not UTF-8 and has no encoding
               named raises ``GeoParquetError``. Not for Parquet.
        force_2d: Drop Z and M coordinates (``ST_Force2D``) so a 3D source
               becomes 2D geometry (default: False).

    Returns:
        Table for chaining operations

    Example:
        >>> import geoparquet_io as gpio
        >>> gpio.convert('data.gpkg').sort_hilbert().write('out.parquet')
        >>> gpio.convert('data.csv', lat_column='lat', lon_column='lon').write('out.parquet')
        >>> gpio.convert(
        ...     's3://bucket/data.gpkg', remote=gpio.RemoteOptions(profile='my-aws')
        ... ).write('out.parquet')
        >>> gpio.convert('multilayer.gpkg', layer='buildings').write('buildings.parquet')
        >>> gpio.convert('ehak.shp', encoding='ISO-8859-1').write('ehak.parquet')
        >>> gpio.convert('etak_3d.shp', force_2d=True).write('etak.parquet')
    """
    from geoparquet_io.core.convert import read_spatial_to_arrow

    remote = remote_options_from_keywords("convert", remote, profile=profile)
    # The endpoint and region reach DuckDB through the ambient S3 config, the
    # same channel `gpio convert` activates them on; the profile is also passed
    # explicitly because `read_spatial_to_arrow` hands it to GDAL (#1436).
    with remote.activate():
        arrow_table, detected_crs, geom_col = read_spatial_to_arrow(
            str(path),
            verbose=False,
            wkt_column=wkt_column,
            lat_column=lat_column,
            lon_column=lon_column,
            delimiter=delimiter,
            skip_invalid=skip_invalid,
            profile=remote.profile,
            geometry_column=geometry_column,
            layer=layer,
            repair_geometry=repair_geometry,
            linearize_curves=linearize_curves,
            max_angle_deg=max_angle_deg,
            encoding=encoding,
            force_2d=force_2d,
        )

    return Table(arrow_table, geometry_column=geom_col, crs=detected_crs)


def extract_arcgis(
    service_url: str,
    *,
    token: str | None = None,
    token_file: str | None = None,
    username: str | None = None,
    password: str | None = None,
    portal_url: str | None = None,
    where: str = "1=1",
    bbox: tuple[float, float, float, float] | None = None,
    include_cols: str | None = None,
    exclude_cols: str | None = None,
    limit: int | None = None,
    batch_size: int | None = None,
    max_workers: int = 1,
    output_crs: str | None = None,
    max_allowable_offset: float | None = None,
    repair_geometry: bool = True,
    timeout: float = DEFAULT_TIMEOUT,
) -> Table:
    """
    Extract features from an ArcGIS Feature Service to a Table.

    Downloads features from an ArcGIS REST Feature Service URL
    and creates a Table for further processing.

    Server-side filtering is applied for efficiency:
    - where: SQL WHERE clause pushed to server
    - bbox: Spatial filter pushed to server
    - include_cols: Field selection pushed to server
    - limit: Row limit applied during pagination

    Unlike the CLI extract command, this does NOT apply Hilbert sorting by default.
    Chain .sort_hilbert() explicitly if you want spatial ordering.

    Args:
        service_url: ArcGIS Feature Service URL with layer ID
            (e.g., https://services.arcgis.com/.../FeatureServer/0)
        token: Pre-generated authentication token
        token_file: Path to file containing token
        username: ArcGIS Online/Enterprise username
        password: ArcGIS Online/Enterprise password
        portal_url: Enterprise portal URL for token generation
        where: SQL WHERE clause to filter features (default: "1=1" = all)
        bbox: Bounding box filter (xmin, ymin, xmax, ymax) in WGS84
        include_cols: Comma-separated column names to include (server-side)
        exclude_cols: Comma-separated column names to exclude (client-side)
        limit: Maximum number of features to return
        batch_size: Features requested per page. Default None pages at the
            server's advertised maxRecordCount, capped at 2000. Lower it for
            layers the server cannot serialize a full page of (JSON error 500,
            or a request timeout). Must be a positive integer.
        max_workers: Number of concurrent requests (1 = sequential, 2-3 recommended)
        output_crs: Preserve native CRS. 'native' uses the layer's advertised SR,
            or pass an EPSG code (e.g. EPSG:25830). Default None reprojects to WGS84.
        max_allowable_offset: Server-side geometry generalization tolerance, in
            output-CRS units (degrees on the default WGS84 path).
        timeout: Per-request HTTP timeout in seconds (default 60). Increase for
            layers with very large/complex geometries that are slow to serialize.

    Returns:
        Table for chaining operations

    Example:
        >>> import geoparquet_io as gpio
        >>> # Extract all features
        >>> gpio.extract_arcgis('https://services.arcgis.com/.../FeatureServer/0') \\
        ...     .sort_hilbert() \\
        ...     .write('output.parquet')
        >>>
        >>> # Extract with server-side filtering
        >>> gpio.extract_arcgis(url, bbox=(-122.5, 37.5, -122.0, 38.0), limit=1000) \\
        ...     .add_bbox() \\
        ...     .write('output.parquet')
        >>>
        >>> # Extract large dataset with parallel fetching
        >>> gpio.extract_arcgis(url, limit=100000, max_workers=3) \\
        ...     .write('output.parquet')
    """
    from geoparquet_io.core.arcgis import ArcGISAuth, arcgis_to_table

    auth = None
    if any([token, token_file, username, password]):
        auth = ArcGISAuth(
            token=token,
            token_file=token_file,
            username=username,
            password=password,
            portal_url=portal_url,
        )

    arrow_table = arcgis_to_table(
        service_url=service_url,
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

    # exclude_cols="geometry" leaves an attribute table with no geo block
    # (#966): report no geometry column, so write() emits plain Parquet on every
    # strategy instead of asking the writer for a column that is not there.
    return Table(arrow_table, geometry_column=_surviving_geometry_column(None, arrow_table))


def _asked_true(flag: bool) -> bool | None:
    """A boolean keyword's value, or None when it is still its ``False`` default.

    The deprecated flags keep their declared ``False``, so the CLI flag and the
    Python parameter still declare the same default (#1436).
    """
    return flag or None


def _asked_fields(write: WriteOptions) -> set[str]:
    """The fields of *write* a caller asked for: every one that is not None.

    ``write_strategy="auto"`` is the documented spelling of None, so it is not asked.
    ``remote`` is never None -- an empty ``RemoteOptions()`` is its "not asked"
    (#1436) -- so it is asked for exactly when something in it is.
    """
    return {
        f.name
        for f in dataclasses.fields(write)
        if getattr(write, f.name) is not None
        and not (f.name == "write_strategy" and write.write_strategy == "auto")
        and not (f.name == "remote" and not write.remote)
    }


def _merge_write_options(options: object, arguments: dict[str, Any]) -> WriteOptions:
    """``Table.write``'s one ``WriteOptions``: *options* with the write keywords merged in.

    *arguments* is the call's ``locals()``; a keyword left at None was not given.
    The deprecated ``profile=`` is folded into ``remote=`` here rather than in
    ``write`` itself, so the warning still names ``Table.write`` (the level is
    counted, not fixed) and ``write`` keeps forwarding nothing but its own
    signature.
    """
    if options is not None and not isinstance(options, WriteOptions):
        raise TypeError(
            f"Table.write() takes a WriteOptions as its second argument, got "
            f"{type(options).__name__} {options!r}; pass a format by keyword: "
            f"format={options!r}"
        )
    base = options or WriteOptions()
    keywords = {
        f.name: arguments[f.name]
        for f in dataclasses.fields(WriteOptions)
        if arguments[f.name] is not None
    }
    # Both spellings still reach the store; naming the profile twice raises.
    # `or None`: nothing asked for must not overwrite a `remote` in *options*.
    wrote_profile = keywords.pop("profile", None)
    remote = (
        remote_options_from_keywords(
            "Table.write", keywords.pop("remote", None), profile=wrote_profile
        )
        or None
    )
    if remote is not None:
        keywords["remote"] = remote

    both = sorted(_asked_fields(base) & keywords.keys())
    if both:
        # Named as the caller wrote it: `Table.write(profile=)` sets `remote`,
        # and quoting the field sends them looking for a keyword their call
        # does not have.
        named = ", ".join(
            "profile" if name == "remote" and wrote_profile is not None else name for name in both
        )
        raise TypeError(
            f"Table.write() got {named} both in options and as a keyword; "
            "set each field in one place"
        )
    return dataclasses.replace(base, **keywords)


class Table:
    """
    Fluent wrapper around PyArrow Table for GeoParquet operations.

    Provides chainable methods for common transformations:
    - add_bbox(): Add bounding box column
    - add_quadkey(): Add quadkey column
    - sort_hilbert(): Reorder by Hilbert curve
    - sort_str(): Reorder with Sort-Tile-Recursive packing
    - extract(): Filter columns and rows

    All methods return a new Table, preserving immutability.

    Example:
        >>> table = gpio.read('input.parquet')
        >>> result = table.add_bbox().sort_hilbert()
        >>> result.write('output.parquet')
    """

    def __init__(
        self,
        table: pa.Table,
        geometry_column: str | None = None,
        crs: dict | str | None = None,
    ):
        """
        Create a Table wrapper.

        Args:
            table: PyArrow Table containing GeoParquet data
            geometry_column: Name of geometry column (auto-detected if None)
            crs: CRS detected at read time (PROJJSON dict or string), used as a
                fallback when the Arrow table itself carries no CRS. Spatial
                sources read through DuckDB arrive as bare WKB with no embedded
                CRS, so without this hint the written GeoParquet silently
                claimed OGC:CRS84 for projected data (issue #625).
        """
        self._table = table
        from geoparquet_io.core.geometry_detection import primary_geometry_column

        # A Table may hold a name its table lacks (a derived table, #1176):
        # ``write()`` refuses it through ``resolve_geometry_column`` and names
        # what the table has, so only the unnamed case is answered here.
        self._geometry_column = (
            geometry_column if geometry_column is not None else primary_geometry_column(table)
        )
        # Auto-version hint captured at read time (see read()): pq.read_table
        # demotes native geometry columns to plain binary when geoarrow isn't
        # registered, so the table alone can't always tell a native-geo-only
        # source from generic WKB. None when the table wasn't read from a file.
        self._auto_version_hint: str | None = None
        # The file this Table is a view of, set by read() only, with the
        # size and mtime it had then. `check_*` measures this file rather than
        # a re-write of the rows (#1060). Not carried through _wrap: a
        # transformed table is different bytes.
        self._source_path: str | None = None
        self._source_stat: tuple[int, int] | None = None
        self._crs_hint: dict | str | None = crs

    _KEEP_CRS_HINT = object()

    def _wrap(
        self,
        table: pa.Table,
        geometry_column: str | None,
        crs: dict | str | None | object = _KEEP_CRS_HINT,
    ) -> Table:
        """Build a derived Table, carrying the read-time hints forward.

        Chained operations (add_bbox, sort_hilbert, ...) produce new Arrow
        tables that still contain no embedded CRS, so the CRS hint (and the
        auto-version hint) must survive the chain to reach write(). An
        operation that changes the CRS (reproject) passes ``crs=`` explicitly
        so the hint never mislabels transformed coordinates.
        """
        # The sentinel default widens `crs` to `object`; past the identity test
        # only the declared CRS shapes remain, which the cast states.
        hint = self._crs_hint if crs is Table._KEEP_CRS_HINT else cast("dict | str | None", crs)
        derived = Table(table, geometry_column=geometry_column, crs=hint)
        derived._auto_version_hint = self._auto_version_hint
        # `_source_path` is deliberately not carried: a derived table is
        # different bytes, so its checks are prospective.
        return derived

    def _wrap_geographic(self, table: pa.Table, geometry_column: str | None) -> Table:
        """Wrap new grid or admin boundaries in their output CRS, not the source CRS."""
        return self._wrap(table, geometry_column, crs="OGC:CRS84" if geometry_column else None)

    @classmethod
    def from_bigquery(
        cls,
        table_id: str | None = None,
        *,
        sql: str | None = None,
        project: str | None = None,
        credentials_file: str | None = None,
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
    ) -> Table:
        """
        Read data from a BigQuery table.

        Uses DuckDB's BigQuery extension with the Storage Read API for
        efficient Arrow-based scanning with filter pushdown.

        Native GEOGRAPHY columns are automatically detected and converted
        with spherical edges. VARCHAR columns containing WKT or GeoJSON
        can be parsed by specifying geography_column and geometry_format.

        Args:
            table_id: Fully qualified BigQuery table ID
                (project.dataset.table). Omit it when ``sql`` is given.
            sql: GoogleSQL to run as the source, in place of ``table_id``.
                For what ``where`` cannot express -- a window function, a
                join, a GROUP BY. Must be a single SELECT or WITH query.
                Requires ``project``, and is mutually exclusive with every
                argument that shapes the query
                (``where``, ``bbox``, ``bbox_mode``, ``bbox_threshold``,
                ``limit``, ``columns``, ``exclude_columns``): the statement
                says all of that itself. Filter inside it -- a query job
                materializes its whole result first, so an unfiltered
                statement over a large relation fails with "Response too
                large to return".
            project: GCP project ID (overrides project in table_id if set;
                required with ``sql``)
            credentials_file: Path to service account JSON file
            where: SQL WHERE clause for filtering (BigQuery SQL syntax)
            bbox: Bounding box for spatial filter as "minx,miny,maxx,maxy"
            bbox_mode: Filtering mode - "auto" (default), "server", or "local"
            bbox_threshold: Row count threshold for auto mode (default: 500000)
            limit: Maximum rows to extract
            columns: Columns to include (None or [] = all; a blank entry raises)
            exclude_columns: Columns to exclude (a blank entry raises)
            geography_column: Column containing geometry data. Auto-detected
                for native GEOGRAPHY columns. Specify to parse VARCHAR columns.
            geometry_format: Format of VARCHAR geometry ("wkt" or "geojson")
            edges: Edge interpretation, one of ``edges.EDGES``: ``"planar"``,
                ``"spherical"`` or an ellipsoidal algorithm. Native GEOGRAPHY
                columns default to "spherical", VARCHAR to "planar".

        Returns:
            Table for chaining operations

        Raises:
            FileNotFoundError: If credentials_file doesn't exist
            RuntimeError: If BigQuery query fails

        Note:
            A view, materialized view or external table is read with a
            BigQuery query job rather than the Storage Read API, which serves
            physical tables only. gpio detects this from BigQuery's refusal on
            the read and retries automatically. The job is billed by bytes
            scanned, and ``where``, ``bbox`` and ``limit`` are pushed into it
            rather than applied afterwards, so filter a large view or the job
            can fail with "Response too large to return". So are the selected
            columns. On a view ``where`` runs as GoogleSQL, so only bare column
            names, plain single-quoted strings and no comments are accepted.

        Example:
            >>> import geoparquet_io as gpio
            >>> table = gpio.Table.from_bigquery('myproject.geodata.buildings')
            >>> table.write('output.parquet')

            >>> # With filtering
            >>> table = gpio.Table.from_bigquery(
            ...     'myproject.geodata.buildings',
            ...     where="area_sqm > 1000",
            ...     columns=['id', 'name', 'geography'],
            ...     limit=10000
            ... )

            >>> # Parse VARCHAR column as WKT geometry
            >>> table = gpio.Table.from_bigquery(
            ...     'myproject.dataset.table',
            ...     geography_column='geometry',
            ...     geometry_format='wkt'
            ... )

            >>> # Run your own GoogleSQL instead of reading a table
            >>> table = gpio.Table.from_bigquery(
            ...     sql="SELECT name, geog FROM `p.d.t` QUALIFY ROW_NUMBER() "
            ...         "OVER (PARTITION BY id ORDER BY version DESC) = 1",
            ...     project='myproject',
            ... )
        """
        from geoparquet_io.core.column_selection import join_column_list
        from geoparquet_io.core.extract_bigquery import extract_bigquery

        # Convert the list arguments to the comma-separated options the core
        # takes. See ops.read_bigquery: the check belongs inside the join, not
        # beside it, because [""] joining to "" is exactly #992.
        include_cols = join_column_list(columns, "columns")
        exclude_cols = join_column_list(exclude_columns, "exclude_columns")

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
            raise RuntimeError(
                f"Failed to read from BigQuery: {table_id or sql}. "
                "Possible causes: (1) Authentication/credentials issue - verify your service "
                "account has BigQuery Data Viewer role or check gcloud auth; "
                "(2) Table not found - verify the table_id format (project.dataset.table)."
            )

        return cls(arrow_table)

    @classmethod
    def polygonize(
        cls,
        input_raster: str,
        band: int = 1,
        values: list[float] | None = None,
        value_column: str = "value",
        nodata: float | None = None,
        use_mask: bool = True,
        repair_geometry: bool = True,
    ) -> Table:
        """
        Create a Table by polygonizing a categorical raster band (contourrs).

        Requires the ``raster`` extra (``pip install 'geoparquet-io[raster]'``;
        contourrs needs Python >= 3.12).

        Args:
            input_raster: Path to the raster (anything rasterio can open)
            band: Raster band to polygonize (default: 1)
            values: Pixel values to keep (default: every class)
            value_column: Name of the class attribute column (default: 'value')
            nodata: Nodata value to exclude (default: the raster's own tag)
            use_mask: Honor the raster's mask/nodata (default: True)
            repair_geometry: Repair the self-touching rings contourrs emits
                where a region pinches to one pixel corner (default: True).
                The count is reported either way; see ``ops.polygonize``.

        Returns:
            Table with one feature per contiguous class region

        Example:
            >>> import geoparquet_io as gpio
            >>> gpio.Table.polygonize('landcover.tif').write('landcover.parquet')
        """
        from geoparquet_io.core.process.raster.polygonize import polygonize_raster

        return cls(
            polygonize_raster(
                input_raster,
                band=band,
                values=values,
                value_column=value_column,
                nodata=nodata,
                use_mask=use_mask,
                repair_geometry=repair_geometry,
            )
        )

    @classmethod
    def contour(
        cls,
        input_raster: str,
        levels: list[float] | None = None,
        interval: float | None = None,
        base: float = 0.0,
        band: int = 1,
        nodata: float | None = None,
        use_mask: bool = True,
        min_column: str = "min",
        max_column: str = "max",
    ) -> Table:
        """
        Create a Table of filled contour bands from an elevation raster.

        Requires the ``raster`` extra (``pip install 'geoparquet-io[raster]'``;
        contourrs needs Python >= 3.12).

        Args:
            input_raster: Path to the raster (anything rasterio can open)
            levels: Explicit break values; or use interval
            interval: Generate breaks every N units from ``base``
                (mutually exclusive with levels)
            base: Offset for interval breaks (default: 0.0)
            band: Raster band to contour (default: 1)
            nodata: Nodata value to exclude (default: the raster's own tag)
            use_mask: Honor the raster's mask/nodata (default: True)
            min_column: Column name for each band's lower break
            max_column: Column name for each band's upper break

        Returns:
            Table with one feature per contour band polygon

        Example:
            >>> import geoparquet_io as gpio
            >>> gpio.Table.contour('dem.tif', interval=100).write('contours.parquet')
        """
        from geoparquet_io.core.process.raster.contour import contour_raster

        return cls(
            contour_raster(
                input_raster,
                levels=levels,
                interval=interval,
                base=base,
                band=band,
                nodata=nodata,
                use_mask=use_mask,
                min_column=min_column,
                max_column=max_column,
            )
        )

    @classmethod
    def from_wfs(
        cls,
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
    ) -> Table:
        """
        Create Table from WFS layer.

        Uses DuckDB's native HTTP streaming for fast extraction. For very large
        datasets (1M+ features), use max_workers > 1 to enable parallel pagination.

        Args:
            service_url: WFS service URL
            typename: Feature type name (e.g., 'cities' or 'ns:cities')
            version: WFS version ('auto', '2.0.0', '1.1.0', '1.0.0'). Default 'auto'
                tries 2.0.0, then 1.1.0, then 1.0.0.
            bbox: Optional bounding box filter (xmin, ymin, xmax, ymax), x,y, in the
                CRS requested from the layer (output_crs, else EPSG:4326, else the
                layer's default CRS). It is not reprojected. When it looks like
                lon/lat on a projected layer, or matches nothing, a warning prints
                the box reprojected into the layer CRS as a hint.
            limit: Maximum features to fetch
            max_workers: Parallel requests for large datasets (default: 1)
            page_size: Features per page when using parallel mode (default: 100000)
            axis_order: Bbox axis order ('auto', 'xy', 'latlon'). Pass the bbox
                x,y. 'auto' sends it in the form every server reads alike, CRS84
                for lon/lat and lat,lon with the EPSG URN for other lat,lon CRSs
                (EPSG:4258). 'xy' always sends x,y with the short EPSG:<code>
                label (CRS84 for lon/lat). 'latlon' also sends a lon/lat bbox
                lat,lon, for servers such as ArcGIS WFS that read every 4326 bbox
                that way. Ignored on WFS 1.0.0, which reads x,y.
            strict_crs: If True, fail when the server returns a different CRS than
                requested. If False (default), warn and use the server's actual
                CRS. The CRS the server declares in its GeoJSON response is
                authoritative; gpio never guesses from coordinates when the
                server states it (#499).
            auto_tile: Automatically subdivide into spatial tiles when the server
                caps responses (maxFeatures or startIndex limits). Matches the CLI
                default; setting it False accepts silently truncated results
                (default: True)

        Returns:
            Table for chaining operations

        Example:
            >>> import geoparquet_io as gpio
            >>> gpio.Table.from_wfs('https://geo.example.com/wfs', 'cities').add_bbox().write('cities.parquet')
            >>> # Accept whatever a capped server returns, without tiling:
            >>> gpio.Table.from_wfs('https://geo.example.com/wfs', 'parcels', auto_tile=False)
        """
        from geoparquet_io.core.wfs import wfs_to_table

        table = wfs_to_table(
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
        )
        return cls(table)

    def _format_crs_display(self, crs: dict | str | None) -> str:
        """Format CRS for human-readable display."""
        if crs is None:
            return "OGC:CRS84 (default)"
        if isinstance(crs, dict) and "id" in crs:
            crs_id = crs["id"]
            if isinstance(crs_id, dict):
                return f"{crs_id.get('authority', 'EPSG')}:{crs_id.get('code', '?')}"
            return str(crs_id)
        return str(crs)

    @property
    def table(self) -> pa.Table:
        """Get the underlying PyArrow Table."""
        return self._table

    @property
    def geometry_column(self) -> str | None:
        """Get the geometry column name."""
        return self._geometry_column

    @property
    def num_rows(self) -> int:
        """Get number of rows in the table."""
        rows: int = self._table.num_rows
        return rows

    @property
    def column_names(self) -> list[str]:
        """Get list of column names."""
        names: list[str] = self._table.column_names
        return names

    @property
    def crs(self) -> dict | str | None:
        """
        Get the Coordinate Reference System (CRS) of the geometry column.

        Returns CRS as a PROJJSON dict (full definition) or string identifier.
        Returns None if no CRS is specified, which means OGC:CRS84 by default
        per the GeoParquet specification.

        Returns:
            PROJJSON dict, string identifier, or None (OGC:CRS84 default)

        Example:
            >>> table = gpio.read('data.parquet')
            >>> print(table.crs)  # e.g., {'id': {'authority': 'EPSG', 'code': 4326}, ...}
        """
        from geoparquet_io.core.crs_utils import crs_of

        embedded: dict | str | None = crs_of(self._table, geometry_column=self._geometry_column)
        if embedded is not None:
            return embedded
        return self._crs_hint

    @property
    def bounds(self) -> tuple[float, float, float, float] | None:
        """
        Get the bounding box of all geometries in the table.

        Returns a tuple of (xmin, ymin, xmax, ymax) representing the
        total extent of all geometries.

        Returns:
            Tuple of (xmin, ymin, xmax, ymax) or None if empty/error

        Example:
            >>> table = gpio.read('data.parquet')
            >>> print(table.bounds)  # e.g., (-122.5, 37.5, -122.0, 38.0)
        """
        return _calculate_bounds_from_table(self._table, self._geometry_column)

    @property
    def schema(self) -> pa.Schema:
        """
        Get the PyArrow schema of the table.

        Returns:
            PyArrow Schema object

        Example:
            >>> table = gpio.read('data.parquet')
            >>> for field in table.schema:
            ...     print(f"{field.name}: {field.type}")
        """
        return self._table.schema

    @property
    def source_path(self) -> str | None:
        """
        The file this Table was read from, or None.

        ``gpio.read(path)`` sets it (as an absolute path for a local file).
        A Table built in memory, read with ``columns=`` or ``filters=``, or
        derived by an operation that changes it has none: it is no longer a
        view of a file. A no-op (``head(n)``/``tail(n)`` with
        ``n >= num_rows``, or ``extract()`` with no filter and
        ``repair_geometry=False``) returns the same Table, source included.
        ``check_*`` and ``validate()`` measure this file when it is still the
        one that was read; if it has been replaced or removed since, or it is
        a remote URL, they answer prospectively instead.

        Returns:
            Path string or None

        Example:
            >>> gpio.read('data.parquet').source_path
            '/abs/path/data.parquet'
            >>> gpio.read('data.parquet').sort_hilbert().source_path is None
            True
        """
        return self._source_path

    def _remember_source(self, path: str) -> None:
        from geoparquet_io.core.remote import is_remote_url

        if is_remote_url(path):
            self._source_path = path
            return
        self._source_path = os.path.abspath(path)
        stat = os.stat(self._source_path)  # the file was just read, so it is there
        self._source_stat = (stat.st_size, stat.st_mtime_ns)

    def _measurable_source(self) -> str | None:
        """The source file, if it is local and still the bytes this Table was read from."""
        from geoparquet_io.core.remote import is_remote_url

        if self._source_path is None or is_remote_url(self._source_path):
            return None
        try:
            stat = os.stat(self._source_path)
        except OSError:
            stat = None
        if stat is None or (stat.st_size, stat.st_mtime_ns) != self._source_stat:
            warn(
                f"{self._source_path} has changed since it was read; "
                "checking the rows in memory instead"
            )
            return None
        return self._source_path

    @property
    def geoparquet_version(self) -> str | None:
        """
        Get the GeoParquet version the file declares.

        Returns the ``geo.version`` string exactly as the metadata carries it
        (e.g., '1.0.0', '1.1.0', '2.0.0'), or None when there is no GeoParquet
        metadata: the same fact ``gpio inspect summary`` reports. The version
        ``write()`` stamps on output is a different question (1.x inputs are
        written as 1.1) and is answered by ``write()`` itself.

        Returns:
            Version string or None

        Example:
            >>> table = gpio.read('data.parquet')
            >>> print(table.geoparquet_version)  # e.g., '1.0.0'
        """
        from geoparquet_io.core.geo_metadata import geo_info_from_metadata

        version: str | None = geo_info_from_metadata(self._table.schema.metadata)["version"]
        return version

    def info(self, verbose: bool = True) -> dict | None:
        """
        Print or return summary information about the Table.

        When verbose=True, prints a formatted summary to stdout.
        When verbose=False, returns a dictionary with all metadata.

        Args:
            verbose: If True, print to stdout and return None.
                     If False, return dict with metadata.

        Returns:
            dict with metadata if verbose=False, else None

        Example:
            >>> table = gpio.read('data.parquet')
            >>> table.info()
            Table: 766 rows, 6 columns
            Geometry: geometry
            CRS: OGC:CRS84 (default)
            Bounds: [-122.500000, 37.500000, -122.000000, 38.000000]
            GeoParquet: 1.1

            >>> info_dict = table.info(verbose=False)
            >>> print(info_dict['rows'])
            766
        """
        info_dict = {
            "rows": self.num_rows,
            "columns": len(self.column_names),
            "column_names": list(self.column_names),
            "geometry_column": self._geometry_column,
            "crs": self.crs,
            "bounds": self.bounds,
            "geoparquet_version": self.geoparquet_version,
        }

        if not verbose:
            return info_dict

        # Print formatted summary
        print(f"Table: {self.num_rows:,} rows, {len(self.column_names)} columns")
        print(f"Geometry: {self._geometry_column}")
        print(f"CRS: {self._format_crs_display(self.crs)}")

        # Format bounds
        bounds = self.bounds
        if bounds:
            print(f"Bounds: [{bounds[0]:.6f}, {bounds[1]:.6f}, {bounds[2]:.6f}, {bounds[3]:.6f}]")

        # GeoParquet version
        version = self.geoparquet_version
        if version:
            print(f"GeoParquet: {version}")

        return None

    def to_arrow(self) -> pa.Table:
        """
        Convert to PyArrow Table.

        Returns:
            The underlying PyArrow Table
        """
        return self._table

    def write(
        self,
        path: str | Path,
        options: WriteOptions | None = None,
        *,
        format: str | None = None,
        compression: str | None = None,
        compression_level: int | None = None,
        row_group_size_mb: float | None = None,
        row_group_rows: int | None = None,
        geoparquet_version: str | None = None,
        write_strategy: str | None = None,
        memory_limit: str | None = None,
        profile: str | None = None,
        remote: RemoteOptions | None = None,
        verbose: bool = False,
        # Format-specific options
        overwrite: bool = False,
        layer_name: str | None = None,
        include_wkt: bool = True,
        include_bbox: bool = True,
        encoding: str = "UTF-8",
        precision: int = 7,
        write_bbox: bool = False,
        id_field: str | None = None,
        pretty: bool = False,
        keep_crs: bool = False,
        bbox: str | tuple[float, float, float, float] | None = None,
        geometry: str | None = None,
        where: str | None = None,
        use_first_geometry: bool = False,
    ) -> Path:
        """
        Write the table to any format (GeoParquet, GeoPackage, FlatGeobuf, CSV, Shapefile, GeoJSON).

        Supports both local paths and cloud URLs (s3://, gs://, etc.).
        Format is auto-detected from file extension unless explicitly specified.

        Args:
            path: Output file path (local or cloud URL)
            options: How to write GeoParquet, as one :class:`gpio.WriteOptions`.
                The write keywords below (``compression`` through ``profile``)
                merge into it; naming one field both there and as a keyword is
                a ``TypeError``. Every argument after it is keyword-only.
            format: Override format detection ('parquet', 'geopackage', 'flatgeobuf',
                    'csv', 'shapefile', 'geojson'). Default: auto-detect from extension
            compression: Compression type for GeoParquet (ZSTD, GZIP, BROTLI, LZ4, SNAPPY, UNCOMPRESSED)
            compression_level: Compression level for GeoParquet
            row_group_size_mb: Target row group size in MB for GeoParquet
            row_group_rows: Rows per row group for GeoParquet. Resolved through
                the same write facade the CLI uses, so the number that lands is
                the number ``gpio sort --row-group-size`` would land: ``None``
                means 49,152, and a request above one 2,048-row writer vector is
                snapped to a whole vector (50,000 → 49,152). Before that this
                path handed the writer the raw value and 50,000 became 51,200,
                outside the band ``gpio check optimization`` scores (#971).
            geoparquet_version: GeoParquet version (1.0, 1.1, 1.1-geoarrow, 2.0, or None to preserve).
                1.1-geoarrow converts geometry from any input to native GeoArrow nested-coordinate
                encoding and omits the bbox column; columns with incompatible mixed types fall back to WKB.
            write_strategy: Write strategy for GeoParquet ('in-memory', 'streaming',
                           'duckdb-kv', 'disk-rewrite', or 'auto'). Default
                           ('auto'): 'duckdb-kv'
            memory_limit: DuckDB memory cap for the write, e.g. '2GB' (the
                duckdb-kv and disk-rewrite strategies write the table through
                DuckDB; in-memory and streaming write it with pyarrow alone).
                Default: gpio's ceiling-based default
            profile: **Deprecated** (#1436), removed in the next minor release:
                use ``remote=gpio.RemoteOptions(profile=...)``. Still honoured,
                with a warning once per process.
            remote: How the destination's object store is reached, as one
                :class:`gpio.RemoteOptions` (AWS profile, S3 endpoint, region,
                SSL). The same object ``gpio publish upload`` and
                ``Table.upload`` take, so one value serves the whole chain.
            overwrite: Overwrite existing file (GeoPackage, Shapefile)
            layer_name: Layer name for GeoPackage (default: the output file stem)
            include_wkt: Include WKT geometry column for CSV (default: True)
            include_bbox: Include bbox column for CSV (default: True)
            encoding: Character encoding for Shapefile (default: 'UTF-8')
            precision: Coordinate precision for GeoJSON (default: 7)
            write_bbox: Include bbox property for GeoJSON features (default: False)
            id_field: Field to use as feature 'id' for GeoJSON
            pretty: Pretty-print GeoJSON output (default: False)
            keep_crs: Keep original CRS for GeoJSON instead of WGS84 (default: False)
            bbox: Bounding box row filter for GeoPackage/FlatGeobuf/CSV,
                (xmin, ymin, xmax, ymax) or "xmin,ymin,xmax,ymax"; prunes on
                the bbox covering column when the table has one
            geometry: Geometry row filter for GeoPackage/FlatGeobuf/CSV:
                GeoJSON or WKT text, or @filepath
            where: DuckDB WHERE clause row filter for GeoPackage/FlatGeobuf/CSV
            use_first_geometry: Use the first geometry when ``geometry`` is a
                FeatureCollection with several

        Returns:
            Path to written file (local temp path if uploaded to cloud)

        Raises:
            TypeError: If ``options`` is not a ``WriteOptions`` (a format passed
                positionally), or a field is set both there and as a keyword.
            InvalidParameterError: If a GeoParquet write option is set for
                another format, which would ignore it. Also if this table's geometry column name is not a
                column of the table -- a stale or mistyped name. Every output
                format and every write strategy refuses it the same way, rather
                than one crashing, one writing a `geo` block naming a column the
                file does not have, one silently writing plain Parquet and the
                GDAL formats ignoring the name altogether (#1176).

        Examples:
            >>> table.write('output.parquet')              # GeoParquet (auto-detect)
            >>> table.write('output.gpkg')                 # GeoPackage (auto-detect)
            >>> table.write('output.geojson')              # GeoJSON (auto-detect)
            >>> table.write('s3://bucket/output.fgb')      # FlatGeobuf to S3
            >>> table.write('output.dat', format='csv')    # Explicit format
            >>> table.write('out.parquet', gpio.WriteOptions(compression='GZIP'))
        """
        # The deprecated `profile=` is folded into `remote=` by the merge, so
        # the warning names this method rather than `WriteOptions` (#1436) and
        # nothing but this signature is forwarded.
        write = _merge_write_options(options, locals())

        # Above the format dispatch, so every format refuses a stale geometry
        # name alike. Below it, only `.parquet` did: the GDAL writers re-detect
        # the geometry themselves, so `.gpkg`/`.geojson`/`.fgb`/`.csv` ignored the
        # typo and wrote a file (#1176).
        self._require_geometry_column_present()

        # Detect format from extension if not explicitly provided
        # Normalize to lowercase for case-insensitive comparison
        detected_format = format.lower() if format else self._detect_format(path)

        # Same principle as the geometry-name check above (#1176): a filter
        # the writer cannot honor must refuse, not silently write every row
        # under the subset's filename.
        filters_requested = (
            bbox is not None or geometry is not None or where is not None or use_first_geometry
        )
        if filters_requested and detected_format not in ("geopackage", "flatgeobuf", "csv"):
            from geoparquet_io.core.exceptions import InvalidParameterError

            raise InvalidParameterError(
                "bbox/geometry/where/use_first_geometry",
                f"row filters are not supported for {detected_format} output; "
                "they apply to geopackage, flatgeobuf and csv",
            )
        if geometry is not None:
            from geoparquet_io.core.extract import refuse_cli_only_geometry_forms

            refuse_cli_only_geometry_forms(geometry)

        # Handle GeoParquet format
        if detected_format == "parquet":
            return self._write_geoparquet(path, write, verbose=verbose)

        # Same principle again: a GeoParquet knob on another format used to be
        # dropped without a word, so `.csv` "written with GZIP" was not (#761).
        ignored = _asked_fields(write) - {"profile", "remote"}
        if ignored:
            from geoparquet_io.core.exceptions import InvalidParameterError

            raise InvalidParameterError(
                "/".join(sorted(ignored)),
                f"applies to GeoParquet output only, not {detected_format}",
            )

        # Handle other formats
        return self._write_format(
            path,
            detected_format,
            remote=write.remote_access(),
            overwrite=overwrite,
            layer_name=layer_name,
            include_wkt=include_wkt,
            include_bbox=include_bbox,
            encoding=encoding,
            precision=precision,
            write_bbox=write_bbox,
            id_field=id_field,
            pretty=pretty,
            keep_crs=keep_crs,
            bbox=bbox,
            geometry=geometry,
            where=where,
            use_first_geometry=use_first_geometry,
        )

    @staticmethod
    def _detect_format(path: str | Path) -> str:
        """Detect output format from file extension."""
        from pathlib import Path as PathLib

        from geoparquet_io.core.format_writers import EXTENSION_TO_FORMAT

        detected = EXTENSION_TO_FORMAT.get(PathLib(path).suffix.lower(), "geoparquet")
        # write() spells GeoParquet "parquet"; an unknown suffix defaults to it.
        return "parquet" if detected == "geoparquet" else detected

    def _require_geometry_column_present(self) -> None:
        """Refuse a write whose named geometry column is not in the table (#1176).

        Each of the four write strategies failed differently on a name the table
        does not carry -- duckdb-kv and disk-rewrite with a bare ``KeyError``,
        streaming with a ``geo`` block naming the missing column, in-memory by
        writing plain Parquet and saying nothing -- so the same mistake produced
        a crash, an invalid file or a silently geometry-less one depending on a
        parameter unrelated to it. The check is here, above the dispatch, so all
        four agree, and it names the columns the table does have because the
        cause is almost always a stale or mistyped name.

        Called from :meth:`write` above the format dispatch -- the GDAL writers
        re-detect the geometry themselves, so they ignored the stale name while
        ``.parquet`` raised (#1176) -- and again from :meth:`_write_geoparquet`,
        which the prospective-check path calls without going through ``write``.

        ``None`` is not a wrong name: a table with no geometry writes plain
        Parquet deliberately.
        """
        if self._geometry_column is None:
            return
        from geoparquet_io.core.geometry_detection import resolve_geometry_column

        resolve_geometry_column(self._table, self._geometry_column, where="the table")

    def _write_geoparquet(
        self, path: str | Path, write: WriteOptions, verbose: bool = False
    ) -> Path:
        """Write table to GeoParquet format (supports local and cloud)."""
        from pathlib import Path as PathLib

        import pyarrow as pa

        from geoparquet_io.core.parquet_writer import (
            note_duckdb_copy_rounding,
            resolve_row_group_rows_for_table,
        )
        from geoparquet_io.core.remote import is_remote_url
        from geoparquet_io.core.upload import upload
        from geoparquet_io.core.write_strategies import WriteStrategy

        self._require_geometry_column_present()
        # "auto" is duckdb-kv here, the strategy Table.write always defaulted to.
        write_strategy = (
            "duckdb-kv" if write.write_strategy in (None, "auto") else write.write_strategy
        )

        # The facade's row-group decision, so the Python API and the CLI agree
        # about what a number means. This path called the write strategy
        # directly, so `row_group_rows=50000` reached the writer unaligned and
        # landed at 51,200 while the identical `gpio sort --row-group-size
        # 50000` wrote 49,152 (#971), and passing nothing at all inherited
        # DuckDB's 122,880. The parameter name travels with the call so a
        # rejected value blames `row_group_rows`, not a CLI flag this caller
        # never typed. An MB target is measured on this table here, once, so
        # the four strategies write the same groups for it (#1215).
        row_group_size_mb = write.row_group_size_mb
        row_group_rows = resolve_row_group_rows_for_table(
            self._table,
            write.row_group_rows,
            row_group_size_mb,
            param_name="row_group_rows",
            mb_param_name="row_group_size_mb",
        )

        # Auto mode: resolve to a concrete version with the same decision the
        # CLI uses (native-geo-only → 2.0), falling back to the hint captured
        # at read() time, then the default. Passing a concrete version keeps
        # output self-consistent (a None version made duckdb-kv keep the native
        # GEOMETRY logical type while stamping 1.1.0/WKB geo metadata).
        from geoparquet_io.core.parquet_writer import resolve_output_geoparquet_version

        geoparquet_version = resolve_output_geoparquet_version(
            write.geoparquet_version,
            table=self._table,
            source_version=self._auto_version_hint,
            verbose=verbose,
        )

        path_str = str(path)
        is_remote = is_remote_url(path_str)

        # For remote destinations, write to temp file first
        if is_remote:
            local_path = PathLib(scratch_path(prefix="gpio_write_"))
        else:
            local_path = PathLib(path)

        # No AWS_PROFILE env mutation: profile= is handed straight to upload(),
        # which resolves the credentials for it explicitly, so a library call
        # never rewrites the host process environment.
        try:
            # 1.1-geoarrow produces native GeoArrow encoding from WKB geometry, which
            # requires the streaming strategy (duckdb-kv COPY TO can only emit WKB).
            # Already-native nested geometry is left on the default strategy.
            if geoparquet_version == "1.1-geoarrow" and self._geometry_column:
                geom_field = self._table.schema.field(self._geometry_column)
                geom_type = geom_field.type
                is_wkb = (
                    pa.types.is_binary(geom_type)
                    or pa.types.is_large_binary(geom_type)
                    or getattr(geom_type, "extension_name", "") == "geoarrow.wkb"
                )
                if is_wkb and write_strategy != "streaming":
                    if verbose:
                        from geoparquet_io.core.logging_config import debug

                        debug("Routing 1.1-geoarrow WKB input through streaming strategy")
                    write_strategy = "streaming"

            # Get the appropriate write strategy
            strategy_enum = WriteStrategy(write_strategy)

            # duckdb-kv -- the default -- lets DuckDB's COPY have the last word
            # on row-group size, so a sub-vector request lands at 2,048 rows
            # whatever was asked for, while the other three strategies write it
            # exactly. The CLI says so (#986); saying it here too keeps the
            # Python API and the CLI from disagreeing about what a number means,
            # which is what #971 was.
            if strategy_enum == WriteStrategy.DUCKDB_KV:
                note_duckdb_copy_rounding(row_group_rows)

            # Forward the input CRS so a non-default CRS survives the write (otherwise
            # the geometry silently defaults to OGC:CRS84). write_from_table expects a
            # PROJJSON dict, so normalise a string identifier (e.g. "EPSG:3857").
            carried_crs = self.crs
            input_crs: dict | str | None = carried_crs if isinstance(carried_crs, dict) else None
            if isinstance(carried_crs, str):
                from geoparquet_io.core.crs_utils import projjson_for_label

                input_crs = projjson_for_label(carried_crs)
            elif carried_crs is None:
                # `self.crs` is None for an unknown CRS and for the default
                # alike. Unknown has to be said on the way out (`crs: null`,
                # a `srid:0` type), or it is written as OGC:CRS84 (#1276).
                from geoparquet_io.core.crs_utils import (
                    PARQUET_UNKNOWN_CRS,
                    table_crs_is_unknown,
                )

                if table_crs_is_unknown(self._table, self._geometry_column):
                    input_crs = PARQUET_UNKNOWN_CRS

            # The funnel carries declarations and sidecars, and recomputes
            # derived metadata. Coverings also travel as explicit provenance.
            from geoparquet_io.core.geo_metadata import carried_covering_as_provenance

            carried_covering = carried_covering_as_provenance(
                self._table.schema.metadata, self._geometry_column, self._table.column_names
            )

            from geoparquet_io.core.write_funnels import write_geoparquet_table

            write_geoparquet_table(
                table=self._table,
                output_file=str(local_path),
                write_strategy=write_strategy,
                geometry_column=self._geometry_column,
                geoparquet_version=geoparquet_version,
                compression=write.compression,
                compression_level=write.compression_level,
                row_group_size_mb=row_group_size_mb,
                row_group_rows=row_group_rows,
                memory_limit=write.memory_limit,
                verbose=verbose,
                input_crs=input_crs,
                custom_metadata={"covering": carried_covering} if carried_covering else None,
            )

            # Upload to remote if needed. The whole `RemoteOptions` goes to the
            # store, not just its profile: an endpoint, a region or `s3_use_ssl`
            # read off it here and dropped sent a MinIO or source.coop object to
            # AWS instead, silently (#1436 review).
            if is_remote:
                upload(local_path, path_str, remote=write.remote_access())
                return PathLib(path)

            return local_path
        finally:
            # Clean up temp file for remote writes
            if is_remote:
                unlink_released_file(local_path)

    def _write_format(
        self,
        path: str | Path,
        format: str,
        remote: RemoteOptions,
        **format_options,
    ) -> Path:
        """Write table to non-parquet format (handles local and cloud).

        *remote* travels whole to the upload, as it does on the GeoParquet path:
        the GDAL writers only need the profile (they read the staged local
        parquet), but the store the result is put in is decided by the endpoint,
        the region and the SSL flag too (#1436 review).
        """
        from pathlib import Path as PathLib

        from geoparquet_io.core.remote import is_remote_url
        from geoparquet_io.core.upload import upload

        profile = remote.profile

        # Check if destination is remote
        path_str = str(path)
        is_remote = is_remote_url(path_str)

        # Determine output path (temp file for remote, direct for local)
        if is_remote:
            output_path = PathLib(scratch_path(PathLib(path).suffix, prefix="gpio_write_"))
        else:
            output_path = PathLib(path)

        # Initialize temp files before try block for cleanup in finally
        temp_parquet = None
        zip_path = None

        try:
            # Write table to temp parquet first
            temp_parquet = self._table_to_temp_parquet()

            # Row filters (#1308) apply to the formats whose writers filter
            # in-query: GeoPackage, FlatGeobuf and CSV.
            filter_options: dict[str, Any] = {
                key: format_options.get(key)
                for key in ("bbox", "geometry", "where")
                if format_options.get(key) is not None
            }
            if format_options.get("use_first_geometry"):
                filter_options["use_first_geometry"] = True

            # Convert to target format
            if format == "geopackage":
                from geoparquet_io.core.format_writers import write_geopackage

                write_geopackage(
                    str(temp_parquet),
                    str(output_path),
                    overwrite=format_options.get("overwrite", False),
                    layer_name=format_options.get("layer_name"),
                    verbose=False,
                    profile=profile,
                    **filter_options,
                )
            elif format == "flatgeobuf":
                from geoparquet_io.core.format_writers import write_flatgeobuf

                write_flatgeobuf(
                    str(temp_parquet),
                    str(output_path),
                    verbose=False,
                    profile=profile,
                    **filter_options,
                )
            elif format == "csv":
                from geoparquet_io.core.format_writers import write_csv

                write_csv(
                    str(temp_parquet),
                    str(output_path),
                    include_wkt=format_options.get("include_wkt", True),
                    include_bbox=format_options.get("include_bbox", True),
                    verbose=False,
                    profile=profile,
                    **filter_options,
                )
            elif format == "shapefile":
                from geoparquet_io.core.format_writers import write_shapefile

                write_shapefile(
                    str(temp_parquet),
                    str(output_path),
                    overwrite=format_options.get("overwrite", False),
                    encoding=format_options.get("encoding", "UTF-8"),
                    verbose=False,
                    profile=profile,
                )
            elif format == "geojson":
                from geoparquet_io.core.format_writers import write_geojson

                write_geojson(
                    str(temp_parquet),
                    str(output_path),
                    precision=format_options.get("precision", 7),
                    write_bbox=format_options.get("write_bbox", False),
                    id_field=format_options.get("id_field"),
                    pretty=format_options.get("pretty", False),
                    keep_crs=format_options.get("keep_crs", False),
                    verbose=False,
                    profile=profile,
                )
            else:
                raise ValueError(f"Unsupported format: {format}")

            # Upload to remote if needed
            if is_remote:
                # remote= is passed explicitly to upload() below, so there is no
                # AWS_PROFILE env mutation to leak into the host process.
                # Special handling for shapefiles: zip all sidecars into .shp.zip
                if format == "shapefile":
                    from geoparquet_io.core.format_writers import create_shapefile_zip

                    # Create zip archive with all sidecar files
                    zip_path = create_shapefile_zip(output_path, verbose=False)

                    # Upload the zip file with .shp.zip extension
                    remote_zip_path = path_str.replace(".shp", ".shp.zip")
                    upload(
                        source=zip_path,
                        destination=remote_zip_path,
                        remote=remote,
                    )

                    # Return remote zip path (cleanup happens in finally)
                    return PathLib(remote_zip_path)
                else:
                    # Normal single-file upload
                    upload(
                        source=output_path,
                        destination=path_str,
                        remote=remote,
                    )
                    # Return remote path, not local temp path
                    return PathLib(path_str)

            return output_path

        finally:
            # Clean up temp parquet
            unlink_released_file(temp_parquet)
            # Clean up zip file if created
            unlink_released_file(zip_path)
            # Clean up temp output if remote
            if is_remote:
                unlink_released_file(output_path)
            # Clean up shapefile sidecars if remote
            if is_remote and format == "shapefile":
                # Remove all sidecar files (.shx, .dbf, .prj, etc.)
                from geoparquet_io.core.format_writers import shapefile_members

                for sidecar in shapefile_members(output_path):
                    unlink_released_file(sidecar)

    def _table_to_temp_parquet(self) -> Path:
        """Write table to temporary parquet file for format conversion.

        Uses write_geoparquet_table to preserve GeoParquet metadata (CRS, geometry column).
        This is critical for format conversions that need metadata (e.g., GeoJSON reprojection).
        """
        from pathlib import Path as PathLib

        from geoparquet_io.core.write_funnels import write_geoparquet_table

        temp_path = PathLib(scratch_path(prefix="gpio_table_"))

        # Use write_geoparquet_table to preserve metadata
        write_geoparquet_table(
            self._table,
            output_file=str(temp_path),
            geometry_column=self._geometry_column,
            compression=None,
            compression_level=None,
            row_group_size_mb=None,
            row_group_rows=None,
            geoparquet_version=None,  # Use existing version from table
            verbose=False,
            profile=None,
        )

        return temp_path

    def add_bbox(self, column_name: str = "bbox") -> Table:
        """
        Add a bounding box struct column.

        Args:
            column_name: Name for the bbox column (default: 'bbox')

        Returns:
            New Table with bbox column added
        """
        from geoparquet_io.core.add.bbox import add_bbox_table

        result = add_bbox_table(
            self._table,
            bbox_column_name=column_name,
            geometry_column=self._geometry_column,
        )
        return self._wrap(result, self._geometry_column)

    def simplify(
        self,
        tolerance: float,
        coverage: bool = False,
        preserve_topology: bool = True,
        simplify_boundary: bool = True,
        threads: int | None = None,
        drop_empty: bool = False,
        simplify_crs: str | None = None,
    ) -> Table:
        """
        Simplify geometries with coarsen (GEOS-identical Rust).

        Requires the ``simplify`` extra (``pip install 'geoparquet-io[simplify]'``).

        Args:
            tolerance: Simplification tolerance, in the geometry's CRS units
            coverage: Treat the input as a polygonal coverage: shared edges
                stay shared and no gaps or overlaps are introduced
            preserve_topology: Keep geometries valid while simplifying
                (plain mode)
            simplify_boundary: Also simplify the coverage's outer boundary
                (coverage mode)
            threads: Worker threads for coarsen (default: library decides)
            drop_empty: Drop rows whose geometry is empty after
                simplification (default: keep and warn)
            simplify_crs: Project to this CRS for the simplification
                (tolerance in its units), then back; 'auto-utm' picks the
                UTM zone from the data

        Returns:
            New Table with simplified geometries and refreshed metadata
        """
        from geoparquet_io.core.process.simplify import simplify_table

        result = simplify_table(
            self._table,
            tolerance,
            coverage=coverage,
            preserve_topology=preserve_topology,
            simplify_boundary=simplify_boundary,
            threads=threads,
            geometry_column=self._geometry_column,
            drop_empty=drop_empty,
            simplify_crs=simplify_crs,
        )
        return self._wrap(result, self._geometry_column)

    def add_quadkey(
        self,
        column_name: str = "quadkey",
        resolution: int = get_index_spec("quadkey").default_resolution,
        use_centroid: bool = False,
    ) -> Table:
        """
        Add a quadkey column based on geometry location.

        Args:
            column_name: Name for the quadkey column (default: 'quadkey')
            resolution: Quadkey zoom level 0-23 (default: 13)
            use_centroid: Force centroid even if bbox exists

        Returns:
            New Table with quadkey column added
        """
        from geoparquet_io.core.add.quadkey import add_quadkey_table

        result = add_quadkey_table(
            self._table,
            quadkey_column_name=column_name,
            resolution=resolution,
            use_centroid=use_centroid,
            geometry_column=self._geometry_column,
        )
        return self._wrap(result, self._geometry_column)

    def sort_hilbert(self) -> Table:
        """
        Reorder rows using Hilbert curve ordering.

        Returns:
            New Table with rows reordered by Hilbert curve
        """
        from geoparquet_io.core.hilbert_order import hilbert_order_table

        result = hilbert_order_table(
            self._table,
            geometry_column=self._geometry_column,
        )
        return self._wrap(result, self._geometry_column)

    def sort_str(self, tile_size: int = DEFAULT_STR_TILE_SIZE) -> Table:
        """Reorder rows using Sort-Tile-Recursive packing.

        Args:
            tile_size: Roughly the number of rows you intend to put in a Parquet
                row group. STR uses it only to pick the number of X strips.
                Defaults to ``core.str_order.DEFAULT_STR_TILE_SIZE``.

        Returns:
            New Table with rows packed into spatially compact tiles

        Note:
            The default is imported from ``core.str_order`` rather than spelled
            out, because the CLI has no ``tile_size`` option: the CLI<->API
            default-parity harness has nothing to compare this against and so
            cannot catch it drifting from ``ops.sort_str``.
        """
        from geoparquet_io.core.str_order import str_order_table

        result = str_order_table(
            self._table,
            geometry_column=self._geometry_column,
            tile_size=tile_size,
        )
        return self._wrap(result, self._geometry_column)

    def extract(
        self,
        columns: list[str] | None = None,
        exclude_columns: list[str] | None = None,
        bbox: tuple[float, float, float, float] | None = None,
        where: str | None = None,
        limit: int | None = None,
        repair_geometry: bool = True,
    ) -> Table:
        """
        Extract columns and rows with optional filtering.

        Column names are validated against the schema: an unknown name raises
        rather than being silently ignored, and a name may not appear in both
        ``columns`` and ``exclude_columns`` (geometry and bbox excepted).

        Args:
            columns: Columns to include (None = all)
            exclude_columns: Columns to exclude
            bbox: Bounding box filter (xmin, ymin, xmax, ymax)
            where: SQL WHERE clause
            limit: Maximum rows to return
            repair_geometry: Repair invalid geometry with ST_MakeValid (default: True)

        Returns:
            New filtered Table. Excluding every geometry column yields an
            attribute table, which ``write()`` emits as plain Parquet. With no
            filter and ``repair_geometry=False`` nothing can change, so this
            Table itself is returned.

        Raises:
            InvalidParameterError: If a requested column does not exist, if a
                column is in both lists, or if ``bbox`` is used on a table with
                no geometry column.
        """
        unfiltered = all(arg is None for arg in (columns, exclude_columns, bbox, where, limit))
        if unfiltered and not repair_geometry:
            return self
        from geoparquet_io.core.extract import extract_table

        result = extract_table(
            self._table,
            columns=columns,
            exclude_columns=exclude_columns,
            bbox=bbox,
            where=where,
            limit=limit,
            geometry_column=self._geometry_column,
            repair_geometry=repair_geometry,
        )
        # Excluding the geometry column is a documented way to build an
        # attribute table, so the derived Table must re-resolve which geometry
        # column (if any) it now points at (#731).
        return self._wrap(result, _surviving_geometry_column(self._geometry_column, result))

    def add_h3(
        self,
        column_name: str = "h3_cell",
        resolution: int = get_index_spec("h3").default_resolution,
    ) -> Table:
        """
        Add an H3 cell column based on geometry location.

        Args:
            column_name: Name for the H3 column (default: 'h3_cell')
            resolution: H3 resolution level 0-15 (default: 9)

        Returns:
            New Table with H3 column added
        """
        from geoparquet_io.core.add.h3 import add_h3_table

        result = add_h3_table(
            self._table,
            h3_column_name=column_name,
            resolution=resolution,
        )
        return self._wrap(result, self._geometry_column)

    def add_a5(
        self,
        column_name: str = "a5_cell",
        resolution: int = get_index_spec("a5").default_resolution,
    ) -> Table:
        """
        Add an A5 cell column based on geometry location.

        Args:
            column_name: Name for the A5 column (default: 'a5_cell')
            resolution: A5 resolution level 0-30 (default: 15)

        Returns:
            New Table with A5 column added
        """
        from geoparquet_io.core.add.a5 import add_a5_table

        result = add_a5_table(
            self._table,
            a5_column_name=column_name,
            resolution=resolution,
        )
        return self._wrap(result, self._geometry_column)

    def aggregate_a5(
        self,
        resolution: int,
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
    ) -> Table:
        """
        Aggregate features into A5 grid cells with per-cell statistics.

        Args:
            resolution: A5 resolution level 0-30
            metric: Aggregation metric, e.g. "sum:area" or "avg:value". Also
                ``pct_cell:<column>`` (grids only) -> ``pct_<column>``, the
                percent of the cell covered by a per-feature area in m2.
            breakdown: Column name to pivot into per-category count columns
            breakdown_limit: Max number of breakdown categories (default: 20)
            out_geometry: Output geometry type: "polygon", "centroid", "both", or "none"
            where: DuckDB WHERE clause filtering input rows before aggregation
            metric_nodata: NoData sentinel value(s) mapped to NULL in metric columns
            bucket_point: Keying point source: "geometry" (centroid, default),
                "bbox" (center of a bbox covering column), or a point column name
            bbox_column: Bbox covering column for bucket_point="bbox"
            breakdown_metric: What each breakdown column holds: None/'count'
                (default), or 'sum:col' / 'min:col' / 'max:col' for a weighted
                pivot named <func>_<col>_<value>
            memory_limit: DuckDB memory limit for the aggregation (e.g. "8GB").
                Default: half the process's memory ceiling

        Returns:
            New Table with one row per A5 cell
        """
        from geoparquet_io.core.process.aggregate.by_a5 import aggregate_a5_table
        from geoparquet_io.core.process.aggregate.options import AggregateOptions

        result = aggregate_a5_table(
            self._table,
            resolution=resolution,
            options=AggregateOptions.pick(locals()),
            geometry_column=self._geometry_column,
        )
        return self._wrap_geographic(
            result, BUILT_GEOMETRY_COLUMN if out_geometry != "none" else None
        )

    def aggregate_h3(
        self,
        resolution: int,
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
    ) -> Table:
        """
        Aggregate features into H3 grid cells with per-cell statistics.

        Args:
            resolution: H3 resolution level 0-15
            metric: Aggregation metric, e.g. "sum:area" or "avg:value". Also
                ``pct_cell:<column>`` (grids only) -> ``pct_<column>``, the
                percent of the cell covered by a per-feature area in m2.
            breakdown: Column name to pivot into per-category count columns
            breakdown_limit: Max number of breakdown categories (default: 20)
            out_geometry: Output geometry type: "polygon", "centroid", "both", or "none"
            where: DuckDB WHERE clause filtering input rows before aggregation
            metric_nodata: NoData sentinel value(s) mapped to NULL in metric columns
            bucket_point: Keying point source: "geometry" (centroid, default),
                "bbox" (center of a bbox covering column), or a point column name
            bbox_column: Bbox covering column for bucket_point="bbox"
            breakdown_metric: What each breakdown column holds: None/'count'
                (default), or 'sum:col' / 'min:col' / 'max:col' for a weighted
                pivot named <func>_<col>_<value>
            memory_limit: DuckDB memory limit for the aggregation (e.g. "8GB").
                Default: half the process's memory ceiling

        Returns:
            New Table with one row per H3 cell
        """
        from geoparquet_io.core.process.aggregate.by_h3 import aggregate_h3_table
        from geoparquet_io.core.process.aggregate.options import AggregateOptions

        result = aggregate_h3_table(
            self._table,
            resolution=resolution,
            options=AggregateOptions.pick(locals()),
            geometry_column=self._geometry_column,
        )
        return self._wrap_geographic(
            result, BUILT_GEOMETRY_COLUMN if out_geometry != "none" else None
        )

    def aggregate_admin(
        self,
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
    ) -> Table:
        """
        Aggregate features into administrative regions with per-region statistics.

        Args:
            level: Admin level to aggregate by ("country", "region", "subregion")
            metric: Aggregation metric, e.g. "sum:area" or "avg:value". Also
                ``pct_cell:<column>`` (grids only) -> ``pct_<column>``, the
                percent of the cell covered by a per-feature area in m2.
            breakdown: Column name to pivot into per-category count columns
            breakdown_limit: Max number of breakdown categories (default: 20)
            out_geometry: Output geometry type: "polygon", "centroid", "both", or "none"
            where: DuckDB WHERE clause filtering input rows before aggregation
            metric_nodata: NoData sentinel value(s) mapped to NULL in metric columns
            bucket_point: Join-point source: "geometry" (centroid, default),
                "bbox" (center of a bbox covering column), or a point column name
            bbox_column: Bbox covering column for bucket_point="bbox"
            breakdown_metric: What each breakdown column holds: None/'count'
                (default), or 'sum:col' / 'min:col' / 'max:col' for a weighted
                pivot named <func>_<col>_<value>
            memory_limit: DuckDB memory limit for the aggregation (e.g. "8GB").
                Default: half the process's memory ceiling

        Returns:
            New Table with one row per admin region
        """
        from geoparquet_io.api.ops import aggregate_admin

        result = aggregate_admin(
            self._table,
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
        return self._wrap_geographic(
            result, BUILT_GEOMETRY_COLUMN if out_geometry != "none" else None
        )

    def create_overviews(
        self,
        level: int | str,
        cell_column: str | None = None,
        scheme: str | None = None,
        memory_limit: str | None = None,
    ) -> Table:
        """
        Roll an aggregate table up to a coarser overview level.

        The method-side spelling of `gpio process overview`, named as its `ops`
        twin is (#1436): `ops.create_overviews` writes one GeoParquet sibling
        per coarser level, where this returns the one rolled-up level a Table
        can hold in memory.

        The table must be a `process aggregate` output (carrying an
        ``a5_cell``/``h3_cell``/``admin_code`` column plus ``count``). Counts,
        sums, mins, maxes, and breakdown counts roll up exactly; averages are
        count-weighted (exact when the metric had no NULLs).

        Args:
            level: Target level -- a coarser grid resolution, or ``"country"``
                for a region-level admin aggregate
            cell_column: Cell id column when auto-detection fails
            scheme: Bucketing scheme (``a5``/``h3``/``admin``) when inference
                is ambiguous, e.g. H3 ids stored as integers
            memory_limit: DuckDB memory limit for the rollup (e.g. "8GB").
                Default: half the process's memory ceiling

        Returns:
            New Table with one row per parent cell
        """
        from geoparquet_io.core.process.overview import rollup_table

        result = rollup_table(
            self._table,
            level,
            cell_column=cell_column,
            scheme=scheme,
            memory_limit=memory_limit,
        )
        has_geometry = BUILT_GEOMETRY_COLUMN in result.column_names
        return self._wrap_geographic(result, BUILT_GEOMETRY_COLUMN if has_geometry else None)

    #: The pre-#1436 spelling. `process overview` was the one twin whose Table
    #: method and `ops` function were named differently; this keeps the old name
    #: working, warning once per process, for one minor release.
    overview = _deprecated_alias(
        create_overviews, old="Table.overview", new="Table.create_overviews"
    )

    def add_s2(
        self,
        column_name: str = "s2_cell",
        level: int = get_index_spec("s2").default_resolution,
    ) -> Table:
        """
        Add an S2 cell column based on geometry location.

        Uses Google's S2 spherical geometry library to compute cell IDs
        from geometry centroids. Cell IDs are stored as hex tokens for portability.

        Args:
            column_name: Name for the S2 column (default: 's2_cell')
            level: S2 level 0-30 (default: 13, ~1.2 km² cells)

        Returns:
            New Table with S2 column added

        Example:
            >>> table = gpio.read('data.parquet')
            >>> table.add_s2(level=13).write('output.parquet')
        """
        from geoparquet_io.core.add.s2 import add_s2_table

        result = add_s2_table(
            self._table,
            s2_column_name=column_name,
            level=level,
        )
        return self._wrap(result, self._geometry_column)

    def add_geometry_metrics(
        self,
        vecorel: bool = True,
    ) -> Table:
        """
        Add geodesic area (m²) and perimeter (m) columns.

        Uses WGS84 spheroid-based calculations. Adds metrics:area
        and metrics:perimeter columns.

        Args:
            vecorel: Add Vecorel schema metadata (default: True)

        Returns:
            New Table with geometry metrics added

        Example:
            >>> table = gpio.read('data.parquet')
            >>> table.add_geometry_metrics().write('output.parquet')
        """
        from geoparquet_io.core.add.geometry_metrics import add_geometry_metrics

        result_table = self._with_temp_io_files(
            add_geometry_metrics,
            vecorel=vecorel,
        )
        return self._wrap(result_table, self._geometry_column)

    def add_kdtree(
        self,
        column_name: str = "kdtree_cell",
        iterations: int | None = None,
        sample_size: int = 100000,
        *,
        auto: bool = False,
        target_rows: int = DEFAULT_KDTREE_TARGET_ROWS,
    ) -> Table:
        """
        Add a KD-tree cell column based on geometry location.

        Like ``gpio add kdtree``, this refuses to guess: pass ``iterations``, or
        pass ``auto=True`` to size the tree from the row count.

        Args:
            column_name: Name for the KD-tree column (default: 'kdtree_cell')
            iterations: Number of recursive splits 1-20, giving ``2 ** iterations``
                cells. Required unless ``auto=True``. Mirrors ``--partitions``,
                which the CLI spells as the partition count itself.
            sample_size: Number of points to sample for boundaries (default: 100000)
            auto: Size the tree from the row count (default: False). Mirrors the
                CLI's default auto mode; mutually exclusive with ``iterations``.
            target_rows: Target rows per cell when ``auto=True`` (default: 120000).
                Mirrors ``--auto N``.

        Returns:
            New Table with KD-tree column added

        Raises:
            InvalidParameterError: If both ``iterations`` and ``auto`` were given,
                or neither was

        Example:
            >>> table = gpio.read('data.parquet')
            >>> sized = table.add_kdtree(iterations=6)  # 64 cells
            >>> auto = table.add_kdtree(auto=True)  # sized from the row count
        """
        from geoparquet_io.core.add.kdtree import add_kdtree_table

        result = add_kdtree_table(
            self._table,
            kdtree_column_name=column_name,
            iterations=iterations,
            sample_size=sample_size,
            auto_target_rows=("rows", target_rows) if auto else None,
        )
        return self._wrap(result, self._geometry_column)

    def sort_column(
        self,
        column_name: str,
        descending: bool = False,
    ) -> Table:
        """
        Sort rows by the specified column.

        Args:
            column_name: Column name to sort by
            descending: Sort in descending order (default: False)

        Returns:
            New Table with rows sorted by the column
        """
        from geoparquet_io.core.sort_by_column import sort_by_column_table

        result = sort_by_column_table(
            self._table,
            columns=column_name,
            descending=descending,
        )
        return self._wrap(result, self._geometry_column)

    def sort_quadkey(
        self,
        column_name: str = "quadkey",
        resolution: int = get_index_spec("quadkey").default_resolution,
        use_centroid: bool = False,
        remove_column: bool = False,
    ) -> Table:
        """
        Sort rows by quadkey column.

        If the quadkey column doesn't exist, it will be auto-added.

        Args:
            column_name: Name of the quadkey column (default: 'quadkey')
            resolution: Quadkey resolution for auto-adding (0-23, default: 13)
            use_centroid: Use geometry centroid when auto-adding
            remove_column: Remove the quadkey column after sorting

        Returns:
            New Table with rows sorted by quadkey
        """
        from geoparquet_io.core.sort_quadkey import sort_by_quadkey_table

        result = sort_by_quadkey_table(
            self._table,
            quadkey_column_name=column_name,
            resolution=resolution,
            use_centroid=use_centroid,
            remove_quadkey_column=remove_column,
        )
        return self._wrap(result, self._geometry_column)

    def reproject(
        self,
        target_crs: str = "EPSG:4326",
        source_crs: str | None = None,
        assume_crs84: bool = False,
    ) -> Table:
        """
        Reproject geometry to a different coordinate reference system.

        Args:
            target_crs: Target CRS (default: EPSG:4326)
            source_crs: Source CRS. If None, detected from metadata.
            assume_crs84: Treat an unknown/null input CRS as OGC:CRS84 instead of
                whatever detection finds (no coordinate change).

        Returns:
            New Table with reprojected geometry
        """
        from geoparquet_io.core.reproject import reproject_table

        result = reproject_table(
            self._table,
            target_crs=target_crs,
            source_crs=source_crs,
            geometry_column=self._geometry_column,
            assume_crs84=assume_crs84,
        )
        # The source-CRS hint would mislabel transformed coordinates; the
        # reprojected table's CRS is target_crs by construction.
        return self._wrap(result, self._geometry_column, crs=target_crs)

    def partition_by_quadkey(
        self,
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
    ) -> dict:
        """
        Partition the table into a directory of files split by quadkey.

        Like ``gpio partition quadkey``, this refuses to guess: pass both
        ``resolution`` and ``partition_resolution``, or pass ``auto=True`` to
        size them from the data.

        Args:
            output_dir: Output directory path
            resolution: Quadkey resolution for sorting (0-23). Required unless
                ``auto=True``. Mirrors ``--resolution``.
            partition_resolution: Resolution for partition boundaries (0-23).
                Required unless ``auto=True``. Mirrors ``--partition-resolution``.
            auto: Calculate both resolutions from the data (default: False).
                Mirrors ``--auto``; mutually exclusive with the two above.
            target_rows: Target rows per partition when ``auto=True``
                (default: 100000). Mirrors ``--target-rows``.
            max_partitions: Maximum partitions when ``auto=True``
                (default: 10000). Mirrors ``--max-partitions``.
            compression: Compression codec (default: ZSTD)
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            keep_quadkey_column: Keep the generated ``quadkey`` column in the output
                files. None (default) follows ``hive``: kept for Hive-style
                output, dropped for flat output where the value is already in
                the file name. Mirrors ``--keep-quadkey-column``.
            overwrite: Overwrite existing output directory

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}`` -- the
            same dict every ``partition_by_*`` method returns, where
            ``file_count`` counts the ``.parquet`` files under ``output_dir``.

        Example:
            >>> table = gpio.read('data.parquet')
            >>> stats = table.partition_by_quadkey(
            ...     'output/', resolution=12, partition_resolution=6
            ... )
            >>> print(f"Created {stats['file_count']} files")
            >>> auto = table.partition_by_quadkey('output/', auto=True)
        """
        from geoparquet_io.core.partition.by_quadkey import partition_by_quadkey

        validate_partition_arguments(
            get_index_spec("quadkey"), resolution, partition_resolution, auto=auto
        )

        return _run_partition_with_temp_file(
            self._table,
            self._geometry_column,
            partition_by_quadkey,
            output_dir,
            temp_prefix="gpio_part_qk",
            core_kwargs={
                "resolution": resolution,
                "partition_resolution": partition_resolution,
                "auto": auto,
                "target_rows": target_rows,
                "max_partitions": max_partitions,
                "hive": hive,
                "keep_quadkey_column": keep_quadkey_column,
                "overwrite": overwrite,
            },
            compression=compression,
        )

    def partition_by_h3(
        self,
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
    ) -> dict:
        """
        Partition the table into a directory of files split by H3 cell.

        Like ``gpio partition h3``, this refuses to guess: pass a
        ``resolution``, or pass ``auto=True`` to size one from the data.

        Args:
            output_dir: Output directory path
            resolution: H3 resolution level 0-15. Required unless ``auto=True``.
                Mirrors ``--resolution``.
            auto: Calculate the resolution from the data (default: False).
                Mirrors ``--auto``; mutually exclusive with ``resolution``.
            target_rows: Target rows per partition when ``auto=True``
                (default: 100000). Mirrors ``--target-rows``.
            max_partitions: Maximum partitions when ``auto=True``
                (default: 10000). Mirrors ``--max-partitions``.
            compression: Compression codec (default: ZSTD)
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            keep_h3_column: Keep the generated ``h3_cell`` column in the output
                files. None (default) follows ``hive``: kept for Hive-style
                output, dropped for flat output where the value is already in
                the file name. Mirrors ``--keep-h3-column``.
            overwrite: Overwrite existing output directory

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}`` -- the
            same dict every ``partition_by_*`` method returns, where
            ``file_count`` counts the ``.parquet`` files under ``output_dir``.

        Example:
            >>> table = gpio.read('data.parquet')
            >>> stats = table.partition_by_h3('output/', resolution=6)
            >>> print(f"Created {stats['file_count']} files")
            >>> auto = table.partition_by_h3('output/', auto=True)
        """
        from geoparquet_io.core.partition.by_h3 import partition_by_h3

        validate_partition_arguments(get_index_spec("h3"), resolution, auto=auto)

        return _run_partition_with_temp_file(
            self._table,
            self._geometry_column,
            partition_by_h3,
            output_dir,
            temp_prefix="gpio_part_h3",
            core_kwargs={
                "resolution": resolution,
                "auto": auto,
                "target_rows": target_rows,
                "max_partitions": max_partitions,
                "hive": hive,
                "keep_h3_column": keep_h3_column,
                "overwrite": overwrite,
            },
            compression=compression,
        )

    def partition_by_s2(
        self,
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
    ) -> dict:
        """
        Partition the table into a directory of files split by S2 cell.

        Uses Google's S2 spherical geometry library to partition data
        by cell boundaries at the specified level.

        Like ``gpio partition s2``, this refuses to guess: pass a ``level``,
        or pass ``auto=True`` to size one from the data.

        Args:
            output_dir: Output directory path
            level: S2 level 0-30 (13 is ~1.2 km² cells). Required unless
                ``auto=True``. Mirrors ``--level``.
            auto: Calculate the level from the data (default: False).
                Mirrors ``--auto``; mutually exclusive with ``level``.
            target_rows: Target rows per partition when ``auto=True``
                (default: 100000). Mirrors ``--target-rows``.
            max_partitions: Maximum partitions when ``auto=True``
                (default: 10000). Mirrors ``--max-partitions``.
            compression: Compression codec (default: ZSTD)
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            keep_s2_column: Keep the generated ``s2_cell`` column in the output
                files. None (default) follows ``hive``: kept for Hive-style
                output, dropped for flat output where the value is already in
                the file name. Mirrors ``--keep-s2-column``.
            overwrite: Overwrite existing output directory

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}`` -- the
            same dict every ``partition_by_*`` method returns, where
            ``file_count`` counts the ``.parquet`` files under ``output_dir``.

        Example:
            >>> table = gpio.read('data.parquet')
            >>> stats = table.partition_by_s2('output/', level=10)
            >>> print(f"Created {stats['file_count']} files")
            >>> auto = table.partition_by_s2('output/', auto=True)
        """
        from geoparquet_io.core.partition.by_s2 import partition_by_s2

        validate_partition_arguments(get_index_spec("s2"), level, auto=auto)

        return _run_partition_with_temp_file(
            self._table,
            self._geometry_column,
            partition_by_s2,
            output_dir,
            temp_prefix="gpio_part_s2",
            core_kwargs={
                "level": level,
                "auto": auto,
                "target_rows": target_rows,
                "max_partitions": max_partitions,
                "hive": hive,
                "keep_s2_column": keep_s2_column,
                "overwrite": overwrite,
            },
            compression=compression,
        )

    def partition_by_a5(
        self,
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
    ) -> dict:
        """
        Partition the table into a directory of files split by A5 cell.

        A5 is a hierarchical grid system similar to H3 but with different
        properties. Uses fixed precision levels from 0-30.

        Like ``gpio partition a5``, this refuses to guess: pass a
        ``resolution``, or pass ``auto=True`` to size one from the data.

        Args:
            output_dir: Output directory path
            resolution: A5 resolution level 0-30. Required unless ``auto=True``.
                Mirrors ``--resolution``.
            auto: Calculate the resolution from the data (default: False).
                Mirrors ``--auto``; mutually exclusive with ``resolution``.
            target_rows: Target rows per partition when ``auto=True``
                (default: 100000). Mirrors ``--target-rows``.
            max_partitions: Maximum partitions when ``auto=True``
                (default: 10000). Mirrors ``--max-partitions``.
            compression: Compression codec (default: ZSTD)
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            keep_a5_column: Keep the generated ``a5_cell`` column in the output
                files. None (default) follows ``hive``: kept for Hive-style
                output, dropped for flat output where the value is already in
                the file name. Mirrors ``--keep-a5-column``.
            overwrite: Overwrite existing output directory

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}`` -- the
            same dict every ``partition_by_*`` method returns, where
            ``file_count`` counts the ``.parquet`` files under ``output_dir``.

        Example:
            >>> table = gpio.read('data.parquet')
            >>> stats = table.partition_by_a5('output/', resolution=12)
            >>> print(f"Created {stats['file_count']} files")
            >>> auto = table.partition_by_a5('output/', auto=True)
        """
        from geoparquet_io.core.partition.by_a5 import partition_by_a5

        validate_partition_arguments(get_index_spec("a5"), resolution, auto=auto)

        return _run_partition_with_temp_file(
            self._table,
            self._geometry_column,
            partition_by_a5,
            output_dir,
            temp_prefix="gpio_part_a5",
            core_kwargs={
                "resolution": resolution,
                "auto": auto,
                "target_rows": target_rows,
                "max_partitions": max_partitions,
                "hive": hive,
                "keep_a5_column": keep_a5_column,
                "overwrite": overwrite,
            },
            compression=compression,
        )

    def upload(
        self,
        destination: str,
        *,
        compression: str | None = None,
        compression_level: int | None = None,
        row_group_size_mb: float | None = None,
        row_group_rows: int | None = None,
        geoparquet_version: str | None = None,
        remote: RemoteOptions | None = None,
        profile: str | None = None,
        s3_endpoint: str | None = None,
        s3_region: str | None = None,
        s3_use_ssl: bool = True,
        chunk_concurrency: int = 12,
        dry_run: bool = False,
    ) -> None:
        """
        Write and upload the table to cloud object storage.

        Supports S3, S3-compatible (MinIO, Rook/Ceph, source.coop), GCS, and Azure.
        Writes the table to a temporary local file, then uploads it to the destination.

        Args:
            destination: Object store URL (e.g., s3://bucket/path/data.parquet).
                One ending in ``/`` is a prefix: the object is named after the
                local file this Table was read from, as ``gpio publish upload``
                names it after the file it uploads.
            compression: Compression type (ZSTD, GZIP, BROTLI, LZ4, SNAPPY, UNCOMPRESSED)
            compression_level: Compression level. None lets the codec pick its
                own default, matching the CLI -- a fixed value is rejected by
                codecs whose valid range excludes it (GZIP accepts 1-9).
            row_group_size_mb: Target row group size in MB
            row_group_rows: Exact rows per row group
            geoparquet_version: GeoParquet version (1.0, 1.1, 1.1-geoarrow, 2.0, or None to preserve).
                1.1-geoarrow converts geometry from any input to native GeoArrow nested-coordinate
                encoding and omits the bbox column; columns with incompatible mixed types fall back to WKB.
            remote: How the destination's object store is reached, as one
                :class:`gpio.RemoteOptions` (AWS profile, S3 endpoint, region,
                SSL). The same object ``gpio publish upload`` builds from its
                flags and ``Table.write`` takes.
            profile: **Deprecated** (#1436), removed in the next minor release:
                use ``remote=gpio.RemoteOptions(profile=...)``.
            s3_endpoint: **Deprecated** (#1436): use
                ``remote=gpio.RemoteOptions(s3_endpoint=...)``.
            s3_region: **Deprecated** (#1436): use
                ``remote=gpio.RemoteOptions(s3_region=...)``.
            s3_use_ssl: **Deprecated** (#1436): use
                ``remote=gpio.RemoteOptions(s3_use_ssl=...)``. ``True`` is this
                signature's default, so only ``False`` counts as asked for.
            chunk_concurrency: Max concurrent chunks per file upload (default: 12)
            dry_run: Write the file and print what would be uploaded (source,
                size, destination, target key) without uploading. Mirrors
                ``--dry-run``.

        Raises:
            InvalidParameterError: If ``destination`` ends in ``/`` and the
                Table was not read from a single local file (built in memory,
                derived by an operation, or read from a URL, directory or glob).

        Example:
            >>> gpio.read('data.parquet').sort_hilbert().upload(
            ...     's3://bucket/data.parquet',
            ...     remote=gpio.RemoteOptions(
            ...         s3_endpoint='minio.example.com:9000', s3_use_ssl=False
            ...     ),
            ... )
        """
        from pathlib import Path

        from geoparquet_io.core.exceptions import InvalidParameterError
        from geoparquet_io.core.file_utils import is_partition_path, scratch_dir
        from geoparquet_io.core.remote import is_remote_url
        from geoparquet_io.core.upload import upload as do_upload

        remote = remote_options_from_keywords(
            "Table.upload",
            remote,
            profile=profile,
            s3_endpoint=s3_endpoint,
            s3_region=s3_region,
            s3_use_ssl=s3_use_ssl,
        )

        # A destination ending in '/' names the object after a local source file only.
        if destination.endswith("/"):
            src = self._source_path
            if src is None or is_remote_url(src) or is_partition_path(src):
                raise InvalidParameterError(
                    "destination",
                    f"'{destination}' ends in '/', so the object would be named after "
                    "the local file this Table was read from, and it has none (it was "
                    "built in memory or derived, or read from a remote URL, a directory "
                    "or a glob). Give a full object key, e.g. "
                    f"'{destination}data.parquet'.",
                )
            destination += Path(src).name

        with scratch_dir(prefix="gpio_upload_") as scratch:
            # Never the source's name: it may hold ':' or '*' (Windows) or a query.
            temp_path = Path(scratch) / "upload.parquet"
            self.write(
                temp_path,
                format="parquet",
                compression=compression,
                compression_level=compression_level,
                row_group_size_mb=row_group_size_mb,
                row_group_rows=row_group_rows,
                geoparquet_version=geoparquet_version,
            )

            do_upload(
                source=temp_path,
                destination=destination,
                remote=remote,
                chunk_concurrency=chunk_concurrency,
                dry_run=dry_run,
            )

    def create_pmtiles(
        self,
        output: str,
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
        temporary_directory: str | None = None,
        chunks: str | None = None,
    ) -> None:
        """
        Create PMTiles from the table using tylertoo or optional tippecanoe.

        Tiles the file this Table was read from when it is one file and still a view of it;
        otherwise writes the rows to a scratch file first and removes it after.
        Takes the options of ``ops.create_pmtiles`` (see it for each one),
        less ``profile``, which ``gpio.read()`` already took. Mirrors
        ``gpio pmtiles create``. Only backend="tippecanoe" needs tippecanoe in PATH.

        Args:
            output: Path for the output PMTiles file

        Example:
            >>> gpio.read('buildings.parquet').create_pmtiles('buildings.pmtiles')
            >>> gpio.read('data.parquet').extract(where="kind = 'road'").create_pmtiles(
            ...     'roads.pmtiles', layer='roads', max_zoom=14
            ... )
        """
        # Every keyword is forwarded to ops unchanged (captured before the import).
        options = {k: v for k, v in locals().items() if k not in ("self", "output")}
        from geoparquet_io.api.ops import create_pmtiles

        self._run_on_one_file(create_pmtiles, output, **options)

    def create_pmtiles_pyramid(
        self,
        output: str,
        *,
        levels: str | list[int | str] | None = None,
        bands: str | None = None,
        max_tile_kb: int = 500,
        bytes_per_cell: float | None = None,
        layer_mode: str = "grouped",
        include_features: bool = False,
        features_source: str | None = None,
        features_min_zoom: int | None = None,
        max_zoom: int | None = None,
        attribution: str | None = None,
        force: bool = False,
        verbose: bool = False,
        temporary_directory: str | None = None,
        memory_limit: str | None = None,
    ) -> None:
        """
        Create a banded multi-level PMTiles pyramid from an aggregate table.

        Tiles the file this Table was read from when it is one file and still a view of it,
        which also reuses that file's overview siblings; otherwise writes the
        rows to a scratch file first and removes it after (missing levels are
        built in the run's own scratch either way). Takes the options of
        ``ops.create_pmtiles_pyramid`` (see it for each one). Mirrors
        ``gpio pmtiles pyramid``. Requires tippecanoe and tile-join in PATH.

        Args:
            output: Path for the output PMTiles archive

        Example:
            >>> gpio.read('buildings.parquet').aggregate_a5(resolution=10).create_pmtiles_pyramid(
            ...     'cells.pmtiles'
            ... )
        """
        # Every keyword is forwarded to ops unchanged (captured before the import).
        options = {k: v for k, v in locals().items() if k not in ("self", "output")}
        from geoparquet_io.api.ops import create_pmtiles_pyramid

        self._run_on_one_file(create_pmtiles_pyramid, output, **options)

    def head(self, n: int = 10) -> Table:
        """
        Return the first n rows as a new Table.

        Args:
            n: Number of rows to return (default: 10). Must be non-negative.

        Returns:
            New Table with the first n rows, or this Table itself when
            ``n >= num_rows`` (nothing to drop, so it stays a view of its file)

        Raises:
            ValueError: If n is negative

        Example:
            >>> table = gpio.read('data.parquet')
            >>> first_10 = table.head()
            >>> first_100 = table.head(100)
        """
        if n < 0:
            raise ValueError(f"n must be non-negative, got {n}")
        if n >= self.num_rows:
            return self
        return self._wrap(self._table.slice(0, n), self._geometry_column)

    def tail(self, n: int = 10) -> Table:
        """
        Return the last n rows as a new Table.

        Args:
            n: Number of rows to return (default: 10). Must be non-negative.

        Returns:
            New Table with the last n rows, or this Table itself when
            ``n >= num_rows`` (nothing to drop, so it stays a view of its file)

        Raises:
            ValueError: If n is negative

        Example:
            >>> table = gpio.read('data.parquet')
            >>> last_10 = table.tail()
            >>> last_100 = table.tail(100)
        """
        if n < 0:
            raise ValueError(f"n must be non-negative, got {n}")
        if n >= self.num_rows:
            return self
        return self._wrap(self._table.slice(self.num_rows - n, n), self._geometry_column)

    def stats(self) -> dict:
        """
        Calculate column statistics.

        Computes statistics for each column including:
        - nulls: Number of null values
        - min: Minimum value (non-geometry columns only)
        - max: Maximum value (non-geometry columns only)
        - unique: Approximate unique count (non-geometry columns only)

        Returns:
            dict: Statistics per column name

        Example:
            >>> table = gpio.read('data.parquet')
            >>> stats = table.stats()
            >>> print(stats['population']['min'])
            1000
            >>> print(stats['population']['max'])
            10000000
        """
        from geoparquet_io.core.duckdb_utils import get_duckdb_connection, register_arrow
        from geoparquet_io.core.inspect_utils import compute_column_statistics

        con = None
        try:
            con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
            register_arrow(con, "input_table", self._table)
            # The primary geometry column goes last; every other column,
            # secondary geometry included, gets the full four figures.
            columns_info = [
                {"name": f.name, "is_geometry": False}
                for f in self._table.schema
                if f.name != self._geometry_column
            ]
            if self._geometry_column in self._table.schema.names:
                columns_info.append({"name": self._geometry_column, "is_geometry": True})
            return compute_column_statistics(con, "input_table", columns_info)

        finally:
            if con is not None:
                con.close()

    def metadata(self, include_parquet_metadata: bool = False) -> dict:
        """
        Get GeoParquet and schema metadata from the table.

        Returns metadata including:
        - geoparquet_version: GeoParquet version string
        - primary_column: Primary geometry column name
        - crs: Coordinate Reference System (PROJJSON dict or string)
        - geometry_types: List of geometry types
        - bounds: Bounding box (xmin, ymin, xmax, ymax)
        - columns: List of column info dicts
        - geo_metadata: Full 'geo' metadata dict (if present)

        Args:
            include_parquet_metadata: If True, include raw Parquet schema metadata

        Returns:
            dict: Metadata dictionary

        Example:
            >>> table = gpio.read('data.parquet')
            >>> meta = table.metadata()
            >>> print(meta['geoparquet_version'])
            1.1.0
            >>> print(meta['crs'])
            {'id': {'authority': 'EPSG', 'code': 4326}}
        """

        from geoparquet_io.core.geo_metadata import geo_info_from_metadata, read_raw_geo

        schema_metadata = self._table.schema.metadata
        # The derived keys come from the reading `gpio inspect` uses (#1087).
        geo_info = geo_info_from_metadata(schema_metadata, column=self._geometry_column)
        result = {
            "rows": self.num_rows,
            "columns_count": len(self.column_names),
            "geometry_column": self._geometry_column,
            "geoparquet_version": geo_info["version"],
            "crs": self.crs,
            "bounds": self.bounds,
            "columns": [
                {
                    "name": field.name,
                    "type": str(field.type),
                    "is_geometry": field.name == self._geometry_column,
                }
                for field in self._table.schema
            ],
        }

        raw_geo = read_raw_geo(schema_metadata)
        if raw_geo.present:
            # A read-only reader, the Python API's `gpio inspect meta`:
            # `geo_metadata` is documented as the file's full `geo` block, so it
            # is handed back exactly as the file holds it and is NOT sanitized --
            # the same line #883 drew around the raw reader (`read_raw_geo`) and
            # `check`. Undecodable reads as None. The derived keys below come
            # from the sanitized entry, so a malformed one cannot crash them (#947).
            result["geo_metadata"] = raw_geo.value

            # No geometry column, no entry: None would ask for the block's primary.
            col_meta = geo_info["column_meta"] if self._geometry_column else None
            if col_meta is not None:
                result["geometry_types"] = col_meta.get("geometry_types")
                state_edges(result, edges_of(col_meta))
                result["orientation"] = col_meta.get("orientation")

                # Check for covering/bbox info
                covering = col_meta.get("covering")
                if covering:
                    result["covering"] = covering

        # Optionally include raw Parquet schema metadata
        if include_parquet_metadata and schema_metadata:
            result["parquet_metadata"] = {
                k.decode("utf-8") if isinstance(k, bytes) else k: (
                    v.decode("utf-8") if isinstance(v, bytes) else v
                )
                for k, v in schema_metadata.items()
                if k != b"geo"  # Already included above
            }

        return result

    def to_geojson(
        self,
        output_path: str | None = None,
        *,
        precision: int = 7,
        write_bbox: bool = False,
        id_field: str | None = None,
        repair_geometry: bool = True,
    ) -> str | None:
        """
        Convert the table to GeoJSON.

        If output_path is provided, writes a GeoJSON FeatureCollection file.
        If output_path is None, writes GeoJSON to stdout and returns None.

        This method delegates to convert_to_geojson from the ops module.

        Args:
            output_path: Output file path, or None to write to stdout
            precision: Coordinate decimal precision (default 7 per RFC 7946)
            write_bbox: Include bbox property for each feature
            id_field: Column to use as feature 'id' member

        Returns:
            Output path if writing to file, None if writing to stdout

        Example:
            >>> table = gpio.read('data.parquet')
            >>> table.to_geojson('output.geojson')  # Writes to file, returns path
            >>> table.to_geojson()  # Writes to stdout, returns None
        """
        from geoparquet_io.api.ops import convert_to_geojson

        return convert_to_geojson(
            self._table,
            output_path=output_path,
            precision=precision,
            write_bbox=write_bbox,
            id_field=id_field,
            repair_geometry=repair_geometry,
        )

    def _with_temp_file(self, func, *args, **kwargs):
        """
        Execute a file-based function with a temporary file containing this table.

        Writes the table to a temp file, runs the function, and cleans up.
        The file goes in func's own ``temporary_directory`` when it takes one
        (the pmtiles methods), else in the system temp directory.

        Args:
            func: Function to call with temp file path as first argument
            *args: Additional positional arguments for func
            **kwargs: Additional keyword arguments for func

        Returns:
            Result from func
        """
        from pathlib import Path

        from geoparquet_io.core.file_utils import scratch_dir

        with scratch_dir(
            prefix="gpio_check_", directory=kwargs.get("temporary_directory")
        ) as scratch:
            temp_path = Path(scratch) / "table.parquet"
            # The bytes write() would produce with its defaults, so a
            # prospective verdict describes the file the caller would get.
            self._write_geoparquet(temp_path, WriteOptions())
            return func(str(temp_path), *args, **kwargs)

    def _check_file(
        self, func: Callable[..., Any], *args: Any, **kwargs: Any
    ) -> tuple[Any, str | None]:
        """Run a file check on the source file when this Table is still a view of one.

        Otherwise on a temp write of the rows with ``write()``'s defaults, whose
        verdict the caller labels prospective. Returns ``(result, source_path)``.
        """
        source = self._measurable_source()
        if source is not None:
            return func(source, *args, **kwargs), source
        return self._with_temp_file(func, *args, **kwargs), None

    def _run_on_one_file(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """:meth:`_check_file` for work that reads one file (tiling, ``fix``).

        A directory or glob source always goes through a scratch write of the
        rows: a member rewritten in place leaves the directory's size and mtime
        as they were, so :meth:`_measurable_source` cannot see it change.
        """
        from geoparquet_io.core.file_utils import is_partition_path

        if self._source_path is not None and is_partition_path(self._source_path):
            return self._with_temp_file(func, *args, **kwargs)
        return self._check_file(func, *args, **kwargs)[0]

    def _run_check(
        self,
        check: Callable[..., CheckResult],
        *,
        reach: CheckOptions | None = None,
        **kwargs: Any,
    ) -> CheckResult:
        """Run a path-level check from ``api/check.py`` through :meth:`_check_file`.

        Without the path functions' one-file refusal: a Table read from a
        directory hands it to core, which measures the dataset, as before #1090.

        *reach* is the ``CheckOptions`` whose ``remote`` says how to reach the
        file. Calling ``__wrapped__`` steps around the path function's own
        activation, so this is the one place a ``Table`` check activates it
        (#1436); a method with no options to pass leaves it unset.
        """
        from geoparquet_io.api.check import CheckResult, _reaching

        with _reaching(reach):
            result, source = self._check_file(getattr(check, "__wrapped__", check), **kwargs)
        return CheckResult(result.to_dict(), check_type=result.check_type, source_path=source)

    def _with_temp_io_files(self, func, **kwargs) -> pa.Table:
        """
        Execute an input->output file transformation using temp files.

        Writes the table to a temp input file, calls func which writes
        to a temp output file, reads the output, and cleans up both.

        Args:
            func: Function to call with input_parquet and output_parquet kwargs
            **kwargs: Additional keyword arguments for func

        Returns:
            PyArrow Table from the output file
        """
        from pathlib import Path

        temp_input = Path(scratch_path(prefix="gpio_in_"))
        temp_output = Path(scratch_path(prefix="gpio_out_"))

        try:
            # Write table to temp input file
            write_geoparquet_table(
                self._table,
                str(temp_input),
                geometry_column=self._geometry_column,
            )

            # Call the function with input and output paths
            func(
                input_parquet=str(temp_input),
                output_parquet=str(temp_output),
                **kwargs,
            )

            # Read the output file
            return pq.read_table(str(temp_output))
        finally:
            unlink_released_file(temp_input)
            unlink_released_file(temp_output)

    def check(self) -> CheckResult:
        """
        Run the structure checks on the table.

        Checks include:
        - Row group optimization
        - Bbox structure and metadata, and the covering
        - Compression settings
        - Bloom filters

        Not spatial order or spec validation, which ``gpio check all`` also
        runs: ``check().verdict()`` can be ``"warning"`` for a file ``check
        all`` fails. For ``check all``'s answer, run ``gpio.check_all(path)``
        on the file.

        Measured on the source file when this Table was read from one; see
        ``CheckResult.prospective``.

        Returns:
            CheckResult with pass/fail status and details

        Example:
            >>> table = gpio.read('data.parquet')
            >>> result = table.check()
            >>> print(result.verdict(), result.failures())
        """
        from geoparquet_io.api import check

        return self._run_check(check._check_structure)

    def check_spatial(
        self,
        sample_size: int = DEFAULT_SPATIAL_SAMPLE_PAIRS,
        limit_rows: int = DEFAULT_SPATIAL_LIMIT_ROWS,
        options: CheckOptions | None = None,
    ) -> CheckResult:
        """
        Check if data is spatially ordered.

        For a file with per-row-group bbox statistics the verdict is the
        expected fraction of row groups a query can skip, relative to what a
        full tiling of the extent into as many row groups would allow, as the
        Portolan spec defines it. Below eight row groups the verdict is
        withheld: ``to_dict()["judged"]`` is False, ``passed()`` stays True (no
        failure was found), the numbers are still in ``to_dict()`` and
        ``warnings()`` says why. The spec judges such files by their rows,
        which a conformance validator such as rashid does. Files without such
        statistics fall back to comparing the distance between consecutive
        features against random pairs. That ratio does not measure pruning, so
        it is reported as a statistic and the verdict is withheld.

        Spatial order alone: ``gpio check spatial`` also judges pushdown
        readiness, so for its answer run ``gpio.check_spatial(path)`` on the file.

        Args:
            options: What to look at, as one :class:`gpio.CheckOptions` -- the
                same value ``gpio check spatial`` builds from its flags.
            sample_size: **Deprecated** (#1436), removed in the next minor
                release: use ``options=gpio.CheckOptions(random_sample_size=...)``.
            limit_rows: **Deprecated** (#1436): use
                ``options=gpio.CheckOptions(limit_rows=...)``.

        Returns:
            CheckResult with spatial ordering analysis

        Example:
            >>> table = gpio.read('data.parquet')
            >>> result = table.check_spatial()
            >>> if result.passed():
            ...     print("Data is spatially ordered")
            >>> else:
            ...     print("Consider using sort_hilbert()")
        """
        from geoparquet_io.api import check
        from geoparquet_io.core.check_options import check_options_from_keywords

        asked = check_options_from_keywords(
            "Table.check_spatial",
            options,
            random_sample_size=(
                None if sample_size == DEFAULT_SPATIAL_SAMPLE_PAIRS else sample_size
            ),
            limit_rows=None if limit_rows == DEFAULT_SPATIAL_LIMIT_ROWS else limit_rows,
        )
        return self._run_check(
            check._check_spatial_order,
            reach=asked,
            sample_size=asked.resolved_random_sample_size(),
            limit_rows=asked.resolved_limit_rows(),
        )

    def check_spatial_pushdown(self) -> CheckResult:
        """
        Check spatial filter pushdown readiness.

        Analyzes per-row-group bbox statistics and returns an estimated skip
        rate representing how many row groups a typical regional query can
        skip.

        Measured on the source file when this Table was read from one, the
        same numbers ``gpio check spatial`` prints; see
        ``CheckResult.prospective``. The verdict is the raw measurement's: a
        single row group, or native geo types with no bbox column, does not
        pass here, while ``gpio check spatial`` (and
        ``gpio.check_spatial_pushdown(path)``) pass them.

        Returns:
            CheckResult with pushdown readiness metrics

        Example:
            >>> table = gpio.read('data.parquet')
            >>> result = table.check_spatial_pushdown()
            >>> if result.passed():
            ...     print("Good pushdown readiness")
            >>> print(result.details())
        """
        from geoparquet_io.api import check

        return self._run_check(check._pushdown_readiness)

    def check_compression(self) -> CheckResult:
        """
        Check compression settings on geometry column.

        Recommends ZSTD compression for best performance.

        Measured on the source file when this Table was read from one; see
        ``CheckResult.prospective``.

        Returns:
            CheckResult with compression analysis

        Example:
            >>> table = gpio.read('data.parquet')
            >>> result = table.check_compression()
            >>> print(result.to_dict())
        """
        from geoparquet_io.api import check

        return self._run_check(check.check_compression)

    def check_bbox(
        self,
        sample_rows: int = DEFAULT_BBOX_SAMPLE_ROWS,
        all_rows: bool = False,
        options: CheckOptions | None = None,
    ) -> CheckResult:
        """
        Check bbox structure, metadata, and whether the values cover the geometry.

        Verifies:
        - Bbox column exists and has correct structure
        - GeoParquet covering metadata is present
        - A declared covering has a ``bbox`` member readers can use
        - Each row's bbox actually contains that row's geometry

        The same checks, and verdict, as ``gpio check bbox``. A bbox smaller
        than its geometry fails the check: readers prune on the covering, so
        such rows go missing from spatial query results with no error anywhere.
        A bbox larger than its geometry is reported as a warning only -- readers
        over-fetch, but the answer stays correct.

        Measured on the source file when this Table was read from one; see
        ``CheckResult.prospective``.

        Args:
            options: What to look at, as one :class:`gpio.CheckOptions` -- the
                same value ``gpio check bbox`` builds from its flags.
            sample_rows: **Deprecated** (#1436), removed in the next minor
                release: use ``options=gpio.CheckOptions(sample_rows=...)``.
                0 skips the comparison and checks structure and metadata only.
            all_rows: **Deprecated** (#1436): use
                ``options=gpio.CheckOptions(all_rows=True)``.

        Returns:
            CheckResult with bbox analysis

        Example:
            >>> table = gpio.read('data.parquet')
            >>> result = table.check_bbox()
            >>> if not result.passed():
            ...     table = table.add_bbox()
        """
        from geoparquet_io.api import check
        from geoparquet_io.core.check_options import check_options_from_keywords

        asked = check_options_from_keywords(
            "Table.check_bbox",
            options,
            sample_rows=None if sample_rows == DEFAULT_BBOX_SAMPLE_ROWS else sample_rows,
            all_rows=_asked_true(all_rows),
        )
        return self._run_check(check.check_bbox, reach=asked, options=asked)

    def check_row_groups(
        self,
        profile: CheckProfile | None = None,
        options: CheckOptions | None = None,
    ) -> CheckResult:
        """
        Check row group optimization.

        Checks if row group sizes are optimal for cloud-native access
        (recommended: 64-256 MB per group, 10k-200k rows per group).

        Measured on the source file when this Table was read from one; see
        ``CheckResult.prospective``.

        Args:
            options: What to look at, as one :class:`gpio.CheckOptions`.
            profile: **Deprecated** (#1436), removed in the next minor release:
                use ``options=gpio.CheckOptions(profile=...)``.

        Returns:
            CheckResult with row group analysis

        Example:
            >>> table = gpio.read('data.parquet')
            >>> result = table.check_row_groups()
            >>> print(result.recommendations())
        """
        from geoparquet_io.api import check
        from geoparquet_io.core.check_options import check_options_from_keywords

        asked = check_options_from_keywords("Table.check_row_groups", options, profile=profile)
        return self._run_check(check.check_row_groups, reach=asked, options=asked)

    def check_bloom_filters(self) -> CheckResult:
        """
        Check bloom filter presence on columns.

        Bloom filters enable efficient point lookups on low-cardinality columns
        (city names, land use types, integer ranges).

        Measured on the source file when this Table was read from one; see
        ``CheckResult.prospective``.

        Returns:
            CheckResult with bloom filter analysis

        Example:
            >>> table = gpio.read('data.parquet')
            >>> result = table.check_bloom_filters()
            >>> print(result.to_dict())
        """
        from geoparquet_io.api import check

        return self._run_check(check.check_bloom_filters)

    def check_optimization(self) -> CheckResult:
        """
        Check combined spatial query optimization.

        Evaluates five factors that affect spatial query performance:
        native geo types, geo bbox stats, spatial sorting, row group size,
        and compression.

        Measured on the source file when this Table was read from one; see
        ``CheckResult.prospective``.

        Returns:
            CheckResult with optimization analysis including score and level

        Example:
            >>> table = gpio.read('data.parquet')
            >>> result = table.check_optimization()
            >>> print(result.to_dict()['score'], '/', result.to_dict()['total_checks'])
        """
        from geoparquet_io.api import check

        return self._run_check(check.check_optimization)

    def validate(self, version: str | None = None) -> CheckResult:
        """
        Validate against GeoParquet specification.

        Checks compliance with GeoParquet 1.0, 1.1, 2.0, or auto-detects version.

        Measured on the source file when this Table was read from one, so the
        detected version is the one the file declares; see
        ``CheckResult.prospective``.

        Args:
            version: Target GeoParquet version (None for auto-detect)

        Returns:
            CheckResult with validation results

        Example:
            >>> table = gpio.read('data.parquet')
            >>> result = table.validate()
            >>> if result.passed():
            ...     print(f"Valid GeoParquet {table.geoparquet_version}")
        """
        from geoparquet_io.api import check

        return self._run_check(check.validate, version=version)

    def fix(
        self,
        checks: list[str] | None = None,
        output: str | Path | None = None,
        *,
        options: CheckOptions | None = None,
        overwrite: bool = False,
        verbose: bool = False,
    ) -> Table:
        """
        Repair what the checks find, into a new Table, as ``gpio check all --fix``.

        Runs the structure checks and the spatial-order check on the source
        file (or, for a Table with no single file behind it, on a temp write of
        its rows), then applies the fixes they offer: drop a disallowed covering,
        add or remove the bbox column and its metadata, Hilbert-sort, and
        rewrite with ZSTD and :data:`DEFAULT_ROW_GROUP_ROWS` rows per group.
        Never writes in place: the file this Table was read from is untouched.

        The compression and row-group fixes are one rewrite: selecting either
        applies both whenever that one is needed.

        Args:
            options: Which repairs to apply and where to write them, as one
                :class:`gpio.CheckOptions` -- the same value ``gpio check``
                builds from ``--fix``/``--fix-output``/``--overwrite``. Its
                ``checks``, ``fix_output`` and ``overwrite`` are what the three
                keywords below set.
            checks: **Deprecated** (#1436), removed in the next minor release:
                use ``options=gpio.CheckOptions(checks=...)``. The checks whose
                fixes to apply, from ``"bbox"``, ``"covering"``,
                ``"compression"``, ``"row_groups"`` and ``"spatial"``. None
                (default) applies them all.
            output: **Deprecated** (#1436): use
                ``options=gpio.CheckOptions(fix_output=...)``. Write the
                repaired file here and return a Table read from it. None
                (default) repairs into a scratch file and returns the rows in
                memory. Refused when it is this Table's source.
            overwrite: **Deprecated** (#1436): use
                ``options=gpio.CheckOptions(overwrite=True)``. Replace an existing ``output``. Without it an existing
                file is refused, as ``--fix-output`` refuses one without
                ``--overwrite``. A remote ``output`` is not looked up (gpio
                does not stat an object store), so an existing remote object
                is replaced whatever this is set to; only the source itself,
                under any scheme alias (``s3a://`` for ``s3://``), is refused.
            verbose: Log each fix as it runs

        Returns:
            A new Table with the fixes applied

        Raises:
            InvalidParameterError: An unknown check name, or ``output`` naming
                the source file
            GeoParquetError: ``output`` exists and ``overwrite`` is not set

        Example:
            >>> fixed = gpio.read('data.parquet').fix()
            >>> gpio.read('data.parquet').fix(checks=["spatial"], output='sorted.parquet')
        """
        from pathlib import Path

        from geoparquet_io.api import check
        from geoparquet_io.core.check_fixes import apply_all_fixes
        from geoparquet_io.core.check_options import FIXABLE_CHECKS, check_options_from_keywords
        from geoparquet_io.core.exceptions import InvalidParameterError
        from geoparquet_io.core.file_utils import handle_output_overwrite, is_same_file_path

        plan_options = check_options_from_keywords(
            "Table.fix",
            options,
            checks=checks,
            fix_output=None if output is None else os.fspath(output),
            overwrite=_asked_true(overwrite),
        )
        output = plan_options.fix_output
        overwrite = bool(plan_options.overwrite)
        wanted = set(plan_options.resolved_checks())
        unknown = sorted(wanted - set(FIXABLE_CHECKS))
        if unknown:
            raise InvalidParameterError(
                "checks", f"unknown {unknown}; choose from {list(FIXABLE_CHECKS)}"
            )
        if output is not None and is_same_file_path(os.fspath(output), self._source_path):
            raise InvalidParameterError(
                "output",
                "is this Table's source file, and fix() never rewrites its input. Name "
                "another path, or leave output unset for the result in memory.",
            )
        if output is not None:
            # The CLI repair path's policy (_copy_to_fix_output): the old file
            # survives until the repaired one replaces it.
            handle_output_overwrite(
                os.fspath(output), overwrite, self._source_path, flag="overwrite=True"
            )

        def repair(path: str, target: str) -> None:
            results = check._check_structure(path).to_dict()
            if "spatial" in wanted:
                results["spatial"] = check._check_spatial_order(path).to_dict()
            plan = {name: (found if name in wanted else {}) for name, found in results.items()}
            # The repair keeps the input's GeoParquet version, read off the bbox check.
            plan["bbox"] = plan["bbox"] or {
                key: results["bbox"].get(key) for key in ("file_type", "version")
            }
            apply_all_fixes(path, target, plan, verbose=verbose)

        # One activation for the whole repair: the checks, the rewrite and the
        # read-back all reach the store the way ``plan_options.remote`` asks.
        with check._reaching(plan_options):
            if output is not None:
                self._run_on_one_file(repair, os.fspath(output))
                return read(output)
            target = scratch_path(prefix="gpio_fix_")
            try:
                self._run_on_one_file(repair, target)
                # Read with pyarrow, not read(): the Table must not be a view of a scratch file.
                return Table(pq.read_table(target), geometry_column=self._geometry_column)
            finally:
                unlink_released_file(Path(target))

    def add_admin_divisions(
        self,
        *,
        dataset: str = "gaul",
        levels: list[str] | None = None,
        vecorel: bool = False,
        prefix: str | None = None,
    ) -> Table:
        """
        Add administrative division columns via spatial join.

        Enriches each row with country codes and/or admin subdivision codes
        based on spatial intersection with an administrative boundaries dataset.

        Args:
            dataset: Boundaries dataset ("gaul", "overture", or custom URL).
                Default matches the CLI
                (`gpio add admin-divisions --dataset`).
            levels: Admin levels to add (e.g., ["country", "department"]). None
                adds every level the dataset provides, matching the CLI with no
                ``--levels``: ``["continent", "country", "department"]`` for
                GAUL, ``["country", "region"]`` for Overture.
            vecorel: Output Vecorel-compliant columns. Forces Overture dataset
                with country,region levels. (default: False)
            prefix: Column name prefix, as with the CLI's ``--prefix``. None
                uses the dataset's own name (``gaul_country``,
                ``overture_country``); "admin" produces ``admin:country``.

        Returns:
            Table with admin division columns added

        Example:
            >>> table = gpio.read('data.parquet')
            >>> enriched = table.add_admin_divisions(levels=["country"])
            >>> # Keep the pre-1.4 column names when switching datasets
            >>> enriched = table.add_admin_divisions(
            ...     dataset="overture", prefix="overture"
            ... )
            >>> # Vecorel-compliant output
            >>> enriched = table.add_admin_divisions(vecorel=True)
        """
        from geoparquet_io.core.add.admin_divisions import add_admin_divisions_multi
        from geoparquet_io.core.admin_datasets import default_admin_levels

        if vecorel:
            dataset = "overture"
            levels = ["country", "region"]

        result_table = self._with_temp_io_files(
            add_admin_divisions_multi,
            dataset_name=dataset,
            levels=levels or default_admin_levels(dataset),
            vecorel=vecorel,
            prefix=prefix,
            verbose=False,
        )
        return self._wrap(result_table, self._geometry_column)

    def add_bbox_metadata(self, bbox_column: str | None = None) -> Table:
        """
        Add bbox covering metadata to the table schema.

        Updates the GeoParquet metadata to indicate that the bbox column
        provides per-feature bounding boxes for the geometry column.
        This enables query engines to use bbox for efficient filtering.

        Note: This requires the bbox column to already exist. Use add_bbox()
        first if the table doesn't have a bbox column.

        The table must already carry GeoParquet `geo` metadata: `covering`
        describes a geometry column that `encoding` and `geometry_types` define,
        and inventing that block produced metadata failing its own spec checks
        (#713). A table read from plain Parquet is refused here exactly as
        `gpio add bbox-metadata` refuses the file.

        Args:
            bbox_column: Name of the bbox column. None (the default) detects it
                as `gpio add bbox-metadata` does: the covering's column, else "bbox".

        Returns:
            Table with updated metadata

        Raises:
            GeoParquetError: If the table carries no GeoParquet metadata
            ValueError: If the geometry or bbox column is missing, or the
                declared version predates GeoParquet 1.1

        Example:
            >>> table = gpio.read('data.parquet')
            >>> table = table.add_bbox().add_bbox_metadata()
        """
        from geoparquet_io.core.add.bbox_metadata import add_bbox_metadata_table

        geom_col = str(self._geometry_column) if self._geometry_column is not None else None
        new_table = add_bbox_metadata_table(
            self._table,
            bbox_column=bbox_column,
            geometry_column=geom_col,
        )

        return self._wrap(new_table, self._geometry_column)

    def add_stac_metadata(
        self,
        collection: dict | str | Path,
        *,
        version: str = DEFAULT_STAC_GEOPARQUET_VERSION,
    ) -> Table:
        """
        Attach a STAC Collection under the `stac-geoparquet` metadata key.

        A stac-geoparquet file holds STAC Items as rows; this carries the
        Collection those Items belong to in the file's own metadata, so a
        reader that has the file has the Collection too.

        The value is `{"version": ..., "collections": {<id>: <collection>}}`:
        `collections` is a map keyed by collection id. The singular `collection` key of
        the 1.0.0 release is deprecated in 1.1.0, so it is written only under version
        1.0.0 (beside the map, and a 1.0.0 value can hold just one Collection). Every
        other metadata key, `geo` included, is kept.

        A `stac-geoparquet` key the table already carries keeps every
        collection it already named: this call's Collection is added to the
        existing `collections` map (replacing its own id if that id was
        already there), not written over the whole key. The declared version
        always becomes the one this call asks for.

        Mirrors `gpio add stac-metadata`, which writes the same value into an
        already-written file's footer without re-encoding it.

        Args:
            collection: A STAC Collection dict, or a path to a JSON file with one
            version: stac-geoparquet spec version, "1.0.0" or "1.1.0"

        Returns:
            Table with the key set on its schema metadata

        Raises:
            GeoParquetError: If the version is not one the spec defines, the
                Collection cannot be read, or it has no `id`

        Example:
            >>> table = gpio.read('items.parquet')
            >>> table.add_stac_metadata('collection.json').write('out.parquet')
        """
        from geoparquet_io.core.add.stac_metadata import add_stac_metadata_table

        new_table = add_stac_metadata_table(self._table, collection, version=version)
        return self._wrap(new_table, self._geometry_column)

    def partition_by_string(
        self,
        output_dir: str | Path,
        column: str,
        *,
        chars: int | None = None,
        hive: bool = False,
        overwrite: bool = False,
        compression: str | None = None,
        compression_level: int | None = None,
    ) -> dict:
        """
        Partition by string column values.

        Creates partitioned output files based on unique values (or prefixes)
        of a string column.

        Args:
            output_dir: Output directory for partition files
            column: Column name to partition by
            chars: Use first N characters as prefix (None for full value)
            hive: Use Hive-style partitioning (column=value/) (default: False, matches CLI --hive)
            overwrite: Overwrite existing files
            compression: Compression codec
            compression_level: Compression level. None lets the codec pick its
                own default, matching the CLI -- a fixed value is rejected by
                codecs whose valid range excludes it (GZIP accepts 1-9).

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}`` -- the
            same dict every ``partition_by_*`` method returns, where
            ``file_count`` counts the ``.parquet`` files under ``output_dir``.

        Example:
            >>> table = gpio.read('data.parquet')
            >>> stats = table.partition_by_string(
            ...     'output/',
            ...     column='country_code',
            ...     hive=True
            ... )
        """
        from geoparquet_io.core.partition.by_string import partition_by_string

        return _run_partition_with_temp_file(
            self._table,
            self._geometry_column,
            partition_by_string,
            output_dir,
            temp_prefix="gpio_part_str",
            core_kwargs={
                "column": column,
                "chars": chars,
                "hive": hive,
                "overwrite": overwrite,
            },
            compression=compression,
            compression_level=compression_level,
        )

    def partition_by_kdtree(
        self,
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
    ) -> dict:
        """
        Partition by KD-tree spatial cells.

        Recursively splits the data spatially using KD-tree algorithm,
        creating balanced partitions based on geometry distribution.

        Like ``gpio partition kdtree``, this refuses to guess: pass
        ``iterations``, or pass ``auto=True`` to size the tree from the row count.
        A table already carrying a ``kdtree_cell`` column needs neither -- the
        existing cells drive the partition and no tree is built.

        Args:
            output_dir: Output directory for partition files
            iterations: Number of KD-tree splits (creates 2^iterations partitions).
                Required unless ``auto=True``. Mirrors ``--partitions``, which the
                CLI spells as the partition count itself.
            auto: Size the tree from the row count (default: False). Mirrors the
                CLI's default auto mode; mutually exclusive with ``iterations``.
            target_rows: Target rows per partition when ``auto=True``
                (default: 120000). Mirrors ``--auto N``.
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            keep_kdtree_column: Keep the generated ``kdtree_cell`` column in the output
                files. None (default) follows ``hive``: kept for Hive-style
                output, dropped for flat output where the value is already in
                the file name. Mirrors ``--keep-kdtree-column``.
            overwrite: Overwrite existing files
            compression: Compression codec
            compression_level: Compression level. None lets the codec pick its
                own default, matching the CLI -- a fixed value is rejected by
                codecs whose valid range excludes it (GZIP accepts 1-9).

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}`` -- the
            same dict every ``partition_by_*`` method returns, where
            ``file_count`` counts the ``.parquet`` files under ``output_dir``.

        Raises:
            InvalidParameterError: If both ``iterations`` and ``auto`` were given,
                or neither was and the table does not already carry the column

        Example:
            >>> table = gpio.read('data.parquet')
            >>> stats = table.partition_by_kdtree('output/', iterations=6)
            >>> auto = table.partition_by_kdtree('output/', auto=True)
        """
        from geoparquet_io.core.partition.by_kdtree import partition_by_kdtree

        if "kdtree_cell" in self._table.column_names:
            # The table already carries the kdtree column: the add step is
            # skipped and the existing cells drive the partition, so there is
            # no tree to size (`add_kdtree(...).partition_by_kdtree(dir)` needs
            # no sizing parameter). Only the contradiction of naming both is
            # still refused, before any I/O is spent on it.
            if auto and iterations is not None:
                from geoparquet_io.core.exceptions import InvalidParameterError

                raise InvalidParameterError("auto", ITERATIONS_CONFLICT)
        else:
            require_iterations_or_auto(iterations, ("rows", target_rows) if auto else None)

        return _run_partition_with_temp_file(
            self._table,
            self._geometry_column,
            partition_by_kdtree,
            output_dir,
            temp_prefix="gpio_part_kd",
            core_kwargs={
                "iterations": iterations,
                "auto_target_rows": ("rows", target_rows) if auto else None,
                "hive": hive,
                "keep_kdtree_column": keep_kdtree_column,
                "overwrite": overwrite,
            },
            compression=compression,
            compression_level=compression_level,
        )

    def partition_by_admin(
        self,
        output_dir: str | Path,
        *,
        dataset: str = "gaul",
        levels: list[str] | None = None,
        hive: bool = False,
        overwrite: bool = False,
        vecorel: bool = False,
        compression: str | None = None,
        compression_level: int | None = None,
    ) -> dict:
        """
        Partition by administrative boundaries.

        Partitions data based on country codes and/or admin subdivisions
        using a spatial join with an administrative boundaries dataset.

        Args:
            output_dir: Output directory for partition files
            dataset: Boundaries dataset ("gaul", "overture", or custom URL)
            levels: Admin levels to partition by (e.g., ["country",
                "department"] for GAUL, ["country", "region"] for Overture)
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            overwrite: Overwrite existing files
            vecorel: Output Vecorel-compliant admin columns
                (admin:country_code, admin:subdivision_code) in each partition
                with schema metadata. Forces the Overture dataset with
                country,region levels. (default: False)
            compression: Compression codec
            compression_level: Compression level. None lets the codec pick its
                own default, matching the CLI -- a fixed value is rejected by
                codecs whose valid range excludes it (GZIP accepts 1-9).

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}`` -- the
            same dict every ``partition_by_*`` method returns, where
            ``file_count`` counts the ``.parquet`` files under ``output_dir``.

        Example:
            >>> table = gpio.read('data.parquet')
            >>> stats = table.partition_by_admin(
            ...     'output/',
            ...     dataset='gaul',
            ...     levels=['country', 'department']
            ... )
        """
        from geoparquet_io.core.partition.admin_hierarchical import (
            partition_by_admin_hierarchical,
        )

        if vecorel:
            dataset = "overture"
            levels = ["country", "region"]

        return _run_partition_with_temp_file(
            self._table,
            self._geometry_column,
            partition_by_admin_hierarchical,
            output_dir,
            temp_prefix="gpio_part_adm",
            core_kwargs={
                "dataset_name": dataset,
                "levels": levels or ["country"],
                "hive": hive,
                "overwrite": overwrite,
                "vecorel": vecorel,
            },
            compression=compression,
            compression_level=compression_level,
        )

    @classmethod
    def explain_analyze(
        cls,
        file_path: str,
        query: str | None = None,
    ) -> dict:
        """
        Run EXPLAIN ANALYZE on a DuckDB query against a Parquet file.

        Shows per-operator timing, cardinality, filter pushdown detection,
        and row group pruning analysis.

        Args:
            file_path: Path to the input Parquet file.
            query: Optional SQL query. ``{file}`` is replaced by the file path
                   as a quoted, escaped SQL string literal (``'{file}'`` means
                   the same). Defaults to SELECT * FROM read_parquet({file}).

        Returns:
            Dictionary with operators, timing, and analysis results.

        Example:
            >>> result = Table.explain_analyze('input.parquet')
            >>> for op in result['operators']:
            ...     print(f"{op['name']}: {op['timing']:.6f}s")
        """
        from geoparquet_io.core.benchmark import explain_analyze as _explain_analyze

        return _explain_analyze(
            file_path=file_path,
            query=query,
        )

    def __repr__(self) -> str:
        """String representation of the Table."""
        geom_str = f", geometry='{self._geometry_column}'" if self._geometry_column else ""
        return f"Table(rows={self.num_rows}, columns={len(self.column_names)}{geom_str})"
