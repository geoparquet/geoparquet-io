"""Fluent, chainable Table API for GeoParquet transformations."""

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
from geoparquet_io.core.geoarrow_encoding import with_parquet_crs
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
    """Run a partition function on a temp file of *table*; return output_dir, file_count and hive.
    A local count is what the directory holds; a remote one is what the core function uploaded.
    """
    from pathlib import Path as PathLib

    from geoparquet_io.core.remote import is_remote_url

    temp_input = PathLib(scratch_path(prefix=f"{temp_prefix}_"))

    try:
        write_geoparquet_table(
            table,
            str(temp_input),
            geometry_column=geometry_column,
            compression=compression,
            compression_level=compression_level,
        )

        written = core_fn(
            input_parquet=str(temp_input),
            output_folder=str(output_dir),
            **core_kwargs,
            verbose=False,
        )

        # ``Path`` would turn ``s3://`` into ``s3:/``.
        remote = is_remote_url(str(output_dir))
        output_path = str(output_dir) if remote else str(PathLib(output_dir))
        return {
            "output_dir": output_path,
            "file_count": written if remote else len(get_all_parquet_files(output_path)),
            "hive": core_kwargs.get("hive", False),
        }
    finally:
        unlink_released_file(temp_input)


def _calculate_bounds_from_table(
    table: pa.Table,
    geometry_column: str | None,
) -> tuple[float, float, float, float] | None:
    """``(xmin, ymin, xmax, ymax)`` of an in-memory table's geometry, or None if nothing to measure.
    An infinite coordinate raises ``GeometryError``.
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
    """Which geometry column a projected table should report, or None when none is left.
    Keeps the current one if it survived, else the carried block's primary, else a detected one.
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
    """
    # Registers the GeoArrow types process-wide. Without it a native GEOMETRY/GEOGRAPHY column
    # arrives as bare `binary`, and a secondary one is left out of `geo.columns` on write.
    import geoarrow.pyarrow  # noqa: F401

    from geoparquet_io.core.parquet_writer import resolve_output_geoparquet_version

    arrow_table = with_parquet_crs(pq.read_table(str(path), **kwargs), str(path))
    table = Table(arrow_table)
    # Lets write() pick the version the CLI would for this file, even when pq.read_table demoted
    # native geometry columns to plain binary.
    table._auto_version_hint = resolve_output_geoparquet_version(None, input_file=str(path))
    # `check_*` and `validate()` measure this file, not a re-write of its rows. A projected or
    # filtered read is not a view of the file, so it gets no source.
    if not _SHAPE_CHANGING_READ_KWARGS & kwargs.keys():
        table._remember_source(str(path))
    return table


#: ``pq.read_table`` arguments that make the Table differ from the file's rows.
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
    """Read a Hive-partitioned directory, a flat directory of files, or a glob as one Table.

    Args:
        path: Path to partition root directory or glob pattern
        hive_input: Explicitly enable/disable hive partitioning. None = auto-detect.
        allow_schema_diff: If True, allow merging schemas across files with different columns
        remote: How the object store is reached, as one :class:`gpio.RemoteOptions`.
        s3_endpoint: **Deprecated**, gone in the next minor release: use ``remote``.
        s3_region: **Deprecated**: use ``remote=gpio.RemoteOptions(s3_region=...)``.
        s3_use_ssl: **Deprecated**: use ``RemoteOptions(s3_use_ssl=...)``. Only False counts.
        aws_profile: **Deprecated**: use ``remote=gpio.RemoteOptions(profile=...)``.

    Returns:
        Table containing all partition data combined
    """
    from geoparquet_io.core.duckdb_metadata import resolve_rewrite_url
    from geoparquet_io.core.duckdb_utils import (
        _wrap_query_with_wkb_conversion,
        describe_query,
        get_duckdb_connection,
        parse_duckdb_geo_type,
        s3_config_scope,
    )
    from geoparquet_io.core.edges import agree_across_files
    from geoparquet_io.core.geoarrow_encoding import stated_crs
    from geoparquet_io.core.geometry_detection import primary_geometry_column
    from geoparquet_io.core.parquet_writer import resolve_input_crs
    from geoparquet_io.core.partition.reader import build_read_parquet_expr, resolve_read_path
    from geoparquet_io.core.remote import needs_httpfs
    from geoparquet_io.core.streaming import apply_geoarrow_extension_type
    from geoparquet_io.core.write_funnels import _edges_by_file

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
        resolve_rewrite_url(path_str)
        con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(path_str))
        try:
            query = f"SELECT * FROM {expr}"
            geometries = {
                name: parsed[1]
                for name, type_ in describe_query(con, query)
                if (parsed := parse_duckdb_geo_type(type_))
            }
            query = _wrap_query_with_wkb_conversion(query, geometries)
            arrow_table = con.sql(query).arrow().read_all()
            files = (
                _edges_by_file(con, resolve_read_path(path_str, hive_input)[0])
                if geometries
                else {}
            )
        finally:
            con.close()

        # DuckDB's Arrow export drops edges and some CRSs. A file with the column states both.
        for name, described_crs in geometries.items():
            edges = {
                file: {name: columns[name]} for file, columns in files.items() if name in columns
            }
            agreed = agree_across_files(edges).get(name)
            crs = resolve_input_crs(None, input_file=next(iter(edges), None), geometry_column=name)
            # A spelling of the default, such as EPSG:4326, resolves to None: keep it as it is.
            arrow_table = apply_geoarrow_extension_type(
                arrow_table, name, stated_crs(crs or described_crs), agreed
            )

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
    """Convert a GeoPackage, GeoJSON, Shapefile, FlatGeobuf, FileGDB or CSV/TSV file to a Table.
    Unlike the CLI, this does NOT apply Hilbert sorting: chain .sort_hilbert() for that.

    Args:
        path: Path to input file (local or S3 URL)
        geometry_column: Requested name (default: 'geometry'); honoured only for WKT or lat/lon
        wkt_column: For CSV or a Parquet file with no geometry column: column containing WKT
        lat_column: For the same inputs: latitude column (auto-detected if not specified)
        lon_column: For the same inputs: longitude column (auto-detected if not specified)
        delimiter: For CSV: field delimiter (auto-detected if not specified)
        skip_invalid: Skip invalid geometries instead of erroring
        profile: **Deprecated**, gone in the next minor release: use ``RemoteOptions(profile=...)``.
        remote: How the source's object store is reached, as one :class:`gpio.RemoteOptions`.
        layer: Layer name for GeoPackage or FileGDB. Default: the first layer.
        linearize_curves: Stroke curved geometries into linear ones (default: True). False raises.
        max_angle_deg: Maximum angular step per stroked arc segment in degrees (default: 4.0)
        encoding: Source text encoding, e.g. ``CP932``. Unnamed non-UTF-8 raises an error.
        force_2d: Drop Z and M coordinates so a 3D source becomes 2D (default: False).

    Returns:
        Table for chaining operations
    """
    from geoparquet_io.core.convert import read_spatial_to_arrow

    remote = remote_options_from_keywords("convert", remote, profile=profile)
    # DuckDB gets the endpoint and region from the ambient S3 config. The profile is also passed
    # explicitly because `read_spatial_to_arrow` hands it to GDAL.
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
    """Extract features from an ArcGIS Feature Service to a Table, with server-side filtering.
    Unlike the CLI, this does NOT apply Hilbert sorting: chain .sort_hilbert() for that.

    Args:
        service_url: ArcGIS Feature Service URL with layer ID (ends in /FeatureServer/0)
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
        batch_size: Features per page. None uses the server's maximum, up to 2000; lower on errors.
        max_workers: Number of concurrent requests (1 = sequential, 2-3 recommended)
        output_crs: 'native' for the layer's own CRS, or an EPSG code. None (default) gives WGS84.
        max_allowable_offset: Server-side geometry generalization tolerance, in output-CRS units
        timeout: Per-request HTTP timeout in seconds (default 60). Raise it for large geometries.

    Returns:
        Table for chaining operations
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

    # exclude_cols="geometry" leaves no geo block, so report no geometry column and let write()
    # emit plain Parquet.
    return Table(arrow_table, geometry_column=_surviving_geometry_column(None, arrow_table))


def _asked_true(flag: bool) -> bool | None:
    """A boolean keyword's value, or None when it is still its ``False`` default."""
    return flag or None


def _asked_fields(write: WriteOptions) -> set[str]:
    """The fields of *write* a caller asked for: every one that is not None.
    ``write_strategy="auto"`` and an empty ``RemoteOptions()`` count as not asked.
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
        # Name `profile=` as the caller wrote it, not the `remote` field it sets.
        named = ", ".join(
            "profile" if name == "remote" and wrote_profile is not None else name for name in both
        )
        raise TypeError(
            f"Table.write() got {named} both in options and as a keyword; "
            "set each field in one place"
        )
    return dataclasses.replace(base, **keywords)


class Table:
    """Fluent wrapper around PyArrow Table for GeoParquet operations.
    Operations such as add_bbox(), sort_hilbert() and extract() return a Table, so they chain.
    """

    def __init__(
        self,
        table: pa.Table,
        geometry_column: str | None = None,
        crs: dict | str | None = None,
    ):
        """Create a Table wrapper.

        Args:
            table: PyArrow Table containing GeoParquet data
            geometry_column: Name of geometry column (auto-detected if None)
            crs: CRS (PROJJSON dict or string) if the table states none; one it states wins
        """
        self._table = table
        from geoparquet_io.core.arrow_geo_metadata import with_given_crs
        from geoparquet_io.core.crs_utils import (
            _as_comparable,
            crs_equal,
            crs_of,
            get_crs_display_name,
            load_crs,
        )
        from geoparquet_io.core.geometry_detection import primary_geometry_column

        # A derived table may lack the named column: ``write()`` refuses that name, so only the
        # unnamed case is answered here.
        self._geometry_column = (
            geometry_column if geometry_column is not None else primary_geometry_column(table)
        )
        # Set by read(), because pq.read_table can demote native geometry columns to plain binary
        # and hide the version. None when the table wasn't read from a file.
        self._auto_version_hint: str | None = None
        # The file this Table is a view of, with its size and mtime at read(). Not carried through
        # _wrap: a transformed table is different bytes.
        self._source_path: str | None = None
        self._source_stat: tuple[int, int] | None = None
        crs = _as_comparable(crs)
        column = self._geometry_column
        if crs is not None and column is not None and column in table.column_names:
            stated = crs_of(table, geometry_column=column, quiet=True)
            if stated is None:
                self._table = with_given_crs(table, column, crs)
            elif not crs_equal(load_crs(stated) or stated, load_crs(crs) or crs):
                warn(
                    f"crs={get_crs_display_name(crs)} is ignored: the table states "
                    f"{get_crs_display_name(stated)}. To change coordinates, use Table.reproject()."
                )
                crs = None
        self._crs_hint: dict | str | None = crs

    _KEEP_CRS_HINT = object()

    def _wrap(
        self,
        table: pa.Table,
        geometry_column: str | None,
        crs: dict | str | None | object = _KEEP_CRS_HINT,
    ) -> Table:
        """Build a derived Table, carrying the CRS and auto-version hints forward to write().
        An operation that changes the CRS must pass ``crs=``, or the hint mislabels the coordinates.
        """
        # The sentinel default widens `crs` to `object`; past the identity test
        # only the declared CRS shapes remain, which the cast states.
        hint = self._crs_hint if crs is Table._KEEP_CRS_HINT else cast("dict | str | None", crs)
        if crs is Table._KEEP_CRS_HINT and geometry_column != self._geometry_column:
            hint = None  # it describes the other column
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
        """Read a BigQuery table, view or query; native GEOGRAPHY columns get spherical edges.
        A view runs as a query job billed by bytes scanned: filter it, a large result can fail.

        Args:
            table_id: Fully qualified table ID (project.dataset.table). Omit it with ``sql``.
            sql: One GoogleSQL SELECT/WITH to read instead; excludes column and filter options
            project: GCP project ID (overrides project in table_id if set; required with ``sql``)
            credentials_file: Path to service account JSON file
            where: SQL WHERE in BigQuery syntax; on a view, only bare names and '...' strings
            bbox: Bounding box for spatial filter as "minx,miny,maxx,maxy"
            bbox_mode: Filtering mode - "auto" (default), "server", or "local"
            bbox_threshold: Row count threshold for auto mode (default: 500000)
            limit: Maximum rows to extract
            columns: Columns to include (None or [] = all; a blank entry raises)
            exclude_columns: Columns to exclude (a blank entry raises)
            geography_column: Geometry column. Native GEOGRAPHY is detected; name a VARCHAR one
            geometry_format: Format of VARCHAR geometry ("wkt" or "geojson")
            edges: One of ``edges.EDGES``. Default "spherical" (GEOGRAPHY) or "planar" (VARCHAR)

        Returns:
            Table for chaining operations

        Raises:
            FileNotFoundError: If credentials_file doesn't exist
            RuntimeError: If BigQuery query fails
        """
        from geoparquet_io.core.column_selection import join_column_list
        from geoparquet_io.core.extract_bigquery import extract_bigquery

        # Check inside the join: [""] joins to "", which the core reads as "option not given" and
        # widens the request to every column.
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
        """Create a Table by polygonizing a categorical raster band (contourrs).
        Requires the ``raster`` extra; its contourrs dependency needs Python >= 3.12.

        Args:
            input_raster: Path to the raster (anything rasterio can open)
            band: Raster band to polygonize (default: 1)
            values: Pixel values to keep (default: every class)
            value_column: Name of the class attribute column (default: 'value')
            nodata: Nodata value to exclude (default: the raster's own tag)
            use_mask: Honor the raster's mask/nodata (default: True)
            repair_geometry: Repair the self-touching rings contourrs emits (default: True)

        Returns:
            Table with one feature per contiguous class region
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
        """Create a Table of filled contour bands from an elevation raster.
        Requires the ``raster`` extra; its contourrs dependency needs Python >= 3.12.

        Args:
            input_raster: Path to the raster (anything rasterio can open)
            levels: Explicit break values; or use interval
            interval: Generate breaks every N units from ``base`` (mutually exclusive with levels)
            base: Offset for interval breaks (default: 0.0)
            band: Raster band to contour (default: 1)
            nodata: Nodata value to exclude (default: the raster's own tag)
            use_mask: Honor the raster's mask/nodata (default: True)
            min_column: Column name for each band's lower break
            max_column: Column name for each band's upper break

        Returns:
            Table with one feature per contour band polygon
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
        sort_by: str | None = None,
    ) -> Table:
        """Create Table from WFS layer.
        For very large datasets (1M+ features), use max_workers > 1 for parallel pagination.

        Args:
            service_url: WFS service URL
            typename: Feature type name (e.g., 'cities' or 'ns:cities')
            version: WFS version ('2.0.0', '1.1.0', '1.0.0'). Default 'auto' tries them in order.
            bbox: Filter (xmin, ymin, xmax, ymax), x,y, in the requested CRS. Never reprojected.
            limit: Maximum features to fetch
            max_workers: Parallel requests for large datasets (default: 1)
            page_size: Features per page when using parallel mode (default: 100000)
            axis_order: How the x,y bbox is sent: 'auto', 'xy', or 'latlon' (e.g. ArcGIS WFS)
            strict_crs: Fail when the server returns another CRS. False (default) warns, uses it.
            auto_tile: Tile when the server caps responses (default: True). False warns if truncated.
            sort_by: Attribute to order pages by; a unique one is safest (default: the first one)

        Returns:
            Table for chaining operations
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
            sort_by=sort_by,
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
        """Get the Coordinate Reference System (CRS) of the geometry column.

        Returns:
            PROJJSON dict, string identifier, or None (OGC:CRS84 default)
        """
        from geoparquet_io.core.crs_utils import crs_of

        embedded: dict | str | None = crs_of(self._table, geometry_column=self._geometry_column)
        if embedded is not None:
            return embedded
        return self._crs_hint

    @property
    def bounds(self) -> tuple[float, float, float, float] | None:
        """Get the bounding box of all geometries in the table.

        Returns:
            Tuple of (xmin, ymin, xmax, ymax) or None if empty/error
        """
        return _calculate_bounds_from_table(self._table, self._geometry_column)

    @property
    def schema(self) -> pa.Schema:
        """
        Get the PyArrow schema of the table.

        Returns:
            PyArrow Schema object
        """
        return self._table.schema

    @property
    def source_path(self) -> str | None:
        """The file this Table was read from, or None once the Table is not a view of a file.
        ``check_*`` and ``validate()`` measure this file if it is local and unchanged.

        Returns:
            Path string or None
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
        """Get the GeoParquet version the file declares, exactly as its metadata carries it.
        ``write()`` can stamp another version: it writes 1.x inputs as 1.1.

        Returns:
            Version string or None
        """
        from geoparquet_io.core.geo_metadata import geo_info_from_metadata

        version: str | None = geo_info_from_metadata(self._table.schema.metadata)["version"]
        return version

    def info(self, verbose: bool = True) -> dict | None:
        """Print or return summary information about the Table.

        Args:
            verbose: If True, print to stdout and return None. If False, return dict with metadata.

        Returns:
            dict with metadata if verbose=False, else None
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
        """Write the table to GeoParquet, GeoPackage, FlatGeobuf, CSV, Shapefile or GeoJSON.
        The path is local or a cloud URL, and its extension picks the format unless you do.

        Args:
            path: Output file path (local or cloud URL)
            options: One :class:`gpio.WriteOptions`; ``compression`` to ``profile`` merge into it.
            format: 'parquet', 'geopackage', 'flatgeobuf', 'csv', 'shapefile' or 'geojson'
            compression: GeoParquet codec (ZSTD, GZIP, BROTLI, LZ4, SNAPPY, UNCOMPRESSED)
            compression_level: Compression level for GeoParquet
            row_group_size_mb: Target row group size in MB for GeoParquet
            row_group_rows: Rows per group (None: 49,152). Above 2,048, snaps to a multiple of it.
            geoparquet_version: 1.0, 1.1, 1.1-geoarrow (no bbox column), 2.0, or None to preserve.
            write_strategy: 'in-memory', 'streaming', 'duckdb-kv' (the 'auto' one) or 'disk-rewrite'
            memory_limit: DuckDB memory cap, e.g. '2GB', for duckdb-kv and disk-rewrite
            profile: **Deprecated**, gone in the next minor release: use ``remote``.
            remote: How the object store is reached, as one :class:`gpio.RemoteOptions`.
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
            bbox: GeoPackage/FlatGeobuf/CSV row filter, a tuple or "xmin,ymin,xmax,ymax"
            geometry: GeoPackage/FlatGeobuf/CSV row filter: GeoJSON or WKT text, or @filepath
            where: DuckDB WHERE clause row filter for GeoPackage/FlatGeobuf/CSV
            use_first_geometry: Use the first geometry when ``geometry`` has several features

        Returns:
            Path to written file (local temp path if uploaded to cloud)

        Raises:
            TypeError: If ``options`` is not a ``WriteOptions``, or a field is also a keyword.
            InvalidParameterError: On a geometry name not in the table, or another format's option
        """
        # The merge folds deprecated `profile=` into `remote=`, so the warning names this method.
        write = _merge_write_options(options, locals())

        # Keep this above the format dispatch: the GDAL writers re-detect the geometry and would
        # ignore a stale geometry name.
        self._require_geometry_column_present()

        # Detect format from extension if not explicitly provided
        # Normalize to lowercase for case-insensitive comparison
        detected_format = format.lower() if format else self._detect_format(path)

        # Refuse a filter the writer cannot honor, rather than write every row under the
        # subset's filename.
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

        # Refuse a GeoParquet option that another format would ignore.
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
        """Refuse a write whose named geometry column is not in the table.
        ``None`` passes: a table with no geometry deliberately writes plain Parquet.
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

        # Use the facade's row-group decision, so Python and the CLI write the same groups. An MB
        # target is measured here once, so all four write strategies agree on it.
        row_group_size_mb = write.row_group_size_mb
        row_group_rows = resolve_row_group_rows_for_table(
            self._table,
            write.row_group_rows,
            row_group_size_mb,
            param_name="row_group_rows",
            mb_param_name="row_group_size_mb",
        )

        # Pass a concrete version: with None, duckdb-kv keeps the native GEOMETRY logical type
        # while stamping 1.1.0/WKB geo metadata.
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

        # upload() resolves the credentials itself: never set AWS_PROFILE in the host process.
        try:
            # 1.1-geoarrow from WKB needs the streaming strategy: duckdb-kv only emits WKB.
            # Already-native nested geometry stays on the default strategy.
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

            # DuckDB's COPY writes a sub-vector request as 2,048 rows, while the other three
            # strategies honour it exactly, so say so as the CLI does.
            if strategy_enum == WriteStrategy.DUCKDB_KV:
                note_duckdb_copy_rounding(row_group_rows)

            # Forward the input CRS, or the geometry silently defaults to OGC:CRS84. The writer
            # expects a PROJJSON dict, so normalise a string identifier.
            carried_crs = self.crs
            input_crs: dict | str | None = carried_crs if isinstance(carried_crs, dict) else None
            if isinstance(carried_crs, str):
                from geoparquet_io.core.crs_utils import projjson_for_label

                input_crs = projjson_for_label(carried_crs)
            elif carried_crs is None:
                # `self.crs` is None for an unknown CRS and for the default alike. An unknown one
                # must be written as such (`crs: null`, `srid:0`), or it becomes OGC:CRS84.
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

            # Pass the whole `RemoteOptions`: without its endpoint, region and SSL flag, an
            # object for an S3-compatible store silently goes to AWS.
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
        *remote* travels whole to the upload, which needs its endpoint, region and SSL flag too.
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

            # Row filters apply to the formats whose writers filter in-query: GeoPackage,
            # FlatGeobuf and CSV.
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
                # Zip all shapefile sidecars into .shp.zip before the upload.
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
        """Write table to a temporary parquet file for format conversion.
        Uses write_geoparquet_table to keep the CRS, which e.g. GeoJSON reprojection needs.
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
        """Simplify geometries with coarsen (GEOS-identical Rust).
        Requires the ``simplify`` extra (``pip install 'geoparquet-io[simplify]'``).

        Args:
            tolerance: Simplification tolerance, in the geometry's CRS units
            coverage: Treat the input as a polygonal coverage: shared edges stay shared, no gaps
            preserve_topology: Keep geometries valid while simplifying (plain mode)
            simplify_boundary: Also simplify the coverage's outer boundary (coverage mode)
            threads: Worker threads for coarsen (default: library decides)
            drop_empty: Drop rows left with empty geometry (default: keep and warn)
            simplify_crs: CRS to simplify in (tolerance in its units), then back; or 'auto-utm'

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
            tile_size: Roughly the rows per row group you intend; it only sets the X strip count.

        Returns:
            New Table with rows packed into spatially compact tiles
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
        """Extract columns and rows with optional filtering.

        Args:
            columns: Columns to include (None = all)
            exclude_columns: Columns to exclude
            bbox: Bounding box filter (xmin, ymin, xmax, ymax)
            where: SQL WHERE clause
            limit: Maximum rows to return
            repair_geometry: Repair invalid geometry with ST_MakeValid (default: True)

        Returns:
            New filtered Table, or this Table itself when nothing can change

        Raises:
            InvalidParameterError: On an unknown or conflicting column, or no geometry for ``bbox``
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
        # Excluding the geometry column is allowed, so re-resolve which one (if any) is left.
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
        """Aggregate features into A5 grid cells with per-cell statistics.

        Args:
            resolution: A5 resolution level 0-30
            metric: "func:column" such as "sum:area", or "pct_cell:<column>" for percent of cell
            breakdown: Column name to pivot into per-category count columns
            breakdown_limit: Max number of breakdown categories (default: 20)
            out_geometry: Output geometry type: "polygon", "centroid", "both", or "none"
            where: DuckDB WHERE clause filtering input rows before aggregation
            metric_nodata: NoData sentinel value(s) mapped to NULL in metric columns
            bucket_point: Keying point: "geometry" (centroid, default), "bbox", or a point column
            bbox_column: Bbox covering column for bucket_point="bbox"
            breakdown_metric: What a breakdown column holds: 'count' (default) or 'sum|min|max:col'
            memory_limit: DuckDB memory limit, e.g. "8GB" (default: half the memory ceiling)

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
        """Aggregate features into H3 grid cells with per-cell statistics.

        Args:
            resolution: H3 resolution level 0-15
            metric: "func:column" such as "sum:area", or "pct_cell:<column>" for percent of cell
            breakdown: Column name to pivot into per-category count columns
            breakdown_limit: Max number of breakdown categories (default: 20)
            out_geometry: Output geometry type: "polygon", "centroid", "both", or "none"
            where: DuckDB WHERE clause filtering input rows before aggregation
            metric_nodata: NoData sentinel value(s) mapped to NULL in metric columns
            bucket_point: Keying point: "geometry" (centroid, default), "bbox", or a point column
            bbox_column: Bbox covering column for bucket_point="bbox"
            breakdown_metric: What a breakdown column holds: 'count' (default) or 'sum|min|max:col'
            memory_limit: DuckDB memory limit, e.g. "8GB" (default: half the memory ceiling)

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
        """Aggregate features into administrative regions with per-region statistics.

        Args:
            level: Admin level to aggregate by ("country", "region", "subregion")
            metric: Aggregation metric, e.g. "sum:area" or "avg:value" (``pct_cell`` is grids only)
            breakdown: Column name to pivot into per-category count columns
            breakdown_limit: Max number of breakdown categories (default: 20)
            out_geometry: Output geometry type: "polygon", "centroid", "both", or "none"
            where: DuckDB WHERE clause filtering input rows before aggregation
            metric_nodata: NoData sentinel value(s) mapped to NULL in metric columns
            bucket_point: Join point: "geometry" (centroid, default), "bbox", or a point column
            bbox_column: Bbox covering column for bucket_point="bbox"
            breakdown_metric: What a breakdown column holds: 'count' (default) or 'sum|min|max:col'
            memory_limit: DuckDB memory limit, e.g. "8GB" (default: half the memory ceiling)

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
        """Roll a `process aggregate` table up to one coarser overview level.
        Counts, sums, mins and maxes are exact; averages only if the metric had no NULLs.

        Args:
            level: Target level: a coarser grid resolution, or ``"country"`` for region-level admin
            cell_column: Cell id column when auto-detection fails
            scheme: ``a5``, ``h3`` or ``admin`` when ambiguous, e.g. H3 ids stored as integers
            memory_limit: DuckDB memory limit, e.g. "8GB" (default: half the memory ceiling)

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

    #: The deprecated spelling of `create_overviews`: it warns once per process and is kept for
    #: one minor release.
    overview = _deprecated_alias(
        create_overviews, old="Table.overview", new="Table.create_overviews"
    )

    def add_s2(
        self,
        column_name: str = "s2_cell",
        level: int = get_index_spec("s2").default_resolution,
    ) -> Table:
        """Add an S2 cell column based on geometry location.
        Cells are computed from geometry centroids and stored as hex tokens.

        Args:
            column_name: Name for the S2 column (default: 's2_cell')
            level: S2 level 0-30 (default: 13, ~1.2 km² cells)

        Returns:
            New Table with S2 column added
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
        """Add geodesic area (m²) and perimeter (m) columns, computed on the WGS84 spheroid.
        The columns are named metrics:area and metrics:perimeter.

        Args:
            vecorel: Add Vecorel schema metadata (default: True)

        Returns:
            New Table with geometry metrics added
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
        """Add a KD-tree cell column based on geometry location, as ``gpio add kdtree``.
        Pass ``iterations``, or ``auto=True`` to size the tree from the row count.

        Args:
            column_name: Name for the KD-tree column (default: 'kdtree_cell')
            iterations: Recursive splits 1-20, giving ``2 ** iterations`` cells
            sample_size: Number of points to sample for boundaries (default: 100000)
            auto: Size the tree from the row count (default: False); excludes ``iterations``
            target_rows: Target rows per cell when ``auto=True`` (default: 120000)

        Returns:
            New Table with KD-tree column added

        Raises:
            InvalidParameterError: If both ``iterations`` and ``auto`` were given, or neither was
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
        """Reproject geometry to a different coordinate reference system.

        Args:
            target_crs: Target CRS (default: EPSG:4326)
            source_crs: Source CRS. If None, detected from metadata.
            assume_crs84: Treat an unknown/null input CRS as OGC:CRS84 (no coordinate change).

        Returns:
            New Table with reprojected geometry
        """
        from geoparquet_io.core.reproject import reproject_table

        # A `geo` block names the primary itself. Without one, only this Table knows it.
        declared = b"geo" in (self._table.schema.metadata or {})
        result = reproject_table(
            self._table,
            target_crs=target_crs,
            source_crs=source_crs,
            geometry_column=self._geometry_column,
            assume_crs84=assume_crs84,
            primary_column=None if declared else self._geometry_column,
        )
        # The result states target_crs, so the constructor has nothing to add. The hint covers
        # a geo block too broken to hold it.
        reprojected = self._wrap(result, self._geometry_column, crs=None)
        reprojected._crs_hint = target_crs
        return reprojected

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
        """Partition the table into files split by quadkey, as ``gpio partition quadkey``.
        Pass both ``resolution`` and ``partition_resolution``, or ``auto=True`` to size them.

        Args:
            output_dir: Output directory path
            resolution: Quadkey resolution for sorting (0-23). Required unless ``auto=True``.
            partition_resolution: Resolution for partition boundaries (0-23). Required unless ``auto=True``.
            auto: Calculate both resolutions from the data (default: False). Excludes setting either.
            target_rows: Target rows per partition when ``auto=True`` (default: 100000)
            max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
            compression: Compression codec (default: ZSTD)
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            keep_quadkey_column: Keep the ``quadkey`` column. None (default) follows ``hive``.
            overwrite: Overwrite existing output directory

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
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
        """Partition the table into files split by H3 cell, as ``gpio partition h3``.
        Pass a ``resolution``, or ``auto=True`` to size one from the data.

        Args:
            output_dir: Output directory path
            resolution: H3 resolution level 0-15. Required unless ``auto=True``.
            auto: Calculate the resolution from the data (default: False); excludes ``resolution``.
            target_rows: Target rows per partition when ``auto=True`` (default: 100000)
            max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
            compression: Compression codec (default: ZSTD)
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            keep_h3_column: Keep the ``h3_cell`` column. None (default) follows ``hive``.
            overwrite: Overwrite existing output directory

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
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
        """Partition the table into files split by S2 cell, as ``gpio partition s2``.
        Pass a ``level``, or ``auto=True`` to size one from the data.

        Args:
            output_dir: Output directory path
            level: S2 level 0-30 (13 is ~1.2 km² cells). Required unless ``auto=True``.
            auto: Calculate the level from the data (default: False); excludes ``level``.
            target_rows: Target rows per partition when ``auto=True`` (default: 100000)
            max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
            compression: Compression codec (default: ZSTD)
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            keep_s2_column: Keep the ``s2_cell`` column. None (default) follows ``hive``.
            overwrite: Overwrite existing output directory

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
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
        """Partition the table into files split by A5 cell, as ``gpio partition a5``.
        Pass a ``resolution``, or ``auto=True`` to size one from the data.

        Args:
            output_dir: Output directory path
            resolution: A5 resolution level 0-30. Required unless ``auto=True``.
            auto: Calculate the resolution from the data (default: False); excludes ``resolution``.
            target_rows: Target rows per partition when ``auto=True`` (default: 100000)
            max_partitions: Maximum partitions when ``auto=True`` (default: 10000)
            compression: Compression codec (default: ZSTD)
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            keep_a5_column: Keep the ``a5_cell`` column. None (default) follows ``hive``.
            overwrite: Overwrite existing output directory

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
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
        """Write the table to a temporary file and upload it to cloud object storage.
        Supports S3, S3-compatible (MinIO, Rook/Ceph, source.coop), GCS, and Azure.

        Args:
            destination: Object store URL. One ending in ``/`` gets the source file's name added.
            compression: Compression type (ZSTD, GZIP, BROTLI, LZ4, SNAPPY, UNCOMPRESSED)
            compression_level: Compression level. None lets the codec pick its own default.
            row_group_size_mb: Target row group size in MB
            row_group_rows: Exact rows per row group
            geoparquet_version: 1.0, 1.1, 1.1-geoarrow (no bbox column), 2.0, or None to preserve.
            remote: How the object store is reached, as one :class:`gpio.RemoteOptions`.
            profile: **Deprecated**, gone in the next minor release: use ``remote``.
            s3_endpoint: **Deprecated**: use ``remote=gpio.RemoteOptions(s3_endpoint=...)``.
            s3_region: **Deprecated**: use ``remote=gpio.RemoteOptions(s3_region=...)``.
            s3_use_ssl: **Deprecated**: use ``RemoteOptions(s3_use_ssl=...)``. Only False counts.
            chunk_concurrency: Max concurrent chunks per file upload (default: 12)
            dry_run: Write the file and print what would be uploaded, without uploading.

        Raises:
            InvalidParameterError: If ``destination`` ends in ``/`` with no local source file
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
        """Create PMTiles from the table using tylertoo or optional tippecanoe.
        Takes the options of ``ops.create_pmtiles``, less ``profile``.

        Args:
            output: Path for the output PMTiles file
        """
        # Every keyword is forwarded to ops unchanged (captured before the import).
        options = {k: v for k, v in locals().items() if k not in ("self", "output")}
        from geoparquet_io.api.ops import create_pmtiles

        self._run_on_one_file(create_pmtiles, output, **options)

    def create_pmtiles_pyramid(
        self,
        output: str,
        *,
        backend: str = "tylertoo",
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
        """Create a banded multi-level PMTiles pyramid from an aggregate table.
        Takes the options of ``ops.create_pmtiles_pyramid`` (see it for each one).

        Args:
            output: Path for the output PMTiles archive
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
            New Table with the first n rows, or this Table itself when ``n >= num_rows``

        Raises:
            ValueError: If n is negative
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
            New Table with the last n rows, or this Table itself when ``n >= num_rows``

        Raises:
            ValueError: If n is negative
        """
        if n < 0:
            raise ValueError(f"n must be non-negative, got {n}")
        if n >= self.num_rows:
            return self
        return self._wrap(self._table.slice(self.num_rows - n, n), self._geometry_column)

    def stats(self) -> dict:
        """Calculate nulls, min, max and approximate unique count for each column.
        A geometry column gets only its null count.

        Returns:
            dict: Statistics per column name
        """
        from geoparquet_io.core.duckdb_utils import get_duckdb_connection, register_arrow
        from geoparquet_io.core.inspect_utils import compute_column_statistics

        con = None
        try:
            con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
            # Under these names DuckDB cannot take one of two case twins for the other.
            names = {f"{name}_{i}": name for i, name in enumerate(self._table.column_names)}
            register_arrow(con, "input_table", self._table.rename_columns(list(names)))
            # The primary geometry column goes last; every other column,
            # secondary geometry included, gets the full four figures.
            columns_info = [
                {"name": key, "is_geometry": name == self._geometry_column}
                for key, name in names.items()
            ]
            columns_info.sort(key=lambda column: column["is_geometry"])
            figures = compute_column_statistics(con, "input_table", columns_info)
            return {names[key]: stats for key, stats in figures.items()}

        finally:
            if con is not None:
                con.close()

    def metadata(self, include_parquet_metadata: bool = False) -> dict:
        """Get the geoparquet_version, primary_column, crs, geometry_types, bounds and columns.
        ``geo_metadata`` holds the full 'geo' metadata dict, if present.

        Args:
            include_parquet_metadata: If True, include raw Parquet schema metadata

        Returns:
            dict: Metadata dictionary
        """

        from geoparquet_io.core.geo_metadata import geo_info_from_metadata, read_raw_geo

        schema_metadata = self._table.schema.metadata
        # The derived keys come from the reading `gpio inspect` uses.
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
            # `geo_metadata` is the file's own `geo` block, deliberately NOT sanitized; undecodable
            # reads as None. The derived keys come from the sanitized entry, so they cannot crash.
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
        """Convert the table to GeoJSON, in a file or on stdout.

        Args:
            output_path: Output file path, or None to write to stdout
            precision: Coordinate decimal precision (default 7 per RFC 7946)
            write_bbox: Include bbox property for each feature
            id_field: Column to use as feature 'id' member

        Returns:
            Output path if writing to file, None if writing to stdout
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
        """Run ``func(temp_path, *args, **kwargs)`` on a temporary file containing this table.
        The file goes in func's own ``temporary_directory`` when it takes one.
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
        """Run a file check on the unchanged source file, or on a temp write of the rows.
        Returns ``(result, source_path)``.
        """
        source = self._measurable_source()
        if source is not None:
            return func(source, *args, **kwargs), source
        return self._with_temp_file(func, *args, **kwargs), None

    def _run_on_one_file(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """:meth:`_check_file` for work that reads one file (tiling, ``fix``).
        A directory or glob source goes through a scratch write: its mtime hides member edits.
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
        """Run a path-level check through :meth:`_check_file`, without its one-file refusal.
        ``__wrapped__`` skips the check's own remote activation, so *reach* must activate it here.
        """
        from geoparquet_io.api.check import CheckResult, _reaching

        with _reaching(reach):
            result, source = self._check_file(getattr(check, "__wrapped__", check), **kwargs)
        return CheckResult(result.to_dict(), check_type=result.check_type, source_path=source)

    def _with_temp_io_files(self, func, **kwargs) -> pa.Table:
        """Run ``func(input_parquet=, output_parquet=)`` on temp files; return the output table."""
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
            return with_parquet_crs(pq.read_table(str(temp_output)), str(temp_output))
        finally:
            unlink_released_file(temp_input)
            unlink_released_file(temp_output)

    def check(self) -> CheckResult:
        """Run the structure checks: row groups, bbox and covering, compression, and bloom filters.
        ``gpio.check_all(path)`` adds spatial order and spec validation, as ``gpio check all``.

        Returns:
            CheckResult with pass/fail status and details
        """
        from geoparquet_io.api import check

        return self._run_check(check._check_structure)

    def check_spatial(
        self,
        sample_size: int = DEFAULT_SPATIAL_SAMPLE_PAIRS,
        limit_rows: int = DEFAULT_SPATIAL_LIMIT_ROWS,
        options: CheckOptions | None = None,
    ) -> CheckResult:
        """Check if data is spatially ordered, from the row groups a query can skip.
        Under eight row groups, or without bbox statistics, no verdict: ``passed()`` stays True.

        Args:
            options: What to look at, as one :class:`gpio.CheckOptions`.
            sample_size: **Deprecated**: use ``options=gpio.CheckOptions(random_sample_size=...)``.
            limit_rows: **Deprecated**: use ``options=gpio.CheckOptions(limit_rows=...)``.

        Returns:
            CheckResult with spatial ordering analysis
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
        """Estimate the share of row groups a typical regional query can skip.
        The raw measurement fails a single row group; ``gpio.check_spatial_pushdown`` passes it.

        Returns:
            CheckResult with pushdown readiness metrics
        """
        from geoparquet_io.api import check

        return self._run_check(check._pushdown_readiness)

    def check_compression(self) -> CheckResult:
        """Check compression settings on geometry column; ZSTD is recommended.

        Returns:
            CheckResult with compression analysis
        """
        from geoparquet_io.api import check

        return self._run_check(check.check_compression)

    def check_bbox(
        self,
        sample_rows: int = DEFAULT_BBOX_SAMPLE_ROWS,
        all_rows: bool = False,
        options: CheckOptions | None = None,
    ) -> CheckResult:
        """Check bbox structure, covering metadata, and that each bbox contains its geometry.
        A bbox that is too small fails, since readers then miss rows; one too large only warns.

        Args:
            options: What to look at, as one :class:`gpio.CheckOptions`.
            sample_rows: **Deprecated**: use ``CheckOptions(sample_rows=...)``; 0 skips comparing.
            all_rows: **Deprecated**: use ``options=gpio.CheckOptions(all_rows=True)``.

        Returns:
            CheckResult with bbox analysis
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
        """Check that row group sizes suit cloud-native access.
        Recommended: 64-256 MB and 10k-200k rows per group.

        Args:
            options: What to look at, as one :class:`gpio.CheckOptions`.
            profile: **Deprecated**: use ``options=gpio.CheckOptions(profile=...)``.

        Returns:
            CheckResult with row group analysis
        """
        from geoparquet_io.api import check
        from geoparquet_io.core.check_options import check_options_from_keywords

        asked = check_options_from_keywords("Table.check_row_groups", options, profile=profile)
        return self._run_check(check.check_row_groups, reach=asked, options=asked)

    def check_bloom_filters(self) -> CheckResult:
        """Check bloom filter presence on columns.
        Bloom filters speed up point lookups on low-cardinality columns.

        Returns:
            CheckResult with bloom filter analysis
        """
        from geoparquet_io.api import check

        return self._run_check(check.check_bloom_filters)

    def check_optimization(self) -> CheckResult:
        """Check combined spatial query optimization.
        Scores native geo types, geo bbox stats, spatial sorting, row group size and compression.

        Returns:
            CheckResult with optimization analysis including score and level
        """
        from geoparquet_io.api import check

        return self._run_check(check.check_optimization)

    def validate(self, version: str | None = None) -> CheckResult:
        """Validate against the GeoParquet 1.0, 1.1 or 2.0 specification.

        Args:
            version: Target GeoParquet version (None for auto-detect)

        Returns:
            CheckResult with validation results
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
        """Repair what the checks find, into a new Table, as ``gpio check all --fix``.
        The source file is never changed. Compression and row-group fixes always apply together.

        Args:
            options: Which repairs to apply and where, as one :class:`gpio.CheckOptions`.
            checks: **Deprecated**: use ``CheckOptions(checks=...)``. None (default) applies all.
            output: **Deprecated**: use ``CheckOptions(fix_output=...)``. None repairs in memory.
            overwrite: **Deprecated**: use ``CheckOptions``. A remote output is always replaced.
            verbose: Log each fix as it runs

        Returns:
            A new Table with the fixes applied

        Raises:
            InvalidParameterError: An unknown check name, or ``output`` naming the source file
            GeoParquetError: A local ``output`` exists and ``overwrite`` is not set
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
                repaired = with_parquet_crs(pq.read_table(target), target)
                return Table(repaired, geometry_column=self._geometry_column)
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
        """Add country and admin subdivision columns via a spatial join with a boundaries dataset.

        Args:
            dataset: Boundaries dataset ("gaul", "overture", or custom URL)
            levels: Admin levels, e.g. ["country", "department"]. None adds every level it has.
            vecorel: Output Vecorel columns; forces Overture with country,region (default: False)
            prefix: Column name prefix. None uses the dataset's; "admin" gives ``admin:country``.

        Returns:
            Table with admin division columns added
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
        """Add bbox covering metadata, so query engines can filter on an existing bbox column.
        Use add_bbox() first if there is none. A table read from plain Parquet is refused.

        Args:
            bbox_column: Name of the bbox column. None detects the covering's column, else "bbox".

        Returns:
            Table with updated metadata

        Raises:
            GeoParquetError: If the table carries no GeoParquet metadata
            ValueError: If the geometry or bbox column is missing, or the version predates 1.1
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
        """Attach a STAC Collection under the `stac-geoparquet` metadata key.
        Other metadata keys, and other collections already under this one, are kept.

        Args:
            collection: A STAC Collection dict, or a path to a JSON file with one
            version: stac-geoparquet spec version, "1.0.0" (holds just one Collection) or "1.1.0"

        Returns:
            Table with the key set on its schema metadata

        Raises:
            GeoParquetError: On an unknown version, or a Collection unreadable or without `id`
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
        """Partition by the unique values, or prefixes, of a string column.

        Args:
            output_dir: Output directory for partition files
            column: Column name to partition by
            chars: Use first N characters as prefix (None for full value)
            hive: Use Hive-style partitioning (column=value/) (default: False, matches CLI --hive)
            overwrite: Overwrite existing files
            compression: Compression codec
            compression_level: Compression level. None lets the codec pick its own default.

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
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
        """Partition into balanced KD-tree cells, as ``gpio partition kdtree``.
        Pass ``iterations`` or ``auto=True``, unless the table has a ``kdtree_cell`` column.

        Args:
            output_dir: Output directory for partition files
            iterations: KD-tree splits (2^iterations partitions). Required unless ``auto=True``.
            auto: Size the tree from the row count (default: False); excludes ``iterations``.
            target_rows: Target rows per partition when ``auto=True`` (default: 120000)
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            keep_kdtree_column: Keep the ``kdtree_cell`` column. None (default) follows ``hive``.
            overwrite: Overwrite existing files
            compression: Compression codec
            compression_level: Compression level. None lets the codec pick its own default.

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files

        Raises:
            InvalidParameterError: If ``iterations`` and ``auto`` are both given, or both missing
        """
        from geoparquet_io.core.partition.by_kdtree import partition_by_kdtree

        if "kdtree_cell" in self._table.column_names:
            # The existing cells drive the partition, so no sizing parameter is needed. Naming both
            # is still refused, before any I/O.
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
        """Partition by country or subdivision, via a spatial join with a boundaries dataset.

        Args:
            output_dir: Output directory for partition files
            dataset: Boundaries dataset ("gaul", "overture", or custom URL)
            levels: Admin levels, e.g. ["country", "department"] for GAUL, "region" for Overture
            hive: Use Hive-style partitioning (default: False, matches CLI --hive)
            overwrite: Overwrite existing files
            vecorel: Output Vecorel columns; forces Overture with country,region (default: False)
            compression: Compression codec
            compression_level: Compression level. None lets the codec pick its own default.

        Returns:
            ``{'output_dir': str, 'file_count': int, 'hive': bool}``, counting ``.parquet`` files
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
        """Run EXPLAIN ANALYZE on a DuckDB query against a Parquet file.
        Shows per-operator timing, cardinality, filter pushdown and row group pruning.

        Args:
            file_path: Path to the input Parquet file.
            query: SQL where ``{file}`` is the quoted path. Default: read every row.

        Returns:
            Dictionary with operators, timing, and analysis results.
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
