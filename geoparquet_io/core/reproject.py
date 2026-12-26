"""Core reprojection logic for GeoParquet files."""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa

from geoparquet_io.core.bbox_structure import (
    bbox_covering_column_for,
    bbox_shaped_struct_columns,
    check_bbox_structure,
)
from geoparquet_io.core.common import get_parquet_metadata
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.crs_utils import (
    entry_crs_is_unknown,
    geoparquet_crs_is_null,
    is_projected,
    projjson_for_label,
    source_crs_name,
    table_crs_is_unknown,
    transform_source_label,
    unknown_crs_error,
    unknown_crs_reason,
)
from geoparquet_io.core.duckdb_metadata import get_kv_metadata, get_schema_info
from geoparquet_io.core.duckdb_utils import (
    as_wkb_sql,
    fetch_one,
    file_schema,
    get_duckdb_connection,
    quote_identifier,
    register_arrow,
    sql_literal,
    sql_path,
    uses_aws_profile,
)
from geoparquet_io.core.edges import PLANAR, edges_of, is_geodesic
from geoparquet_io.core.file_utils import (
    atomic_write,
    resolve_file_url,
    scratch_file,
    unlink_released_file,
)
from geoparquet_io.core.geo_metadata import (
    GeoBlockOptions,
    QuerySource,
    SchemaSource,
    _bbox_claimed_by_another_column,
    _reconcile_recomputed_bbox_covering,
    bbox_column_to_declare,
    bbox_struct_sql,
    compose_geo_block,
    geo_key_value,
    sanitized_carried_geo,
    sanitized_carried_geo_of_file,
    strip_derived_stats,
    with_geo_key,
)
from geoparquet_io.core.geometry_detection import (
    create_geometry_view,
    primary_geometry_column,
    require_geometry_column,
    resolve_geometry_column,
)
from geoparquet_io.core.geometry_repair import warn_planar_math, warn_planar_math_for_file
from geoparquet_io.core.logging_config import debug, info, success, warn
from geoparquet_io.core.parquet_footer import patch_or_rewrite
from geoparquet_io.core.parquet_writer import (
    WriteOptions,
    resolve_output_geoparquet_version,
)
from geoparquet_io.core.remote import (
    needs_httpfs,
    remote_write_context,
    upload_if_remote,
    validate_profile_for_urls,
)
from geoparquet_io.core.stream_io import write_output
from geoparquet_io.core.streaming import is_stdin, should_stream_output
from geoparquet_io.core.write_funnels import (
    collect_nonplanar_edges,
    read_stdin_to_temp_file,
    rewrite_footer_kv,
    write_parquet_with_metadata,
)

if TYPE_CHECKING:
    from collections.abc import Callable


@dataclass
class ReprojectResult:
    """Result of a reprojection operation."""

    output_path: Path
    source_crs: str
    target_crs: str
    feature_count: int


def _warn_edges_dropped(col_name: str, edges: str, target_crs: str) -> None:
    warn(
        f"Dropped 'edges: {edges}' on column '{col_name}': the reprojected "
        f"edges are straight lines in {target_crs}. Densify before reprojecting "
        "if great-circle edges must be preserved."
    )


def _edges_columns_to_drop(
    input_file: str | None, target_crs: str, geom_col: str, con=None
) -> set[str]:
    """Columns whose non-planar ``edges`` declaration this reprojection voids.

    Only ``geom_col``, and only for a projected target: vertices are transformed, not edges.
    """
    if not is_projected(target_crs):
        return set()
    if input_file:
        edges = collect_nonplanar_edges(input_file).get(geom_col)
        if edges:
            _warn_edges_dropped(geom_col, edges, target_crs)
    return {geom_col}


def _retarget_carried_geo(
    source,
    metadata: dict,
    geom_col: str,
    target_crs: str,
    con,
    *,
    recomputed_bbox_col: str | None = None,
) -> dict:
    """``metadata`` with its ``geo`` block composed for ``target_crs``.

    Other columns keep their declaration. An unreadable block comes back as it was.
    """
    geo_meta = sanitized_carried_geo(metadata)
    if not geo_meta:
        debug("Could not update CRS in geo metadata, leaving as-is")
        return metadata
    target_projjson = projjson_for_label(target_crs)
    edges = edges_of((geo_meta.get("columns") or {}).get(geom_col))
    planar = is_geodesic(edges) and is_projected(target_crs)
    if planar:
        _warn_edges_dropped(geom_col, edges, target_crs)
    block = compose_geo_block(
        source,
        GeoBlockOptions(
            geometry_column=geom_col,
            version=resolve_output_geoparquet_version(
                None, original_metadata=metadata, preserve_input=True
            ),
            covering=None,
            crs=target_projjson,
            column_edges={geom_col: PLANAR} if planar else None,
        ),
    )
    if recomputed_bbox_col is not None:
        _reconcile_recomputed_bbox_covering(block, geom_col, recomputed_bbox_col)
    return with_geo_key(metadata, block)


#: Raised by the Arrow/Python-API path on an unknown input CRS (``crs: null``,
#: an empty value, or a ``srid:0`` field).
NULL_CRS_TABLE_ERROR = (
    "Input table's CRS is unknown (an explicit null CRS, an empty one, or srid:0). "
    "Set source_crs to name the CRS of the coordinates, or pass assume_crs84=True "
    "to treat them as OGC:CRS84 (lon/lat WGS84)."
)


def _table_declared_bbox_column(table: pa.Table, geom_col: str) -> str | None:
    """The bbox column ``geom_col`` declares as its covering, if the table has it."""
    geo_meta = sanitized_carried_geo(table.schema.metadata)
    if not geo_meta:
        return None
    bbox_col = bbox_covering_column_for(geo_meta, geom_col)
    if bbox_col is None or bbox_col == geom_col or bbox_col not in table.column_names:
        return None
    if not pa.types.is_struct(table.schema.field(bbox_col).type):
        return None
    return bbox_col


def _table_bbox_column(table: pa.Table, geom_col: str) -> str | None:
    """The bbox column to recompute for ``geom_col``: its covering, or the primary's undeclared ``bbox``."""
    bbox_col = _table_declared_bbox_column(table, geom_col)
    if bbox_col is not None:
        return bbox_col
    if geom_col != primary_geometry_column(table):
        return None
    return bbox_column_to_declare(table.schema, sanitized_carried_geo(table.schema.metadata))


def reproject_table(
    table: pa.Table,
    target_crs: str = "EPSG:4326",
    source_crs: str | None = None,
    geometry_column: str | None = None,
    assume_crs84: bool = False,
) -> pa.Table:
    """Reproject an Arrow Table to a different CRS.

    Raises ValueError on an unknown input CRS without ``source_crs`` or ``assume_crs84``.
    """
    # Detect geometry column
    geom_col = resolve_geometry_column(table, geometry_column, where="the table")

    # An unknown CRS is not the default: raise unless source_crs or assume_crs84 is set.
    # The file path follows the same rule, so a srid:0 field counts too.
    if source_crs:
        effective_source_crs = source_crs
    elif table_crs_is_unknown(table, geom_col):
        if not assume_crs84:
            raise ValueError(NULL_CRS_TABLE_ERROR)
        effective_source_crs = "OGC:CRS84"
    else:
        effective_source_crs = source_crs_name(table, geometry_column=geom_col)

    # Create connection and register table
    con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
    try:
        warn_planar_math("reproject", table, geom_col)
        register_arrow(con, "__input_table", table)

        source_table = create_geometry_view(con, "__input_table", geom_col, "__input_view")

        # A bbox covering column holds coordinates in the source CRS, so recompute it
        # from the reprojected geometry instead of carrying the stale values.
        bbox_col = _table_bbox_column(table, geom_col)
        exclude = quote_identifier(geom_col)
        bbox_select = ""
        if bbox_col is not None:
            exclude += f", {quote_identifier(bbox_col)}"
            bbox_select = (
                f", {bbox_struct_sql(quote_identifier(geom_col), geom_col)}"
                f" AS {quote_identifier(bbox_col)}"
            )

        # CRS values may be free-form strings from file metadata, so escape them like any
        # other SQL literal.
        source_crs_literal = sql_literal(effective_source_crs)
        target_crs_literal = sql_literal(target_crs)
        transformed = f"ST_Transform({quote_identifier(geom_col)}, {source_crs_literal}, {target_crs_literal})"
        if bbox_col is None:
            query = f"""
                SELECT
                    * EXCLUDE ({exclude}),
                    {as_wkb_sql(transformed)} AS {quote_identifier(geom_col)}
                FROM {source_table}
            """
        else:
            # The CTE computes the reprojected geometry once; the bbox is read from it.
            query = f"""
                WITH reprojected AS (
                    SELECT
                        * EXCLUDE ({exclude}),
                        {transformed} AS {quote_identifier(geom_col)}
                    FROM {source_table}
                )
                SELECT
                    * EXCLUDE ({quote_identifier(geom_col)}),
                    {as_wkb_sql(quote_identifier(geom_col))} AS {quote_identifier(geom_col)}{bbox_select}
                FROM reprojected
            """

        result = con.sql(query).arrow().read_all()

        # Update geo metadata with new CRS
        if table.schema.metadata:
            metadata = dict(table.schema.metadata)
            if b"geo" in metadata:
                metadata = _retarget_carried_geo(
                    SchemaSource(result.schema, metadata),
                    metadata,
                    geom_col,
                    target_crs,
                    con,
                    recomputed_bbox_col=bbox_col,
                )
            result = result.replace_schema_metadata(metadata)

        return result
    finally:
        con.close()


def _get_bbox_column_name(input_path: str, verbose: bool) -> str | None:
    """Get the bbox column name, or None. ``input_path`` is RAW (unescaped)."""
    bbox_info = check_bbox_structure(input_path, verbose=verbose)
    if bbox_info.get("has_bbox_column"):
        return bbox_info.get("bbox_column_name")
    return None


def _warn_carried_bbox_structs(input_path: str, bbox_col: str | None) -> None:
    """Warn about bbox-shaped structs that keep source-CRS values beside reprojected geometry.

    Only ``bbox_col`` is recomputed. A non-primary geometry's own covering is not stale.
    """
    schema_info = get_schema_info(input_path)
    candidates = [name for name in bbox_shaped_struct_columns(schema_info) if name != bbox_col]
    if not candidates:
        return
    geo_meta = sanitized_carried_geo_of_file(input_path)
    for name in candidates:
        if _bbox_claimed_by_another_column(geo_meta, name):
            continue
        warn(
            f"Carrying '{name}' through unchanged: nothing declares it as the primary "
            f"geometry's covering, so its xmin/ymin/xmax/ymax stay in the source CRS. "
            f"To fix it before reprojecting, declare it with 'gpio add bbox-metadata' "
            f"or recompute it with 'gpio add bbox --force'."
        )


def _sanitize_null_crs_file(raw_path: str, scratch: ExitStack, verbose: bool = False) -> str:
    """Return ``raw_path``, or a scratch copy with ``crs: null`` stripped so it reads as OGC:CRS84.

    DuckDB's reader rejects ``crs: null``. ``raw_path`` is unescaped; *scratch* owns the copy.
    """
    if not geoparquet_crs_is_null(raw_path):
        return raw_path

    # Read the footer, not the Arrow schema's view of it: a `geo` key appended after the
    # writer opened is in the footer only.
    metadata = get_kv_metadata(raw_path)
    geo_meta = sanitized_carried_geo(metadata, source=str(raw_path))
    # Every unknown CRS said as the default, by omission: the composer's CRS
    # step over each such column, the block otherwise kept as declared.
    unknown = {
        name: "OGC:CRS84"
        for name, col in (geo_meta.get("columns") or {}).items()
        if entry_crs_is_unknown(col)
    }
    schema = file_schema(raw_path, geoparquet_conversion=False)
    primary = primary_geometry_column(schema, geo=geo_meta)
    if primary is not None:
        geo_meta = compose_geo_block(
            SchemaSource(schema, metadata),
            GeoBlockOptions(
                geometry_column=primary,
                version=resolve_output_geoparquet_version(
                    None, original_metadata=metadata, preserve_input=True
                ),
                covering=None,
                column_crs=unknown,
            ),
        )

    # The copy holds the user's data, so it lives in a private scratch directory, removed
    # with the caller's stack.
    temp_path = scratch.enter_context(scratch_file(prefix="gpio_assume_crs84_"))
    patch_or_rewrite(
        raw_path,
        {"geo": geo_key_value(geo_meta)},
        output_file=temp_path,
        rewrite=rewrite_footer_kv,
        verbose=verbose,
    )
    if verbose:
        debug(f"Treating unknown (null) CRS as OGC:CRS84 for {raw_path}")
    return temp_path


def _resolve_null_crs_input(
    raw_path: str,
    assume_crs84: bool,
    verbose: bool,
    source_crs: str | None = None,
    *,
    scratch: ExitStack,
) -> tuple[str, str | None]:
    """Return ``(path_to_read, forced_source_or_None)`` for an input whose CRS may be unknown.

    An unknown CRS raises without ``source_crs`` or ``assume_crs84``. Paths are RAW (unescaped).
    """
    reason = unknown_crs_reason(raw_path)
    if reason is None:
        return raw_path, None
    if source_crs is None and not assume_crs84:
        raise ValueError(unknown_crs_error(reason))
    read_path = _sanitize_null_crs_file(raw_path, scratch, verbose=verbose)
    return read_path, (None if source_crs is not None else "OGC:CRS84")


@uses_aws_profile
def reproject_impl(
    input_parquet: str,
    output_parquet: str | None = None,
    target_crs: str = "EPSG:4326",
    source_crs: str | None = None,
    overwrite: bool = False,
    verbose: bool = False,
    on_progress: Callable[[str], None] | None = None,
    assume_crs84: bool = False,
    write: WriteOptions | None = None,
) -> ReprojectResult:
    """Reproject a GeoParquet file; without ``output_parquet``, name the output from the input.

    Raises ValueError, FileNotFoundError or RuntimeError. ``overwrite`` alone replaces the input.
    """

    def log(msg: str) -> None:
        if on_progress:
            on_progress(msg)
        elif verbose:
            info(msg)

    write = write or WriteOptions()
    # Validate profile usage
    validate_profile_for_urls(write.remote.profile, input_parquet, output_parquet)

    # Resolve an unknown CRS before DuckDB reads the file, and pass the raw path, not the
    # SQL-escaped URL. Every scratch copy is removed when this stack closes.
    with ExitStack() as scratch:
        read_source, forced_source = _resolve_null_crs_input(
            input_parquet, assume_crs84, verbose=verbose, source_crs=source_crs, scratch=scratch
        )

        # Safe URL for SQL interpolation, computed from the (possibly sanitized) path.
        input_url = resolve_file_url(read_source, verbose=verbose)

        # Create DuckDB connection with spatial extension
        con = get_duckdb_connection(
            load_spatial=True,
            load_httpfs=needs_httpfs(input_parquet),
        )

        try:
            # Detect geometry column
            geom_col = require_geometry_column(
                primary_geometry_column(read_source, verbose=verbose), read_source
            )
            warn_planar_math_for_file("reproject", read_source, geom_col)
            log(f"Geometry column: {geom_col}")

            # An explicit --src-crs wins without reading the file's CRS, so it also works around
            # one that cannot be resolved.
            if source_crs is not None:
                info(f"Using source CRS: {source_crs}")
                effective_source_crs = source_crs
            else:
                effective_source_crs = forced_source or source_crs_name(
                    read_source, verbose, geometry_column=geom_col
                )
                log(f"Source CRS: {transform_source_label(effective_source_crs)}")

            log(f"Target CRS: {target_crs}")

            # Get feature count
            count = fetch_one(con.execute(f"SELECT COUNT(*) FROM {sql_path(input_url)}"))[0]
            log(f"Features: {count:,}")

            # Check for existing bbox column to exclude (will be regenerated)
            bbox_col = _get_bbox_column_name(read_source, verbose)
            _warn_carried_bbox_structs(read_source, bbox_col)
            exclude_cols = [geom_col]
            if bbox_col:
                exclude_cols.append(bbox_col)
                if verbose:
                    debug(f"Excluding bbox column '{bbox_col}' (will be regenerated)")
            # Quote column names to handle special characters (colons, spaces, etc.)
            exclude_clause = ", ".join(quote_identifier(c) for c in exclude_cols)

            # Build SQL query with ST_Transform
            # geometry_always_xy is set at connection level (DuckDB 1.5+)
            log("Reprojecting...")

            # CRS values may be free-form strings from file metadata, so escape them like any
            # other SQL literal.
            source_crs_literal = sql_literal(effective_source_crs)
            target_crs_literal = sql_literal(target_crs)

            # Build bbox regeneration clause if input had bbox column
            if bbox_col:
                # Use CTE to avoid computing ST_Transform multiple times
                query = f"""
                    WITH reprojected AS (
                        SELECT
                            * EXCLUDE ({exclude_clause}),
                            ST_Transform(
                                {quote_identifier(geom_col)},
                                {source_crs_literal},
                                {target_crs_literal}
                            ) AS {quote_identifier(geom_col)}
                        FROM {sql_path(input_url)}
                    )
                    SELECT
                        *,
                        {bbox_struct_sql(quote_identifier(geom_col), geom_col)} AS {quote_identifier(bbox_col)}
                    FROM reprojected
                """
                if verbose:
                    debug(f"Regenerating bbox column '{bbox_col}' with reprojected coordinates")
            else:
                query = f"""
                    SELECT
                        * EXCLUDE ({exclude_clause}),
                        ST_Transform(
                            {quote_identifier(geom_col)},
                            {source_crs_literal},
                            {target_crs_literal}
                        ) AS {quote_identifier(geom_col)}
                    FROM {sql_path(input_url)}
                """

            # Determine output path
            if output_parquet:
                out_path = Path(output_parquet).resolve()
            elif overwrite:
                out_path = Path(input_parquet).resolve()
            else:
                # Generate output name: input_epsg_4326.parquet
                input_path = Path(input_parquet)
                target_suffix = target_crs.replace(":", "_").lower()
                out_path = input_path.parent / f"{input_path.stem}_{target_suffix}.parquet"

            log(f"Output: {out_path}")

            # Validate compression settings
            codec = resolve_codec(
                write.compression, write.compression_level, context="write", verbose=verbose
            )
            write = replace(write, compression=codec.name, compression_level=codec.level)

            # Get target CRS as PROJJSON for metadata
            target_crs_projjson = projjson_for_label(target_crs)

            # Read original metadata to preserve non-geo KV metadata (e.g., vecorel)
            original_metadata, _ = get_parquet_metadata(input_parquet, verbose)

            # A projected destination makes the transformed column's edges straight lines, voiding
            # its non-planar `edges` declaration. Untransformed columns keep theirs.
            drop_edges_columns = _edges_columns_to_drop(read_source, target_crs, geom_col, con)

            # Auto version mode: the funnel below decides it from
            # `input_file=read_source`, through the facade, like every other write.

            # Staged beside the output and moved over it (file_utils.atomic_write),
            # in place or not: a failed write leaves the destination as it was.
            with remote_write_context(str(out_path), verbose=verbose) as (
                actual_output,
                is_remote,
            ):
                with atomic_write(actual_output) as staged:
                    write_parquet_with_metadata(
                        con,
                        query,
                        staged,
                        original_metadata=original_metadata,
                        verbose=verbose,
                        input_crs=target_crs_projjson,
                        **write.funnel_kwargs(),
                        input_file=read_source,
                        invalidate_derived_stats=True,
                        invalidate_derived_stats_columns={geom_col},
                        drop_nonplanar_edges_columns=drop_edges_columns,
                    )
                    # Publication must wait for the reader, including on Windows.
                    con.close()

                if is_remote:
                    upload_if_remote(
                        actual_output,
                        str(out_path),
                        profile=write.remote.profile,
                        is_directory=False,
                        verbose=verbose,
                    )

            if verbose:
                success(
                    f"Reprojected {count:,} features from "
                    f"{transform_source_label(effective_source_crs)} to {target_crs}"
                )

            return ReprojectResult(
                output_path=out_path,
                source_crs=effective_source_crs,
                target_crs=target_crs,
                feature_count=count,
            )

        finally:
            con.close()


def _reproject_streaming(
    input_path: str,
    output_path: str | None,
    target_crs: str,
    source_crs: str | None,
    verbose: bool,
    write: WriteOptions,
    assume_crs84: bool = False,
) -> None:
    """Handle streaming input/output for reproject."""
    # Suppress verbose when streaming to stdout
    if should_stream_output(output_path):
        verbose = False

    # Every scratch copy (stdin's spool, the sanitized input) is removed when
    # this stack closes, whatever the outcome.
    with ExitStack() as scratch:
        # The shared bridge reconciles the stream's geo metadata with its schema, so DuckDB
        # can open the temp file.
        if is_stdin(input_path):
            working_file = read_stdin_to_temp_file(verbose)
            scratch.callback(unlink_released_file, working_file)
        else:
            working_file = input_path

        # Resolve an unknown CRS (raise without a flag, sanitize with one),
        # passing the raw path, not the SQL-escaped URL, to the PyArrow helpers.
        working_file, forced_source = _resolve_null_crs_input(
            working_file, assume_crs84, verbose=verbose, source_crs=source_crs, scratch=scratch
        )

        # Get safe URL for SQL interpolation
        working_url = resolve_file_url(working_file, verbose=False)

        # Create connection
        con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(working_file))

        try:
            # Detect geometry column
            geom_col = require_geometry_column(
                primary_geometry_column(working_file, verbose=False), working_file
            )
            warn_planar_math_for_file("reproject", working_file, geom_col)

            # Detect source CRS
            effective_source_crs = (
                source_crs
                or forced_source
                or source_crs_name(working_file, geometry_column=geom_col)
            )

            # Check for existing bbox column to exclude (will be regenerated)
            bbox_col = _get_bbox_column_name(working_file, verbose=False)
            _warn_carried_bbox_structs(working_file, bbox_col)
            exclude_cols = [geom_col]
            if bbox_col:
                exclude_cols.append(bbox_col)
            # Quote column names to handle special characters (colons, spaces, etc.)
            exclude_clause = ", ".join(quote_identifier(c) for c in exclude_cols)

            # CRS values may be free-form strings from file metadata, so escape them like any
            # other SQL literal.
            source_crs_literal = sql_literal(effective_source_crs)
            target_crs_literal = sql_literal(target_crs)

            # Build reprojection query with bbox regeneration if input had bbox
            if bbox_col:
                # Use CTE to compute reprojected geometry once, then regenerate bbox
                query = f"""
                    WITH reprojected AS (
                        SELECT
                            * EXCLUDE ({exclude_clause}),
                            ST_Transform(
                                {quote_identifier(geom_col)},
                                {source_crs_literal},
                                {target_crs_literal}
                            ) AS {quote_identifier(geom_col)}
                        FROM {sql_path(working_url)}
                    )
                    SELECT
                        *,
                        {bbox_struct_sql(quote_identifier(geom_col), geom_col)} AS {quote_identifier(bbox_col)}
                    FROM reprojected
                """
            else:
                query = f"""
                    SELECT
                        * EXCLUDE ({exclude_clause}),
                        ST_Transform(
                            {quote_identifier(geom_col)},
                            {source_crs_literal},
                            {target_crs_literal}
                        ) AS {quote_identifier(geom_col)}
                    FROM {sql_path(working_url)}
                """

            # Get original metadata for preservation
            from geoparquet_io.core.common import get_parquet_metadata

            metadata, _ = get_parquet_metadata(working_file, verbose=False)

            # Auto version mode: same contract as the file-based path.
            # The stream funnel only sees the metadata, so the file is asked here.
            write = replace(
                write,
                geoparquet_version=resolve_output_geoparquet_version(
                    write.geoparquet_version, input_file=working_file, original_metadata=metadata
                ),
            )

            # Update metadata with target CRS
            if metadata and b"geo" in metadata:
                metadata = _retarget_carried_geo(
                    QuerySource(con, query, metadata), metadata, geom_col, target_crs, con
                )

            # Reprojection makes the carried stats stale, so drop them for the transformed column
            # only: a secondary geometry column is untouched and its stats must survive.
            metadata = strip_derived_stats(metadata, columns={geom_col})

            # Write output using stream_io
            write_output(
                con,
                query,
                output_path,
                original_metadata=metadata,
                verbose=verbose,
                **write.funnel_kwargs(),
            )

            if not should_stream_output(output_path):
                success(
                    f"Reprojected from {transform_source_label(effective_source_crs)} "
                    f"to {target_crs}: {output_path}"
                )

        finally:
            con.close()


def reproject(
    input_parquet: str,
    output_parquet: str | None = None,
    target_crs: str = "EPSG:4326",
    source_crs: str | None = None,
    overwrite: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    verbose: bool = False,
    profile: str | None = None,
    geoparquet_version: str | None = None,
    on_progress: Callable[[str], None] | None = None,
    row_group_size_mb: int | None = None,
    row_group_rows: int | None = None,
    memory_limit: str | None = None,
    assume_crs84: bool = False,
) -> ReprojectResult | None:
    """Reproject a GeoParquet file or Arrow IPC stream (``"-"``); None for streaming output.

    ``overwrite`` without ``output_parquet`` replaces the input file.
    """
    # Check for streaming mode
    is_streaming = is_stdin(input_parquet) or should_stream_output(output_parquet)

    write = WriteOptions.pick(locals())
    if is_streaming:
        _reproject_streaming(
            input_parquet,
            output_parquet,
            target_crs,
            source_crs,
            verbose,
            write,
            assume_crs84=assume_crs84,
        )
        return None

    # Use the original implementation for file-based mode
    return reproject_impl(
        input_parquet,
        output_parquet,
        target_crs,
        source_crs,
        overwrite,
        verbose,
        on_progress,
        assume_crs84=assume_crs84,
        write=write,
    )
