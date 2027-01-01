"""Simplify GeoParquet geometries with coarsen (``gpio process simplify``)."""

from __future__ import annotations

import os
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from geoparquet_io.core.bbox_structure import bbox_covering_column_for
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.crs_utils import (
    crs_of,
    is_geographic,
    load_crs,
    lonlat_source_name,
    table_crs_is_unknown,
)
from geoparquet_io.core.duckdb_utils import uses_aws_profile
from geoparquet_io.core.exceptions import (
    FileNotFoundGeoParquetError,
    GeoParquetError,
    InvalidParameterError,
)
from geoparquet_io.core.file_utils import atomic_write, scratch_file
from geoparquet_io.core.geo_metadata import (
    KEEP_CRS,
    ArrowTableSource,
    GeoBlockOptions,
    GeometryStats,
    SchemaSource,
    _with_rebuilt_bbox_covering,
    bbox_struct_array,
    compose_geo_block,
    geometry_stats_of,
    merged_geometry_stats,
    sanitized_carried_geo,
    strip_derived_stats,
    with_geo_block,
)
from geoparquet_io.core.geoarrow_encoding import (
    is_geoarrow_extension_field,
    is_wkb_extension_field,
    with_parquet_crs,
)
from geoparquet_io.core.geometry_detection import (
    resolve_geometry_column,
)
from geoparquet_io.core.geometry_repair import warn_planar_math, warn_planar_math_for_file
from geoparquet_io.core.logging_config import debug, info, warn
from geoparquet_io.core.optional_deps import load_module, require_coarsen
from geoparquet_io.core.parquet_writer import (
    WriteOptions,
    regroup,
    resolve_output_geoparquet_version,
    resolve_row_group_rows,
    sized_stream,
    version_to_describe,
)
from geoparquet_io.core.remote import is_remote_url, parquet_source, pyarrow_dataset_source
from geoparquet_io.core.write_funnels import (
    apply_nonplanar_edges,
    ensure_located_row_groups,
    open_parquet_writer,
    table_nonplanar_edges,
    write_geoparquet_table,
)

#: Above this row count, coverage mode's whole-column materialization gets a
#: memory warning (plain mode processes chunk by chunk).
_COVERAGE_WARN_ROWS = 1_000_000


def _utm_epsg(lon: float, lat: float) -> int:
    """EPSG code of the UTM zone containing (lon, lat), hemisphere-aware."""
    zone = min(60, max(1, int((lon + 180.0) // 6) + 1))
    return (32600 if lat >= 0 else 32700) + zone


def _coord_func(transformer):
    """A shapely.transform callback over an (n, 2) coordinate array."""

    def apply(coords):
        np = load_module("numpy")
        x, y = transformer.transform(coords[:, 0], coords[:, 1])
        return np.column_stack([x, y])

    return apply


def _by_place(at, parts, projected) -> dict:
    """The vertices ``at``, in order, by their part and their projected place."""
    found: dict = {}
    for i, part, place in zip(at.tolist(), parts[at].tolist(), projected[at].tolist(), strict=True):
        found.setdefault((part, *place), []).append(i)
    return found


def _with_own_seam(before, projected, simplified, lonlat, in_order):
    """``lonlat`` with each vertex at +/-180 where it was ``before``: a CRS continuous there gives
    both signs one place. Simplifying drops vertices, and if ``in_order`` keeps the rest in order."""
    np = load_module("numpy")
    shapely = load_module("shapely")

    counts = (shapely.get_num_geometries(g) for g in (before, lonlat))
    # Both halves of a shape cut there share its places, but each half has one sign.
    split = shapely.get_parts if np.array_equal(*counts) else np.asarray

    def near_seam(geoms, places):
        coords, parts = shapely.get_coordinates(split(geoms), return_index=True)
        if geoms is before:
            # The way back wraps longitudes past +/-180, as in 0-360 data, and the seam with them.
            for side in (1, -1):
                coords[np.isin(parts, parts[side * coords[:, 0] > 180 + 1e-6]), 0] -= side * 360
        beyond = np.abs(coords[:, 0]) - 180
        at = np.flatnonzero((np.abs(beyond) < 1e-6) & ~np.isin(parts, parts[beyond >= 1e-6]))
        return coords, _by_place(at, parts, shapely.get_coordinates(places)) if at.size else {}

    old, own = near_seam(before, projected)
    if not own:
        return lonlat
    new, kept = near_seam(lonlat, simplified)
    for key, at in kept.items():
        x = old[own.get(key, []), 0]
        # Both signs at one place, and vertices dropped or moved: nothing tells which is which.
        if len(np.unique(x)) == 1:
            new[at, 0] = x[0]
        elif in_order and len(x) == len(at):
            new[at, 0] = x
        elif in_order and 0 < len(x) == len(at) - 1:
            # The first vertex of the ring is dropped, so it starts and ends at the last one now.
            new[at, 0] = [x[-1], *x]
    try:
        return shapely.set_coordinates(lonlat, new)
    except shapely.errors.GEOSException:  # such a ring, and one more vertex dropped there
        if len(lonlat) == 1:
            return lonlat
        half = len(lonlat) // 2
        return np.concatenate(
            [
                _with_own_seam(before[i], projected[i], simplified[i], lonlat[i], in_order)
                for i in (slice(half), slice(half, None))
            ]
        )


def _simplify_crs_transformers(
    simplify_crs: str,
    src_crs_json: dict | None,
    sample_wkb: bytes | None,
):
    """(forward, inverse) shapely-transform callbacks for ``simplify_crs``.
    ``auto-utm`` takes the zone from a sample geometry's centroid; no source CRS means OGC:CRS84.
    """
    from pyproj import Transformer

    shapely = load_module("shapely")
    src = load_crs(src_crs_json)
    if src is None and is_geographic(src_crs_json):
        src = load_crs(lonlat_source_name(src_crs_json))
    if src is None:
        raise InvalidParameterError("simplify_crs", "input CRS unusable: pyproj cannot read it")
    if simplify_crs.lower() in ("auto-utm", "utm"):
        if not is_geographic(src):
            raise InvalidParameterError(
                "simplify_crs",
                "'auto-utm' needs geographic (lon/lat) input; give an explicit CRS",
            )
        if sample_wkb is None:
            return None, None  # nothing to transform
        sample = shapely.from_wkb(sample_wkb)
        # The centroid of a shape cut at +/-180 is half a world away from it.
        cut = sample.bounds[::2] == (-180, 180)
        point = sample.representative_point() if cut else sample.centroid
        target = load_crs(f"EPSG:{_utm_epsg(point.x, point.y)}")
    else:
        target = load_crs(simplify_crs)
        if target is None:
            raise InvalidParameterError("simplify_crs", f"cannot read the CRS {simplify_crs!r}")
    forward = Transformer.from_crs(src, target, always_xy=True)
    inverse = Transformer.from_crs(target, src, always_xy=True)
    return _coord_func(forward), _coord_func(inverse)


def _first_wkb(values_iter) -> bytes | None:
    return next((v for v in values_iter if v is not None), None)


def _first_wkb_of(column) -> bytes | None:
    """The first non-null WKB value in an Arrow array or chunked array.
    Reads only the validity bitmap, never a Python list or a filtered copy.
    """
    chunks = column.chunks if isinstance(column, pa.ChunkedArray) else [column]
    for chunk in chunks:
        if not len(chunk):
            continue
        i = pc.index(pc.is_valid(chunk), True).as_py()
        if i >= 0:
            value: bytes = chunk[i].as_py()
            return value
    return None


def _geometry_column_of(table: pa.Table, override: str | None) -> str:
    """Resolve the geometry column: the override, else the table's primary."""
    name = resolve_geometry_column(table, override, where="the table")
    field = table.schema.field(name)
    if field.type not in (pa.binary(), pa.large_binary()) and not is_wkb_extension_field(field):
        raise InvalidParameterError(
            "geometry_column",
            f"column '{name}' is {field.type}, not a WKB binary column",
        )
    return name


def _with_wkb_storage(table: pa.Table, geom_col: str) -> pa.Table:
    """Unwrap a WKB extension column to its plain-WKB storage.
    Restoring the output's native 2.0 shape is the write funnel's job.
    """
    column = table.column(geom_col)
    if not isinstance(column.type, pa.ExtensionType) or not is_wkb_extension_field(
        table.schema.field(geom_col)
    ):
        return table
    storage = pa.chunked_array(
        [chunk.storage for chunk in column.chunks], type=column.type.storage_type
    )
    return table.set_column(
        table.column_names.index(geom_col),
        pa.field(geom_col, column.type.storage_type, nullable=True),
        storage,
    )


def _wkb_table_of(batch: pa.RecordBatch, geom_col: str) -> pa.Table:
    return _with_wkb_storage(pa.Table.from_batches([batch]), geom_col)


def _simplify_values(
    column,
    tolerance: float,
    *,
    coverage: bool,
    preserve_topology: bool,
    simplify_boundary: bool,
    threads: int | None,
    forward=None,
    inverse=None,
    geographic: bool = False,
) -> tuple[Any, int, Any, Any, Any]:
    """Simplify one Arrow WKB array: (values, collapsed count, empty mask, geometries, positions).
    Never concatenate the chunks: past 2 GiB of WKB the int32 offsets overflow.
    """
    coarsen = require_coarsen()
    shapely = load_module("shapely")

    np = load_module("numpy")

    n_rows = len(column)
    # pc.is_valid is the null mask, read from Arrow's validity bitmap rather
    # than by testing a million values for None.
    valid = pc.is_valid(column).to_numpy(zero_copy_only=False)
    idx = np.flatnonzero(valid)
    wkb_all = column.to_numpy(zero_copy_only=False)
    if idx.size == 0:
        return (
            wkb_all,
            0,
            np.zeros(n_rows, dtype=bool),
            np.empty(0, dtype=object),
            idx,
        )
    try:
        geoms = shapely.from_wkb(wkb_all[idx])
    except Exception as e:
        raise GeoParquetError(f"could not parse a WKB geometry in the input: {e}") from e
    if forward is not None:
        before, geoms = geoms, shapely.transform(geoms, forward)
    out_wkb = None
    if coverage:
        out, out_wkb = _coverage_out(
            coarsen,
            shapely,
            np,
            geoms,
            wkb_all[idx],
            tolerance,
            simplify_boundary=simplify_boundary,
            threads=threads,
            transformed=forward is not None or inverse is not None,
        )
    else:
        out = coarsen.simplify(geoms, tolerance, preserve_topology, threads=threads)
    if inverse is not None:
        simplified, out = out, shapely.transform(out, inverse)
        if geographic:
            in_order = preserve_topology and not coverage
            out = _with_own_seam(before, geoms, simplified, out, in_order)
    out_empty = shapely.is_empty(out)
    collapsed = int(np.sum(out_empty)) - int(np.sum(shapely.is_empty(geoms)))
    # Scatter by index instead of walking the rows: nulls keep their None and
    # everything else takes its new WKB in one assignment.
    result = np.full(n_rows, None, dtype=object)
    # The coverage kernel writes Z and M as extended WKB, which GeoParquet does not allow.
    if out_wkb is None or shapely.get_coordinate_dimension(out).max() > 2:
        out_wkb = shapely.to_wkb(out, flavor="iso")
    result[idx] = out_wkb
    empty_mask = np.zeros(n_rows, dtype=bool)
    empty_mask[idx] = out_empty
    return result, max(collapsed, 0), empty_mask, out, idx


def _coverage_out(
    coarsen,
    shapely,
    np,
    geoms,
    wkb_in,
    tolerance: float,
    *,
    simplify_boundary: bool,
    threads: int | None,
    transformed: bool,
) -> tuple[Any, Any]:
    """Coverage-simplify ``geoms`` to ``(out_geoms, out_wkb)``; serialize if ``out_wkb`` is None.
    ``coarsen.simplify_wkb`` is undocumented API, so the wrapped kernel is the fallback.
    """
    simplify_wkb = getattr(coarsen, "simplify_wkb", None)
    if transformed or simplify_wkb is None:
        out = coarsen.coverage_simplify(
            geoms, tolerance, simplify_boundary=simplify_boundary, threads=threads
        )
        return out, None
    if not np.isin(shapely.get_type_id(geoms), (3, 6)).all():
        raise TypeError("One of the Geometry inputs is of incorrect geometry type.")
    out_wkb = np.array(
        simplify_wkb(list(wkb_in), tolerance, simplify_boundary=simplify_boundary, threads=threads),
        dtype=object,
    )
    return shapely.from_wkb(out_wkb), out_wkb


def _bbox_column_to_refresh(schema: pa.Schema, geom_col: str) -> str | None:
    """The bbox column ``geom_col`` declares.
    A partial or dangling covering is not a declaration and must not be rewritten.
    """
    bbox_col = bbox_covering_column_for(sanitized_carried_geo(schema.metadata), geom_col)
    return bbox_col if bbox_col in schema.names else None


def _metadata_after_refresh(schema: pa.Schema, geom_col: str) -> dict | None:
    """``schema``'s metadata, its refreshed bbox column covering ``geom_col`` alone."""
    metadata: dict | None = schema.metadata
    bbox_col = _bbox_column_to_refresh(schema, geom_col)
    if bbox_col is None:
        return metadata
    fields = [field.name for field in schema.field(bbox_col).type]
    return _with_rebuilt_bbox_covering(metadata, geom_col, bbox_col, fields)


def _refresh_bbox_column(table: pa.Table, geom_col: str, bbox_col: str | None) -> pa.Table:
    """Rebuild a declared bbox covering column over ``geom_col``'s simplified data.
    Find ``bbox_col`` in the input: composing the block can drop the declaration.
    """
    if bbox_col is None:
        return table
    field = table.schema.field(bbox_col)
    # Simplifying makes no new height, so a zmin/zmax range still covers its row.
    struct = bbox_struct_array(
        table, geom_col, field.type, carried=table.column(bbox_col).combine_chunks()
    )
    debug(f"Recomputed bbox covering column '{bbox_col}' from simplified geometry")
    return table.set_column(table.column_names.index(bbox_col), field, struct)


def _with_stripped_geo(table: pa.Table, geometry_column: str) -> pa.Table:
    """Strip the simplified column's stale stats from the carried ``geo`` block.
    Carried stats win over recomputation in the write funnel.
    """
    metadata = strip_derived_stats(
        table.schema.metadata, columns=[geometry_column], recomputed_columns=[geometry_column]
    )
    return table.replace_schema_metadata(metadata)


def _crs_to_carry(table: pa.Table, geom_col: str) -> tuple[Any, Any]:
    """The column's CRS, and what ``_with_carried_type`` must carry of it.
    Read it before the type is unwrapped: with no geo block, only the type names the CRS.
    """
    crs = crs_of(table, geometry_column=geom_col, quiet=True)
    typed = is_wkb_extension_field(table.schema.field(geom_col))
    return crs, crs if typed and (crs or table_crs_is_unknown(table, geom_col)) else KEEP_CRS


def _with_carried_type(
    table: pa.Table, geometry_column: str, edges: str | None, crs, version: str
) -> pa.Table:
    """Keep the edges, CRS and version the input declared, in its type or its block.
    Unwrapping to plain WKB drops them from the type, so they move to the ``geo`` block.
    """
    if not edges and crs is KEEP_CRS and version == version_to_describe(table.schema):
        return table
    geo = compose_geo_block(
        ArrowTableSource(table),
        GeoBlockOptions(
            geometry_column=geometry_column,
            version=version,
            describe=True,
            covering=None,
            column_edges={geometry_column: edges} if edges else None,
            crs=crs,
        ),
    )
    return with_geo_block(table, geo)


def simplify_table(
    table: pa.Table,
    tolerance: float,
    *,
    coverage: bool = False,
    preserve_topology: bool = True,
    simplify_boundary: bool = True,
    threads: int | None = None,
    geometry_column: str | None = None,
    drop_empty: bool = False,
    simplify_crs: str | None = None,
    verbose: bool = False,
) -> pa.Table:
    """Simplify a table's geometry column and refresh its stats; tolerance is in CRS units.
    ``drop_empty`` drops only empty results; nulls stay. Coverage mode takes the whole column.
    """
    if tolerance < 0:
        raise InvalidParameterError("tolerance", "must be >= 0")
    geom_col = _geometry_column_of(table, geometry_column)
    warn_planar_math("simplify", table, geom_col)
    declared_edges = table_nonplanar_edges(table, geom_col, None).get(geom_col)
    src_crs, type_crs = _crs_to_carry(table, geom_col)
    version = version_to_describe(table.schema)
    bbox_col = _bbox_column_to_refresh(table.schema, geom_col)
    table = _with_wkb_storage(table, geom_col)
    table = table.replace_schema_metadata(_metadata_after_refresh(table.schema, geom_col))
    column = table.column(geom_col)
    forward = inverse = None
    if simplify_crs:
        sample = _first_wkb_of(column)
        forward, inverse = _simplify_crs_transformers(simplify_crs, src_crs, sample)

    def run(values) -> tuple[Any, int, Any, Any, Any]:
        return _simplify_values(
            values,
            tolerance,
            coverage=coverage,
            preserve_topology=preserve_topology,
            simplify_boundary=simplify_boundary,
            threads=threads,
            forward=forward,
            inverse=inverse,
            geographic=is_geographic(src_crs),
        )

    np = load_module("numpy")
    collapsed = 0
    flag_parts: list = []
    if coverage:
        if table.num_rows > _COVERAGE_WARN_ROWS:
            warn(
                f"coverage simplification holds all {table.num_rows:,} geometries "
                "in memory at once to preserve shared edges"
            )
        new_values, collapsed, flags, geoms, idx = run(column)
        chunks = [pa.array(new_values, type=column.type)]
        flag_parts.append(flags)
    else:
        chunks = []
        for chunk in column.chunks:
            values, n, flags, geoms, idx = run(chunk)
            collapsed += n
            flag_parts.append(flags)
            chunks.append(pa.array(values, type=column.type))
    empty_flags = np.concatenate(flag_parts) if flag_parts else np.zeros(0, dtype=bool)
    if collapsed:
        warn(f"{collapsed} geometries collapsed to empty at tolerance {tolerance}")
    result = table.set_column(
        table.column_names.index(geom_col),
        table.schema.field(geom_col),
        pa.chunked_array(chunks, type=column.type),
    )
    if drop_empty and empty_flags.any():
        keep = ~empty_flags
        result = result.filter(pa.array(keep))
        info(f"dropped {int(empty_flags.sum())} empty geometries")
    result = _with_carried_type(
        _with_stripped_geo(result, geom_col),
        geom_col,
        declared_edges,
        type_crs,
        version,
    )
    return _refresh_bbox_column(result, geom_col, bbox_col)


#: Output versions the streaming writer can produce faithfully: plain WKB columns plus a
#: ``geo`` footer key. Only the in-memory funnel writes the geometry logical type.
_STREAMABLE_VERSIONS = ("1.0", "1.1")


def _can_stream(pf: pq.ParquetFile, geom_col: str, resolved_version: str | None) -> bool:
    """Whether the bounded-memory writer reproduces the funnel's output.
    Needs a plain-WKB output version and nothing for large-type normalization to do.
    """
    if resolved_version not in _STREAMABLE_VERSIONS:
        return False
    for field in pf.schema_arrow:
        if pa.types.is_large_binary(field.type) or pa.types.is_large_string(field.type):
            return False
        # shortcut: a second typed geometry goes through memory, until the stream can unwrap it.
        if field.name != geom_col and is_geoarrow_extension_field(field):
            return False
    plain = _with_wkb_storage(pf.schema_arrow.empty_table(), geom_col)
    return bool(pa.types.is_binary(plain.schema.field(geom_col).type))


def _footer_kv_via_funnel(
    schema: pa.Schema,
    geom_col: str,
    stats: GeometryStats,
    write: WriteOptions,
) -> dict[str, str]:
    """The streamed file's footer metadata, produced by the real funnel.
    Writes a zero-row table to a scratch file; its carried stats win over recomputation.
    """
    metadata = dict(schema.metadata or {})
    # A description of the merged stats (``version=None`` keeps the input's version). With no
    # measurable geometry, ``bbox`` is omitted, as in the in-memory path.
    geo = compose_geo_block(
        SchemaSource(schema, metadata),
        GeoBlockOptions(
            geometry_column=geom_col,
            version=version_to_describe(schema),
            describe=True,
            covering=None,
            stats={geom_col: {"bbox": stats.bbox, "geometry_types": stats.geometry_types or None}},
        ),
    )
    empty = with_geo_block(schema.with_metadata(metadata).empty_table(), geo)
    with scratch_file(prefix="gpio_simplify_footer_") as tmp_path:
        write_geoparquet_table(empty, tmp_path, geometry_column=geom_col, **write.funnel_kwargs())
        with pq.ParquetFile(tmp_path) as written:
            footer = written.schema_arrow.metadata or {}
    return {k.decode("utf-8"): v.decode("utf-8") for k, v in footer.items()}


@uses_aws_profile
def _simplify_file_streaming(
    pf: pq.ParquetFile,
    input_parquet: str,
    output_parquet: str,
    tolerance: float,
    *,
    preserve_topology: bool,
    threads: int | None,
    geom_col: str,
    write: WriteOptions,
    drop_empty: bool,
    simplify_crs: str | None,
    verbose: bool,
    drop_columns: list[str] | None = None,
) -> None:
    """Stream-simplify batch by batch: memory is bounded by one row group."""
    from geoparquet_io.core.remote import remote_write_context, upload_if_remote

    schema = with_parquet_crs(pf.schema_arrow, input_parquet)
    if drop_columns:
        schema = pa.schema(
            [f for f in schema if f.name not in drop_columns], metadata=schema.metadata
        )
    # The output keeps the input's CRS, which decides how the batch extents fold.
    src_crs, type_crs = _crs_to_carry(schema.empty_table(), geom_col)
    bbox_col = _bbox_column_to_refresh(schema, geom_col)
    if isinstance(schema.field(geom_col).type, pa.ExtensionType):
        edges = table_nonplanar_edges(schema.empty_table(), geom_col, None).get(geom_col)
        plain = _with_wkb_storage(schema.empty_table(), geom_col)
        version = version_to_describe(schema)
        schema = _with_carried_type(plain, geom_col, edges, type_crs, version).schema
    schema = schema.with_metadata(_metadata_after_refresh(schema, geom_col))
    # Read at the facade's row count. The written groups follow the facade's answer for the
    # pair: a byte target is measured on the leading simplified rows.
    read_rows = resolve_row_group_rows(write.row_group_rows, None)
    writer_schema = schema.with_metadata(None)
    batch_stats: list[GeometryStats] = []
    geographic = is_geographic(src_crs)
    collapsed = 0
    dropped = 0
    forward = inverse = None
    if simplify_crs:
        # Scan until a sample turns up: the first batch can be all nulls, and auto-utm with nothing
        # to transform would apply a metre tolerance in degrees to the rest of the file.
        sample = _first_wkb(
            _first_wkb_of(_wkb_table_of(sample_batch, geom_col).column(geom_col))
            for sample_batch in pf.iter_batches(batch_size=read_rows, columns=[geom_col])
        )
        forward, inverse = _simplify_crs_transformers(simplify_crs, src_crs, sample)
    batches = pf.iter_batches(batch_size=read_rows)

    def simplified():
        """The input's batches, simplified, in order (counts and stats as they go)."""
        nonlocal collapsed, dropped
        for batch in batches:
            table = _wkb_table_of(batch, geom_col)
            if drop_columns:
                table = table.drop_columns(drop_columns)
            table = table.replace_schema_metadata(schema.metadata)
            values, n, empty_flags, geoms, idx = _simplify_values(
                table.column(geom_col),
                tolerance,
                coverage=False,
                preserve_topology=preserve_topology,
                simplify_boundary=True,
                threads=threads,
                forward=forward,
                inverse=inverse,
                geographic=geographic,
            )
            collapsed += n
            table = table.set_column(
                table.column_names.index(geom_col),
                table.schema.field(geom_col),
                pa.chunked_array([pa.array(values, type=pa.binary())]),
            )
            if drop_empty and empty_flags.any():
                keep = ~empty_flags
                table = table.filter(pa.array(keep))
                dropped += int(empty_flags.sum())
            table = _refresh_bbox_column(table, geom_col, bbox_col)
            batch_stats.append(geometry_stats_of(table, geom_col))
            yield table

    with remote_write_context(output_parquet, is_directory=False, verbose=verbose) as (
        actual_output,
        is_remote,
    ):
        codec_kwargs = resolve_codec(
            write.compression, write.compression_level, context="write"
        ).pyarrow_kwargs()
        # Publish only once the footer is complete: pyarrow's writer finalizes a readable file even
        # when the loop raises, which would leave a truncated, geo-less file at the destination.
        with atomic_write(actual_output) as write_target:
            # store_schema=False: the geo footer is added at close, and an ARROW:schema embedded at
            # open would shadow it on read.
            with open_parquet_writer(
                write_target,
                writer_schema,
                codec_kwargs,
                geometry_columns=[geom_col],
                store_schema=False,
            ) as writer:
                for group in regroup(
                    *sized_stream(
                        simplified(), write.row_group_rows, write.row_group_size_mb, schema
                    )
                ):
                    writer.write_table(group, row_group_size=group.num_rows)
                writer.add_key_value_metadata(
                    _footer_kv_via_funnel(
                        schema,
                        geom_col,
                        merged_geometry_stats(batch_stats, geographic=geographic),
                        write,
                    )
                )
            # This loop cuts its own row groups, so no group may hold only NULL/EMPTY geometry while
            # the file has located rows. Must run before apply_nonplanar_edges patches statistics.
            ensure_located_row_groups(
                write_target,
                geom_col,
                write.compression,
                write.compression_level,
                row_group_rows=write.row_group_rows,
                row_group_size_mb=write.row_group_size_mb,
            )
            # A non-planar column's bbox is the geodesic bound over the written rows, which the
            # zero-row footer table cannot give.
            nonplanar = table_nonplanar_edges(schema.empty_table(), geom_col, None)
            if nonplanar:
                apply_nonplanar_edges(
                    nonplanar,
                    write_target,
                    compression=write.compression,
                    compression_level=write.compression_level,
                    row_group_rows=write.row_group_rows,
                    verbose=verbose,
                )
        if is_remote:
            upload_if_remote(actual_output, output_parquet, is_directory=False, verbose=verbose)
    if collapsed:
        warn(f"{collapsed} geometries collapsed to empty at tolerance {tolerance}")
    if dropped:
        info(f"dropped {dropped} empty geometries")
    debug(f"streamed simplify in {read_rows}-row batches to {output_parquet}")


def _simplify_file_in_memory(
    input_parquet: str,
    output_parquet: str,
    tolerance: float,
    write: WriteOptions,
    drop_columns: list[str] | None = None,
    **kwargs,
) -> None:
    import geoarrow.pyarrow  # noqa: F401  -- without it pyarrow drops a native type's CRS

    source, filesystem = pyarrow_dataset_source(input_parquet)
    table = with_parquet_crs(pq.read_table(source, filesystem=filesystem), input_parquet)
    if drop_columns:
        table = table.drop_columns(drop_columns)
    result = simplify_table(
        table,
        tolerance,
        coverage=kwargs["coverage"],
        preserve_topology=kwargs["preserve_topology"],
        simplify_boundary=kwargs["simplify_boundary"],
        threads=kwargs["threads"],
        geometry_column=kwargs["geometry_column"],
        drop_empty=kwargs["drop_empty"],
        simplify_crs=kwargs["simplify_crs"],
        verbose=kwargs["verbose"],
    )
    write_geoparquet_table(
        result,
        output_parquet,
        geometry_column=kwargs["geometry_column"],
        verbose=kwargs["verbose"],
        **write.funnel_kwargs(),
    )


def simplify_file(
    input_parquet: str,
    output_parquet: str,
    tolerance: float,
    *,
    coverage: bool = False,
    preserve_topology: bool = True,
    simplify_boundary: bool = True,
    threads: int | None = None,
    geometry_column: str | None = None,
    drop_empty: bool = False,
    simplify_crs: str | None = None,
    refresh_metrics: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    geoparquet_version: str | None = None,
    verbose: bool = False,
    _drop_columns: list[str] | None = None,
) -> None:
    """Simplify a GeoParquet file's geometries and write the result.
    Plain mode streams in bounded memory; coverage mode and native/2.0 outputs read it all.
    """
    if not is_remote_url(input_parquet) and not os.path.exists(input_parquet):
        raise FileNotFoundGeoParquetError(input_parquet)
    # Resolved once, so every branch below writes at the same level. pyarrow's own default
    # is 1 and the funnel's is 15.
    compression_level = resolve_codec(compression, compression_level, context="process").level
    write = WriteOptions.pick(locals())
    options = {
        "coverage": coverage,
        "preserve_topology": preserve_topology,
        "simplify_boundary": simplify_boundary,
        "threads": threads,
        "geometry_column": geometry_column,
        "drop_empty": drop_empty,
        "simplify_crs": simplify_crs,
        "verbose": verbose,
    }
    if refresh_metrics:
        _simplify_then_refresh_metrics(input_parquet, output_parquet, tolerance, write, options)
        return
    _simplify_file(input_parquet, output_parquet, tolerance, write, options, _drop_columns)


def _simplify_file(
    input_parquet: str,
    output_parquet: str,
    tolerance: float,
    write: WriteOptions,
    kwargs: dict,
    _drop_columns: list[str] | None = None,
) -> None:
    """simplify_file's body, below the level resolution and the refresh dispatch."""
    coverage, geometry_column = kwargs["coverage"], kwargs["geometry_column"]
    preserve_topology, threads = kwargs["preserve_topology"], kwargs["threads"]
    drop_empty, simplify_crs, verbose = (
        kwargs["drop_empty"],
        kwargs["simplify_crs"],
        kwargs["verbose"],
    )
    if coverage:
        _simplify_file_in_memory(
            input_parquet, output_parquet, tolerance, write, drop_columns=_drop_columns, **kwargs
        )
        return
    import geoarrow.pyarrow  # noqa: F401  -- without it pyarrow drops a native type's CRS

    with parquet_source(input_parquet) as source, pq.ParquetFile(source, pre_buffer=False) as pf:
        resolved = resolve_output_geoparquet_version(
            write.geoparquet_version,
            input_file=input_parquet,
            original_metadata=pf.schema_arrow.metadata,
            verbose=verbose,
        )
        geom_col = _geometry_column_of(pf.schema_arrow.empty_table(), geometry_column)
        if not _can_stream(pf, geom_col, resolved):
            pf.close()
            _simplify_file_in_memory(
                input_parquet,
                output_parquet,
                tolerance,
                write,
                drop_columns=_drop_columns,
                **kwargs,
            )
            return
        # The in-memory branches run simplify_table, which warns itself.
        warn_planar_math_for_file("simplify", input_parquet, geom_col)
        _simplify_file_streaming(
            pf,
            input_parquet,
            output_parquet,
            tolerance,
            preserve_topology=preserve_topology,
            threads=threads,
            geom_col=geom_col,
            write=write,
            drop_empty=drop_empty,
            simplify_crs=simplify_crs,
            verbose=verbose,
            drop_columns=_drop_columns,
        )


def _simplify_then_refresh_metrics(
    input_parquet: str,
    output_parquet: str,
    tolerance: float,
    write: WriteOptions,
    options: dict,
) -> None:
    """Simplify to a scratch copy, then recompute vecorel metric columns from the result.
    Inherits the WGS84 geodesic assumption of ``add geometry-metrics``.
    """
    from geoparquet_io.core.add.geometry_metrics import (
        AREA_COLUMN,
        PERIMETER_COLUMN,
        add_geometry_metrics,
    )

    with parquet_source(input_parquet) as source, pq.ParquetFile(source, pre_buffer=False) as pf:
        present = [c for c in (AREA_COLUMN, PERIMETER_COLUMN) if c in pf.schema_arrow.names]
    if not present:
        warn(
            "--refresh-metrics: input has no metrics:area/metrics:perimeter "
            "columns; nothing to refresh (use 'gpio add geometry-metrics' to add them)"
        )
        _simplify_file(input_parquet, output_parquet, tolerance, write, options)
        return
    with scratch_file(prefix="gpio_simplify_refresh_") as tmp_path:
        _simplify_file(input_parquet, tmp_path, tolerance, write, options, present)
        add_geometry_metrics(
            tmp_path,
            output_parquet,
            overwrite=True,
            verbose=options["verbose"],
            **write.funnel_kwargs(),
        )
