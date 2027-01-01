"""The write funnels: the two front doors every gpio write goes through.

Imports ``parquet_writer``, which decides the write policy; never the reverse.
"""

import contextlib
import copy
import functools
from collections.abc import Collection, Iterator, Mapping
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.arrow_geo_metadata import (
    _apply_geoparquet_metadata,
    _normalize_arrow_large_types,
    nonplanar_edges_from_schema,
    with_planar_edge_types,
    with_stated_type_crs,
)
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.crs_utils import (
    PARQUET_UNKNOWN_CRS,
    _wrap_query_with_crs,
    crs_of,
    get_crs_display_name,
    is_geographic,
    is_unknown_type_crs,
    table_crs_is_unknown,
)
from geoparquet_io.core.derive_geo_from_file import (
    derive_secondary_geometry_info,
    derive_v2_geo_metadata,
    written_geo_block,
)
from geoparquet_io.core.duckdb_metadata import (
    get_kv_metadata,
    get_schema_info,
    native_geo_type,
    parse_geometry_logical_type,
)
from geoparquet_io.core.duckdb_utils import (
    _get_query_columns,
    describe_query,
    duckdb_type_is_geometry,
    get_duckdb_connection,
    reraise_interrupt,
    sql_path,
    uses_aws_profile,
)
from geoparquet_io.core.edges import (
    PLANAR,
    agree_across_files,
    block_edges,
    detect_edges,
    is_ellipsoidal,
    is_nonplanar,
    logical_type_edges,
    requests_planar,
)
from geoparquet_io.core.exceptions import GeoParquetError, RemoteAccessError
from geoparquet_io.core.file_utils import (
    atomic_write,
    get_all_parquet_files,
    is_partition_path,
    is_same_file_path,
)
from geoparquet_io.core.geo_metadata import (
    _NO_BBOX_COVERING,
    DETECT_BBOX_COLUMN,
    GENERATED_COLUMN_FIELDS,
    GEOPARQUET_VERSIONS,
    KEEP_CRS,
    NATIVE_GEOMETRY_VERSIONS,
    GeoBlockOptions,
    QuerySource,
    SchemaSource,
    compose_geo_block,
    composes_a_covering,
    declared_write_metadata,
    geo_key_value,
    is_geoparquet_1x,
    may_hold_a_self_evident_bbox,
    prune_geo_metadata_to_columns,
    read_raw_geo,
    sanitized_carried_geo,
    sanitized_carried_geo_of_file,
    strip_derived_stats,
    strip_nonplanar_edges,
    with_geo_key,
)
from geoparquet_io.core.geodesic_bbox import (
    ColumnBounds,
    ellipsoid_for_crs,
    geography_statistics,
)
from geoparquet_io.core.geometry_detection import (
    BUILT_GEOMETRY_COLUMN,
    _detect_geometry_from_query,
    _query_with_native_geometry,
    native_geometry_types_from_query,
    primary_geometry_column,
)
from geoparquet_io.core.logging_config import (
    configure_verbose,
    debug,
    info,
    progress,
    warn,
)
from geoparquet_io.core.memory_limits import scan_memory_limit, scoped_write_memory_limit
from geoparquet_io.core.parquet_footer import patch_or_rewrite
from geoparquet_io.core.parquet_schema import root_schema_columns
from geoparquet_io.core.parquet_writer import (
    _CARRIED_SCHEMA_METADATA_KEYS,
    GEOARROW_CARRIER_VERSION,
    WriteOptions,
    geoarrow_output_version,
    geoparquet_copy_options,
    located_row_group_layout,
    note_duckdb_copy_rounding,
    output_schema_metadata,
    regroup,
    resolve_input_crs,
    resolve_output_geoparquet_version,
    resolve_row_group_rows,
    resolve_row_group_rows_for_table,
    resolve_row_group_rows_for_write,
    sized_stream,
    without_geometry_dictionary,
    write_arrow_table,
)
from geoparquet_io.core.remote import (
    get_remote_error_hint,
    is_remote_url,
    needs_httpfs,
    open_url,
    remote_write_context,
    upload_if_remote,
)
from geoparquet_io.core.write_strategies import (
    WriteStrategy,
    WriteStrategyFactory,
    needs_metadata_rewrite,
)
from geoparquet_io.core.write_strategies.base import (
    geoarrow_encoding_of,
    has_unknown_secondary,
    query_geoarrow_encoding,
    resolve_geometry_columns,
    with_declared_primary_encoding,
    wrap_query_with_secondary_crs,
)


def collect_nonplanar_edges(input_file: str) -> dict[str, str]:
    """Map geometry column -> non-planar edges value declared by the input.

    A glob or directory asks every file, and they must agree.
    """
    files = get_all_parquet_files(input_file) if is_partition_path(input_file) else []
    if len(files) < 2:
        return _file_nonplanar_edges(input_file)
    return agree_across_files({path: _file_nonplanar_edges(path) for path in files})


def _native_geography_edges(schema_info: list) -> Iterator[tuple[str, str]]:
    """``(root column, edges)`` of each native GEOGRAPHY type (a nested field is no column).

    Lazy, so a malformed type partway down keeps the declarations read before it.
    """
    for col in root_schema_columns(schema_info):
        logical = col.get("logical_type") or ""
        if native_geo_type(logical) == "GEOGRAPHY":
            yield col["name"], logical_type_edges(parse_geometry_logical_type(logical))


def _file_nonplanar_edges(input_file: str) -> dict[str, str]:
    """:func:`collect_nonplanar_edges` of one file (or the first of a partition)."""
    native: dict[str, str] = {}
    declared: dict[str, object] = {}
    try:
        native.update(_native_geography_edges(get_schema_info(input_file)))
        declared = block_edges(sanitized_carried_geo_of_file(input_file))
    except Exception as e:
        reraise_interrupt(e)
        # A broken optional geo block must not erase native declarations already read: an empty
        # answer would re-enable destructive planar work.
        fallback = (
            "keeping known non-planar declarations"
            if detect_edges(native)
            else "treating its geometry as planar"
        )
        warn(f"Could not read the edges metadata of {input_file}; {fallback}: {e}")
    return detect_edges(native, declared)


def _edges_by_file(con, path: str) -> dict[str, dict[str, str]]:
    """``{file: {root column: edges}}`` of every file ``path`` matches, planar columns included.
    One query each for schemas and blocks: a remote partition can have thousands of footers.
    """
    located = sql_path(path)
    described = con.execute(f"SELECT * FROM parquet_schema({located})")
    keys = [column[0] for column in described.description]
    schemas: dict[str, list[dict]] = {}
    for row in described.fetchall():
        info = dict(zip(keys, row, strict=True))
        schemas.setdefault(info["file_name"], []).append(info)
    blocks = con.execute(
        f"SELECT file_name, value FROM parquet_kv_metadata({located}) WHERE key = 'geo'"
    ).fetchall()
    geo = {file: sanitized_carried_geo({b"geo": value}, source=file) for file, value in blocks}
    return {
        file: {
            **{column["name"]: PLANAR for column in root_schema_columns(schema)},
            **detect_edges(dict(_native_geography_edges(schema)), block_edges(geo.get(file, {}))),
        }
        for file, schema in schemas.items()
    }


def _collect_nonplanar_edges_from_metadata(original_metadata: dict | None) -> dict[str, str]:
    """Map geometry column -> non-planar edges declared in an input KV metadata dict.

    For write paths without the input's path; it cannot see native GEOGRAPHY logical types.
    """
    return detect_edges(block=block_edges(sanitized_carried_geo(original_metadata)))


def apply_nonplanar_edges(
    edges_by_col: dict[str, str],
    output_file: str,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_rows: int | None = None,
    verbose: bool = False,
    pending_geo: dict | None = None,
) -> None:
    """Restate non-planar edges in an output's geo block *and* its logical types.

    DuckDB rewrites GEOGRAPHY as planar GEOMETRY and drops ``edges``; restore both together.
    """
    if not edges_by_col and pending_geo is None:
        return

    geo_meta = pending_geo if pending_geo is not None else _read_geo_key(output_file)
    written_schema = pq.read_schema(output_file)
    # The edges as the block's version can say them, read back off a composed block. A column
    # the block does not describe keeps its algorithm.
    restored = _restored_geo_block(written_schema, geo_meta, edges_by_col)
    geoparquet_1x = is_geoparquet_1x((geo_meta or {}).get("version"))
    edges_by_col = {**edges_by_col, **_composed_edges(restored, edges_by_col)}
    geography = _geography_candidates(output_file, edges_by_col)
    targets = {**_block_bbox_targets(geo_meta, edges_by_col, geography), **geography}
    bounds = _geodesic_bounds(output_file, targets, geo_meta)
    geography_bbox = {name: bounds[name].per_group for name in geography if name in bounds}
    file_bboxes = {name: b.file_bbox for name, b in bounds.items() if b.file_bbox is not None}
    geo_updates = _geo_block_updates(
        written_schema,
        geo_meta,
        edges_by_col,
        file_bboxes,
        force=pending_geo is not None,
        unbounded=set(targets) - set(file_bboxes),
    )
    # A 1.x output has no GEOGRAPHY type to carry the edges, so a GeoArrow
    # column's embedded Arrow schema is stamped instead, or it says planar.
    arrow_edges = edges_by_col if geoparquet_1x else None

    # A footer that cannot be patched keeps the edges in the block only: a
    # rewrite has no GEOGRAPHY type to write back.
    retyped = patch_or_rewrite(
        output_file,
        geo_updates,
        rewrite=functools.partial(
            rewrite_footer_kv,
            write=WriteOptions(
                compression=compression,
                compression_level=compression_level,
                row_group_rows=row_group_rows,
            ),
        ),
        geography=geography,
        geography_bbox=geography_bbox,
        arrow_edges=arrow_edges,
        verbose=verbose,
    )

    if geo_meta is None and not retyped and not _already_geography(output_file, edges_by_col):
        warn(
            "Input declares non-planar edges but output has no geo metadata or "
            f"GEOGRAPHY column to carry them ({', '.join(sorted(edges_by_col))}). "
            "Edge interpretation is lost."
        )
    elif verbose:
        debug(
            f"Kept non-planar edges for {', '.join(sorted(edges_by_col))}"
            + (f"; retyped GEOGRAPHY: {', '.join(retyped)}" if retyped else "")
        )


def _already_geography(output_file: str, edges_by_col: dict[str, str]) -> bool:
    """Whether every edge column is already a GEOGRAPHY, so its type carries the edges."""
    geography = {
        col["name"]
        for col in root_schema_columns(get_schema_info(output_file))
        if native_geo_type(col.get("logical_type")) == "GEOGRAPHY"
    }
    return set(edges_by_col) <= geography


def _geography_candidates(output_file: str, edges_by_col: dict[str, str]) -> dict[str, str]:
    """The columns that may be retyped GEOGRAPHY: a Parquet edge algorithm and a geographic CRS.

    Parquet's GEOGRAPHY requires a geographic CRS. No CRS means OGC:CRS84.
    """
    geography: dict[str, str] = {}
    candidates = {name: e for name, e in edges_by_col.items() if is_nonplanar(e)}
    if not candidates:
        return geography
    # Only a top-level GEOMETRY can be retyped; a 1.x output's WKB has no type.
    planar = {
        col["name"]
        for col in root_schema_columns(get_schema_info(output_file))
        if native_geo_type(col.get("logical_type")) == "GEOMETRY"
    }
    for name, edges in candidates.items():
        if name not in planar:
            continue
        crs = crs_of(output_file, geometry_column=name)
        if is_geographic(crs):
            geography[name] = edges
        else:
            warn(
                f"Kept column '{name}' a planar GEOMETRY in the Parquet schema: "
                f"GEOGRAPHY requires a geographic CRS, and {get_crs_display_name(crs)} "
                f"is not one, so the type cannot carry edges: {edges}."
            )
    return geography


def _read_geo_key(output_file: str) -> dict | None:
    """The output's ``geo`` block, or None when it has none."""
    # Closed before the patch replaces the file (Windows requires it).
    with pq.ParquetFile(output_file) as pf:
        metadata = pf.metadata.metadata
    return read_raw_geo(metadata).block


def _block_bbox_targets(
    geo_meta: dict | None, edges_by_col: dict[str, str], geography: dict[str, str]
) -> dict[str, str]:
    """Columns not being retyped whose ``geo`` block ``bbox`` still needs geodesic bounds.

    A vertex ``bbox`` under-covers non-planar edges.
    """
    columns = (geo_meta or {}).get("columns") or {}
    targets = {}
    for name, edges in edges_by_col.items():
        col_meta = columns.get(name)
        if name in geography or not isinstance(col_meta, dict):
            continue
        if not is_nonplanar(edges):
            continue
        if is_geographic(col_meta.get("crs")):
            targets[name] = edges
    return targets


def _geodesic_bounds(
    output_file: str, targets: dict[str, str], geo_meta: dict | None
) -> dict[str, ColumnBounds]:
    """Geodesic row-group and file-level bounds for ``targets`` (``{column: edges}``).

    A column whose bounds fail loses its planar boxes, with a warning. Out of memory still raises.
    """
    if not targets:
        return {}
    import pyarrow as pa
    from pyproj.exceptions import CRSError, GeodError

    columns = (geo_meta or {}).get("columns") or {}
    orientations = {
        name: (columns.get(name) or {}).get("orientation")
        for name in targets
        if isinstance(columns.get(name), dict)
    }
    ellipsoids = {
        name: ellipsoid_for_crs(crs_of(output_file, geometry_column=name))
        for name, edges in targets.items()
        if is_ellipsoidal(edges)
    }
    try:
        bounds = geography_statistics(
            output_file, targets, orientations=orientations, ellipsoids=ellipsoids
        )
    except MemoryError:
        raise
    except (OSError, ValueError, ArithmeticError, pa.ArrowException, CRSError, GeodError) as e:
        warn(
            f"Could not compute geodesic bounding boxes for {', '.join(sorted(targets))} "
            f"({e}); their bounding boxes are dropped, which only gives up row-group pruning."
        )
        return {}
    for name, column_bounds in bounds.items():
        if column_bounds.unreadable_groups:
            warn(
                f"Column '{name}': {column_bounds.unreadable_groups} row group(s) hold geometry "
                "gpio cannot bound geodesically (unreadable WKB, or a non-finite or "
                "out-of-range coordinate); their bounding boxes, and the file's, are dropped, "
                "which only gives up row-group pruning."
            )
    return bounds


def _bbox_with_geodesic_xy(existing: object, box: tuple) -> list[float]:
    """A ``geo`` block ``bbox`` with the geodesic X/Y bounds, Z kept if it had one."""
    xmin, ymin, xmax, ymax = box
    if isinstance(existing, list) and len(existing) == 6:
        return [xmin, ymin, existing[2], xmax, ymax, existing[5]]
    return [xmin, ymin, xmax, ymax]


def _restored_geo_block(
    written_schema, geo_meta: dict | None, edges_by_col: dict[str, str], stats=None
) -> dict | None:
    """The written ``geo`` block composed again with the edges (and bboxes) restored.

    None for an output with no block.
    """
    if geo_meta is None:
        return None
    primary = primary_geometry_column(written_schema, geo=geo_meta)
    columns = geo_meta.get("columns") or {}
    if primary is None or not isinstance(columns.get(primary), dict):
        return geo_meta
    carried = with_geo_key(None, geo_meta)
    version = resolve_output_geoparquet_version(
        None, original_metadata=carried, preserve_input=True
    )
    return compose_geo_block(
        SchemaSource(written_schema, carried),
        GeoBlockOptions(
            geometry_column=primary,
            version=version,
            covering=None,
            crs=KEEP_CRS,
            column_edges={name: e for name, e in edges_by_col.items() if name in columns},
            stats=stats,
        ),
    )


def _composed_edges(block: dict | None, edges_by_col: dict[str, str]) -> dict[str, str]:
    """``edges_by_col``'s columns as ``block`` states their edges (planar where it states none)."""
    if block is None:
        return {}
    stated = block_edges(block)
    columns = block.get("columns") or {}
    return {
        name: edge if isinstance(edge := stated.get(name, PLANAR), str) else PLANAR
        for name in edges_by_col
        if name in columns
    }


def _geo_block_updates(
    written_schema,
    geo_meta: dict | None,
    edges_by_col: dict[str, str],
    file_bboxes: dict[str, tuple],
    force: bool = False,
    unbounded: Collection[str] = (),
) -> dict[str, str]:
    """``{"geo": <block>}`` composed with edges and geodesic bboxes, or ``{}``.

    ``force`` writes an unchanged block; ``unbounded`` columns lose their planar ``bbox``.
    """
    if geo_meta is None:
        return {}
    columns = geo_meta.get("columns") or {}
    stats: dict[str, dict] = {}
    for name, box in file_bboxes.items():
        if isinstance(columns.get(name), dict):
            stats[name] = {"bbox": _bbox_with_geodesic_xy(columns[name].get("bbox"), box)}
    for name in unbounded:
        if isinstance(columns.get(name), dict):
            stats[name] = {"bbox": None}
    composed = _restored_geo_block(written_schema, geo_meta, edges_by_col, stats=stats)
    if composed is None or (composed == geo_meta and not force):
        return {}
    return {"geo": geo_key_value(composed)}


def _ensure_v2_geo_metadata(
    output_path: str,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_rows: int | None = None,
    verbose: bool = False,
    primary_column: str | None = None,
    defer: bool = False,
    refresh_stats: bool = False,
    memory_limit: str | None = None,
) -> dict | None:
    """Patch in the 2.0 geo metadata DuckDB 1.5.4 omits for M/ZM, or fix its ``primary_column``.

    With ``defer``, returns the pending block instead of patching, for the caller's edges patch.
    """
    geo_meta = derive_v2_geo_metadata(
        output_path,
        primary_column=primary_column,
        refresh_stats=refresh_stats,
        memory_limit=memory_limit,
    )
    if geo_meta is None:
        return None
    if defer:
        if verbose:
            debug("Deferring the omitted geo metadata to the edges footer patch")
        return geo_meta

    patch_or_rewrite(
        output_path,
        {"geo": geo_key_value(geo_meta)},
        rewrite=functools.partial(
            rewrite_footer_kv,
            write=WriteOptions(
                compression=compression,
                compression_level=compression_level,
                row_group_rows=row_group_rows,
            ),
        ),
        verbose=verbose,
    )
    if verbose:
        debug(
            f"Wrote the geo metadata the writer omitted or mislabelled: {geo_meta['primary_column']!r} is primary"
        )
    return None


def _plain_copy_to(
    con,
    query: str,
    output_path: str,
    compression: str | None = None,
    verbose: bool = False,
    *,
    geoparquet_version: str,
    compression_level: int | None = None,
    row_group_rows: int | None = None,
    input_crs: dict | None = None,
    geometry_column: str | None = None,
    carry_geo_metadata: dict | None = None,
    extra_kv_metadata: dict[str, str] | None = None,
    memory_limit: str | None = None,
    defer_v2_geo_repair: bool = False,
    secondary_geo_columns: dict | None = None,
) -> dict | None:
    """Execute a plain DuckDB COPY TO, the fastest write path, without a metadata rewrite.

    Returns the pending ``geo`` block when ``defer_v2_geo_repair`` is set and one is needed.
    """
    # One owner validates the codec and resolves the level: an unknown codec is an error,
    # and an unset ZSTD level is gpio's 15, not DuckDB's 3.
    codec = resolve_codec(compression, compression_level, context="write")

    # Map version to DuckDB GEOPARQUET_VERSION parameter
    version_config = GEOPARQUET_VERSIONS[geoparquet_version]
    duckdb_version = version_config["duckdb_param"]
    if duckdb_version == "V2" and geometry_column is None:
        # DuckDB would describe a geometry inside a STRUCT or LIST as if it were a column.
        duckdb_version = "NONE"

    # DuckDB 1.5+: Apply CRS via ST_SetCRS so it's written natively into the
    # Parquet schema during COPY TO — no post-processing file rewrite needed.
    final_query = _wrap_query_with_crs(query, geometry_column, input_crs, geoparquet_version)
    final_query = wrap_query_with_secondary_crs(
        con, final_query, secondary_geo_columns, geometry_column, geoparquet_version
    )

    # Build options list
    options = ["FORMAT PARQUET", *codec.duckdb_copy_options()]
    if row_group_rows is not None:
        options.append(f"ROW_GROUP_SIZE {row_group_rows}")
    kv_pairs = dict(extra_kv_metadata or {})
    if carry_geo_metadata is not None:
        # Applied last, so the carried block wins over an explicit `geo` in `extra_kv_metadata`.
        kv_pairs["geo"] = geo_key_value(carry_geo_metadata)
    # A carried `geo` block turns the request into 'NONE', or DuckDB appends its own `geo` key.
    # `duckdb_version` keeps the request, which the V2 repair below is keyed on.
    options.extend(geoparquet_copy_options(duckdb_version, kv_pairs))

    copy_query = f"""
        COPY ({final_query})
        TO {sql_path(output_path)}
        ({", ".join(options)})
    """

    if verbose:
        debug(f"Executing plain COPY TO with {codec.name} compression...")

    with scoped_write_memory_limit(con, memory_limit, verbose):
        con.execute(copy_query)

    # DuckDB 1.5.4's V2 writer omits the geo KV metadata for geometries with an M dimension.
    # When it does write the block, it calls the first geometry column primary.
    pending_v2_geo = None
    if duckdb_version == "V2":
        pending_v2_geo = _ensure_v2_geo_metadata(
            output_path,
            compression=codec.name,
            compression_level=codec.level,
            row_group_rows=row_group_rows,
            verbose=verbose,
            primary_column=geometry_column,
            defer=defer_v2_geo_repair,
            refresh_stats=carry_geo_metadata is not None,
            memory_limit=scan_memory_limit(con, memory_limit),
        )

    return pending_v2_geo


def _probe_output_columns(con, query: str, verbose: bool, purpose: str) -> list[str] | None:
    """The output query's column names, or ``None`` when the probe fails.

    Callers must treat ``None`` as "unknown" rather than abort the write.
    """
    import duckdb

    try:
        return _get_query_columns(con, query)
    except (duckdb.Error, RuntimeError, ValueError, AttributeError) as e:
        reraise_interrupt(e)
        if verbose:
            debug(f"Could not read output schema to {purpose}: {e}")
        return None


def _merge_derived_geometry_info(caller: dict | None, derived: dict | None) -> dict | None:
    """The caller's own ``geometry_info``, extended with secondaries it did not name.

    The caller wins: the derivation only adds a column, or a key the caller left blank.
    """
    if not derived:
        return caller
    if not caller:
        return derived
    merged = copy.deepcopy(caller)
    secondary = list(merged.get("secondary") or ())
    metadata = dict(merged.get("metadata") or {})
    for name in derived.get("secondary") or ():
        if name == merged.get("primary"):
            continue
        if name not in secondary:
            secondary.append(name)
        entry = dict((derived.get("metadata") or {}).get(name) or {})
        entry.update(metadata.get(name) or {})
        metadata[name] = entry
    merged["secondary"] = secondary
    merged["metadata"] = metadata
    return merged


def _declared_secondary_geometry_info(
    con,
    query: str,
    geometry_info: dict | None,
    metadata: dict | None,
    geometry_column: str | None,
    output_columns: list[str] | None,
    verbose: bool,
) -> tuple[dict | None, list[str] | None]:
    """Keep surviving secondary declarations, including WKB invisible to DESCRIBE.

    Never restore measured stats the caller invalidated.
    """
    columns = (sanitized_carried_geo(metadata) or {}).get("columns") or {}
    declared = {
        name: {key: value for key, value in entry.items() if key in ("crs", "encoding")}
        for name, entry in columns.items()
        if name != geometry_column
    }
    if declared and output_columns is None:
        output_columns = _probe_output_columns(con, query, verbose, "restore secondary crs")
    declared = {name: entry for name, entry in declared.items() if name in (output_columns or ())}
    if not declared:
        return geometry_info, output_columns
    derived = {"primary": geometry_column, "secondary": list(declared), "metadata": declared}
    return _merge_derived_geometry_info(geometry_info, derived), output_columns


def _resolve_geometry_info(
    con,
    query: str,
    geometry_info: dict | None,
    geometry_column: str | None,
    input_file: str | None,
    output_columns: list[str] | None,
    verbose: bool,
) -> tuple[dict | None, list[str] | None]:
    """``(geometry_info, output columns)`` with every other geometry column of this write described.

    2.0 requires that. DESCRIBE, the fallback without ``input_file``, cannot see GEOGRAPHY edges.
    """
    if not geometry_column:
        return geometry_info, output_columns
    if output_columns is None:
        output_columns = _probe_output_columns(con, query, verbose, "derive secondary geometry")
    if output_columns is None:
        return geometry_info, output_columns
    native_types = (
        None if input_file else native_geometry_types_from_query(con, query, verbose=verbose)
    )
    derived = derive_secondary_geometry_info(
        input_file,
        geometry_column,
        output_columns=output_columns,
        verbose=verbose,
        native_types=native_types,
    )
    return _merge_derived_geometry_info(geometry_info, derived), output_columns


def _prune_metadata_to_output_columns(
    con,
    query: str,
    original_metadata: dict | None,
    geometry_column: str | None,
    verbose: bool,
) -> tuple[dict | None, list[str] | None]:
    """Return metadata pruned to the columns the output query emits, and those column names.

    ``None`` names mean the probe failed, not that there are no columns; nothing is pruned then.
    """
    if not original_metadata:
        return original_metadata, None

    output_columns = _probe_output_columns(con, query, verbose, "prune geo metadata")
    if output_columns is None:
        return original_metadata, None

    pruned = prune_geo_metadata_to_columns(original_metadata, output_columns)
    had_geo = "geo" in original_metadata or b"geo" in original_metadata
    if had_geo and geometry_column is None:
        warn(
            "Output has no geometry column - writing plain Parquet without geo metadata "
            f"(columns: {', '.join(output_columns)})"
        )
    return pruned, output_columns


def extract_preserved_kv_metadata(metadata: dict | None) -> dict[str, str]:
    """Return an input's non-geo file-level KV metadata as ``{str: str}``.

    Skips keys and values that are not UTF-8: DuckDB's ``KV_METADATA`` takes SQL string literals.
    """
    if not metadata:
        return {}

    preserved: dict[str, str] = {}
    for key, value in metadata.items():
        # Decode the key inside the try as well: Parquet KV keys are arbitrary bytes, and a
        # non-UTF-8 key must skip rather than raise.
        try:
            key_str = key.decode("utf-8") if isinstance(key, bytes) else key
            if key_str in _CARRIED_SCHEMA_METADATA_KEYS:
                continue
            val_str = value.decode("utf-8") if isinstance(value, bytes) else value
        except UnicodeDecodeError:
            debug(f"Skipping non-UTF-8 KV metadata entry {key!r} (cannot be preserved as text)")
            continue
        preserved[key_str] = val_str
    return preserved


def read_preserved_kv_metadata(parquet_file: str, verbose: bool = False) -> dict[str, str]:
    """Read a Parquet input's preservable non-geo KV metadata.

    Returns an empty dict when the file cannot be inspected, so the conversion still succeeds.
    """
    try:
        # Guard both the read and the decode: losing sidecar keys must never fail an otherwise
        # valid write.
        preserved = extract_preserved_kv_metadata(get_kv_metadata(parquet_file))
    except Exception as e:  # noqa: BLE001 - any read failure degrades to "nothing to preserve"
        reraise_interrupt(e)
        warn(f"Could not read input KV metadata from {parquet_file}: {e}")
        return {}

    if verbose and preserved:
        debug(f"Preserving input KV metadata keys: {sorted(preserved)}")
    return preserved


def _carried_with_updates(
    metadata: Mapping[bytes, bytes] | None, updates: Mapping[str, str | None]
) -> dict[bytes, bytes]:
    """The input's footer keys with ``updates`` applied: set, or removed by ``None``."""
    carried = dict(metadata or {})
    for key, value in updates.items():
        if value is None:
            carried.pop(key.encode("utf-8"), None)
        else:
            carried[key.encode("utf-8")] = value.encode("utf-8")
    return carried


def open_parquet_writer(
    destination: str,
    schema: pa.Schema,
    codec_kwargs: Mapping[str, Any],
    *,
    geometry_columns: Collection[str] = (),
    **options: Any,
) -> pq.ParquetWriter:
    """The one pyarrow writer for a caller that lays out its own row groups.

    The caller stages *destination* (``file_utils.atomic_write``).
    """
    kwargs = without_geometry_dictionary(dict(codec_kwargs), schema, geometry_columns)
    return pq.ParquetWriter(destination, schema, **kwargs, **options)


@uses_aws_profile
def rewrite_file_through_funnel(
    source: str,
    destination: str,
    query: str,
    *,
    verbose: bool = False,
    profile: str | None = None,
    geoparquet_version: str | None = None,
    original_metadata: dict | None = None,
    row_group_rows: int | None = None,
) -> None:
    """Run *query* over *source* through the query funnel into *destination*, staged.

    *source* must be the file whose rows *query* reads.
    """
    import duckdb  # deferred: the embeddable import surface defers duckdb

    with atomic_write(destination, mode_from=source) as staged:
        con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(source))
        try:
            write_parquet_with_metadata(
                con=con,
                query=query,
                output_file=staged,
                original_metadata=original_metadata,
                compression=None,
                compression_level=None,
                row_group_rows=row_group_rows,
                verbose=verbose,
                profile=profile,
                geoparquet_version=geoparquet_version,
                input_file=source,
            )
        except duckdb.IOException as e:
            if is_remote_url(source):
                hints = get_remote_error_hint(e, source)
                raise RemoteAccessError(source, f"{hints}\n\nOriginal error: {str(e)}") from e
            raise
        finally:
            con.close()


def _footer_keys(pf: pq.ParquetFile) -> dict[bytes, bytes]:
    """*pf*'s footer keys, in the order its Arrow schema lists them.

    A key appended after the writer opened is in the footer only, and goes last.
    """
    keys = dict(pf.schema_arrow.metadata or {})
    keys.update(pf.metadata.metadata or {})
    return keys


def rewrite_footer_kv(
    source: str,
    destination: str,
    updates: Mapping[str, str | None],
    *,
    write: WriteOptions | None = None,
    verbose: bool = False,
) -> None:
    """Re-encode *source* to *destination* with ``updates`` to its footer keys (``None`` removes).

    Staged, so *destination* may be *source*. ``write``'s version and memory limit do not apply.
    """
    _rewrite_parquet(source, destination, updates, write=write, verbose=verbose)


@uses_aws_profile
def _rewrite_parquet(
    source: str,
    destination: str,
    updates: Mapping[str, str | None],
    *,
    write: WriteOptions | None = None,
    verbose: bool = False,
    _layout: list[int] | None = None,
) -> None:
    """One streaming re-encode for footer fallback and data-layout repair.

    Reach the footer fallback only through patch_or_rewrite.
    """
    # geoarrow registration makes pyarrow round-trip the native GEOMETRY/
    # GEOGRAPHY logical types (and their CRS) instead of demoting to binary.
    import geoarrow.pyarrow  # noqa: F401

    write = write or WriteOptions()
    write_kwargs = resolve_codec(
        write.compression, write.compression_level, context="write"
    ).pyarrow_kwargs()
    with atomic_write(destination) as staged:
        # Every handle on *source* closes before the swap: Windows refuses
        # to replace a file that is still open.
        with contextlib.ExitStack() as stack:
            handle = stack.enter_context(open_url(source)) if is_remote_url(source) else source
            # pre_buffer off: pyarrow's cache keeps every column chunk `iter_batches` has read until
            # the file closes, which grows to roughly the whole compressed file.
            pf = stack.enter_context(pq.ParquetFile(handle, pre_buffer=False))
            metadata = output_schema_metadata(
                _carried_with_updates(_footer_keys(pf), updates), None
            )
            schema = pf.schema_arrow.with_metadata(metadata)
            if verbose:
                debug(f"Rewriting with footer keys: {[key.decode() for key in metadata]}")
            with open_parquet_writer(staged, schema, write_kwargs) as writer:
                # Read at the row count when there is one, so each batch is one group; sized_stream
                # sizes a byte target on the leading batches.
                count = resolve_row_group_rows(write.row_group_rows, write.row_group_size_mb)
                batches = pf.iter_batches(batch_size=count) if count else pf.iter_batches()
                chunks, rows = sized_stream(
                    batches, write.row_group_rows, write.row_group_size_mb, pf.schema_arrow
                )
                for group in regroup(chunks, _layout or rows):
                    writer.write_table(
                        pa.Table.from_batches([group]), row_group_size=group.num_rows
                    )


def _carries_more_than_duckdb_generates(geo_dict: dict) -> bool:
    """Whether any column in ``geo_dict`` holds a key DuckDB would not write itself."""
    return any(
        isinstance(col_meta, dict) and not set(col_meta) <= GENERATED_COLUMN_FIELDS
        for col_meta in (geo_dict.get("columns") or {}).values()
    )


def _fast_path_options(
    geometry_column: str,
    effective_version: str,
    output_columns: list[str] | None,
    input_crs,
    verbose: bool,
    geometry_info: dict | None = None,
) -> GeoBlockOptions:
    """The options the 2.0 fast path composes its carried block with.

    Output columns known to hold no conventional ``bbox`` avoid a schema probe.
    """
    detect = may_hold_a_self_evident_bbox(output_columns)
    return GeoBlockOptions(
        geometry_column=geometry_column,
        version=effective_version,
        covering=DETECT_BBOX_COLUMN if detect else None,
        crs=input_crs,
        geometry_info=geometry_info,
        verbose=verbose,
    )


def _fast_path_geo_decision(
    original_metadata: dict | None,
    geometry_column: str | None,
    effective_version: str,
    con,
    query: str,
    verbose: bool = False,
    input_crs=None,
    input_file: str | None = None,
    output_columns: list[str] | None = None,
) -> tuple[dict | None, bool]:
    """``(block to write instead of DuckDB's, whether to take the rewrite instead)``.

    DuckDB's own block drops ``covering``, ``epoch`` and ``orientation``, and an unknown CRS.
    """
    if effective_version != "2.0" or not geometry_column:
        return None, False
    detect = may_hold_a_self_evident_bbox(output_columns)
    # With no block to carry, DuckDB's own declares no covering and omits `crs`, which reads as
    # OGC:CRS84. So a bbox column or an unknown CRS takes the rewrite.
    no_block = (
        None,
        is_unknown_type_crs(input_crs)
        or (
            detect
            and composes_a_covering(
                QuerySource(con, query),
                GeoBlockOptions(geometry_column, version=effective_version, verbose=verbose),
            )
        ),
    )
    if not original_metadata:
        return no_block

    # `original_metadata` is the FIRST file's only, so its stats under-cover a merged output and
    # make readers skip data. Only the rewrite path can recompute them.
    if input_file and is_partition_path(input_file):
        if verbose:
            debug(
                "Not carrying the input's geo block: a multi-file input's merged "
                "stats cannot come from the first file's footer"
            )
        return no_block

    # This block is written to the output verbatim, so it must pass the shared shape check.
    geo_dict = sanitized_carried_geo(original_metadata)
    if not geo_dict:
        return no_block
    if not isinstance((geo_dict.get("columns") or {}).get(geometry_column), dict):
        return no_block
    # Compose before the gate below: it strips a default or null `crs` and declares a
    # conventional `bbox` column, which decide whether the block is worth carrying.
    carried = compose_geo_block(
        QuerySource(con, query, original_metadata),
        _fast_path_options(geometry_column, effective_version, output_columns, input_crs, verbose),
    )
    if not _carries_more_than_duckdb_generates(carried):
        return None, False
    # A verbatim block must retain every generated fact. Invalidated stats
    # require the rewrite path to measure them again.
    if any(field not in carried["columns"][geometry_column] for field in GENERATED_COLUMN_FIELDS):
        if verbose:
            debug(
                "Taking the metadata rewrite: the carried geo block says more than "
                "DuckDB's would but has had its derived stats invalidated, so the "
                "fast path cannot write it verbatim"
            )
        return None, True
    return carried, False


def _secondary_geo_columns(carried_geo_block: dict | None, geometry_info: dict | None):
    """The ``geo.columns`` entries the write's secondary CRS comes from."""
    return (carried_geo_block or {}).get("columns") or (geometry_info or {}).get("metadata")


def _types_duckdb_describes(
    con, query: str, rewrite_needed: bool, carried_geo_block: dict | None
) -> dict[str, str] | None:
    """The query's column types when DuckDB's own ``geo`` block is what the write keeps."""
    if rewrite_needed or carried_geo_block is not None:
        return None
    return dict(describe_query(con, query))


def _secondaries_need_describing(
    query_types: dict[str, str] | None,
    geometry_column: str | None,
    geometry_info: dict | None,
    input_file: str | None,
) -> bool:
    """Whether the write must state secondaries itself: only DuckDB's own block needs no help.

    Even that lacks a CRS that is just an id or ``srid:0``; the input's footer has it.
    """
    if query_types is None:
        return True
    if not input_file:
        return False
    declared = (geometry_info or {}).get("metadata") or {}
    return any(
        name != geometry_column
        and "crs" not in (declared.get(name) or {})
        and duckdb_type_is_geometry(type_, allow_crs=False)
        for name, type_ in query_types.items()
    )


def _unknown_secondary_needs_rewrite(
    carried_geo_block: dict | None,
    secondary_geo_columns: dict | None,
    geometry_column: str | None,
    effective_version: str,
) -> bool:
    """Whether an unknown secondary CRS sends a 2.0 fast-path write to the rewrite.

    DuckDB's own 2.0 block omits the ``crs`` of a ``srid:0`` column, which reads as OGC:CRS84.
    """
    return (
        carried_geo_block is None
        and effective_version == "2.0"
        and has_unknown_secondary(secondary_geo_columns, geometry_column)
    )


def _write_strategy_output(strategy, kwargs: dict) -> dict | None:
    """Run the query once; finalize measured facts from the completed output."""
    primary = kwargs["geometry_column"]
    version = kwargs["geoparquet_version"]
    defer_stats = (
        primary is not None
        and version not in ("parquet-geo-only", "1.1-geoarrow")
        and strategy.name in ("duckdb-kv", "streaming")
    )
    if defer_stats:
        kwargs["defer_stats"] = True
    strategy.write_from_query(**kwargs)
    if version == "parquet-geo-only":
        return None
    if not defer_stats:
        written = sanitized_carried_geo(pq.read_schema(kwargs["output_path"]).metadata)
        if len(written.get("columns") or {}) < 2:
            return None
    return written_geo_block(
        kwargs["output_path"],
        kwargs["original_metadata"],
        GeoBlockOptions(
            geometry_column=primary,
            version=version,
            custom_metadata=kwargs["custom_metadata"],
            crs=kwargs["input_crs"],
            geometry_info=kwargs["geometry_info"],
        ),
        memory_limit=scan_memory_limit(kwargs["con"], kwargs["memory_limit"]),
    )


def write_parquet_with_metadata(
    con,
    query,
    output_file,
    original_metadata=None,
    compression=None,
    compression_level=None,
    row_group_size_mb=None,
    row_group_rows=None,
    custom_metadata=None,
    verbose=False,
    show_sql=False,
    profile=None,
    geoparquet_version=None,
    input_crs=None,
    write_strategy: str | None = "duckdb-kv",
    memory_limit: str | None = None,
    geometry_info: dict | None = None,
    extra_kv_metadata: dict[str, str] | None = None,
    input_file: str | None = None,
    invalidate_derived_stats: bool = False,
    invalidate_derived_stats_columns: Collection[str] | None = None,
    drop_nonplanar_edges_columns: Collection[str] | None = None,
    rebuild_geo_metadata: bool = False,
):
    """Write a DuckDB query to a local or remote GeoParquet file.

    ``input_file`` must be the file whose *rows* are read, or lossless to it: it decides the CRS.
    """

    if input_file and is_same_file_path(input_file, output_file):
        raise GeoParquetError(
            "The write facade refuses in-place output; stage via file_utils.atomic_write."
        )
    configure_verbose(verbose)

    # A conversion rebuilds the input's measured facts. Transforming an
    # existing dataset can still use its carried block as a schema witness.
    input_metadata = original_metadata
    if rebuild_geo_metadata:
        original_metadata = declared_write_metadata(original_metadata)

    # Resolve before the invalidation below, which has to name the one column the write
    # strategies recompute derived stats for.
    if geometry_info and geometry_info.get("primary"):
        geometry_column = geometry_info["primary"]
    else:
        geometry_column = _detect_geometry_from_query(con, query, original_metadata, verbose)

    # Only duckdb-kv recomputes a SECONDARY column's stats, so naming the recomputed column
    # leaves the others the "not known" `geometry_types` that DuckDB needs to open the file.
    if invalidate_derived_stats:
        original_metadata = strip_derived_stats(
            original_metadata,
            columns=invalidate_derived_stats_columns,
            recomputed_columns={geometry_column} if geometry_column else set(),
        )

    # A write that invalidates a column's edges (reprojecting to a projected CRS) must neither
    # carry nor re-attach them. Untransformed columns keep theirs.
    if drop_nonplanar_edges_columns:
        original_metadata = strip_nonplanar_edges(
            original_metadata, columns=drop_nonplanar_edges_columns
        )

    # A column projection can drop a `covering`'s bbox column or a geometry column. Carrying
    # those references would name schema roots the output does not have.
    original_metadata, output_columns = _prune_metadata_to_output_columns(
        con, query, original_metadata, geometry_column, verbose
    )
    geometry_info, output_columns = _declared_secondary_geometry_info(
        con,
        query,
        geometry_info,
        input_metadata,
        geometry_column,
        output_columns,
        verbose,
    )

    # Resolve the version and the CRS from the same `input_file` witness, or the `geo` block and
    # the Parquet logical type can disagree. Measure an MB target once, for every path.
    row_group_rows = resolve_row_group_rows_for_write(
        con, query, row_group_rows, row_group_size_mb, memory_limit, verbose
    )
    geoparquet_version = resolve_output_geoparquet_version(
        geoparquet_version,
        input_file=input_file,
        original_metadata=original_metadata,
        verbose=verbose,
    )
    input_crs = resolve_input_crs(
        input_crs,
        input_file=input_file,
        original_metadata=original_metadata,
        geometry_column=geometry_column,
        verbose=verbose,
    )

    # Whether the rows reaching the writer carry a GeoArrow coordinate struct, and in which
    # encoding. The strategies below decode only what is not it.
    geoarrow_encoding = query_geoarrow_encoding(
        con, query, geometry_column, metadata=input_metadata, geometry_info=geometry_info
    )
    if geoarrow_encoding:
        geoparquet_version = geoarrow_output_version(
            geoparquet_version, geoarrow_encoding, geometry_column
        )
        geometry_info = with_declared_primary_encoding(
            geometry_info, geometry_column, geoarrow_encoding
        )

    effective_version = geoparquet_version

    # Check if we need to add/rewrite geo metadata
    rewrite_needed = needs_metadata_rewrite(effective_version, original_metadata)

    # Only the rewrite writes a covering from custom_metadata, even for 2.0 to 2.0.
    if custom_metadata and "covering" in custom_metadata:
        # Forced only when the composed block keeps a covering: every gate drops an index
        # entry with no bbox member beside it.
        if (
            not geometry_column
            or custom_metadata == _NO_BBOX_COVERING
            or composes_a_covering(
                QuerySource(con, query, original_metadata),
                GeoBlockOptions(
                    geometry_column,
                    version=effective_version,
                    custom_metadata=custom_metadata,
                    verbose=verbose,
                ),
            )
        ):
            rewrite_needed = True
            if verbose:
                debug("Forcing metadata rewrite for covering metadata")
        elif verbose:
            debug("Not forcing a rewrite: the covering has no bbox member to stand beside")

    # The fast path replaces DuckDB's whole `geo` key, so a block it cannot write verbatim
    # needs the rewrite. Ask only while the fast path is still possible: it costs schema probes.
    carried_geo_block = None
    if not rewrite_needed:
        carried_geo_block, rewrite_needed = _fast_path_geo_decision(
            original_metadata,
            geometry_column,
            effective_version,
            con=con,
            query=query,
            verbose=verbose,
            input_crs=input_crs,
            input_file=input_file,
            output_columns=output_columns,
        )

    # Ask only where the answer is used: this may read a remote input's footer again. DuckDB's
    # own V2 block describes every geometry column, but only by the CRS that DuckDB could read.
    query_types = _types_duckdb_describes(con, query, rewrite_needed, carried_geo_block)
    if _secondaries_need_describing(query_types, geometry_column, geometry_info, input_file):
        geometry_info, output_columns = _resolve_geometry_info(
            con, query, geometry_info, geometry_column, input_file, output_columns, verbose
        )
    query = _query_with_native_geometry(
        con,
        query,
        resolve_geometry_columns(geometry_column, geometry_info),
        native_output=effective_version in NATIVE_GEOMETRY_VERSIONS,
        types=query_types,
    )
    if carried_geo_block is not None:
        # The carried block REPLACES DuckDB's, and 2.0 needs an entry per geometry column, so add
        # the secondaries. After the gate, so their `crs` alone cannot make a block worth carrying.
        carried_geo_block = compose_geo_block(
            QuerySource(con, query, original_metadata),
            _fast_path_options(
                geometry_column,
                effective_version,
                output_columns,
                input_crs,
                verbose,
                geometry_info=geometry_info,
            ),
        )
    secondary_geo_columns = _secondary_geo_columns(carried_geo_block, geometry_info)
    rewrite_needed = rewrite_needed or _unknown_secondary_needs_rewrite(
        carried_geo_block, secondary_geo_columns, geometry_column, effective_version
    )

    # Preserve non-geo KV metadata from the input. Never mutate the caller's extra_kv_metadata:
    # partition loops reuse one dict, so keys would leak into later files.
    preserved_keys = extract_preserved_kv_metadata(original_metadata)
    if preserved_keys:
        # Caller-supplied entries win over preserved keys of the same name.
        extra_kv_metadata = {**preserved_keys, **(extra_kv_metadata or {})}

    # Sidecar keys need no rewrite: DuckDB accepts KV_METADATA in the same COPY as
    # GEOPARQUET_VERSION. Only the rewrite path merges `custom_metadata`.
    if extra_kv_metadata and verbose:
        debug(f"Carrying extra KV metadata: {list(extra_kv_metadata.keys())}")

    # Ask which non-planar edges to restore before the write, so the fast path can fold the V2
    # M/ZM geo repair into the same footer patch.
    edges_to_restore = _edges_to_restore(
        input_file, original_metadata, invalidated_columns=drop_nonplanar_edges_columns
    )

    if show_sql:
        info("\n-- Query:")
        progress(query)

    # Do not mutate AWS_PROFILE here: this block writes a local temp file, and upload() takes
    # profile= directly.
    with _staged_output(output_file, verbose=verbose) as (
        actual_output,
        is_remote,
    ):
        if not rewrite_needed:
            # Fast path: plain DuckDB COPY TO without geo metadata manipulation
            debug(f"Writing GeoParquet version: {effective_version}")
            debug(f"No metadata rewrite needed for {effective_version} - using plain COPY TO")

            # Only a bare DuckDB COPY writes this file, so a request below 2,048 rows is rounded
            # up to 2,048. Tell the user here, where that is certain.
            note_duckdb_copy_rounding(row_group_rows)
            pending_v2_geo = _plain_copy_to(
                con=con,
                query=query,
                output_path=actual_output,
                compression=compression,
                compression_level=compression_level,
                row_group_rows=row_group_rows,
                verbose=verbose,
                geoparquet_version=effective_version,
                input_crs=input_crs,
                geometry_column=geometry_column,
                carry_geo_metadata=carried_geo_block,
                extra_kv_metadata=extra_kv_metadata,
                memory_limit=memory_limit,
                # An edges patch is coming: one patch_or_rewrite call carries both.
                defer_v2_geo_repair=bool(edges_to_restore),
                secondary_geo_columns=secondary_geo_columns,
            )
        else:
            pending_v2_geo = None
            # Metadata rewrite needed - use strategy pattern

            # 1.1-geoarrow from WKB needs arrow-streaming, because DuckDB COPY TO cannot emit nested
            # GeoArrow types. Native inputs pass through duckdb-kv unchanged.
            if geoparquet_version == "1.1-geoarrow":
                primary = (geometry_info or {}).get("primary")
                input_encoding = (
                    (geometry_info or {}).get("metadata", {}).get(primary, {}).get("encoding")
                )
                # `geometry_info` is convert's witness; on every other path it is the encoding
                # found in the query itself.
                already_native = (
                    bool(input_encoding and input_encoding.lower() not in ("wkb", "wkt"))
                    if input_encoding
                    else bool(geoarrow_encoding)
                )
                if not already_native and write_strategy != "streaming":
                    debug("Routing 1.1-geoarrow WKB input through arrow-streaming")
                    write_strategy = "streaming"

            # "auto" (WriteOptions' default) is this funnel's duckdb-kv.
            strategy_enum = WriteStrategy(
                "duckdb-kv" if write_strategy in (None, "auto") else write_strategy
            )
            strategy = WriteStrategyFactory.get_strategy(strategy_enum)
            if not is_remote:
                # The caller's path: the staged one is absolute and hides a "..".
                strategy.validate_output_path(output_file)

            debug(f"Writing GeoParquet version: {effective_version}")
            debug(f"Using write strategy: {strategy.name}")

            # Measure the primary's facts from the output rows, even when the caller only sorts or
            # adds a column: the input block may already be stale.
            if geometry_column:
                original_metadata = strip_derived_stats(
                    original_metadata,
                    columns={geometry_column},
                    recomputed_columns={geometry_column},
                )

            write_kwargs = {
                "con": con,
                "query": query,
                "output_path": actual_output,
                # None means no geometry in the output: every strategy then writes plain Parquet.
                "geometry_column": geometry_column,
                "original_metadata": original_metadata,
                "geoparquet_version": effective_version,
                "compression": compression,
                "compression_level": compression_level,
                "row_group_size_mb": row_group_size_mb,
                "row_group_rows": row_group_rows,
                "input_crs": input_crs,
                "verbose": verbose,
                "custom_metadata": custom_metadata,
                "geometry_info": geometry_info,
                "extra_kv_metadata": extra_kv_metadata,
                # Every strategy bounds its DuckDB work by it.
                "memory_limit": memory_limit,
            }
            # Only duckdb-kv lets DuckDB's COPY decide the final row-group size, so only it
            # rounds a request below 2,048 rows up to 2,048.
            if strategy_enum == WriteStrategy.DUCKDB_KV:
                note_duckdb_copy_rounding(row_group_rows)

            pending_v2_geo = _write_strategy_output(strategy, write_kwargs)

        # DuckDB regenerates geo metadata without `edges`, silently demoting geography to
        # planar, so restore them. On the local temp file, before any upload.
        ensure_located_row_groups(
            actual_output,
            geometry_column,
            compression,
            compression_level,
            row_group_rows=row_group_rows,
            row_group_size_mb=row_group_size_mb,
        )
        # Layout precedes the final GEOGRAPHY retype and statistics patch.
        apply_nonplanar_edges(
            edges_to_restore,
            actual_output,
            compression=compression,
            compression_level=compression_level,
            row_group_rows=row_group_rows,
            verbose=verbose,
            pending_geo=pending_v2_geo,
        )

        # Auto-fix vecorel schema compliance when collection metadata is present
        if not is_remote:
            _auto_fix_vecorel_if_needed(
                actual_output, extra_kv_metadata, original_metadata, compression_level
            )

        if is_remote:
            upload_if_remote(
                actual_output,
                output_file,
                profile=profile,
                is_directory=False,
                verbose=verbose,
            )


def declared_nonplanar_edges(
    input_file: str | None, original_metadata: dict | None
) -> dict[str, str]:
    """Map geometry column -> non-planar edges an input declares, from either carrier.

    Uses the file when there is one, else the KV metadata dict; never falls through between them.
    """
    if input_file:
        return collect_nonplanar_edges(input_file)
    return _collect_nonplanar_edges_from_metadata(original_metadata)


def _edges_to_restore(
    input_file: str | None,
    original_metadata: dict | None,
    invalidated_columns: Collection[str] | None = None,
) -> dict[str, str]:
    """The non-planar edges the writer will drop and the write must restore.

    Leaves out ``invalidated_columns``, which must not come back.
    """
    edges_by_col = declared_nonplanar_edges(input_file, original_metadata)
    if invalidated_columns:
        # Exact, as ``edges.strip_edges`` matches the same ``geo`` keys: ``geom`` and
        # ``GEOM`` are two columns, and reprojecting one says nothing of the other.
        edges_by_col = {k: v for k, v in edges_by_col.items() if k not in invalidated_columns}
    return edges_by_col


def table_nonplanar_edges(table, geometry_column: str | None, edges: str | None) -> dict[str, str]:
    """Map geometry column -> non-planar edges an in-memory table declares.

    The table is the only witness the Arrow funnel has, since it never sees the input file.
    """
    edges_by_col = detect_edges(
        nonplanar_edges_from_schema(table.schema),
        block_edges(sanitized_carried_geo(table.schema.metadata)),
        edges,
        geometry_column,
    )
    return {name: e for name, e in edges_by_col.items() if name in table.column_names}


def _auto_fix_vecorel_if_needed(
    output_path: str,
    extra_kv_metadata: dict | None,
    original_metadata: dict | None,
    compression_level: int | None = None,
) -> None:
    """Fix vecorel schema compliance if the output has collection metadata.

    Must keep the funnel's ``compression_level``, or the fix silently undoes it.
    """
    has_collection = False
    if extra_kv_metadata and "collection" in extra_kv_metadata:
        has_collection = True
    elif original_metadata:
        if "collection" in original_metadata or b"collection" in original_metadata:
            has_collection = True

    if has_collection:
        import pyarrow.parquet as pq

        from geoparquet_io.core.constants import VECOREL_NON_NULLABLE, _fix_vecorel_schema

        pf = pq.ParquetFile(output_path)
        columns = set(pf.schema_arrow.names)
        # Close before _fix_vecorel_schema rewrites the file in place; an open
        # handle here would make its os.replace() fail on Windows.
        pf.close()
        non_nullable = [c for c in VECOREL_NON_NULLABLE if c in columns]
        if non_nullable:
            _fix_vecorel_schema(output_path, non_nullable, compression_level=compression_level)


def ensure_located_row_groups(
    output: str,
    geometry_column: str | None,
    compression: str | None,
    compression_level: int | None,
    row_group_rows: int | None = None,
    row_group_size_mb: float | None = None,
) -> None:
    """Rewrite a finished file if a row group holds only unlocated geometry while others have some.

    Pass the caller's row-group facts: they size the read batches, which bounds the memory.
    """
    if geometry_column is None:
        return
    with pq.ParquetFile(output) as pf:
        if geometry_column not in pf.schema_arrow.names or pf.num_row_groups < 2:
            return
        layout = located_row_group_layout(pf, geometry_column)
    if layout:
        _rewrite_parquet(
            output,
            output,
            {},
            write=WriteOptions(
                compression=compression,
                compression_level=compression_level,
                row_group_rows=row_group_rows,
                row_group_size_mb=row_group_size_mb,
            ),
            _layout=layout,
        )


@contextlib.contextmanager
def _staged_output(output_file: str, *, verbose: bool) -> Iterator[tuple[str, bool]]:
    """``(path to write, is_remote)``, published only when the whole block succeeds.

    A write is not finished at the COPY: the ``geo`` block, layout and edges are patched after it.
    """
    with remote_write_context(output_file, is_directory=False, verbose=verbose) as (
        local,
        is_remote,
    ):
        with contextlib.nullcontext(local) if is_remote else atomic_write(local) as staged:
            yield staged, is_remote


def _write_table_with_strategy(strategy, **kwargs) -> None:
    """Give every table strategy the same declared block and surviving KV keys.

    Derived primary stats are invalidated before composition.
    """
    edges_by_col = kwargs.pop("edges_by_col", {})
    table = kwargs["table"]
    original = declared_write_metadata(table.schema.metadata)
    kwargs["original_metadata"] = original
    kwargs["extra_kv_metadata"] = extract_preserved_kv_metadata(
        output_schema_metadata(original, None, kwargs.get("extra_kv_metadata"))
    )
    destination = kwargs["output_path"]
    profile = kwargs.pop("profile", None)
    with _staged_output(destination, verbose=kwargs["verbose"]) as (local, is_remote):
        if not is_remote:
            strategy.validate_output_path(destination)
        kwargs["output_path"] = local
        strategy.write_from_table(**kwargs)
        ensure_located_row_groups(
            kwargs["output_path"],
            kwargs["geometry_column"],
            kwargs["compression"],
            kwargs["compression_level"],
            row_group_rows=kwargs["row_group_rows"],
            row_group_size_mb=kwargs["row_group_size_mb"],
        )
        # Layout precedes the final GEOGRAPHY retype and statistics patch.
        apply_nonplanar_edges(
            edges_by_col,
            kwargs["output_path"],
            compression=kwargs["compression"],
            compression_level=kwargs["compression_level"],
            row_group_rows=kwargs["row_group_rows"],
            verbose=kwargs["verbose"],
        )

        upload_if_remote(local, destination, profile=profile, verbose=kwargs["verbose"])


def write_geoparquet_table(
    table,
    output_file: str,
    geometry_column: str | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    geoparquet_version: str | None = None,
    verbose: bool = False,
    profile: str | None = None,
    edges: str | None = None,
    geo_bbox: list[float] | None = None,
    memory_limit: str | None = None,
    write_strategy: str | None = None,
    # A caller whose source CRS is unknown passes the PARQUET_UNKNOWN_CRS marker, a string.
    input_crs: dict | str | None = None,
    custom_metadata: dict | None = None,
) -> None:
    """Write a PyArrow Table to a local or remote GeoParquet file.

    ``memory_limit`` needs a DuckDB ``write_strategy``; ``geo_bbox`` may wrap (xmin > xmax).
    """
    # The column name and CRS go into the output file, so the carried block must pass the
    # shared shape check rather than be indexed raw.
    geo_meta = sanitized_carried_geo(table.schema.metadata)

    # The facade's version decision: the table's carried key, else 2.0 for a GeoArrow column
    # with no key.
    geoparquet_version = resolve_output_geoparquet_version(
        geoparquet_version, table=table, verbose=verbose
    )

    # The facade's row-group decision, so Arrow-side and DuckDB-side writes land on the same
    # number.
    row_group_rows = resolve_row_group_rows(row_group_rows, row_group_size_mb)

    if geometry_column is None:
        geometry_column = primary_geometry_column(table, geo=geo_meta)

    # A version that carries WKB bytes cannot hold a GeoArrow struct, and gpio never re-encodes
    # one. Auto mode chose 1.1-geoarrow above, so anything else is an explicit request.
    geoparquet_version = geoarrow_output_version(
        geoparquet_version,
        geoarrow_encoding_of(table.schema, geometry_column, geo_meta),
        geometry_column,
    )

    # Check if geometry column exists
    has_geometry = geometry_column in table.column_names

    # Extract original metadata for preservation
    original_metadata = table.schema.metadata

    if input_crs is None:
        input_crs = (
            PARQUET_UNKNOWN_CRS
            if table_crs_is_unknown(table, geometry_column)
            else crs_of(table, geometry_column=geometry_column)
        )

    # Validated and resolved once, by the owner; every write below takes it.
    codec = resolve_codec(compression, compression_level, context="write", verbose=verbose)

    # Normalize large_string/large_binary back to string/binary for Parquet compatibility
    table = _normalize_arrow_large_types(table)

    # Read before the metadata pass rebuilds the column: a 1.x write strips the
    # GeoArrow edge type, and a 2.0 one regenerates a block without `edges`.
    edges_by_col = table_nonplanar_edges(table, geometry_column, edges) if has_geometry else {}
    if has_geometry and requests_planar(edges):
        # An explicit planar choice also clears a native GEOGRAPHY type, which
        # a 2.0 write would otherwise keep as spherical.
        table = with_planar_edge_types(table, [geometry_column])

    # "auto" (WriteOptions' default) is this funnel's Arrow writer.
    if write_strategy not in (None, "auto"):
        strategy = WriteStrategyFactory.get_strategy(WriteStrategy(write_strategy))
        _write_table_with_strategy(
            strategy,
            profile=profile,
            table=with_planar_edge_types(table),
            edges_by_col=edges_by_col,
            output_path=output_file,
            geometry_column=geometry_column if has_geometry else None,
            geoparquet_version=geoparquet_version,
            compression=codec.name,
            compression_level=codec.level,
            row_group_size_mb=row_group_size_mb,
            row_group_rows=row_group_rows,
            verbose=verbose,
            input_crs=input_crs,
            custom_metadata=custom_metadata,
            memory_limit=memory_limit,
        )
        return

    # Do not mutate AWS_PROFILE here: this block writes a local temp file, and upload() takes
    # profile= directly.
    with _staged_output(output_file, verbose=verbose) as (
        actual_output,
        is_remote,
    ):
        # An explicit parquet-geo-only request must strip a carried geo key whether or not the
        # geometry column survived a projection.
        if has_geometry or geoparquet_version == "parquet-geo-only":
            table = _apply_geoparquet_metadata(
                table,
                geometry_column=geometry_column,
                geoparquet_version=geoparquet_version,
                original_metadata=original_metadata,
                input_crs=input_crs,
                custom_metadata=custom_metadata,
                verbose=verbose,
                edges=edges,
                geo_bbox=geo_bbox,
            )

        # Write to disk with proper settings
        write_arrow_table(
            table,
            actual_output,
            compression=codec.name,
            compression_level=codec.level,
            row_group_rows=row_group_rows,
            row_group_size_mb=row_group_size_mb,
            geoparquet_version=geoparquet_version,
            geometry_column=geometry_column,
            verbose=verbose,
        )

        # Restore the block's `edges` and, at 2.0, the GEOGRAPHY logical type together, so
        # the two never disagree. A fallback rewrite keeps the groups just written.
        ensure_located_row_groups(
            actual_output,
            geometry_column,
            codec.name,
            codec.level,
            row_group_rows=row_group_rows,
            row_group_size_mb=row_group_size_mb,
        )
        # Layout precedes the final GEOGRAPHY retype and statistics patch.
        apply_nonplanar_edges(
            edges_by_col,
            actual_output,
            compression=codec.name,
            compression_level=codec.level,
            row_group_rows=resolve_row_group_rows_for_table(
                table, row_group_rows, row_group_size_mb
            ),
            verbose=verbose,
        )

        # Upload to remote if needed
        if is_remote:
            upload_if_remote(
                actual_output,
                output_file,
                profile=profile,
                is_directory=False,
                verbose=verbose,
            )


def write_plain_parquet_table(
    table,
    output_file: str,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    verbose: bool = False,
    profile: str | None = None,
    geoparquet_version: str | None = None,
    memory_limit: str | None = None,
) -> None:
    """Write a PyArrow Table that has no geometry, as plain Parquet without a ``geo`` key.

    Accepts but does not use ``geoparquet_version`` and ``memory_limit``, so a WriteOptions fits.
    """
    # Validated before any staging, so a bad value fails the same way it does
    # on every other write.
    resolve_row_group_rows(row_group_rows, row_group_size_mb)
    with _staged_output(output_file, verbose=verbose) as (
        actual_output,
        is_remote,
    ):
        write_arrow_table(
            table,
            actual_output,
            compression=compression,
            compression_level=compression_level,
            row_group_rows=row_group_rows,
            row_group_size_mb=row_group_size_mb,
            geoparquet_version="parquet-geo-only",
            geometry_column=None,
            verbose=verbose,
        )
        if is_remote:
            upload_if_remote(
                actual_output, output_file, profile=profile, is_directory=False, verbose=verbose
            )


def write_aggregate_table(
    table,
    output_file: str,
    out_geometry: str,
    *,
    compression: str | None = None,
    compression_level: int | None = None,
    geoparquet_version: str | None = None,
    verbose: bool = False,
    geo_bbox: list[float] | None = None,
) -> None:
    """Write an aggregate or overview table: plain Parquet for ``none``, else GeoParquet."""
    if out_geometry == "none":
        write_plain_parquet_table(
            table,
            output_file,
            compression=compression,
            compression_level=compression_level,
            verbose=verbose,
        )
        return
    write_geoparquet_table(
        table,
        output_file,
        geometry_column=BUILT_GEOMETRY_COLUMN,
        compression=compression,
        compression_level=compression_level,
        geoparquet_version=geoparquet_version,
        verbose=verbose,
        geo_bbox=geo_bbox,
    )


def _stream_input_metadata(
    table: pa.Table, *, version: str | None = None, primary: str | None = None
) -> dict:
    """Carry every input geometry's CRS and resolved edges before registration.

    A DuckDB source loses the Arrow field types that hold them. ``primary`` is found if not given.
    """
    from geoparquet_io.core.arrow_geo_metadata import table_geometry_info
    from geoparquet_io.core.geo_metadata import (
        ArrowTableSource,
        GeoBlockOptions,
        compose_geo_block,
        with_geo_block,
    )
    from geoparquet_io.core.geometry_detection import (
        primary_geometry_column,
        require_geometry_column,
    )
    from geoparquet_io.core.parquet_writer import version_to_describe

    metadata = dict(table.schema.metadata or {})
    geo = sanitized_carried_geo(metadata)
    geometry_info = table_geometry_info(table, None, geo)
    if geometry_info is None and primary is None:
        return metadata
    inferred_columns = (geometry_info or {}).get("metadata", {})
    encoding = None
    if primary is not None:
        encoding = geoarrow_encoding_of(table.schema, primary, geo)
        # Only 1.1 has coordinate structs.
        version = GEOARROW_CARRIER_VERSION if encoding else version
        inferred_columns = {primary: {"geometry_types": []}, **inferred_columns}
    else:
        # Resolve over the geometry columns' own fields, so a non-geometry column with a standard
        # name cannot win.
        geometry_fields = pa.schema([table.schema.field(name) for name in inferred_columns])
        primary = require_geometry_column(primary_geometry_column(geometry_fields, geo=geo))
    # Whatever the carried block already says wins. Record edges unmapped: the write at the end
    # of the pipe maps them, so a 2.0 output keeps an ellipsoidal algorithm.
    block = compose_geo_block(
        ArrowTableSource(table),
        GeoBlockOptions(
            geometry_column=primary,
            version=version or version_to_describe(table.schema),
            describe=True,
            encoding=encoding,
            covering=None,
            column_edges=table_nonplanar_edges(table, primary, None),
            geometry_info={
                "secondary": [name for name in inferred_columns if name != primary],
                "metadata": inferred_columns,
            },
        ),
    )
    return dict(with_geo_block(table, block).schema.metadata)


def read_stdin_to_temp_file(verbose: bool = False) -> str:
    """Write an Arrow IPC stream from stdin to a temporary parquet file the caller must delete.

    Fills in ``geometry_types``, because DuckDB refuses to open a geo file without it.
    """
    # Registers the GeoArrow types process-wide. Without it a `geoarrow.wkb` column is demoted to
    # plain `binary` here, and the CRS inside it is lost.
    import geoarrow.pyarrow  # noqa: F401
    import pyarrow.parquet as pq

    from geoparquet_io.core.file_utils import STDIN_SPOOL_PREFIX, scratch_path

    if verbose:
        debug("Reading Arrow IPC stream from stdin...")

    from geoparquet_io.core.duckdb_utils import get_duckdb_connection, planar_view, sql_path
    from geoparquet_io.core.file_utils import unlink_released_file
    from geoparquet_io.core.geo_metadata import QuerySource, backfill_derived_stats
    from geoparquet_io.core.parquet_footer import patch_or_rewrite
    from geoparquet_io.core.streaming import (
        STREAM_BATCH_ROWS,
        _arrow_stream_batches,
        read_arrow_stream,
    )

    reader = read_arrow_stream()
    schema = reader.schema
    metadata = (
        prune_geo_metadata_to_columns(_stream_input_metadata(schema.empty_table()), schema.names)
        or {}
    )
    # The carried block can be incomplete; DuckDB must be able to open the
    # scratch file to fill it. Restore the exact block after deriving its gaps.
    scratch_metadata = {k: v for k, v in metadata.items() if k not in (b"geo", "geo")}

    def prepare(table):
        view, _ = planar_view(with_stated_type_crs(table, sanitized_carried_geo(metadata)))
        return view.replace_schema_metadata(scratch_metadata)

    scratch_schema = prepare(schema.empty_table()).schema
    writer_kwargs = without_geometry_dictionary(
        {}, scratch_schema, sanitized_carried_geo(metadata).get("columns", {})
    )
    temp_path = scratch_path(prefix=STDIN_SPOOL_PREFIX)
    try:
        with reader, pq.ParquetWriter(temp_path, scratch_schema, **writer_kwargs) as writer:
            chunks = (
                prepare(pa.Table.from_batches([batch])) for batch in _arrow_stream_batches(reader)
            )
            # Transport scratch uses 4,096-row groups and pyarrow's default codec.
            for group in regroup(chunks, STREAM_BATCH_ROWS):
                writer.write_table(group)
        con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
        try:
            metadata = (
                backfill_derived_stats(
                    metadata,
                    QuerySource(con, f"SELECT * FROM read_parquet({sql_path(temp_path)})"),
                    verbose,
                )
                or {}
            )
        finally:
            con.close()
        geo = metadata.get(b"geo", metadata.get("geo"))
        if geo is not None:
            patch_or_rewrite(
                temp_path,
                {"geo": geo.decode() if isinstance(geo, bytes) else geo},
                rewrite=rewrite_footer_kv,
            )
    except BaseException:
        unlink_released_file(temp_path)
        raise
    return temp_path
