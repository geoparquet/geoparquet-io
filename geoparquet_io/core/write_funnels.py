"""The write funnels: the two front doors every gpio write goes through.

``write_parquet_with_metadata`` takes a DuckDB connection and a query;
``write_geoparquet_table`` takes an Arrow table. Between them they own the
*mechanism* of a write -- picking a strategy, generating and running the
``COPY``, threading key-value metadata through it, pruning carried metadata to
the columns the output actually has, preserving a non-planar ``edges``
declaration across a rewrite that cannot carry it, and uploading a remote
output.

Beside them sits the one metadata-only rewrite, ``rewrite_footer_kv``: what
``parquet_footer.patch_or_rewrite`` falls back to when a footer cannot be
patched, for a user's file and for a repair of a file a funnel just wrote. It
decides none of its policy itself: the codec and level come from
``compression.resolve_codec``, the row groups from
``parquet_writer.resolve_row_group_rows``, the surviving footer keys from
``parquet_writer.output_schema_metadata``, and the staging from
``file_utils.atomic_write``.

This is deliberately a **sibling** of ``core/parquet_writer.py`` rather than
part of it. That module is the facade #990 introduced, and it owns four
*decisions* -- row-group rows, output version, input CRS, whether a ``geo`` key
is written at all -- that the write paths used to answer for themselves and
disagree about. The funnels here are what *asks* those questions. Folding them
in would put a thousand lines of mechanism behind a name that means "the
decisions", and leave the next write path with no small module to read. The
dependency runs one way and only one way: ``write_funnels`` imports
``parquet_writer``, never the reverse.

Split out of ``common.py`` unchanged; every name is still importable from there.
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
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.parquet_footer import patch_or_rewrite
from geoparquet_io.core.parquet_schema import root_schema_columns
from geoparquet_io.core.parquet_writer import (
    _CARRIED_SCHEMA_METADATA_KEYS,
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

    Each file's native GEOGRAPHY types and ``geo`` block, weighed by the one
    precedence (:func:`~geoparquet_io.core.edges.detect_edges`): the block's
    explicit planar or recognized non-planar declaration wins over the type,
    and an unrecognized value says nothing. A glob or directory is read as one
    column per name, so every file is asked and they must agree
    (:func:`~geoparquet_io.core.edges.agree_across_files`): the first file
    alone decided for all of them before (#1289).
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
        # A broken optional geo block must not erase native declarations already
        # read. An empty answer would re-enable destructive planar work (#1287).
        fallback = (
            "keeping known non-planar declarations"
            if detect_edges(native)
            else "treating its geometry as planar"
        )
        warn(f"Could not read the edges metadata of {input_file}; {fallback}: {e}")
    return detect_edges(native, declared)


def _collect_nonplanar_edges_from_metadata(original_metadata: dict | None) -> dict[str, str]:
    """Map geometry column -> non-planar edges declared in an input KV metadata dict.

    Fallback for write paths that carry the input's KV metadata but not its
    path (the native GEOGRAPHY logical-type half needs the file itself). The
    same precedence as a file, so a typo is no declaration here either.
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

    DuckDB reads a Parquet GEOGRAPHY column as a planar GEOMETRY and has no
    geography type to write back, so every rewrite through it demotes the
    column and drops ``edges`` from the block it regenerates (#588). Losing the
    edge interpretation silently changes the shapes -- great-circle edges read
    as straight lines over the same bytes -- so both carriers are restored:

    * the ``geo`` block's ``edges``, mapped to what the block's version can
      say (:func:`~geoparquet_io.core.edges.edges_for_version`);
    * the Parquet logical type, retyped from GEOMETRY to GEOGRAPHY with the
      same CRS and the edge algorithm (#999). Restoring only the block left a
      2.0 output whose block said spherical over a planar column, which
      ``check spec`` reports. A 1.x output has no logical type to retype.

    Both go into the footer in one ``patch_or_rewrite`` call: the data pages are
    the same WKB either way, so nothing below the footer is re-encoded. The
    block-only rewrite this replaced cost a full pass and lost the compression
    level; it stays as the fallback for a footer that cannot be read
    (``rewrite_footer_kv`` at the funnel's own codec and row groups), which
    leaves the columns planar.

    A retyped column gets its bounding boxes back (#1272): the row-group
    GeospatialStatistics and the block's ``bbox`` were vertex boxes on a plane,
    which a geodesic edge can leave, so each is replaced with a bound computed
    over the edges (``core/geodesic_bbox``) rather than dropped as #1254 did.
    When nothing can bound a column, the drop remains the fallback, and the
    block's planar ``bbox`` goes with it. A column with non-planar edges that
    is *not* retyped -- every 1.x output, or a 2.0 column that is not a
    top-level GEOMETRY -- gets the geodesic block ``bbox`` only: it has no
    GEOGRAPHY statistics to patch (and the footer patch only replaces a box
    DuckDB wrote, it never adds one). A bbox covering column is per-row data,
    not footer, and stays the vertex box it was written as.

    ``pending_geo`` is the ``geo`` block the V2 M/ZM repair deferred to this
    patch (#1270): the block the output needs but does not yet carry, taken in
    place of the file's own and written whether or not the edges change it, so
    the repair and the retype cost one below-the-footer copy instead of two.
    """
    if not edges_by_col and pending_geo is None:
        return

    geo_meta = pending_geo if pending_geo is not None else _read_geo_key(output_file)
    written_schema = pq.read_schema(output_file)
    # The edges as the block's version can say them: the composer's mapping,
    # read back off a block composed with them (a column the block does not
    # describe, or an output with no block, keeps its algorithm).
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

    Parquet's GEOGRAPHY requires a geographic CRS, so a column whose CRS is
    projected keeps its planar GEOMETRY type, as it did before #999, and says
    why; a ``geo`` block still carries what the input declared, which
    ``check spec`` warns about on its own (#601). No CRS is OGC:CRS84.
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

    Any column the block describes with non-planar edges and a geographic CRS
    (none means OGC:CRS84): its vertex ``bbox`` under-covers the edges as much
    as a GEOGRAPHY column's statistics would.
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

    Best-effort: a column whose bounds cannot be computed falls back to #1254's
    behavior -- its planar boxes are dropped -- rather than failing the write,
    and says so. A read error degrades; running out of memory does not.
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

    Composed, not edited: ``compose_geo_block`` over the written schema and the
    block the writer left, at the version that block declares, with the edges
    as a per-column request and the geodesic ``bbox`` as measured ``stats``. No
    covering is asked for, and the CRS is kept. None for an output with no block.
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

    ``force`` writes the block even unchanged -- the #1270 deferred repair's
    block is not in the file yet, so "unchanged" still has to land.
    ``unbounded`` names columns whose edges no geodesic box could be computed
    for: their planar ``bbox`` is removed rather than left to under-cover.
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
) -> dict | None:
    """Attach GeoParquet 2.0 geo metadata if the writer omitted it (#589).

    DuckDB 1.5.4's V2 writer skips the geo KV metadata for M/ZM geometries;
    ``derive_v2_geo_metadata`` rebuilds the block the file implies and this
    writes it into the footer. The same patch corrects a block DuckDB did
    write but whose ``primary_column`` names its first geometry column rather
    than ``primary_column`` -- a secondary that comes before the primary.

    One footer key does not need the data decoded, so the key goes in through
    ``patch_or_rewrite``'s footer patch: every byte below the footer is copied verbatim, which
    keeps the codec, the *compression level* Parquet does not record, the
    encodings, the row-group boundaries the COPY just sized and the row order by
    construction (#1177). The rewrite it replaced had to re-derive all of those
    from pyarrow's own defaults, and came back both bigger than the COPY it was
    repairing and re-chunked -- so an XYM 2.0 output had a different layout from
    an XY one for the same command. It stays as the fallback for a footer that
    cannot be read (``rewrite_footer_kv`` at the COPY's codec and row groups).

    This lives here rather than beside the derivation because
    ``derive_geo_from_file`` sits below ``parquet_footer`` in the import
    layering; the funnel is the only caller either way.

    With ``defer`` the derived block is returned instead of patched: an edges
    patch is about to rewrite the same footer, and folding the key into that
    one ``patch_or_rewrite`` call halves the post-write I/O (#1270). Returns the
    pending block then, ``None`` otherwise.
    """
    geo_meta = derive_v2_geo_metadata(
        output_path, primary_column=primary_column, refresh_stats=refresh_stats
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
    """
    Execute a plain DuckDB COPY TO without geo metadata manipulation.

    Used when no metadata rewrite is needed (parquet-geo-only, 2.0 passthrough).
    This is the fastest possible write path.

    DuckDB 1.5+: If input_crs is non-default, wraps the query with ST_SetCRS()
    so CRS is written into the Parquet schema natively during COPY TO.

    Args:
        con: DuckDB connection
        query: SQL query to execute
        output_path: Path to output file
        compression: Compression type
        verbose: Whether to print verbose output
        geoparquet_version: GeoParquet version to write (1.0, 1.1, 2.0, parquet-geo-only)
        compression_level: Compression level (codec-specific)
        row_group_rows: Target number of rows per row group
        input_crs: PROJJSON dict with CRS information (optional)
        geometry_column: Name of the geometry column (required if input_crs is set)
        carry_geo_metadata: A `geo` block to write verbatim instead of the one
            DuckDB would generate. Used to preserve a `covering` the input
            declared, which DuckDB's own generated metadata does not include.
            DuckDB does not replace a supplied `geo` key under 'V2', it appends
            its own beside it, so `geoparquet_copy_options` asks for 'NONE'
            instead (#1225). The column keeps its native GEOMETRY logical type
            and geospatial statistics either way: 'NONE' governs the KV entry
            only.
        extra_kv_metadata: Non-geo sidecar keys (fiboa, vecorel, STAC fragments)
            to carry into the output. DuckDB accepts KV_METADATA alongside
            GEOPARQUET_VERSION, so these ride along on the fast path instead of
            forcing a full metadata rewrite for an unrelated key (#709).
        memory_limit: DuckDB memory limit for the COPY (``--write-memory``).
            None means a default with headroom under the machine's memory
            ceiling -- never DuckDB's own 80%, which the allocations DuckDB
            makes outside its limit carry past a cgroup cap (#1153).
        defer_v2_geo_repair: Hand the V2 geo repair's block back to the caller
            instead of patching it here, because the caller is about to patch
            the same footer for non-planar edges and one ``patch_or_rewrite`` call
            can carry both (#1270).
        secondary_geo_columns: The ``geo.columns`` entries the secondaries'
            CRS comes from, so a 2.0 type carries each one's own CRS.

    Returns:
        The repair's pending ``geo`` block when ``defer_v2_geo_repair`` asked
        for it and the output needs one; ``None`` otherwise.
    """
    # One owner validates the codec and resolves the level: an unknown codec is
    # an error rather than a silent ZSTD, and an unset ZSTD level is gpio's 15
    # rather than DuckDB's own 3 (#1335).
    codec = resolve_codec(compression, compression_level, context="write")

    # Map version to DuckDB GEOPARQUET_VERSION parameter
    version_config = GEOPARQUET_VERSIONS[geoparquet_version]
    duckdb_version = version_config["duckdb_param"]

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
        # Applied last, so the carried block wins over an explicit `geo` in
        # `extra_kv_metadata` -- a deliberate flip of the previous precedence.
        # Preserved keys never collide here (`extract_preserved_kv_metadata`
        # excludes `geo`); only a caller that hand-passes `geo` is affected, and
        # `carry_geo_metadata` is the block this write decided to emit.
        kv_pairs["geo"] = geo_key_value(carry_geo_metadata)
    # A carried `geo` block turns the request into 'NONE', or DuckDB writes its
    # own `geo` key after ours (#1225). `duckdb_version` keeps the request, which
    # is what the V2 repair below is keyed on.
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

    # DuckDB 1.5.4's V2 writer omits the geo KV metadata for geometries with
    # an M dimension (XY/XYZ are written correctly). Without it the output
    # silently degrades to parquet-geo-only, so repair it from the file's own
    # native geospatial statistics (#589). When it does write the block, it
    # names the first geometry column primary, which the same repair corrects.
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
        )

    return pending_v2_geo


def _probe_output_columns(con, query: str, verbose: bool, purpose: str) -> list[str] | None:
    """The output query's column names, or ``None`` when the probe fails.

    Best-effort by design: every caller treats an unreadable schema as "unknown"
    rather than aborting the write.
    """
    import duckdb

    try:
        return _get_query_columns(con, query)
    except (duckdb.Error, RuntimeError, ValueError, AttributeError) as e:
        if verbose:
            debug(f"Could not read output schema to {purpose}: {e}")
        return None


def _merge_derived_geometry_info(caller: dict | None, derived: dict | None) -> dict | None:
    """The caller's own ``geometry_info``, extended with secondaries it did not name.

    ``convert`` builds its ``geometry_info`` from the input's ``geo`` block alone
    (``detect_all_geometry_columns``), which for a native-geo-only input names no
    secondary at all -- and a caller-supplied value used to suppress the
    derivation outright, so ``convert --geoparquet-version 1.1`` wrote the
    secondary as a native Parquet GEOMETRY inside a 1.1 file while ``extract`` of
    the same input was already correct (#1175).

    The caller still wins: every column it names, and every key it states for a
    column it shares with the derivation, is left exactly as it was. The
    derivation only *adds* -- a column, or a key the caller left blank.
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

    Use source declarations even when projection removed the original primary's
    carried block. Never restore measured stats invalidated by the caller.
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
    *,
    fast_path_types: dict[str, str] | None = None,
) -> tuple[dict | None, list[str] | None]:
    """``geometry_info`` with every OTHER geometry column of this write described.

    Which other geometry columns does this write carry? Callers that know say so
    (``convert``); the rest -- the ``add`` family, sort, extract, partition -- used
    to leave a secondary column undescribed in ``geo.columns``, which 2.0 requires
    for every geometry column in the file (#1000). Each secondary's CRS comes from
    its own logical type, never the per-file witness's.

    Two sources, in this order of preference:

    * the ``input_file`` witness, read through ``get_schema_info`` /
      ``sanitized_carried_geo_of_file`` -- the richer one, since a logical type carries inline
      PROJJSON and a GEOGRAPHY's edges, and the input's ``geo`` block also names
      the secondaries that are *not* native there;
    * failing that, the output query's own ``DESCRIBE``, which names every
      ``GEOMETRY`` column the write emits and the CRS each one carries. It is the
      only source a caller with no witness at all has (an Arrow stream read from
      stdin), and it is asked only of those callers: where a witness exists it
      has already answered, more completely, for the same columns (#1175). It
      cannot see a GEOGRAPHY's edges, which is why ``partition`` passes its
      input as the witness rather than relying on this (#1234).

    Gated on knowing the output's columns, so a projection cannot come out
    declaring a geometry column it dropped. Returns the resolved ``geometry_info``
    and the output columns, so a later step does not probe the query again.
    """
    if not geometry_column:
        return geometry_info, output_columns
    if fast_path_types is None:
        if output_columns is None:
            output_columns = _probe_output_columns(con, query, verbose, "derive secondary geometry")
        candidates = output_columns
    else:
        # DuckDB writes its own geo block on this path, but a native type with
        # only an EPSG id binds as bare GEOMETRY (#1459). Only undeclared bare
        # secondaries need a footer read, an HTTP round trip for remote inputs.
        if not input_file:
            return geometry_info, output_columns
        known = resolve_geometry_columns(geometry_column, geometry_info)
        candidates = [
            name
            for name, type_ in fast_path_types.items()
            if name not in known and duckdb_type_is_geometry(type_, allow_crs=False)
        ]
    if not candidates:
        return geometry_info, output_columns
    native_types = (
        None if input_file else native_geometry_types_from_query(con, query, verbose=verbose)
    )
    derived = derive_secondary_geometry_info(
        input_file,
        geometry_column,
        output_columns=candidates,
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
    """Drop geo metadata that references columns the output query does not emit.

    Best-effort: a schema probe that fails leaves the metadata untouched rather
    than aborting the write.

    Returns the pruned metadata and the output's column names, so a later step
    that only needs to know which columns exist does not probe the query again.
    ``None`` column names mean the probe failed, not that there are no columns.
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

    Sidecar payloads (``fiboa``, ``vecorel``, STAC fragments, collection
    records) live in Parquet's file-level key/value metadata next to ``geo``.
    Every write path that rebuilds the KV block must carry them over, so this
    is the single definition of which keys survive a rewrite (#690).

    Keys and values that are not valid UTF-8 are skipped: the write paths pass
    KV metadata as text (DuckDB ``KV_METADATA`` takes SQL string literals), so a
    binary payload cannot be round-tripped and dropping it beats failing the
    write.

    Args:
        metadata: KV metadata dict from a Parquet file or Arrow schema. Keys
            and values may be ``bytes`` or ``str``; ``None`` is accepted.

    Returns:
        Decoded ``{key: value}`` for every key outside
        ``_CARRIED_SCHEMA_METADATA_KEYS``.
    """
    if not metadata:
        return {}

    preserved: dict[str, str] = {}
    for key, value in metadata.items():
        # The key is decoded inside the try as well: Parquet KV keys are
        # arbitrary bytes, and a non-UTF-8 key must skip like a non-UTF-8
        # value rather than raise out of a metadata-preservation helper.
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

    Returns an empty dict when the file cannot be inspected (e.g. a remote
    input without credentials): losing sidecar keys is bad, but failing an
    otherwise valid conversion because of them would be worse.
    """
    try:
        # Both the read and the decode are guarded: a malformed KV block is an
        # input-data problem, and losing sidecar keys must never be the reason
        # an otherwise valid write fails.
        preserved = extract_preserved_kv_metadata(get_kv_metadata(parquet_file))
    except Exception as e:  # noqa: BLE001 - any read failure degrades to "nothing to preserve"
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
    """The pyarrow writer for a caller that lays out its own row groups.

    The one door for a write that cannot be a funnel call -- an overview file
    whose levels must end on row-group boundaries, a streamed simplify whose
    footer is only known at close, a schema fix that casts each row group --
    so no module outside the write layer constructs a ``ParquetWriter``
    (ruff TID251). *codec_kwargs* is ``resolve_codec(...).pyarrow_kwargs()``;
    the geometry is kept out of the dictionary
    (``parquet_writer.without_geometry_dictionary``, #1122) for the columns the
    schema's ``geo`` block or extension types name, plus *geometry_columns*.
    *options* go to pyarrow as given (``store_schema=False``). The caller
    stages *destination* (``file_utils.atomic_write``).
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

    The rewrite the ``check --fix`` repairs share: one staged destination
    (:func:`~geoparquet_io.core.file_utils.atomic_write`), one DuckDB
    connection closed before the swap, the facade's codec, and *source* named as the facade's witness -- the file
    whose rows *query* reads (#1001). A remote read failure is reported with
    the store's hint (``RemoteAccessError``).
    """
    import duckdb  # deferred: the embeddable import surface defers duckdb (#1307)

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

    The footer wins over the Arrow schema's view of it: a key appended after
    the writer opened is in the footer only (#913), and goes last. The order
    is the schema's so that the regenerated ``ARROW:schema`` comes out as the
    one the file already had.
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
    """Re-encode *source* to *destination* with ``updates`` applied to its footer keys.

    The one fallback :func:`~geoparquet_io.core.parquet_footer.patch_or_rewrite`
    takes for a footer it cannot patch, for a user's file and for a repair of a
    file the funnel just wrote alike. The rows, the schema and its logical types
    are copied as they are -- a native 2.0 column stays native, a WKB one WKB --
    and only what Parquet cannot carry over is chosen again:

    * the codec and level, from ``write`` through ``compression.resolve_codec``
      (unset: the facade's ZSTD 15);
    * the row groups, from ``write``'s row count or byte target through
      ``parquet_writer.sized_stream`` (unset: the facade's default);
    * the footer keys, by the facade's one rule
      (``parquet_writer.output_schema_metadata``): every key the input carries
      survives with the keys ``updates`` names set or removed, except the
      input's ``pandas``, ``ARROW:schema`` and ``geo:overviews``, which describe
      the input's rows (#710, #1268); pyarrow regenerates ``ARROW:schema``.

    Streams one row group at a time (#1155), and stages the destination
    (:func:`~geoparquet_io.core.file_utils.atomic_write`), so an in-place
    rewrite never writes over the file it reads.

    Args:
        source: The file to read; local or remote.
        destination: Where the result goes; may be *source*.
        updates: Footer keys to set, as text; ``None`` removes a key.
        write: The caller's write facts (``parquet_writer.WriteOptions``): codec,
            level, row groups, and the AWS profile for a remote *destination*.
            The output version and memory limit do not apply: the logical types
            are copied as they are, and no DuckDB connection is opened.
        verbose: Report the footer keys written.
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

    A layout repair changes data-page boundaries and cannot be a footer patch.
    The footer fallback reaches this mechanism only through patch_or_rewrite.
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
            # pre_buffer off: pyarrow's pre-buffer cache keeps every column
            # chunk `iter_batches` has read until the file closes, which grew
            # to roughly the whole compressed file instead of one row group.
            pf = stack.enter_context(pq.ParquetFile(handle, pre_buffer=False))
            metadata = output_schema_metadata(
                _carried_with_updates(_footer_keys(pf), updates), None
            )
            schema = pf.schema_arrow.with_metadata(metadata)
            if verbose:
                debug(f"Rewriting with footer keys: {[key.decode() for key in metadata]}")
            with open_parquet_writer(staged, schema, write_kwargs) as writer:
                # Read at the row count when there is one, so each batch
                # is one group; a byte target is sized by the facade on
                # the leading batches (sized_stream).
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

    Output columns known to hold no conventional ``bbox`` settle the declare
    step without a schema probe.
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

    DuckDB regenerates the `geo` key on the fast path, and its generated block
    carries only `version`, `primary_column`, `encoding`, `geometry_types` and
    `bbox`. Everything else the input declared — a `covering` (#738), `epoch`,
    `orientation` (#772) — is silently dropped. Returning the carried block here
    lets `_plain_copy_to` write it verbatim, keeping the fast path's write
    configuration intact: forcing the rewrite instead clamps the write to one
    thread and caps its memory (`duckdb_kv._configure_duckdb_memory`, which needs
    `threads = 1` for the cap to hold at all), and can add a full stats rescan.
    `--compression-level` is *not* among the costs: duckdb-kv passes
    COMPRESSION_LEVEL through to its own COPY.

    The carried block is composed by `geo_metadata.compose_geo_block`, whose CRS
    step is `apply_output_crs`, the single source of truth for the
    null-vs-default CRS rule, so the fast path cannot write a `crs: null`
    or an explicit CRS84 that the rewrite path would have stripped.

    A conventional `bbox` column the output still carries (``query``'s schema
    on ``con``) is also declared as a covering, exactly as the rewrite path does. That is the
    only covering gpio invents: `covering` asserts a relationship between a bbox
    column and the geometry that cannot be verified from a column name, so
    the composer's bbox-covering step recognises the single universal convention and
    checks the struct's fields before declaring anything (the composer's
    bbox-covering step). It runs *before* the
    "says more than DuckDB would" gate below, because for a plain 2.0 input with
    an undeclared bbox column the derived covering is the whole difference
    between the two paths (`tests/test_covering_v2.py::
    test_a_conventional_bbox_column_is_declared_at_v2`). `output_columns` lets it
    skip its schema probe when the output has no bbox column to declare at all.

    Both answers are ``(None, False)`` — "let DuckDB write its own block on the
    fast path" — when the version is not 2.0 (1.x already rewrites), when the
    input resolves to more than one file (see below), or when the carried block
    says nothing DuckDB would not write itself. The one exception is an unknown
    ``input_crs`` with no carried block to state it: DuckDB's block would omit
    ``crs`` and so claim OGC:CRS84, so that write is sent to the rewrite
    (``(None, True)``, #1276).

    Otherwise the second answer is ``True`` only when the block IS worth keeping and still
    cannot be written verbatim, because a caller invalidated the derived stats and
    nothing here can recompute them. The fast path cannot merge: it replaces
    DuckDB's whole ``geo`` key with what this returns, so a block missing
    ``geometry_types`` would ship *without* the key GeoParquet requires. Taking
    the rewrite is what ``GENERATED_COLUMN_FIELDS`` always said the answer
    was; what actually happened was the fast path running with DuckDB's bare
    block, so ``gpio partition quadkey|kdtree`` and ``extract --where/--limit
    /--bbox`` of a 2.0 input lost the covering it declared and ``gpio check bbox``
    then called its bbox column undeclared (#1172). The thinness test is asked
    *after* the declare step for the same reason the "says more than DuckDB"
    gate is: until that step has run, there is no telling whether the block has
    anything the fast path would lose.
    """
    if effective_version != "2.0" or not geometry_column:
        return None, False
    detect = may_hold_a_self_evident_bbox(output_columns)
    # No block to carry: DuckDB writes its own, which declares no covering. A
    # conventional bbox column the output carries is declared by every other
    # write (the composer's rule), so that write takes the rewrite, which
    # composes it. Otherwise DuckDB's own 2.0 block omits `crs`, which reads as
    # OGC:CRS84: an unknown CRS takes the rewrite, which writes `crs: null`
    # (#1276).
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

    # A glob/directory input merges several files, but `original_metadata` was
    # read from the FIRST file's footer only. Carrying its bbox/geometry_types
    # as the merged output's stats UNDER-covers the result, which makes
    # conformant readers skip data; only the rewrite path can recompute them
    # over everything written. Same test `extract` uses for the same reason.
    if input_file and is_partition_path(input_file):
        if verbose:
            debug(
                "Not carrying the input's geo block: a multi-file input's merged "
                "stats cannot come from the first file's footer"
            )
        return no_block

    # A write-path reader in the strongest sense: whatever comes back is written
    # to the output file verbatim, so the block goes through the shared shape
    # check first. `columns` as a list or a string used to abort the write with
    # `'list' object has no attribute 'get'` on the next line (#947).
    geo_dict = sanitized_carried_geo(original_metadata)
    if not geo_dict:
        return no_block
    if not isinstance((geo_dict.get("columns") or {}).get(geometry_column), dict):
        return no_block
    # The carried block composed for the output like every other write's: the
    # CRS by the output rule (so a default or null `crs` is gone before the
    # gate below asks what is left), a conventional `bbox` column the output
    # carries declared -- before that gate, because for a plain 2.0 input the
    # derived covering is the whole difference between the two paths -- and
    # every covering gate over every column (#1035/#1172/#954). Output columns
    # known to hold no `bbox` settle the declare without a schema probe.
    carried = compose_geo_block(
        QuerySource(con, query, original_metadata),
        _fast_path_options(geometry_column, effective_version, output_columns, input_crs, verbose),
    )
    if not _carries_more_than_duckdb_generates(carried):
        return None, False
    # A verbatim block must retain every generated fact. Invalidated stats
    # require the rewrite path to measure them again (HANDOFFS row 69).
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


def _unknown_secondary_needs_rewrite(
    carried_geo_block: dict | None,
    secondary_geo_columns: dict | None,
    geometry_column: str | None,
    effective_version: str,
) -> bool:
    """Whether an unknown secondary CRS sends a 2.0 fast-path write to the rewrite.

    DuckDB's own 2.0 block omits the ``crs`` of a ``srid:0`` column, which reads
    as OGC:CRS84. With no carried block to say ``crs: null`` for an unknown
    secondary, the rewrite writes it (#1277 review).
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
    """
    Write a parquet file with proper compression and metadata handling.

    Supports multiple write strategies with different memory and performance
    characteristics. The default "duckdb-kv" strategy uses DuckDB's native
    KV_METADATA for fast streaming writes.

    Supports both local and remote outputs (S3, GCS, Azure). Remote outputs
    are written to a temporary local file, then uploaded.

    Args:
        con: DuckDB connection
        query: SQL query to execute
        output_file: Path to output file (local path or remote URL)
        rebuild_geo_metadata: Rebuild geometry facts from the query, carrying only
            declarations and sidecars from the input (a fresh conversion).
        original_metadata: Original metadata from source file
        compression: Compression type (ZSTD, GZIP, BROTLI, LZ4, SNAPPY, UNCOMPRESSED)
        compression_level: Compression level (varies by format)
        row_group_size_mb: Target row group size in MB
        row_group_rows: Exact number of rows per row group
        custom_metadata: Optional dict with custom metadata (e.g., H3 info)
        verbose: Whether to print verbose output
        show_sql: Whether to print SQL statements before execution
        profile: AWS profile name (S3 only, optional)
        geoparquet_version: GeoParquet version to write (1.0, 1.1, 2.0, parquet-geo-only)
        input_crs: PROJJSON dict naming the CRS the output declares. Set by a
            write whose output CRS is not a reading of the input's: `gpio convert
            reproject`, which transforms the coordinates, and `gpio convert`,
            which names the CRS a non-Parquet source's geometry is in (`--crs`,
            for CSV/TSV input). Left None by every rewrite that keeps its input's
            coordinates: the facade then resolves it from ``input_file``, so a
            native-geo-only input's CRS — which lives only in the Parquet
            GEOMETRY logical type — reaches the output's ``geo`` block too
            (#993).
        write_strategy: Write strategy to use. Options:
            - "duckdb-kv" (default): Use DuckDB COPY TO with KV_METADATA
            - "in-memory": Load entire dataset into memory
            - "streaming": Stream Arrow RecordBatches
            - "disk-rewrite": Write with DuckDB, then rewrite with PyArrow
        memory_limit: DuckDB memory limit for the write (e.g., '2GB', '512MB').
            Honoured on the plain-COPY fast path and by every strategy, each
            bounding its own DuckDB work (see its ``write_from_query``). If
            None, the default drawn from the system/container memory applies.
        geometry_info: Dict containing multi-geometry column info with keys:
            - "primary": primary geometry column name
            - "secondary": list of secondary geometry column names
            - "metadata": dict mapping column names to their metadata (crs, encoding, etc.)
        extra_kv_metadata: Additional Parquet file-level KV metadata as {key: json_string}.
            Written alongside the 'geo' key (e.g., for Vecorel collection metadata).
        input_file: Path to the input parquet file, when the write rewrites an
            existing file. The witness the facade resolves the output's version
            and CRS from, and what enables full-fidelity non-planar edges
            preservation (native GEOMETRY/GEOGRAPHY logical types, and the CRS
            stored inside them, are only visible in the file's schema); without
            it, both fall back to original_metadata's ``geo`` key, which a
            native-geo-only input does not have. Must be the file whose *rows*
            this write reads, or one lossless with respect to it: naming the
            user's file while reading a scratch rewrite that dropped the native
            type is how a wrong CRS comes to be asserted rather than omitted.
        invalidate_derived_stats: When True, strip the carried per-column
            ``bbox`` and ``geometry_types`` from ``original_metadata`` before
            building output geo metadata. Set by callers that transform geometry
            (reproject), filter rows (extract), or merge several inputs whose
            carried metadata came from only the first file: the input's stats no
            longer describe the output, so they must be recomputed from the
            written data or omitted rather than carried.
        invalidate_derived_stats_columns: Restricts that invalidation to these
            geometry columns. Set by a caller that changes coordinates in some
            geometry columns but not others — reproject transforms only the
            primary column, so a secondary column reaches the output unchanged
            and its carried stats still describe it (#890). None (the default)
            invalidates every column, which is right for a merge: its carried
            stats under-cover every column of the output. An invalidated column
            other than the primary keeps ``geometry_types`` as the spec's empty
            "not known" list rather than losing the key (#934); the duckdb-kv
            strategy then recomputes it from the rows it writes (#952), the
            others write the sentinel.
        drop_nonplanar_edges_columns: Geometry columns whose non-planar
            ``edges`` declaration must neither be carried through nor
            re-attached to the output. Set by writes that invalidate the edge
            interpretation for the columns they transform — reprojecting the
            primary geometry column to a projected CRS turns its great-circle
            edges into straight lines (#601) — where planar (the spec default)
            is the truthful description of the output. Columns not named here
            (e.g. an untransformed secondary geometry column) keep their
            declaration. The caller warns; this only stops the carry.

    Returns:
        None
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

    # Use geometry column from geometry_info if provided, otherwise auto-detect
    # This ensures original column names are preserved (fixes #328)
    # Resolved before the invalidation below, which has to name the one column
    # the write strategies recompute derived stats for.
    if geometry_info and geometry_info.get("primary"):
        geometry_column = geometry_info["primary"]
    else:
        geometry_column = _detect_geometry_from_query(con, query, original_metadata, verbose)

    # Callers that transform geometry, filter rows, or merge multiple inputs
    # invalidate the carried bbox/geometry_types; drop them so the write
    # strategies recompute (or omit) them instead of describing the input. A
    # caller that transforms only some geometry columns names them, so an
    # untouched secondary column keeps the stats that still describe it (#890).
    #
    # Every strategy recomputes `geometry_column`; only duckdb-kv also fills a
    # SECONDARY column's gap (#952), so a stripped secondary would otherwise be
    # left with no `geometry_types` at all -- a key GeoParquet 1.1 requires and
    # DuckDB refuses to open a file without. Naming the recomputed column leaves
    # the others the "not known" sentinel (#934), which duckdb-kv treats as a gap.
    if invalidate_derived_stats:
        original_metadata = strip_derived_stats(
            original_metadata,
            columns=invalidate_derived_stats_columns,
            recomputed_columns={geometry_column} if geometry_column else set(),
        )

    # A write that invalidates the edge interpretation for the columns it
    # transforms (reprojecting into a projected CRS, #601) must neither carry
    # those columns' declaration through nor re-attach it afterwards; planar is
    # then the truthful description. Untransformed columns keep theirs.
    if drop_nonplanar_edges_columns:
        original_metadata = strip_nonplanar_edges(
            original_metadata, columns=drop_nonplanar_edges_columns
        )

    # A column projection (e.g. ``extract --exclude-cols``) can drop the bbox
    # column a ``covering`` points at, a secondary geometry column, or the
    # geometry column itself. Carrying those references produces metadata that
    # names schema roots the output does not have.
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

    # The facade owns all three of these: how many rows a row group gets, which
    # version auto mode resolves to, and which CRS the output describes its
    # geometry with. Every caller of this function -- 21 of them -- used to
    # inherit whatever its writer defaulted to and whatever its own `geo` key
    # happened to say, which is how `convert` came to write 122,880-row groups
    # (#981) and how `sort`/`extract`/`partition` came to rewrite a
    # native-geo-only input as 1.1 WKB while `convert` kept it native (#600).
    #
    # The version and the CRS are resolved from the same `input_file` witness,
    # together, because they are the same question asked of the same file.
    # Answering only the version made the output native 2.0 while leaving its
    # `geo` block with no `crs` key -- EPSG:5070 in the Parquet GEOMETRY logical
    # type, OGC:CRS84 in the geo block, one file disagreeing with itself (#993).
    #
    # An MB target is measured here, once, so the plain-COPY fast path a 2.0
    # input takes honours it too -- it used to reach DuckDB's own 122,880-row
    # default while the strategies measured it each for themselves (#1215).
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
        input_crs, input_file=input_file, geometry_column=geometry_column, verbose=verbose
    )

    # The one native-encoding witness for this write, asked once: whether the
    # rows reaching the writer carry a GeoArrow coordinate struct, and which of
    # the six encodings it is. The facade says which version such an output can
    # declare, the composer names the encoding from `geometry_info`, and the
    # strategies below decode only what is not it (#1438).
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

    # Force rewrite if custom_metadata contains covering (e.g., bbox, H3, S2)
    # This ensures covering metadata is written even for 2.0→2.0 operations --
    # unless the covering could only be stripped again (#954): an index entry
    # with no bbox member to stand beside is dropped by every write path, so
    # forcing the single-threaded rewrite would only buy the fast path's output.
    if custom_metadata and "covering" in custom_metadata:
        # Forced only when the composed block keeps a covering: an index entry
        # with no bbox member to stand beside is dropped by every gate (#954).
        if not geometry_column or composes_a_covering(
            QuerySource(con, query, original_metadata),
            GeoBlockOptions(
                geometry_column,
                version=effective_version,
                custom_metadata=custom_metadata,
                verbose=verbose,
            ),
        ):
            rewrite_needed = True
            if verbose:
                debug("Forcing metadata rewrite for covering metadata")
        elif verbose:
            debug("Not forcing a rewrite: the covering has no bbox member to stand beside")

    # The 2.0 fast path's own answer, asked here rather than at the call site so
    # it can still send the write down the rewrite path. It replaces DuckDB's
    # whole `geo` key, so a block it cannot write verbatim is not a block the
    # fast path can keep half of (#1172).
    #
    # Asked only when the answer can still be used: `carried_geo_block` is read
    # in the `not rewrite_needed` branch below and nowhere else, so a write
    # another forcer has already sent down the rewrite path paid for the
    # decision's schema probes and discarded what they bought.
    carried_geo_block = None
    carried_geo_needs_rewrite = False
    if not rewrite_needed:
        carried_geo_block, carried_geo_needs_rewrite = _fast_path_geo_decision(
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
        if carried_geo_needs_rewrite:
            rewrite_needed = True

    # Reuse the native-output schema probe to decide whether DuckDB needs
    # help preserving a secondary CRS even when it writes its own metadata.
    fast_path_types = None
    if not rewrite_needed and carried_geo_block is None:
        fast_path_types = dict(describe_query(con, query))
    geometry_info, output_columns = _resolve_geometry_info(
        con,
        query,
        geometry_info,
        geometry_column,
        input_file,
        output_columns,
        verbose,
        fast_path_types=fast_path_types,
    )
    query = _query_with_native_geometry(
        con,
        query,
        resolve_geometry_columns(geometry_column, geometry_info),
        native_output=effective_version in NATIVE_GEOMETRY_VERSIONS,
        types=fast_path_types,
    )
    if carried_geo_block is not None:
        # The carried block REPLACES DuckDB's generated one, which does describe
        # every geometry column -- so a block that omits a native secondary the
        # input never declared would un-describe it, and 2.0 requires an entry
        # for every geometry column (#1175). The merge adds the entry: the
        # secondary's OWN crs/edges, and the spec's "not known" `geometry_types:
        # []` where the input said nothing. `[]` rather than the real list is the
        # price of keeping the carried block at all -- only the rewrite path can
        # compute one, and the keys that make the block worth carrying (`epoch`,
        # `orientation`, a `covering`) would be lost by handing the write back to
        # DuckDB instead. Composed again, with the secondaries, after the
        # "says more than DuckDB" gate, so a secondary's own `crs` cannot by
        # itself make a block worth carrying.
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

    # Preserve non-geo KV metadata from input (e.g., vecorel, fiboa).
    # Build a merged local dict rather than mutating the caller-supplied
    # extra_kv_metadata: partition loops reuse one dict across writes, and
    # writing into it in place leaked prior files' keys into later ones.
    preserved_keys = extract_preserved_kv_metadata(original_metadata)
    if preserved_keys:
        # Caller-supplied entries win over preserved keys of the same name.
        extra_kv_metadata = {**preserved_keys, **(extra_kv_metadata or {})}

    # Sidecar keys no longer force a rewrite: DuckDB accepts KV_METADATA in the
    # same COPY as GEOPARQUET_VERSION, so `_plain_copy_to` writes them itself
    # (#709). A 2.0 -> 2.0 copy that happens to carry a fiboa or vecorel payload
    # used to pay for a full metadata rewrite -- an extra scan of the geometry
    # column to recompute bbox and geometry types -- for a key that has nothing
    # to do with the geo block.
    #
    # The fast path is no longer thinner than the rewrite: DuckDB regenerates
    # the `geo` key, but `_fast_path_geo_decision` substitutes the
    # input's own block -- `epoch`, `orientation`, a declared `covering`, plus
    # one auto-declared for a conventional bbox column the output carries -- so
    # for the same input, and absent `custom_metadata`, both paths write the
    # same block (#772). `custom_metadata` is the exception: only the rewrite
    # path merges it, and a `covering` in it already forces that path above.
    if extra_kv_metadata and verbose:
        debug(f"Carrying extra KV metadata: {list(extra_kv_metadata.keys())}")

    # Which columns' non-planar edges this write must restore afterwards (#588).
    # Asked before the write so the fast path can fold the V2 M/ZM geo repair
    # into the edges footer patch when both are coming (#1270); the answer only
    # reads the input, which the write does not change.
    edges_to_restore = _edges_to_restore(
        input_file, original_metadata, invalidated_columns=drop_nonplanar_edges_columns
    )

    if show_sql:
        info("\n-- Query:")
        progress(query)

    # No AWS_PROFILE env mutation here: the write target inside this block is a
    # local (temp) file, and the upload at the end is credentialed by passing
    # profile= straight through to upload().
    with remote_write_context(output_file, is_directory=False, verbose=verbose) as (
        actual_output,
        is_remote,
    ):
        if not rewrite_needed:
            # Fast path: plain DuckDB COPY TO without geo metadata manipulation
            debug(f"Writing GeoParquet version: {effective_version}")
            debug(f"No metadata rewrite needed for {effective_version} - using plain COPY TO")

            # Nothing but a bare DuckDB COPY writes this file, so a sub-vector
            # request lands at 2,048 whatever was asked for. Say so here, where
            # that is certain, rather than let the footer be the first to tell
            # the user (#986).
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
                # An edges patch is coming: one patch_or_rewrite call carries the
                # M/ZM geo repair and the retype together (#1270).
                defer_v2_geo_repair=bool(edges_to_restore),
                secondary_geo_columns=secondary_geo_columns,
            )
        else:
            pending_v2_geo = None
            # Metadata rewrite needed - use strategy pattern

            # 1.1-geoarrow produces native GeoArrow encoding from WKB/text inputs,
            # which requires the arrow-streaming strategy (DuckDB COPY TO cannot emit
            # nested GeoArrow types). Already-native inputs keep their preservation
            # path (duckdb-kv passes the native column through unchanged).
            if geoparquet_version == "1.1-geoarrow":
                primary = (geometry_info or {}).get("primary")
                input_encoding = (
                    (geometry_info or {}).get("metadata", {}).get(primary, {}).get("encoding")
                )
                # `geometry_info` is convert's witness; on every other path it
                # is the encoding the query itself was found to hold, above
                # (#1176, #1438).
                already_native = (
                    bool(input_encoding and input_encoding.lower() not in ("wkb", "wkt"))
                    if input_encoding
                    else bool(geoarrow_encoding)
                )
                if not already_native and write_strategy != "streaming":
                    debug("Routing 1.1-geoarrow WKB input through arrow-streaming")
                    write_strategy = "streaming"

            # "auto" (WriteOptions' default) is this funnel's duckdb-kv (#761).
            strategy_enum = WriteStrategy(
                "duckdb-kv" if write_strategy in (None, "auto") else write_strategy
            )
            strategy = WriteStrategyFactory.get_strategy(strategy_enum)

            debug(f"Writing GeoParquet version: {effective_version}")
            debug(f"Using write strategy: {strategy.name}")

            # The primary's measured facts belong to the output rows, even when the
            # caller only sorts or adds a column: the input block may already be stale.
            # Keep declarations and secondary-column invalidation policy unchanged.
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
                # None (no geometry in the output) is meaningful: every strategy
                # falls back to a plain-Parquet write rather than advertising a
                # geometry column that is not there.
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
                # Every strategy bounds its DuckDB work by it (#761).
                "memory_limit": memory_limit,
            }
            # duckdb-kv alone lets DuckDB's COPY have the last word on row-group
            # size, so it alone rounds a sub-vector request up to 2,048 (#986).
            # Measured with --row-group-size 249 on a 10,000-row input:
            # duckdb-kv writes 2,048-row groups; in-memory, streaming and
            # disk-rewrite all write 249-row ones -- disk-rewrite because its
            # pyarrow pass regroups the COPY output at the requested size.
            if strategy_enum == WriteStrategy.DUCKDB_KV:
                note_duckdb_copy_rounding(row_group_rows)

            pending_v2_geo = _write_strategy_output(strategy, write_kwargs)

        # Non-planar edges must survive every rewrite path (#588): DuckDB
        # regenerates geo metadata without `edges`, silently demoting geography
        # data to planar. Runs on the local temp file, so remote outputs are
        # patched before upload. Columns whose declaration this write
        # invalidated (#601) were excluded at collection rather than
        # re-attached. The fast path's deferred V2 geo repair rides along, so
        # both edits cost one footer patch (#1270).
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

    The input file when there is one, which sees native GEOGRAPHY logical types
    as well as the ``geo`` block; the input's KV metadata dict only when there
    is no re-readable file (an Arrow stream read from stdin passes
    ``input_file=None``). One carrier, never a fall-through: a planar file is
    planar whatever a metadata dict beside it says. Each carrier is decided by
    ``edges.detect_edges``. One answer serves the planar-repair gate (#1287),
    the edges a write restores (#588) and the cell keys of a stream (#1293).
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

    The input's declaration (:func:`declared_nonplanar_edges`), less
    ``invalidated_columns``: columns whose declaration the write itself invalidated
    (#601). The input still declares them, but they must not come back.

    Collection only; :func:`apply_nonplanar_edges` writes the answer back
    after the write, on any rewrite path.
    """
    edges_by_col = declared_nonplanar_edges(input_file, original_metadata)
    if invalidated_columns:
        # Exact, as ``edges.strip_edges`` matches the same ``geo`` keys: ``geom`` and
        # ``GEOM`` are two columns, and reprojecting one says nothing of the other.
        edges_by_col = {k: v for k, v in edges_by_col.items() if k not in invalidated_columns}
    return edges_by_col


def table_nonplanar_edges(table, geometry_column: str | None, edges: str | None) -> dict[str, str]:
    """Map geometry column -> non-planar edges an in-memory table declares.

    The one reader of a table's edges (the repair gate's
    ``geometry_repair.nonplanar_edges_of_arrow_table`` is a view of it). It
    gathers the three carriers -- the caller's ``edges`` for the primary, the
    carried ``geo`` block, each GeoArrow field's own edge type -- and the owner
    weighs them (:func:`~geoparquet_io.core.edges.detect_edges`). The table is
    the only witness the Arrow funnel has, since it never sees the input file.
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

    ``compression_level`` is the level the funnel just wrote the file at; the
    in-place schema fix must keep writing at it, or it silently undoes the
    level of the write it is fixing (unset, the fix falls to the detected
    codec's own default).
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
    """Apply the facade's spatial layout after a writer has chosen its groups.

    The one place a finished file gets the #1146 guarantee: no row group holds
    only unlocated geometry while the file has located rows. Both write funnels
    call it, and so does every other writer that cuts its own row groups --
    ``process simplify``'s streamed pass is one (its output is usually a sorted
    file, whose NULL and EMPTY rows sit last, so an exact multiple of the group
    size flushes them as a covering-less group of their own).

    ``located_row_group_layout`` owns the layout, including the all-unlocated
    exception; the rewrite is streamed one group at a time, and is skipped
    entirely when the layout already holds.

    The caller's row-group facts are passed on, not for the groups written --
    ``_layout`` has the last word on those -- but for the *read*: the rewrite
    sizes its input batches from them, so without them a 2,048-row file would
    be re-read in ``DEFAULT_ROW_GROUP_ROWS``-row batches and the repair would
    cost an order of magnitude more memory than the write it is repairing.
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


def _write_table_with_strategy(strategy, **kwargs) -> None:
    """Give every table strategy the same declared block and surviving KV keys.

    The metadata-only rewrite and data writes use output_schema_metadata's
    key policy. Derived primary stats are invalidated before composition.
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
    with remote_write_context(destination, verbose=kwargs["verbose"]) as (local, _):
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
    # `dict | str | None`, as `parquet_writer.resolve_input_crs` declares it: a
    # caller whose source CRS is unknown passes the PARQUET_UNKNOWN_CRS marker,
    # which is a string, and this function assigns that same marker below.
    input_crs: dict | str | None = None,
    custom_metadata: dict | None = None,
) -> None:
    """
    Write a PyArrow Table to a GeoParquet file with proper metadata.

    ``memory_limit`` caps the DuckDB work of a ``write_strategy`` that writes
    through DuckDB (duckdb-kv, disk-rewrite). Unset, the table is written by
    pyarrow, with no DuckDB statement to bound, so it is not used.

    ``write_strategy`` selects a Table.write strategy through this same door;
    unset uses the ordinary Arrow table writer. Input declarations and layout
    are handled in this funnel for either choice.

    This is the table-centric version for writing GeoParquet files.
    It applies proper GeoParquet metadata and handles compression settings.

    Args:
        table: PyArrow Table to write
        output_file: Path to output file (local path or remote URL)
        geometry_column: Name of geometry column (auto-detected if None)
        compression: Compression type (ZSTD, GZIP, BROTLI, LZ4, SNAPPY, UNCOMPRESSED)
        compression_level: Compression level (varies by format)
        row_group_size_mb: Target row group size in MB
        row_group_rows: Exact number of rows per row group
        geoparquet_version: GeoParquet version to write (1.0, 1.1, 2.0)
        verbose: Whether to print verbose output
        profile: AWS profile name (S3 only, optional)
        edges: Edge interpretation, one of ``edges.EDGES`` (default None = planar).
               Use "spherical" for data from BigQuery or other S2-based sources.
        geo_bbox: Pre-computed [xmin, ymin, xmax, ymax] for the geometry column.
               Pass the RFC 7946 5.2 wrap form (xmin > xmax) for data that
               crosses the antimeridian; None computes a plain extent.
    """
    # A write path: the column name is quoted into the output's metadata and the
    # CRS is written to the output file, so the carried block goes through the
    # shared shape check rather than being indexed raw. `columns: null` used to
    # raise `argument of type 'NoneType' is not iterable` here, and a list-,
    # string- or non-object-entry `columns` a `TypeError` one line later (#947).
    geo_meta = sanitized_carried_geo(table.schema.metadata)

    # The facade's version decision (approved change 10): the table's carried
    # key, else a GeoArrow column with no key is native and writes 2.0 -- what
    # `Table.write` and the file paths already wrote, where this funnel wrote
    # parquet-geo-only. Decided here so no Arrow-side caller writes a table
    # without it.
    geoparquet_version = resolve_output_geoparquet_version(
        geoparquet_version, table=table, verbose=verbose
    )

    # The facade's row-group decision, so an Arrow-side write (arcgis, carto,
    # wfs, bigquery, aggregate, overview) lands on the same number a DuckDB-side
    # one does. Without it these fell through to ParquetWriteSettings' old
    # 100,000 while the COPY paths took DuckDB's 122,880.
    row_group_rows = resolve_row_group_rows(row_group_rows, row_group_size_mb)

    if geometry_column is None:
        geometry_column = primary_geometry_column(table, geo=geo_meta)

    # The same native-encoding witness the query funnel asks (#1438): a version
    # whose carrier is WKB bytes cannot hold a GeoArrow coordinate struct, and
    # nothing in gpio re-encodes one. Auto mode resolved native data to
    # 1.1-geoarrow above, so anything else here is an explicit request.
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
            else crs_of(table, geometry_column=geometry_column, quiet=True)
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

    # "auto" (WriteOptions' default) is this funnel's Arrow writer (#761).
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

    # No AWS_PROFILE env mutation here: the write target inside this block is a
    # local (temp) file, and the upload at the end is credentialed by passing
    # profile= straight through to upload().
    with remote_write_context(output_file, is_directory=False, verbose=verbose) as (
        actual_output,
        is_remote,
    ):
        # Apply GeoParquet metadata if the geometry column exists, or when
        # parquet-geo-only was explicitly requested: that request has to strip a
        # carried geo key whether or not the column survived a projection (#701).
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

        # The DuckDB-query funnel restores edges in `_preserve_edges_after_write`.
        # This is the same step for a table: the block's `edges` and, at 2.0,
        # the GEOGRAPHY logical type, so the two never disagree (#1269).
        # A fallback rewrite keeps the groups just written: the count
        # write_arrow_table resolved, asked again of the same rows (silent).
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
    """Write a PyArrow Table that has no geometry, as plain Parquet.

    ``geoparquet_version`` and ``memory_limit`` are accepted so a
    ``WriteOptions`` expands here whole (``**write.funnel_kwargs()``) and are
    not used: no ``geo`` key is written, so there is no version to choose, and
    pyarrow writes the table, so there is no DuckDB statement to bound.

    The geometry-free sibling of :func:`write_geoparquet_table`, for outputs
    that have no geometry by request -- ``process aggregate`` and
    ``process overview`` with ``--out-geometry none``, a BigQuery table with no
    geography column. Those branches called ``pq.write_table`` themselves and so
    decided the facade's questions for themselves: no ``row_group_size`` (one
    row group for the whole file, #1030), a byte count where a row count goes
    (#1021), the codec unvalidated and the level pyarrow's (#1026).

    It is a separate funnel rather than ``write_geoparquet_table`` with
    ``geometry_column=None``, because that reads ``None`` as "auto-detect by
    name" and would call a plain column named ``geom`` or ``shape`` geometry.
    Here nothing is geometry: no ``geo`` key is written (the facade's fourth
    decision for a geometry-less output), every other file-level key the table
    carries is kept, and a remote output is staged and uploaded.
    """
    # Validated before any staging, so a bad value fails the same way it does
    # on every other write.
    resolve_row_group_rows(row_group_rows, row_group_size_mb)
    with remote_write_context(output_file, is_directory=False, verbose=verbose) as (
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
    """Write a ``process aggregate`` / ``process overview`` result: the door chooses.

    Those commands take ``--out-geometry``, and ``none`` means the output has no
    geometry by request. The answer to "which table door" is the funnel's, so it
    is asked here once: ``none`` goes to :func:`write_plain_parquet_table`, any
    other value to :func:`write_geoparquet_table` with the result's
    ``geometry`` column. Each command used to carry the same ``if`` and both
    calls itself.
    """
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


def _stream_input_metadata(table: pa.Table, *, version: str | None = None) -> dict:
    """Carry every input geometry's CRS and resolved edges before registration.

    The I/O interface passes KV metadata alongside a DuckDB source, whose Arrow
    field types are gone. Fill the description from those fields once, using
    the same block-over-type edge authority as the table write and repair paths.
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
    if geometry_info is None:
        return metadata
    inferred_columns = geometry_info["metadata"]
    # The owner resolves over the geometry columns' own Arrow fields: a
    # non-geometry column that merely has a standard name cannot win, and every
    # inferred column is declared by the block or GeoArrow-typed, so one answers.
    geometry_fields = pa.schema([table.schema.field(name) for name in inferred_columns])
    primary = require_geometry_column(primary_geometry_column(geometry_fields, geo=geo))
    # What each column's field says (its CRS, the "not known" geometry types),
    # the primary's included, is ``geometry_info``; the data's edges, resolved
    # block-over-type, are ``column_edges``. The composer lets whatever the
    # carried block already says win. Edges are recorded, not mapped, for a
    # description: the write at the other end of the pipe maps them to the
    # output's version, so a 2.0 output keeps an ellipsoidal algorithm.
    block = compose_geo_block(
        ArrowTableSource(table),
        GeoBlockOptions(
            geometry_column=primary,
            version=version or version_to_describe(table.schema),
            describe=True,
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
    """
    Read Arrow IPC stream from stdin and write to a temporary parquet file.

    This is a shared utility for commands that need file-based processing
    but want to support stdin input. The caller is responsible for cleanup.

    The stream's ``geo`` metadata is reconciled with the stream's own schema
    before the temp file is written: entries naming a column the stream does not
    carry are dropped, then any derived stat left out is computed from the rows.
    gpio's own producers now carry ``geometry_types``, but a stream can come from
    anywhere, and DuckDB refuses to open a Parquet file whose ``geo`` metadata
    declares a geometry column without it — so closing both gaps here is what
    keeps a pipe readable by the file-based command on the other end (#722).

    Args:
        verbose: Whether to print verbose output

    Returns:
        Path to the temporary parquet file. Caller must delete after use.
    """
    # Registers the GeoArrow extension types process-wide, so a geometry column
    # arriving on the stream as `geoarrow.wkb` is written to the scratch file
    # with its Parquet GEOMETRY/GEOGRAPHY logical type -- and the CRS inside it --
    # rather than demoted to plain `binary`. That scratch file is the witness the
    # write facade then reads the output's version and CRS from (#993), so it has
    # to be lossless with respect to the stream. The registration is global, which
    # is why it happens here rather than being relied on (#1006).
    import geoarrow.pyarrow  # noqa: F401
    import pyarrow.parquet as pq

    from geoparquet_io.core.file_utils import scratch_path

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
        view, _ = planar_view(table)
        return view.replace_schema_metadata(scratch_metadata)

    scratch_schema = prepare(schema.empty_table()).schema
    writer_kwargs = without_geometry_dictionary(
        {}, scratch_schema, sanitized_carried_geo(metadata).get("columns", {})
    )
    temp_path = scratch_path(prefix="gpio_stdin_")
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
