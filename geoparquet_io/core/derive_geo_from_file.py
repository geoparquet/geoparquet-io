"""Deriving a ``geo`` block from a Parquet file that was written without one."""

from dataclasses import replace

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.crs_utils import (
    NULL_CRS_HINT,
    is_default_crs,
    is_geographic,
    is_unknown_type_crs,
    normalize_projjson_crs,
)
from geoparquet_io.core.duckdb_metadata import (
    get_schema_info,
    native_geo_type,
    parse_geometry_logical_type,
    resolve_crs_reference,
)
from geoparquet_io.core.duckdb_utils import geoarrow_extension, reraise_interrupt
from geoparquet_io.core.edges import (
    declares_edges,
    edges_of,
    geoarrow_type_edges,
    is_nonplanar,
    logical_type_edges,
    set_edges,
)
from geoparquet_io.core.geo_metadata import (
    KEEP_CRS,
    GeoBlockOptions,
    SchemaSource,
    _file_footer_stats,
    _file_stats_many,
    compose_geo_block,
    declared_write_metadata,
    read_raw_geo,
    row_group_geometry_stats,
    sanitized_carried_geo,
    sanitized_carried_geo_of_file,
)
from geoparquet_io.core.geoarrow_encoding import with_parquet_crs
from geoparquet_io.core.geometry_detection import primary_geometry_column
from geoparquet_io.core.logging_config import debug, warn
from geoparquet_io.core.parquet_schema import root_schema_columns


def _geography_edges_from_logical(logical: str) -> str | None:
    """Edges value implied by a native Geography logical type string, None for any other type.

    Defaults to "spherical", the Parquet spec default, when no algorithm is named.
    """
    if native_geo_type(logical) != "GEOGRAPHY":
        return None
    return logical_type_edges(parse_geometry_logical_type(logical))


def _crs_from_geo_logical(logical: str, parquet_file: str) -> tuple[bool, dict | None]:
    """Return ``(present, crs)`` for the CRS a native Geometry/Geography logical type declares.

    Not present means the default CRS. A present ``None`` is unresolvable: write ``"crs": null``.
    """
    parsed = parse_geometry_logical_type(logical) or {}
    raw = parsed.get("crs")
    if raw is None:
        return False, None
    if is_unknown_type_crs(raw):
        # `srid:0` is how the type says "unknown", and null is how the block does.
        return True, None
    crs = resolve_crs_reference(parquet_file, raw)
    if isinstance(crs, dict):
        # An empty native CRS is unset, which on this type is the default.
        return (False, None) if not crs or is_default_crs(crs) else (True, crs)
    warn(
        f"Native geometry type declares a CRS this build cannot resolve to PROJJSON: {crs!r}. "
        "Writing an explicit null CRS (unknown) rather than claiming the OGC:CRS84 default. "
        + NULL_CRS_HINT
    )
    return True, None


def _geo_col_meta_from_stats(pf, col_index: int, logical: str, parquet_file: str) -> dict:
    """Build one geo column metadata dict from a column's native geo statistics."""
    chunks = []
    for rg in range(pf.metadata.num_row_groups):
        stats = pf.metadata.row_group(rg).column(col_index).geo_statistics
        if stats is None:
            continue
        chunks.append(
            {
                "xmin": stats.xmin,
                "ymin": stats.ymin,
                "xmax": stats.xmax,
                "ymax": stats.ymax,
                "zmin": stats.zmin,
                "zmax": stats.zmax,
                "geometry_types": list(stats.geospatial_types or []),
            }
        )
    # Mirror the logical type's CRS: an absent `crs` *means* OGC:CRS84, which would
    # relabel projected coordinates as lon/lat. It also decides how the extents fold.
    crs_present, crs = _crs_from_geo_logical(logical, parquet_file)
    folded = row_group_geometry_stats(chunks, geographic=is_geographic(crs))
    col_meta: dict = {"encoding": "WKB", "geometry_types": folded.geometry_types}
    if folded.bbox is not None:
        col_meta["bbox"] = folded.bbox
    if crs_present:
        col_meta["crs"] = crs
    # A Geography logical type carries edge semantics the geo metadata must not drop.
    edges = _geography_edges_from_logical(logical)
    if edges:
        set_edges(col_meta, edges)
    return col_meta


def _secondary_geometry_names(input_file: str) -> tuple[dict[str, str], dict[str, dict]]:
    """(top-level native columns by logical type string, declared geo-block entries) of an input.

    Nested GEOMETRY leaves do not count. A glob or directory reads its first file's footer.
    """
    native: dict[str, str] = {}
    for column in root_schema_columns(get_schema_info(input_file)):
        logical = column.get("logical_type") or ""
        if native_geo_type(logical) is not None:
            native[column["name"]] = logical
    declared: dict[str, dict] = {}
    try:
        geo_meta = sanitized_carried_geo_of_file(input_file)
    except Exception as e:  # noqa: BLE001 - an unreadable `geo` key leaves the native half
        reraise_interrupt(e)
        debug(f"Could not read the geo block of {input_file}: {e}")
        geo_meta = None
    columns = geo_meta.get("columns") if geo_meta else None
    if isinstance(columns, dict):
        declared = {name: meta for name, meta in columns.items() if isinstance(meta, dict)}
    return native, declared


def _native_secondary_meta(logical: str, declared: dict | None, input_file: str) -> dict:
    """A native secondary's OWN ``crs`` and ``edges``, where its geo entry does not state them.

    An undescribed column gets ``geometry_types: []``: DuckDB refuses a 1.x file without that key.
    """
    col_meta: dict = {}
    if declared is None:
        col_meta["geometry_types"] = []
        declared = {}
    if "crs" not in declared:
        try:
            crs_present, crs = _crs_from_geo_logical(logical, input_file)
        except Exception as e:  # noqa: BLE001 - a malformed CRS is "unknown", not a failed write
            debug(f"Could not resolve the CRS of a native secondary column ({logical}): {e}")
            crs_present, crs = True, None
        if crs_present:
            # DuckDB cannot type a column with a bare id, so it needs the full definition.
            col_meta["crs"] = normalize_projjson_crs(crs, input_file)
    if not declares_edges(declared):
        edges = _geography_edges_from_logical(logical)
        if edges:
            set_edges(col_meta, edges)
    return col_meta


def derive_secondary_geometry_info(
    input_file: str | None,
    primary_column: str,
    output_columns: list[str] | None = None,
    verbose: bool = False,
    native_types: dict[str, str] | None = None,
) -> dict | None:
    """``geometry_info`` for every geometry column beyond ``primary_column``, read off the input.

    An unreadable input derives nothing. ``native_types`` is a fallback; the input's types win.
    """
    native: dict[str, str] = {}
    declared: dict[str, dict] = {}
    if input_file:
        try:
            native, declared = _secondary_geometry_names(input_file)
        except Exception as e:  # noqa: BLE001 - a probe, never the write's failure
            reraise_interrupt(e)
            debug(f"Could not derive secondary geometry columns from {input_file}: {e}")
            return None
    for name, logical in (native_types or {}).items():
        native.setdefault(name, logical)

    metadata: dict[str, dict] = {}
    for name in dict.fromkeys([*native, *declared]):
        if name == primary_column:
            continue
        if output_columns is not None and name not in output_columns:
            continue
        native_logical = native.get(name)
        metadata[name] = (
            _native_secondary_meta(native_logical, declared.get(name), input_file or "")
            if native_logical
            else {}
        )

    if not metadata:
        return None
    secondary = list(metadata)
    if verbose:
        debug(
            f"Derived secondary geometry columns from {input_file or 'the output query'}: {secondary}"
        )
    return {"primary": primary_column, "secondary": secondary, "metadata": metadata}


def _with_primary_column(
    raw_geo: bytes, primary_column: str | None, schema: pa.Schema
) -> dict | None:
    """``raw_geo`` composed to name ``primary_column``, or None if it already does.

    None too when the block is unreadable or has no entry for ``primary_column``.
    """
    geo = read_raw_geo({b"geo": raw_geo}).block
    if geo is None or not isinstance(geo.get("columns"), dict):
        return None
    if (
        primary_column is None
        or primary_column not in geo["columns"]
        or geo.get("primary_column") == primary_column
    ):
        return None
    return compose_geo_block(
        SchemaSource(schema, {b"geo": raw_geo}),
        GeoBlockOptions(
            geometry_column=primary_column,
            primary_column=primary_column,
            version="2.0",
            covering=None,
        ),
    )


def written_geo_block(
    path: str,
    metadata: dict | None,
    options: GeoBlockOptions,
    *,
    memory_limit: str | None = None,
) -> dict:
    """Compose output facts from the written file, without re-running the user's query."""
    schema = with_parquet_crs(pq.read_schema(path), path)
    primary = options.geometry_column
    written = sanitized_carried_geo(schema.metadata)
    names = {
        primary,
        *(written.get("columns") or {}),
        *((options.geometry_info or {}).get("secondary") or []),
    }
    stats = {}
    pending = {}
    for name in sorted(names & set(schema.names)):
        field = schema.field(name)
        geographic = is_nonplanar(
            geoarrow_type_edges(field.type, geoarrow_extension(field)[1])
        ) or is_nonplanar(edges_of((written.get("columns") or {}).get(name)))
        measured = (
            _file_footer_stats(path, name, None, need_bbox=True, geographic=True)
            if geographic
            else None
        )
        if measured is None:
            pending[name] = not geographic
        else:
            stats[name] = {"bbox": measured.bbox, "geometry_types": measured.geometry_types}
    for name, measured in _file_stats_many(path, pending, memory_limit=memory_limit).items():
        stats[name] = {"bbox": measured.bbox, "geometry_types": measured.geometry_types}
    options = replace(
        options,
        stats=dict(sorted(stats.items())),
        encoding=(written.get("columns") or {}).get(primary, {}).get("encoding"),
    )
    return compose_geo_block(SchemaSource(schema, metadata), options)


def derive_v2_geo_metadata(
    output_path: str,
    primary_column: str | None = None,
    *,
    refresh_stats: bool = False,
    memory_limit: str | None = None,
) -> dict | None:
    """The 2.0 ``geo`` block a written file needs, or None if its own is right or none applies.

    DuckDB's V2 writer omits M columns, adds nested fields and takes the first column as primary.
    """
    pf = pq.ParquetFile(output_path)
    try:
        kv = pf.metadata.metadata or {}
        schema = pf.metadata.schema
        native = [
            i for i in range(len(schema)) if native_geo_type(str(schema.column(i).logical_type))
        ]
        geo_cols = {
            i: (schema.column(i).name, str(schema.column(i).logical_type))
            for i in native
            if schema.column(i).path == schema.column(i).name
        }
        carried = sanitized_carried_geo(kv)
        described = set(carried.get("columns") or {})
        complete = {name for name, _ in geo_cols.values()} <= described
        nested = len(geo_cols) < len(native)
        if b"geo" in kv and not (carried and (nested or not complete)):
            if not refresh_stats:
                return _with_primary_column(kv[b"geo"], primary_column, pf.schema_arrow)
            if not carried:
                return None
            primary = primary_column or carried["primary_column"]
            return written_geo_block(
                output_path,
                kv,
                GeoBlockOptions(geometry_column=primary, primary_column=primary, version="2.0"),
                memory_limit=memory_limit,
            )
        if not geo_cols:
            return None

        columns = {
            name: _geo_col_meta_from_stats(pf, i, logical, output_path)
            for i, (name, logical) in geo_cols.items()
        }
        geo_cols_logical = dict(geo_cols.values())

        # Every described column is native, so the resolver's last step always answers. Sorting
        # the columns makes that step an alphabetical tie-break.
        primary = primary_geometry_column(
            [(name, geo_cols_logical[name]) for name in sorted(columns)],
            geo={"primary_column": primary_column} if primary_column else None,
        )
        # Each entry is what its logical type and statistics say. No covering: none can be
        # derived from a logical type.
        if primary is None:
            return None
        declared = columns[primary]
        secondary = [name for name in columns if name != primary]
        # Only what a type and statistics cannot say is carried: an entry may be a nested field's.
        metadata = declared_write_metadata(kv, only=columns) if carried else None
        return compose_geo_block(
            SchemaSource(pf.schema_arrow, metadata),
            GeoBlockOptions(
                geometry_column=primary,
                primary_column=primary,
                version="2.0",
                covering=None,
                column_edges={primary: declared_edge}
                if isinstance(declared_edge := edges_of(declared), str)
                else None,
                crs=declared["crs"] if "crs" in declared else KEEP_CRS,
                stats={primary: {k: declared.get(k) for k in ("bbox", "geometry_types")}},
                geometry_info={"secondary": secondary, "metadata": columns},
            ),
        )
    finally:
        # Release the read handle before the caller writes to the file (Windows
        # refuses to replace a file that is still open).
        pf.close()
