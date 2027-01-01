"""GeoParquet metadata for an Arrow table: work it out, attach it, write it."""

import pyarrow as pa

from geoparquet_io.core.arrow_types import _rebuild_array_with_type
from geoparquet_io.core.bbox_structure import _bbox_column_from_covering, bbox_covering_column_for
from geoparquet_io.core.crs_utils import (
    PARQUET_UNKNOWN_CRS,
    UnresolvableCRSError,
    _crs_from_geoarrow_field,
    _format_crs_display,
    crs_of,
    field_type_crs_is_unknown,
    is_default_crs,
    is_empty_crs_value,
    projjson_for_label,
    table_crs_is_unknown,
)
from geoparquet_io.core.duckdb_utils import geoarrow_extension, planar_view
from geoparquet_io.core.edges import (
    declares_edges,
    geoarrow_type_edges,
    is_nonplanar,
    set_edges,
)
from geoparquet_io.core.geo_metadata import (
    DETECT_BBOX_COLUMN,
    GEOPARQUET_VERSIONS,
    SELF_EVIDENT_BBOX_COLUMN,
    ArrowTableSource,
    GeoBlockOptions,
    SchemaSource,
    _bbox_claimed_by_another_column,
    _self_evident_bbox_column,
    compose_geo_block,
    geometry_stats_of,
    geometry_types_of,
    is_bbox_struct_field,
    missing_geometry_types,
    sanitized_carried_geo,
    with_geo_block,
    with_geo_key,
)
from geoparquet_io.core.geoarrow_encoding import (
    bare_wkb_fields,
    is_geoarrow_extension_field,
    is_wkb_extension_field,
    native_wkb_type,
    with_field_crs,
)
from geoparquet_io.core.geometry_detection import primary_geometry_column
from geoparquet_io.core.logging_config import debug
from geoparquet_io.core.parquet_writer import (
    _CARRIED_SCHEMA_METADATA_KEYS_BYTES,
    output_schema_metadata,
    resolve_output_geoparquet_version,
    version_to_describe,
)
from geoparquet_io.core.write_strategies.base import (
    native_geometry_crs,
    resolve_geometry_columns,
    type_crs_for,
)


def _table_bbox_struct_ok(table, column_name: str) -> bool:
    """True when ``column_name`` is a struct column with the bbox fields."""
    try:
        field = table.schema.field(column_name)
    except KeyError:
        return False
    return is_bbox_struct_field(field)


def _detect_bbox_column_from_table(table, verbose: bool = False) -> str | None:
    """The PRIMARY geometry's bbox struct column in an Arrow table, or None.

    Its own ``covering.bbox`` decides; else only the conventional name, if no other column has it.
    """
    geo_meta = sanitized_carried_geo(table.schema.metadata)
    covering_column = _bbox_column_from_covering(geo_meta)
    if covering_column and _table_bbox_struct_ok(table, covering_column):
        if verbose:
            debug(f"Found bbox column from covering metadata: {covering_column}")
        return covering_column

    name = _self_evident_bbox_column(table.schema, verbose)
    if name is None:
        return None
    if _bbox_claimed_by_another_column(geo_meta, name):
        if verbose:
            debug(f"Not reading '{name}' as the primary's bbox: another column's covering names it")
        return None
    return name


def _table_primary(table: pa.Table, geom_col: str) -> str:
    """The table's primary geometry, which an undeclared ``bbox`` belongs to, else ``geom_col``.

    Without a ``geo`` block, a column that only has a geometry's name does not count.
    """
    name = primary_geometry_column(table)
    if name is None:
        return geom_col
    field = table.schema.field(name)
    binary = pa.types.is_binary(field.type) or pa.types.is_large_binary(field.type)
    declared = b"geo" in (table.schema.metadata or {})
    return name if declared or binary or is_geoarrow_extension_field(field) else geom_col


def _table_bbox_column(table: pa.Table, geom_col: str, primary: str | None = None) -> str | None:
    """The bbox column ``geom_col`` declares, else the primary's self-evident ``bbox``.

    The answer ``check_bbox_structure`` gives for a file.
    """
    geo_meta = sanitized_carried_geo(table.schema.metadata)
    names = [bbox_covering_column_for(geo_meta, geom_col)]
    primary = primary or _table_primary(table, geom_col)
    if geom_col == primary and not _bbox_claimed_by_another_column(
        geo_meta, SELF_EVIDENT_BBOX_COLUMN
    ):
        names.append(SELF_EVIDENT_BBOX_COLUMN)
    return next((name for name in names if name and _table_bbox_struct_ok(table, name)), None)


def _strip_geoarrow_to_plain_wkb(table, geometry_column: str, verbose: bool):
    """Convert a geoarrow WKB column to plain binary WKB, as GeoParquet 1.x output needs."""
    import pyarrow as pa

    geom_col = table.column(geometry_column)

    # Matches the resolved Arrow type or an `ARROW:extension:name` in field metadata. WKB
    # only: casting any other geoarrow.* carrier to `binary` fails or mislabels its encoding.
    if not is_wkb_extension_field(table.schema.field(geometry_column)):
        return table  # Already plain binary, or a non-WKB carrier to leave alone

    if verbose:
        debug("v1.x: stripping geoarrow extension type to plain binary WKB")

    # geoarrow.wkb's storage is `large_binary`, so its chunks cannot build a `binary` array
    # directly. `_to_plain_wkb_array` unwraps the extension and narrows the offsets.
    from geoparquet_io.core.write_strategies.arrow_streaming import _to_plain_wkb_array

    try:
        plain_col = _to_plain_wkb_array(geom_col)
        col_index = table.schema.get_field_index(geometry_column)
        # The bare name rebuilds the field, dropping a stale `ARROW:extension:name` that would
        # make DuckDB's COPY write a native Parquet GEOMETRY type into a 1.x file.
        return table.set_column(col_index, geometry_column, plain_col)

    except (TypeError, ValueError, AttributeError, pa.ArrowInvalid) as e:
        if verbose:
            debug(f"Could not strip geoarrow type: {e}")
        return table


def with_stated_type_crs(table, geo_meta: dict | None = None):
    """The table with every bare ``geoarrow.wkb`` type naming its block entry's CRS, or OGC:CRS84.

    For a table handed to pyarrow's writer as it is. ``geo_meta`` replaces the table's own block.
    """
    if geo_meta is None:
        geo_meta = sanitized_carried_geo(table.schema.metadata)
        for name in bare_wkb_fields(table.schema):
            crs_of(table, geometry_column=name)  # for its warning about projected coordinates
    columns = geo_meta.get("columns") or {}
    return with_field_crs(
        table, {name: type_crs_for(columns.get(name)) for name in bare_wkb_fields(table.schema)}
    )


def with_given_crs(table, geometry_column: str, crs: dict | str):
    """The table with ``geometry_column`` stating ``crs``, for one that states none or an unknown one.

    The type and the block both say it. A plain WKB column without a block gets one.
    """
    crs = projjson_for_label(crs) if isinstance(crs, str) else crs
    version = version_to_describe(table.schema)
    if getattr(table.schema.field(geometry_column).type, "extension_name", "").startswith(
        "geoarrow"
    ):
        table = with_field_crs(table, {geometry_column: crs})
        if not sanitized_carried_geo(table.schema.metadata):
            return table
    elif is_default_crs(crs) and not table_crs_is_unknown(table, geometry_column):
        return table  # plain WKB that says nothing is the default
    options = GeoBlockOptions(
        geometry_column=geometry_column, version=version, describe=True, covering=None, crs=crs
    )
    block = compose_geo_block(ArrowTableSource(table), options)
    # DuckDB refuses a block without the key; empty means not known, and a write measures them.
    block["columns"][geometry_column].setdefault("geometry_types", [])
    return with_geo_block(table, block)


def _secondary_crs_from_field(field) -> dict:
    """The ``crs`` key a secondary's GeoArrow type gives its ``geo`` entry.

    ``{"crs": None}`` for an unknown CRS, ``{}`` for the default, otherwise the type's PROJJSON.
    """
    if field_type_crs_is_unknown(field):
        return {"crs": None}
    import pyarrow as pa

    # The type's crs, or on a plain binary field the raw ARROW:extension:metadata.
    crs = _crs_from_geoarrow_field(pa.schema([field]), field.name)
    if is_empty_crs_value(crs):
        return {"crs": None}
    if isinstance(crs, str) and crs.strip().lower().startswith("srid:"):
        from geoparquet_io.core.duckdb_metadata import resolve_crs_reference

        # srid:<N> is the Parquet type's EPSG:<N> (geoarrow_compat keeps it as
        # this text); the reference owner maps it. No file is read for it.
        crs = resolve_crs_reference("", crs)
        if crs is None:  # srid:0, unknown
            return {"crs": None}
    if isinstance(crs, str):
        # Text (AUTH:CODE, PROJJSON, WKT) goes through the label owner, which
        # never reads an init= file; text nothing defines is unknown, not CRS84.
        try:
            crs = projjson_for_label(crs)
        except UnresolvableCRSError:
            return {"crs": None}
    if isinstance(crs, dict) and not is_default_crs(crs):
        return {"crs": crs}
    return {}


def nonplanar_edges_from_schema(schema) -> dict[str, str]:
    """Map each GeoArrow field with non-planar edges to its edges value.

    Reads the field type or extension metadata only, not the ``geo`` block.
    """
    edges_by_col: dict[str, str] = {}
    for field in schema:
        if not is_geoarrow_extension_field(field):
            continue
        edges = geoarrow_type_edges(field.type, geoarrow_extension(field)[1])
        if is_nonplanar(edges):
            edges_by_col[field.name] = edges
    return edges_by_col


def with_planar_edge_types(table, columns=None):
    """The table with each named (default: every) GeoArrow column's edge type set to planar.

    DuckDB refuses non-planar edges on register, so callers must restore them on the written file.
    """
    return planar_view(table, columns=columns)[0]


# Carried keys that describe the column itself, so they survive a transform.
# `bbox` and `covering` do not: a transform can invalidate them.
_DESCRIPTIVE_SECONDARY_KEYS = frozenset(
    {"encoding", "geometry_types", "crs", "edges", "orientation"}
)


def table_geometry_info(
    table, primary_column: str | None, carried_geo: dict | None = None
) -> dict | None:
    """``geometry_info`` read off a table's schema and geo key, or None with no secondary geometry.

    Each secondary keeps its OWN CRS. ``primary_column=None`` includes every geometry field.
    """
    declared = (carried_geo or {}).get("columns") or {}
    metadata: dict[str, dict] = {}
    for field in table.schema:
        if field.name == primary_column:
            continue
        # A column the carried key declares is a geometry column even as plain WKB
        # bytes with no extension name.
        if not is_geoarrow_extension_field(field) and field.name not in declared:
            continue
        declared_meta = declared.get(field.name) or {}
        # Descriptive keys only. Not `bbox` or `covering`: a transform can invalidate them,
        # and the write paths recompute them.
        col_meta = {
            key: value for key, value in declared_meta.items() if key in _DESCRIPTIVE_SECONDARY_KEYS
        }
        # Every 1.x entry needs the key: DuckDB refuses to open a file whose described
        # column has no geometry_types. An empty list means "not known".
        col_meta.setdefault("geometry_types", [])
        if "crs" not in col_meta:
            col_meta.update(_secondary_crs_from_field(field))
        # The schema carries the edge interpretation as well as the CRS: left
        # behind, a spherical secondary came out planar with no warning.
        type_edges = geoarrow_type_edges(field.type, geoarrow_extension(field)[1])
        if not declares_edges(col_meta) and is_nonplanar(type_edges):
            set_edges(col_meta, type_edges)
        metadata[field.name] = col_meta

    if not metadata:
        return None
    return {"primary": primary_column, "secondary": list(metadata), "metadata": metadata}


def _process_geometry_column_for_version(
    table,
    geometry_column: str,
    geoparquet_version: str | None,
    input_crs: dict | str | None,
    verbose: bool,
    *,
    crs_resolved: bool = False,
):
    """Return the table with its geometry column in the carrier ``geoparquet_version`` needs.

    With ``crs_resolved``, ``input_crs=None`` means the spec default; do not read the field's CRS.
    """
    import geoarrow.pyarrow as ga

    try:
        geom_col = table.column(geometry_column)

        if geoparquet_version in ("2.0", "parquet-geo-only"):
            # For v2.0/parquet-geo-only: use geoarrow extension type with CRS
            wkb_arr = ga.as_wkb(geom_col)

            # The type states what the block says, whatever the reader attached. The field's own
            # CRS counts only if unresolved, else it conflicts.
            resolved_crs = input_crs
            if not (crs_resolved or input_crs):
                field = table.schema.field(geometry_column)
                resolved_crs = (
                    PARQUET_UNKNOWN_CRS
                    if field_type_crs_is_unknown(field)
                    else _crs_from_geoarrow_field(table, geometry_column)
                )
            if verbose:
                debug(f"Applying CRS to geometry schema type: {_format_crs_display(resolved_crs)}")
            new_type = native_wkb_type(resolved_crs, geoarrow_type_edges(wkb_arr.type))
            # Always rebuild: geoarrow's WkbType.__eq__ ignores the CRS, so an equality
            # shortcut would skip the case this normalizes.
            wkb_arr = _rebuild_array_with_type(wkb_arr, new_type)

            # Replace geometry column in table
            col_index = table.schema.get_field_index(geometry_column)
            table = table.set_column(col_index, geometry_column, wkb_arr)
        else:
            # v1.x takes plain binary WKB with the CRS only in metadata. Leave a non-WKB geoarrow
            # carrier alone: casting `geoarrow.point` fails and `geoarrow.wkt` is silently wrong.
            if is_wkb_extension_field(table.schema.field(geometry_column)):
                table = _strip_geoarrow_to_plain_wkb(table, geometry_column, verbose)
            elif verbose:
                debug("v1.x: geometry is already plain binary WKB (CRS in metadata only)")

    except (TypeError, ValueError, AttributeError) as e:
        if verbose:
            debug(f"Could not process geometry column: {e}")
        # Continue without conversion - geometry is already WKB

    return table


def _assemble_and_apply_geo_metadata(
    table,
    geo_meta: dict,
    metadata_version: str,
    verbose: bool,
):
    """Apply the finished geo metadata to the table's schema.

    The caller must already have resolved the geometry column's ``crs`` in ``geo_meta``.
    """
    # Drops the input's `pandas`, `ARROW:schema` and `geo:overviews` keys. The `geo` key
    # itself is replaced just below.
    new_metadata = output_schema_metadata(table.schema.metadata, metadata_version)
    table = table.replace_schema_metadata(with_geo_key(new_metadata, geo_meta))

    if verbose:
        debug(f"Applied geo metadata with version {metadata_version}")

    return table


def _strip_geo_metadata_key(table, verbose: bool = False):
    """Drop the input's ``geo``/``ARROW:schema``/``pandas`` keys, keeping other KV.

    For parquet-geo-only output, which must not declare a GeoParquet version.
    """
    existing_metadata = table.schema.metadata
    if not existing_metadata:
        return table

    dropped = [k for k in existing_metadata if k in _CARRIED_SCHEMA_METADATA_KEYS_BYTES]
    if not dropped:
        return table

    new_metadata = {k: v for k, v in existing_metadata.items() if k not in dropped}
    if verbose:
        names = ", ".join(sorted(k.decode("utf-8") for k in dropped))
        debug(f"parquet-geo-only: dropped the input's {names} metadata key(s)")
    return table.replace_schema_metadata(new_metadata)


def _canonicalize_wkb_columns(table, geometry_columns, verbose: bool = False, native_columns=None):
    """Give every 1.x geometry column the canonical plain-``binary`` carrier.

    ``native_columns`` are left as they are. Non-WKB nested carriers are never cast to binary.
    """
    import pyarrow as pa

    from geoparquet_io.core.write_strategies.arrow_streaming import (
        _to_plain_wkb_array,
        canonicalize_wkb_fields,
    )

    target = canonicalize_wkb_fields(
        table.schema, set(geometry_columns), native_columns=set(native_columns or ())
    )
    # check_metadata=True matters: a stale ARROW:extension:name can sit on a field whose
    # type is already plain binary, and the default comparison ignores metadata.
    if target.equals(table.schema, check_metadata=True):
        return table

    for index, field in enumerate(target):
        current = table.schema.field(index)
        if field.equals(current, check_metadata=True):
            continue
        try:
            table = table.set_column(index, field, _to_plain_wkb_array(table.column(index)))
        except (TypeError, ValueError, pa.ArrowInvalid) as e:
            if verbose:
                debug(f"Could not canonicalize WKB carrier for '{field.name}': {e}")
    return table


def _apply_geoparquet_metadata(
    table,
    geometry_column: str | None,
    geoparquet_version: str | None,
    original_metadata: dict | None = None,
    input_crs: dict | str | None = None,
    custom_metadata: dict | None = None,
    verbose: bool = False,
    edges: str | None = None,
    geometry_info: dict | None = None,
    geo_bbox: list[float] | None = None,
    geo_types: list[str] | None = None,
):
    """Apply GeoParquet metadata to a table; version None is detected from its own metadata.

    A ``geo_bbox`` crossing the antimeridian needs the RFC 7946 5.2 wrap form (xmin > xmax).
    """
    # Auto mode: the facade decides from the table's own schema.
    effective_version = resolve_output_geoparquet_version(
        geoparquet_version, table=table, verbose=verbose
    )

    version_config = GEOPARQUET_VERSIONS[effective_version]
    metadata_version = version_config["metadata_version"]
    should_add_geo_metadata = effective_version != "parquet-geo-only"

    if verbose:
        debug(f"Applying GeoParquet metadata for version: {effective_version}")

    # Check if geometry column exists in table
    if geometry_column is None or geometry_column not in table.column_names:
        # An explicit parquet-geo-only request must drop a carried geo key even with nothing
        # to convert: the key names a primary_column the file does not contain.
        if geoparquet_version == "parquet-geo-only":
            if verbose:
                debug(
                    f"Geometry column '{geometry_column}' not found in table; "
                    "dropping carried geo metadata for parquet-geo-only"
                )
            return _strip_geo_metadata_key(table, verbose)
        if verbose:
            debug(f"Geometry column '{geometry_column}' not found in table, skipping metadata")
        return table

    # The table entry points pass no `geometry_info` and no `original_metadata` (a stale geo
    # block must not reach the output), so the table's own key names the secondaries.
    carried_geo = sanitized_carried_geo(original_metadata) or sanitized_carried_geo(
        table.schema.metadata
    )

    # With no carried key, the schema still names the geometry columns: a GeoArrow
    # extension field is one whether or not a `geo` key says so.
    if geometry_info is None:
        geometry_info = table_geometry_info(
            table, geometry_column, sanitized_carried_geo(table.schema.metadata) or carried_geo
        )

    # At 1.1-geoarrow the primary passes through untouched, so the block must declare
    # the native encoding the column already holds, not `WKB`.
    from geoparquet_io.core.write_strategies.base import (
        geoarrow_encoding_of,
        with_declared_primary_encoding,
    )

    geometry_info = with_declared_primary_encoding(
        geometry_info,
        geometry_column,
        geoarrow_encoding_of(
            table.schema,
            geometry_column,
            sanitized_carried_geo(table.schema.metadata) or carried_geo,
        ),
    )

    # Step 1: build the block BEFORE retyping. The native Parquet GEOMETRY types take each
    # column's CRS from its entry, so parquet-geo-only needs it too and drops it below.
    block_args = (
        geometry_column,
        original_metadata,
        input_crs,
        custom_metadata,
        effective_version,
        edges,
        geometry_info,
        verbose,
    )
    geo_meta = _build_geo_block(table, *block_args)

    # A column the block does not name falls back to what the input declared for it.
    declared_crs = dict(carried_geo.get("columns") or {})
    declared_crs.update((geometry_info or {}).get("metadata", {}))
    declared_crs.update(geo_meta.get("columns") or {})
    native_crs = native_geometry_crs(
        effective_version, {"columns": declared_crs}, geometry_column, geometry_info
    )

    # Resolved means an explicit `crs` in the entry, or `input_crs` for the primary. Any other
    # crs-less entry is "unknown", NOT "default", so the field-CRS fallback stays live.
    crs_resolved_columns = {name for name, meta in declared_crs.items() if (meta or {}).get("crs")}
    if input_crs is not None:
        crs_resolved_columns.add(geometry_column)

    # Step 2: retype EVERY geometry column, not just the primary. Each carries its OWN
    # crs: giving a secondary the primary's fails v2_crs_consistency.
    for column in sorted(resolve_geometry_columns(geometry_column, geometry_info, carried_geo)):
        if column not in table.column_names:
            continue
        table = _process_geometry_column_for_version(
            table,
            column,
            effective_version,
            native_crs.get(column),
            verbose,
            # For a resolved column, None means "default by omission", and the field-CRS
            # fallback must not bring back what the block dropped.
            crs_resolved=column in crs_resolved_columns,
        )

    if effective_version in ("1.0", "1.1"):
        table = _canonicalize_wkb_columns(
            table, resolve_geometry_columns(geometry_column, geometry_info, carried_geo), verbose
        )

    # Step 3: Apply the geo metadata (unless parquet-geo-only)
    if not should_add_geo_metadata:
        # The column has a native Parquet GEOMETRY type by now, and a carried 'geo'
        # key could declare a version whose spec forbids that type.
        return _strip_geo_metadata_key(table, verbose)

    # Stats are read off the retyped data, so the block is composed again after step 2.
    need_types = "geometry_types" not in geo_meta["columns"][geometry_column]
    measured: dict = {} if geo_types is None else {"geometry_types": geo_types}
    need_types = need_types and geo_types is None
    if geo_bbox:
        measured["bbox"] = geo_bbox
        if need_types:
            measured["geometry_types"] = geometry_types_of(table, geometry_column, verbose=verbose)
    else:
        stats = geometry_stats_of(table, geometry_column, verbose=verbose)
        if stats.bbox:
            measured["bbox"] = stats.bbox
        if need_types:
            measured["geometry_types"] = stats.geometry_types
    geo_meta = _build_geo_block(
        table,
        *block_args,
        stats={geometry_column: measured},
        measure_missing=lambda block: missing_geometry_types(table, block),
    )

    assert metadata_version is not None
    return _assemble_and_apply_geo_metadata(table, geo_meta, metadata_version, verbose)


def _build_geo_block(
    table,
    geometry_column: str,
    original_metadata: dict | None,
    input_crs: dict | str | None,
    custom_metadata: dict | None,
    effective_version: str,
    edges: str | None,
    geometry_info: dict | None,
    verbose: bool,
    stats: dict | None = None,
    measure_missing=None,
) -> dict:
    """The output's ``geo`` block, composed over the table's schema.

    Covering provenance is ``original_metadata`` when given, else the table's own block.
    """
    if verbose and input_crs and not is_default_crs(input_crs):
        debug(f"Added CRS to geo metadata: {_format_crs_display(input_crs)}")
    return compose_geo_block(
        SchemaSource(table.schema, original_metadata),
        GeoBlockOptions(
            geometry_column=geometry_column,
            version=effective_version,
            covering=DETECT_BBOX_COLUMN,
            covering_provenance=table.schema.metadata,
            custom_metadata=custom_metadata,
            edges=edges,
            crs=input_crs,
            stats=stats,
            geometry_info=geometry_info,
            measure_missing=measure_missing,
            verbose=verbose,
        ),
    )


def _normalize_arrow_large_types(table):
    """Cast large_string to string and large_binary to binary.

    Large types break reading Hive-partitioned datasets and merging schemas across sources.
    """
    import pyarrow as pa

    new_fields = []
    needs_cast = False

    for field in table.schema:
        if pa.types.is_large_string(field.type):
            new_fields.append(pa.field(field.name, pa.string(), field.nullable, field.metadata))
            needs_cast = True
        elif pa.types.is_large_binary(field.type):
            new_fields.append(pa.field(field.name, pa.binary(), field.nullable, field.metadata))
            needs_cast = True
        else:
            new_fields.append(field)

    if not needs_cast:
        return table

    new_schema = pa.schema(new_fields, metadata=table.schema.metadata)
    return table.cast(new_schema)
