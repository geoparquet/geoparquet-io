"""GeoArrow field introspection, and WKB-to-native conversion for 1.1-geoarrow output."""

from __future__ import annotations

from typing import TYPE_CHECKING

from geoparquet_io.core.arrow_types import _rebuild_array_with_type
from geoparquet_io.core.crs_utils import (
    DEFAULT_CRS_LABEL,
    PARQUET_UNKNOWN_CRS,
    is_default_crs,
    is_unknown_type_crs,
)
from geoparquet_io.core.edges import geoarrow_edge_type, is_nonplanar
from geoparquet_io.core.logging_config import debug

if TYPE_CHECKING:
    import pyarrow as pa


def arrow_extension_name(field: pa.Field) -> str | None:
    """Extension name of a field, from its resolved type or its field metadata, or None.
    Always read both: the shape depends on whether ``geoarrow.pyarrow`` has been imported.
    """
    name = getattr(field.type, "extension_name", None)
    if name is not None:
        return str(name)
    raw = (field.metadata or {}).get(b"ARROW:extension:name")
    return raw.decode("utf-8") if raw else None


# Extension names that mean "this column holds WKB bytes". Only these carry bytes that
# a plain-``binary`` field can hold unchanged.
WKB_EXTENSION_NAMES = frozenset({"geoarrow.wkb", "ogc.wkb"})


def is_geoarrow_extension_field(field: pa.Field) -> bool:
    """True when a field declares any ``geoarrow.*`` extension type, resolved or in metadata.
    Before rewriting a column, ask ``is_wkb_extension_field`` instead.
    """
    name = arrow_extension_name(field)
    return name is not None and name.startswith("geoarrow.")


def stated_crs(crs: dict | str | None) -> dict | str:
    """The CRS a geometry type names for ``crs``: ``srid:0`` if unknown, OGC:CRS84 if None.
    Never leave a type bare: pyarrow writes that to Parquet as OGC:CRS84 before 27, then as srid:0.
    """
    return PARQUET_UNKNOWN_CRS if is_unknown_type_crs(crs) else crs or DEFAULT_CRS_LABEL


def with_stated_crs(geoarrow_type, crs: dict | str | None):
    """``geoarrow_type`` naming :func:`stated_crs`, with every spelling of the default as OGC:CRS84."""
    return geoarrow_type.with_crs(stated_crs(None if is_default_crs(crs) else crs))


def native_wkb_type(crs: dict | str | None, edges: str | None = None):
    """The ``geoarrow.wkb`` type a 2.0 / parquet-geo-only geometry column is written as.
    ``crs`` must be what the ``geo`` block declares for the column.
    """
    import geoarrow.pyarrow as ga

    geoarrow_type = with_stated_crs(ga.wkb(), crs)
    # A column the block declares non-planar is a GEOGRAPHY; typing it a planar
    # GEOMETRY beside `edges: spherical` makes the file disagree with itself.
    if is_nonplanar(edges):
        geoarrow_type = geoarrow_type.with_edge_type(geoarrow_edge_type(edges))
    return geoarrow_type


def bare_wkb_fields(schema: pa.Schema) -> list[str]:
    """Names of the ``geoarrow.wkb`` columns whose registered type names no CRS.
    gpio reads such a type as OGC:CRS84, whatever the pyarrow release makes of it.
    """
    return [
        field.name
        for field in schema
        if is_wkb_extension_field(field) and getattr(field.type, "crs", "") is None
    ]


def with_field_crs(data, crs_by_column: dict):
    """The table, reader or schema with each named ``geoarrow.wkb`` column's type stating that CRS."""
    import pyarrow as pa

    if isinstance(data, pa.RecordBatchReader):
        tables = (with_field_crs(pa.Table.from_batches([b]), crs_by_column) for b in data)
        batches = (batch for table in tables for batch in table.to_batches())
        return pa.RecordBatchReader.from_batches(
            with_field_crs(data.schema, crs_by_column), batches
        )
    for name, crs in crs_by_column.items():
        schema = getattr(data, "schema", data)
        index = schema.get_field_index(name)
        field = schema.field(index).with_type(with_stated_crs(schema.field(index).type, crs))
        if data is schema:
            data = data.set(index, field)
        else:
            column = _rebuild_array_with_type(data.column(index), field.type)
            data = data.set_column(index, field, column)
    return data


def with_parquet_crs(data, parquet_file: str):
    """A read of ``parquet_file`` (table, reader or schema) with the CRS that its Parquet types state.
    pyarrow 27 and later, and DuckDB, leave ``srid:0`` as a type without a CRS.
    """
    from geoparquet_io.core.duckdb_metadata import (
        get_schema_info,
        parse_geometry_logical_type,
        resolve_crs_reference,
    )
    from geoparquet_io.core.file_utils import get_first_parquet_file, is_partition_path
    from geoparquet_io.core.parquet_schema import root_schema_columns

    bare = bare_wkb_fields(getattr(data, "schema", data))
    if not bare:
        return data
    source = get_first_parquet_file(parquet_file) if is_partition_path(parquet_file) else None
    stated = {}
    for column in root_schema_columns(get_schema_info(source or parquet_file)):
        logical_type = parse_geometry_logical_type(column.get("logical_type") or "") or {}
        if column["name"] in bare and (crs := logical_type.get("crs")):
            unknown = is_unknown_type_crs(crs)
            stated[column["name"]] = (
                crs if unknown else resolve_crs_reference(source or parquet_file, crs)
            )
    return with_field_crs(data, stated)


def is_wkb_extension_field(field: pa.Field) -> bool:
    """True when a field declares a WKB extension type; the gate for rewriting it to ``binary``.
    Other GeoArrow types fail that cast, or leave WKT text in a binary column.
    """
    return arrow_extension_name(field) in WKB_EXTENSION_NAMES


# GeoParquet geometry_types base names (including Multi* types) -> geoarrow.pyarrow
# factory attribute names. geometry_type_common handles promotion and unification.
_BASE_NAME_TO_FACTORY = {
    "point": "point",
    "linestring": "linestring",
    "polygon": "polygon",
    "multipoint": "multipoint",
    "multilinestring": "multilinestring",
    "multipolygon": "multipolygon",
}

# geoarrow.types.Dimensions enum values (see Dimensions.value).
_DIM_XY = 1
# Dimension codes that map to a concrete native GeoArrow coordinate layout.
_NATIVE_DIM_CODES = {1, 2, 3, 4}  # XY, XYZ, XYM, XYZM


def _resolve_dimension(dimensions: set[int] | None):
    """Resolve geoarrow dimension codes to ``(dimension_enum, ok)``; None means plain XY.
    ``ok`` is False for mixed or unknown dimensions, and the caller must fall back to WKB.
    """
    if not dimensions:
        return None, True  # unknown -> keep default 2D layout
    if not dimensions.issubset(_NATIVE_DIM_CODES):
        return None, False  # unspecified/unknown dimension -> WKB
    if len(dimensions) > 1:
        return None, False  # mixed XY/XYZ/XYM/XYZM -> WKB (no lossless single type)

    import geoarrow.types as gat

    code = next(iter(dimensions))
    if code == _DIM_XY:
        return None, True
    return gat.Dimensions(code), True


def determine_geoarrow_target_type(
    geometry_types: list[str],
    input_crs: dict | None = None,
):
    """Return (geoarrow_type, encoding_name) for a dataset, or (None, "WKB") if types do not unify.
    The dimension suffixes in ``geometry_types`` matter: dropping them loses Z/M.
    """
    import geoarrow.pyarrow as ga

    from geoparquet_io.core.geo_metadata import geoarrow_dimension, split_zm_suffix

    # One parse per type: the base picks the factory, the suffix the dimension.
    parsed = [split_zm_suffix(g) for g in geometry_types if g]
    base_names = {base.strip().lower() for base, _ in parsed}
    if not base_names or not base_names.issubset(_BASE_NAME_TO_FACTORY):
        return None, "WKB"
    dimensions = {geoarrow_dimension(suffix) for _, suffix in parsed}

    dimension_enum, dimension_ok = _resolve_dimension(dimensions)
    if not dimension_ok:
        debug(f"GeoArrow dimensions not representable as one native type ({dimensions}); using WKB")
        return None, "WKB"

    types = []
    for name in base_names:
        factory = getattr(ga, _BASE_NAME_TO_FACTORY[name])
        types.append(factory())

    try:
        common = types[0] if len(types) == 1 else ga.geometry_type_common(types)
    except (ValueError, TypeError) as exc:  # incompatible mix (e.g. point + polygon)
        debug(f"GeoArrow types not unifiable ({base_names}); falling back to WKB: {exc}")
        return None, "WKB"

    if common.extension_name == "geoarrow.wkb":
        return None, "WKB"

    if dimension_enum is not None:
        common = common.with_dimensions(dimension_enum)

    # A native encoding has no Parquet type, so an unknown CRS stays GeoArrow's own: none named.
    if not is_unknown_type_crs(input_crs):
        common = with_stated_crs(common, input_crs)

    encoding = common.extension_name.replace("geoarrow.", "")
    return common, encoding


def wkb_array_to_geoarrow(arr, target_type):
    """Convert a WKB/binary Arrow array to the given native GeoArrow target type."""
    import geoarrow.pyarrow as ga

    return ga.as_geoarrow(ga.as_wkb(arr), type=target_type)
