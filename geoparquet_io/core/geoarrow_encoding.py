"""GeoArrow field introspection, and WKB-to-native conversion for 1.1-geoarrow output."""

from __future__ import annotations

from typing import TYPE_CHECKING

from geoparquet_io.core.crs_utils import PARQUET_UNKNOWN_CRS, is_default_crs, is_unknown_type_crs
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


def native_wkb_type(crs: dict | str | None, edges: str | None = None):
    """The ``geoarrow.wkb`` type a 2.0 / parquet-geo-only geometry column is written as.
    ``crs`` must be what the ``geo`` block declares for the column; a default CRS carries none.
    """
    import geoarrow.pyarrow as ga

    geoarrow_type = ga.wkb()
    if is_unknown_type_crs(crs):
        # An unknown CRS is `srid:0` in the type; bare would mean OGC:CRS84.
        geoarrow_type = geoarrow_type.with_crs(PARQUET_UNKNOWN_CRS)
    elif crs and not is_default_crs(crs):
        geoarrow_type = geoarrow_type.with_crs(crs)
    # A column the block declares non-planar is a GEOGRAPHY; typing it a planar
    # GEOMETRY beside `edges: spherical` makes the file disagree with itself.
    if is_nonplanar(edges):
        geoarrow_type = geoarrow_type.with_edge_type(geoarrow_edge_type(edges))
    return geoarrow_type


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

    if input_crs and not is_default_crs(input_crs) and not is_unknown_type_crs(input_crs):
        common = common.with_crs(input_crs)

    encoding = common.extension_name.replace("geoarrow.", "")
    return common, encoding


def wkb_array_to_geoarrow(arr, target_type):
    """Convert a WKB/binary Arrow array to the given native GeoArrow target type."""
    import geoarrow.pyarrow as ga

    return ga.as_geoarrow(ga.as_wkb(arr), type=target_type)
