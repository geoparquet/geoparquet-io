"""CRS (Coordinate Reference System) utilities for GeoParquet files."""

import hashlib
import json
import os
import re
from functools import lru_cache
from typing import Any

from geoparquet_io.core.bbox_parse import BBox
from geoparquet_io.core.duckdb_utils import (
    describe_query,
    fetch_one,
    parse_duckdb_geo_type,
    quote_identifier,
    sql_literal,
    sql_path,
)
from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.geo_metadata import (
    read_raw_geo,
    sanitized_carried_geo,
    sanitized_carried_geo_of_file,
)
from geoparquet_io.core.geoarrow_compat import srid_crs_as_text
from geoparquet_io.core.geometry_detection import primary_geometry_column
from geoparquet_io.core.logging_config import debug, warn

#: GeoParquet default for an absent CRS key.
DEFAULT_CRS_LABEL = "OGC:CRS84"


class _CrsAbsent:
    """Type of :data:`CRS_ABSENT`. Singleton, falsy, with a readable repr."""

    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __bool__(self) -> bool:
        # Call sites guard with ``if crs:`` all over the codebase; an absent CRS
        # must stay falsy so substituting the sentinel for None cannot flip one.
        return False

    def __repr__(self) -> str:
        return "CRS_ABSENT"


#: Marker for a geometry column with **no** ``crs`` key, which defaults to OGC:CRS84. An
#: explicit ``"crs": null`` means *unknown* and is ``None``; ``.get("crs")`` conflates the two.
CRS_ABSENT = _CrsAbsent()

#: The Parquet GEOMETRY/GEOGRAPHY type's spelling of an unknown CRS, per the GeoParquet 2.0
#: spec. An unset type CRS means OGC:CRS84.
PARQUET_UNKNOWN_CRS = "srid:0"


def is_unknown_type_crs(crs) -> bool:
    """True for the Parquet type's spelling of an unknown CRS, ``srid:0``.
    Write paths pass it as ``input_crs`` so the output says "unknown" instead of defaulting.
    """
    return isinstance(crs, str) and crs.strip().lower() == PARQUET_UNKNOWN_CRS


def crs_from_column_meta(col_meta: dict | None) -> Any:
    """Read a column's ``crs``: :data:`CRS_ABSENT` if the key is missing, ``None`` if it is null.
    Use this, never ``col_meta.get("crs")``, before any CRS comparison helper.
    """
    if not isinstance(col_meta, dict) or "crs" not in col_meta:
        return CRS_ABSENT
    return col_meta["crs"]


def is_empty_crs_value(crs) -> bool:
    """True for a ``crs`` that names nothing (``""``, ``{}``, ``[]``, ``0``), so unknown.
    Do not call it on a Parquet logical type, whose unset CRS means OGC:CRS84.
    """
    if isinstance(crs, str):
        return not crs.strip()
    if isinstance(crs, dict | list):
        return not crs
    if isinstance(crs, int | float) and not isinstance(crs, bool):
        return crs == 0
    return False


def _shown_empty_crs(crs) -> str:
    """An empty ``crs`` as the file spells it: ``""``, ``{}``, ``[]`` or ``0``."""
    return json.dumps(crs)


#: What to do about any unknown CRS (null, empty or ``srid:0``). ``convert
#: reproject`` must accept both flags for every one of them.
UNKNOWN_CRS_HINT = (
    "If you know the CRS of the coordinates, name it with "
    "`gpio convert reproject <input> <output> --src-crs <CRS> --dst-crs EPSG:4326`. "
    "If they are lon/lat WGS84, use `--assume-crs84` instead of `--src-crs`."
)

#: Shared guidance for an empty ``crs`` value.
EMPTY_CRS_HINT = (
    "An empty crs names no CRS, so it is read as unknown, the same as an explicit "
    "null (not the OGC:CRS84 default). " + UNKNOWN_CRS_HINT
)


@lru_cache(maxsize=256)
def _emit_empty_crs_warning(shown: str) -> None:
    """Emit the empty-CRS warning once per distinct value (LRU-bounded)."""
    warn(f"Input has an empty crs value ({shown}). {EMPTY_CRS_HINT}")


def warn_empty_crs_once(crs) -> None:
    """Warn at most once per process for each distinct empty ``crs`` value."""
    _emit_empty_crs_warning(_shown_empty_crs(crs))


#: Authority ids that name the GeoParquet default CRS. They differ only in axis order, and
#: GeoParquet stores (x, y) regardless. Strings, as a PROJJSON ``code`` may be an int or a str.
_CRS84_EQUIVALENT_IDS = frozenset({("OGC", "CRS84"), ("EPSG", "4326")})


def is_crs84_identifier(identifier: tuple[Any, Any] | None) -> bool:
    """True when an ``(authority, code)`` pair names the OGC:CRS84 default; None is False."""
    if not isinstance(identifier, tuple) or len(identifier) != 2:
        return False
    authority, code = identifier
    return (str(authority).upper(), str(code).upper()) in _CRS84_EQUIVALENT_IDS


def _parse_crs_value(crs):
    """Normalize a CRS that may arrive as a PROJJSON string (from a logical type)."""
    if isinstance(crs, str):
        stripped = crs.strip()
        if stripped.startswith("{"):
            try:
                return json.loads(stripped)
            except (ValueError, TypeError):
                return crs
    return crs


def _is_ogc_crs84(crs) -> bool:
    """Check if CRS is OGC:CRS84.
    An absent key (:data:`CRS_ABSENT`) is the default, so True; a null ``crs`` is unknown.
    """
    if crs is CRS_ABSENT:
        return True  # Omitted crs key -> the OGC:CRS84 default

    if crs is None:
        return False  # Explicit crs: null -> unknown CRS, not the default

    if isinstance(crs, dict):
        crs_id = crs.get("id", {})
        if isinstance(crs_id, dict):
            # str() guards against malformed metadata with non-string values
            authority = str(crs_id.get("authority", "")).upper()
            code = str(crs_id.get("code", "")).upper()
            return authority == "OGC" and code == "CRS84"

    return False


def _is_crs84_equivalent(crs) -> bool:
    """True when a declared CRS is OGC:CRS84 or EPSG:4326; GeoParquet stores (x, y) for both.
    :data:`CRS_ABSENT` is the default, so True; ``None`` is an explicit null, so False.
    """
    crs = _parse_crs_value(crs)
    if _is_ogc_crs84(crs):
        return True
    if isinstance(crs, dict):
        crs_id = crs.get("id", {})
        if isinstance(crs_id, dict) and crs_id:
            return is_crs84_identifier((crs_id.get("authority", ""), crs_id.get("code", "")))
        # No id member (allowed in PROJJSON), so compare semantically. Axis order is ignored
        # because GeoParquet fixes coordinate order to (x, y).
        if not _is_projjson_crs(crs):
            return False
        try:
            from pyproj import CRS as PyprojCRS

            return PyprojCRS.from_json_dict(crs).equals(
                PyprojCRS.from_user_input("OGC:CRS84"), ignore_axis_order=True
            )
        except Exception:
            return False
    if isinstance(crs, str):
        return crs.strip().upper() in (
            "OGC:CRS84",
            "EPSG:4326",
            "SRID:4326",
            "URN:OGC:DEF:CRS:OGC:1.3:CRS84",
            "URN:OGC:DEF:CRS:OGC::CRS84",
            "URN:OGC:DEF:CRS:EPSG::4326",
        )
    return False


def _extract_crs_identifier(crs_info):
    """Extract (authority, code) from a PROJJSON dict, "EPSG:CODE" string or URN, or None.
    Code is int for numeric codes, str for non-numeric (e.g., CRS84).
    """
    if isinstance(crs_info, dict):
        if "id" in crs_info:
            crs_id = crs_info["id"]
            if isinstance(crs_id, dict):
                authority = crs_id.get("authority", "").upper()
                code = crs_id.get("code")
                if authority and code:
                    try:
                        return (authority, int(code))
                    except (ValueError, TypeError):
                        return (authority, str(code).upper())
        # A CompoundCRS is deliberately *not* resolved to its horizontal component here: with a
        # height part it is not the default CRS. ``_transform_identifier`` falls back for XY work.
        return None

    if isinstance(crs_info, str):
        crs_str = crs_info.strip().upper()
        if ":" in crs_str and not crs_str.startswith("URN:"):
            parts = crs_str.split(":")
            if len(parts) == 2:
                try:
                    return (parts[0], int(parts[1]))
                except ValueError:
                    return (parts[0], parts[1])
        if crs_str.startswith("URN:OGC:DEF:CRS:"):
            parts = crs_str.split(":")
            if len(parts) >= 7:
                try:
                    return (parts[4], int(parts[-1]))
                except ValueError:
                    return (parts[4], parts[-1])

    return None


# PROJJSON CRS types that describe horizontal (XY) coordinates. A CompoundCRS
# pairs one of these with a VerticalCRS (or another non-horizontal component).
_HORIZONTAL_CRS_TYPES = frozenset(
    {
        "GeodeticCRS",
        "GeographicCRS",
        "ProjectedCRS",
        "BoundCRS",
        "EngineeringCRS",
        "DerivedGeodeticCRS",
        "DerivedGeographicCRS",
        "DerivedProjectedCRS",
    }
)


def horizontal_component(crs: dict) -> dict | None:
    """Return the horizontal component of a PROJJSON CompoundCRS, else None.
    None also when it has more than one, so callers never guess.
    """
    if not isinstance(crs, dict) or crs.get("type") != "CompoundCRS":
        return None
    components = crs.get("components")
    if not isinstance(components, list):
        return None
    horizontal = [
        component
        for component in components
        if isinstance(component, dict) and component.get("type") in _HORIZONTAL_CRS_TYPES
    ]
    if len(horizontal) != 1:
        return None
    return horizontal[0]


def _transform_identifier(crs):
    """``(authority, code)`` for the XY part of ``crs``, for the transform helpers only.
    Falls back to a CompoundCRS's horizontal component, which predicates must not do.
    """
    identifier = _extract_crs_identifier(crs)
    if identifier is not None:
        return identifier
    component = horizontal_component(crs)
    if component is None:
        return None
    return _extract_crs_identifier(component)


def _axis_count(crs) -> int:
    """Number of axes a single (non-compound) PROJJSON CRS declares, or 0."""
    if not isinstance(crs, dict):
        return 0
    axes = crs.get("coordinate_system", {}).get("axis")
    return len(axes) if isinstance(axes, list) else 0


def horizontal_crs(crs):
    """The 2D CRS that describes ``crs``'s coordinates once Z is dropped.
    Anything not compound or three-axis is returned unchanged, by identity.
    """
    component = horizontal_component(crs)
    if component is not None:
        result = dict(component)
        if "$schema" in crs and "$schema" not in result:
            result = {"$schema": crs["$schema"], **result}
        return result
    if _axis_count(crs) == 3 and _is_projjson_crs(crs):
        try:
            from pyproj import CRS as PyprojCRS

            return PyprojCRS.from_json_dict(crs).to_2d().to_json_dict()
        except Exception:
            return crs
    return crs


def is_default_crs(crs):
    """Check if CRS is the default (None, absent, OGC:CRS84 or EPSG:4326), so writers can omit it.
    An empty value (``""``, ``{}``, ``[]``, ``0``) is unknown, not the default, so False.
    """
    if is_empty_crs_value(crs):
        return False
    if not crs:
        return True

    identifier = _extract_crs_identifier(crs)
    if identifier:
        authority, code = identifier
        if authority == "EPSG" and code == 4326:
            return True
        if authority == "OGC" and str(code).upper() == "CRS84":
            return True

    return False


def note_default_crs_normalized(declared) -> None:
    """Note at ``--verbose`` that a declared default ``crs`` is dropped on write.
    Paths that rebuild the ``geo`` block without ``apply_output_crs`` must call it themselves.
    """
    if not declared or not is_default_crs(declared):
        return
    debug(
        "Normalized an explicit default CRS: dropped the geometry column's "
        "`crs` key, which is how GeoParquet spells the OGC:CRS84 / EPSG:4326 "
        "default (the coordinates are unchanged)."
    )


def apply_output_crs(col_meta: dict, input_crs) -> None:
    """Set or clear a column's ``crs`` in place; the default CRS is written by omitting the key.
    None keeps a real or null ``crs``; :data:`PARQUET_UNKNOWN_CRS` writes ``crs: null``.
    """
    # Captured before the pop: the note describes what the input declared.
    declared = col_meta.get("crs")

    if is_unknown_type_crs(input_crs):
        # The source's CRS is unknown: say so, never fall back to the default.
        col_meta["crs"] = None
        return
    if input_crs and not is_default_crs(input_crs):
        col_meta["crs"] = input_crs
        return
    if not input_crs and crs_is_explicitly_null(col_meta):
        # Unknown stays unknown.
        return
    current = col_meta.get("crs")
    if not input_crs and is_empty_crs_value(current):
        # An empty value is unknown too, and null is how to write it.
        col_meta["crs"] = None
        return
    if input_crs or is_default_crs(current):
        col_meta.pop("crs", None)
        note_default_crs_normalized(declared)


#: Shared guidance appended to null-CRS warnings and the validate message.
NULL_CRS_HINT = (
    "An explicit null CRS means the CRS is *unknown* (not the OGC:CRS84 default). "
    + UNKNOWN_CRS_HINT
)

#: How each spelling of an unknown CRS is named in a message.
UNKNOWN_BY_NULL = "an explicit null CRS"
UNKNOWN_BY_EMPTY = "an empty crs value"
UNKNOWN_BY_SRID0 = f"{PARQUET_UNKNOWN_CRS} on its Parquet geometry type"


def unknown_crs_error(reason: str) -> str:
    """The refusal ``convert reproject`` raises for an unknown input CRS.
    ``reason`` is one of the ``UNKNOWN_BY_*`` phrases.
    """
    return (
        f"Input has {reason} (CRS unknown), so there is no source CRS to reproject "
        "from. Re-run with --src-crs <CRS> to name the CRS of the coordinates, or "
        "with --assume-crs84 if they are lon/lat WGS84."
    )


def crs_is_explicitly_null(col_meta: dict) -> bool:
    """Return True only when a geometry column's metadata sets ``crs`` to null, meaning unknown.
    An omitted key is False: it defaults to OGC:CRS84.
    """
    return isinstance(col_meta, dict) and "crs" in col_meta and col_meta["crs"] is None


def geoparquet_crs_is_null(parquet_file) -> bool:
    """Return True if the primary geometry column has an explicit ``crs: null``.
    ``parquet_file`` must be a *raw* path/URL: the footer read escapes it.
    """
    # The reproject paths act on this answer, so read the block through the sanitized decoder.
    geo_meta = sanitized_carried_geo_of_file(parquet_file)
    if not geo_meta:
        return False
    primary_col = primary_geometry_column(parquet_file, geo=geo_meta)
    if primary_col is None:
        return False
    col_meta = geo_meta.get("columns", {}).get(primary_col, {})
    return crs_is_explicitly_null(col_meta)


@lru_cache(maxsize=256)
def _emit_null_crs_warning(key: str) -> None:
    """Emit the null-CRS warning exactly once per ``key`` (LRU-bounded)."""
    warn(f"Input has an explicit null CRS (unknown). {NULL_CRS_HINT}")


def warn_null_crs_once(key: str) -> None:
    """Emit the null-CRS warning once per ``key`` for this process (within a bounded LRU cache)."""
    if key:
        _emit_null_crs_warning(key)


@lru_cache(maxsize=256)
def _emit_srid0_crs_warning(key: str) -> None:
    """Emit the ``srid:0`` warning exactly once per ``key`` (LRU-bounded)."""
    warn(
        f"Input's CRS is unknown ({UNKNOWN_BY_SRID0}), not the OGC:CRS84 default. "
        + UNKNOWN_CRS_HINT
    )


def warn_srid0_crs_once(key: str) -> None:
    """Warn once per ``key`` that a Parquet type's ``srid:0`` makes the CRS unknown."""
    if key:
        _emit_srid0_crs_warning(key)


@lru_cache(maxsize=256)
def _emit_bare_type_warning(geometry_column: str, num_rows: int) -> None:
    """Emit the bare-type warning once per column and row count, which a sort keeps (LRU-bounded)."""
    warn(
        f"The type of geometry column '{geometry_column}' names no CRS, so gpio reads it as "
        "OGC:CRS84, but its coordinates are not lon/lat. Name their CRS, for example with "
        "`Table.reproject(..., source_crs=...)`. If the table comes from `pq.read_table()`, "
        "read the file with `gpio.read()` instead: PyArrow 27 and later drop an unknown CRS."
    )


def _warn_if_bare_type_hides_a_crs(table, geometry_column: str) -> None:
    """Warn when a type that names no CRS holds coordinates that OGC:CRS84 cannot have.
    The coordinates decide: DuckDB returns ordinary lon/lat as the same bare type.
    """
    from geoparquet_io.core.geo_metadata import bounds_of
    from geoparquet_io.core.geoarrow_encoding import bare_wkb_fields

    if not hasattr(table, "slice") or geometry_column not in bare_wkb_fields(table.schema):
        return
    try:
        # shortcut: the first 1000 rows decide; scan all if projected data near 0,0 slips by.
        extent = bounds_of(table.select([geometry_column]).slice(0, 1000), geometry_column)
    except GeoParquetError:  # the write reports an infinite or unreadable geometry
        return
    # 360, not 180 and 90: longitudes from 0 to 360 are ordinary data.
    if extent and max(map(abs, extent)) > 360:
        _emit_bare_type_warning(geometry_column, table.num_rows)


def reset_null_crs_warnings() -> None:
    """Clear the null, empty, bare-type, ``srid:0`` and rebuilt-CRS warn-once caches. Intended for tests."""
    _emit_null_crs_warning.cache_clear()
    _emit_empty_crs_warning.cache_clear()
    _emit_srid0_crs_warning.cache_clear()
    _emit_bare_type_warning.cache_clear()
    _emit_rebuilt_crs_warning.cache_clear()


# CRS type values allowed by the PROJJSON v0.7 schema's "crs" definition. validate.py reads
# the same set, so a CRS gpio writes also validates.
PROJJSON_CRS_TYPES = frozenset(
    {
        "GeodeticCRS",
        "GeographicCRS",
        "ProjectedCRS",
        "VerticalCRS",
        "CompoundCRS",
        "BoundCRS",
        "EngineeringCRS",
        "ParametricCRS",
        "TemporalCRS",
        "DerivedGeodeticCRS",
        "DerivedGeographicCRS",
        "DerivedProjectedCRS",
        "DerivedVerticalCRS",
        "DerivedEngineeringCRS",
        "DerivedParametricCRS",
        "DerivedTemporalCRS",
    }
)


def _is_projjson_crs(value: object) -> bool:
    """Whether ``value`` is a PROJJSON CRS object, the only dict pyproj may be handed.
    From a dict with ``proj`` or ``init``, PROJ would open the file an untrusted ``init`` names.
    """
    if not isinstance(value, dict) or not isinstance(value.get("type"), str):
        return False
    return value["type"] in PROJJSON_CRS_TYPES and not {"proj", "init"} & value.keys()


# PROJJSON members that define a CRS rather than identify or annotate it. A type-less dict
# carrying any of these is not repaired from its id, which the body may contradict.
_CRS_DEFINING_MEMBERS = frozenset(
    {"datum", "datum_ensemble", "coordinate_system", "base_crs", "conversion", "components"}
)


def _projjson_authority_code(crs: dict) -> tuple[str, str] | None:
    """Return the ``(authority, code)`` of a PROJJSON ``id`` member, if it has one."""
    crs_id = crs.get("id")
    if not isinstance(crs_id, dict):
        return None
    authority = crs_id.get("authority")
    code = crs_id.get("code")
    if authority in (None, "") or code in (None, ""):
        return None
    return str(authority), str(code)


@lru_cache(maxsize=64)
def _projjson_from_authority(authority: str, code: str) -> str | None:
    """Canonical PROJJSON (as a JSON string, for caching) for an authority code."""
    try:
        from pyproj import CRS

        return json.dumps(CRS.from_authority(authority, code).to_json_dict())
    except Exception:  # unknown authority/code, or no PROJ database entry
        return None


@lru_cache(maxsize=256)
def _emit_rebuilt_crs_warning(described: str, rebuilt_from: str) -> None:
    """Emit the rebuilt-CRS warning once per CRS: a partitioning asks again for every file."""
    warn(f'CRS ({described}) carries no PROJJSON "type" member; rebuilt it from {rebuilt_from}')


def normalize_projjson_crs(crs, source_description: str):
    """Return a CRS that is valid PROJJSON, repairing or rejecting one that is not.
    Repairs only a missing ``type`` when the ``id`` resolves; ``source_description`` is for errors.
    """

    if not isinstance(crs, dict):
        return crs

    crs_type = crs.get("type")
    if isinstance(crs_type, str) and crs_type in PROJJSON_CRS_TYPES:
        return crs

    authority_code = _projjson_authority_code(crs)
    name = crs.get("name")
    described = f"{authority_code[0]}:{authority_code[1]}" if authority_code else "no id"
    if name:
        described = f"{described}, name {name!r}"

    # Rebuilding from the id is only safe when the id is all the dict carries: a body with its
    # own definition may contradict it, and replacing it would silently relabel the data.
    defining_members = _CRS_DEFINING_MEMBERS.intersection(crs)
    if crs_type is None and authority_code is not None and not defining_members:
        repaired = _projjson_from_authority(*authority_code)
        if repaired is not None:
            _emit_rebuilt_crs_warning(described, ":".join(authority_code))
            return json.loads(repaired)

    if crs_type is None and defining_members:
        problem = (
            'is missing the required PROJJSON "type" member, and carries its own '
            f"CRS definition ({', '.join(sorted(defining_members))}) that gpio "
            "will not overwrite from the id"
        )
    elif crs_type is None:
        problem = 'is missing the required PROJJSON "type" member'
    else:
        problem = f"has unknown PROJJSON type {crs_type!r}"
    raise GeoParquetError(
        f"CRS in {source_description} {problem} ({described}), and could not be "
        "repaired from its identifier. Writing it through would produce a "
        "GeoParquet file that 'gpio check spec' rejects. Fix the CRS in the "
        "input, or re-export it from a tool that writes valid PROJJSON."
    )


def _validate_projjson(crs: dict) -> bool:
    """Validate that a CRS dict has the expected PROJJSON structure."""
    if not isinstance(crs, dict):
        return False
    if "$schema" not in crs and "type" not in crs and "id" not in crs:
        return False
    return True


def _wrap_query_with_crs(
    query: str,
    geometry_column: str | None,
    input_crs: dict | str | None,
    geoparquet_version: str | None = None,
) -> str:
    """Wrap query with ST_SetCRS() so DuckDB writes CRS into the Parquet schema natively.
    ``srid:0`` is set only for 2.0 and parquet-geo-only output: DuckDB's 1.x writer rejects it.
    """
    if is_unknown_type_crs(input_crs):
        if not geometry_column or geoparquet_version not in ("2.0", "parquet-geo-only"):
            return query
        col = quote_identifier(geometry_column)
        return f"""
        SELECT * REPLACE (ST_SetCRS({col}, '{PARQUET_UNKNOWN_CRS}') AS {col})
        FROM ({query})
    """
    if not input_crs or is_default_crs(input_crs):
        return query

    if not geometry_column:
        raise ValueError(
            "geometry_column is required when input_crs is specified — "
            "cannot apply CRS without a geometry column"
        )

    if not _validate_projjson(input_crs):
        warn("input_crs does not look like valid PROJJSON — skipping CRS application")
        return query

    crs_json = sql_literal(json.dumps(input_crs))
    return f"""
        SELECT * REPLACE (ST_SetCRS({quote_identifier(geometry_column)}, {crs_json}) AS {quote_identifier(geometry_column)})
        FROM ({query})
    """


def _crs_of_table(
    table, geometry_column: str | None = None, *, quiet: bool = False, fallback: bool = False
):
    """Return the CRS of ``geometry_column`` in a pyarrow table or schema, as stated.
    The block is sanitized first, because the answer decides how an output is keyed.
    """

    schema = getattr(table, "schema", table)
    geo_meta = sanitized_carried_geo(schema.metadata)
    columns = geo_meta.get("columns", {})
    col = geometry_column or primary_geometry_column(table, geo=geo_meta)
    if col is None:
        return None
    col_meta = columns.get(col, {})
    if entry_crs_is_unknown(col_meta):
        if crs_is_explicitly_null(col_meta) and not quiet and b"geo" in (schema.metadata or {}):
            digest = hashlib.sha1(schema.metadata[b"geo"], usedforsecurity=False)
            warn_null_crs_once(f"table:{digest.hexdigest()}")
        return None
    crs = col_meta["crs"] if "crs" in col_meta else _crs_from_geoarrow_field(table, col)
    if not quiet and _table_unknown_by_field_only(table, geo_meta, col):
        warn_srid0_crs_once(f"table:{col}:{id(table)}")
    if crs is None and not quiet and not fallback:
        _warn_if_bare_type_hides_a_crs(table, col)
    if isinstance(crs, str) and _is_srid_text(crs) and not is_unknown_type_crs(crs):
        from geoparquet_io.core.duckdb_metadata import resolve_crs_reference

        crs = resolve_crs_reference("", crs)  # as for a file's Parquet type
    if is_empty_crs_value(crs):
        warn_empty_crs_once(crs)
        return None
    # What the table states, a stated default included; None for unstated and for an explicit null.
    return crs or None


def crs_of(source, verbose=False, geometry_column=None, *, quiet=False, fallback=False):
    """The CRS of a RAW Parquet path or Arrow table's primary geometry column: ``geo``, then type.
    ``None``: null, unnamed or file default. ``fallback``: the caller has a CRS for an unnamed one.
    """
    if isinstance(source, os.PathLike):
        source = os.fspath(source)
    import pyarrow as pa

    if isinstance(source, pa.Schema):
        return _crs_of_table(source, geometry_column, quiet=quiet)
    if hasattr(source, "schema") and hasattr(source, "column_names"):
        return _crs_of_table(source, geometry_column, quiet=quiet, fallback=fallback)
    return _crs_of_file(source, verbose, geometry_column, quiet=quiet)


def _crs_from_geo_block(
    parquet_file, geometry_column: str | None = None, *, quiet: bool = False
) -> tuple[dict | str | None, str | None, bool, Any]:
    """``(crs, column, stated, raw)`` as the file's sanitized ``geo`` block states them.
    ``crs`` is None for a missing block, the default and null alike; ``raw`` tells them apart.
    """
    geo_meta = sanitized_carried_geo_of_file(parquet_file)
    if not geo_meta:
        return None, None, False, None
    columns = geo_meta.get("columns", {})
    if geometry_column is not None and geometry_column in columns:
        col = geometry_column
    else:
        col = primary_geometry_column(parquet_file, geo=geo_meta)
    if col not in columns:
        return None, col, False, None
    if crs_is_explicitly_null(columns[col]) and not quiet:
        warn_null_crs_once(str(parquet_file))
    crs = columns[col].get("crs")
    stated = "crs" in columns[col]
    return (crs if crs and not is_default_crs(crs) else None), col, stated, crs


def _block_omits_requested_column(
    parquet_file, block_col: str | None, requested: str | None
) -> bool:
    """True when a ``geo`` block exists, skips ``requested``, and the schema has it.
    Only then does the block's answer belong to another column.
    """
    if requested is None or block_col is None or block_col == requested:
        return False
    from geoparquet_io.core.duckdb_metadata import get_schema_info
    from geoparquet_io.core.parquet_schema import root_schema_index

    return root_schema_index(get_schema_info(parquet_file), requested) is not None


def _native_type_crs_value(parquet_file, column: str | None = None):
    """The raw CRS the primary's Parquet GEOMETRY/GEOGRAPHY type names, or ``None``.

    ``None`` when the column has no native type or its type names no CRS.
    """
    from geoparquet_io.core.duckdb_metadata import (
        get_schema_info,
        is_geometry_column,
        parse_geometry_logical_type,
    )
    from geoparquet_io.core.parquet_schema import root_schema_columns, root_schema_index

    schema_info = get_schema_info(parquet_file)
    root_columns = root_schema_columns(schema_info)
    # ``column`` (a block's primary, or the caller's) wins when the file has it.
    target = primary_geometry_column(
        [(col["name"], col.get("logical_type")) for col in root_columns],
        geo={"primary_column": column} if column is not None else None,
    )
    index = root_schema_index(schema_info, target)
    entry = schema_info[index] if index is not None else None
    if entry is None or not is_geometry_column(entry.get("logical_type")):
        return None
    parsed = parse_geometry_logical_type(entry.get("logical_type") or "")
    return parsed.get("crs") if parsed else None


def _crs_from_native_geo_type(
    parquet_file, column: str | None = None
) -> tuple[dict | str | None, bool]:
    """``(crs, unknown)`` from the primary's Parquet GEOMETRY/GEOGRAPHY logical type.
    ``unknown`` is True for ``srid:0`` only, which is never a CRS to carry and never lon/lat.
    """
    from geoparquet_io.core.duckdb_metadata import resolve_crs_reference

    raw = _native_type_crs_value(parquet_file, column)
    if raw is None or is_unknown_type_crs(raw):
        return None, raw is not None
    crs = resolve_crs_reference(parquet_file, raw)
    return (crs if crs and not is_default_crs(crs) else None), False


def entry_crs_is_unknown(col_meta: dict | None, type_crs=None) -> bool:
    """True when a geometry column's CRS is unknown. The one rule for it.
    A present ``crs`` key decides (null or empty is unknown); else a type CRS of ``srid:0`` does.
    """
    if isinstance(col_meta, dict) and "crs" in col_meta:
        crs = col_meta["crs"]
        return crs is None or is_empty_crs_value(crs)
    return is_unknown_type_crs(type_crs)


def _unknown_reason_of_entry(col_meta: dict, raw_entry: dict | None = None) -> str | None:
    """Why a ``geo`` column entry's ``crs`` is unknown, or ``None`` when it is not.
    Sanitizing turns ``{}`` into ``null``; ``raw_entry`` lets the message name an empty value.
    """
    if not entry_crs_is_unknown(col_meta):
        return None
    for entry in (raw_entry, col_meta):
        if isinstance(entry, dict) and is_empty_crs_value(entry.get("crs")):
            return UNKNOWN_BY_EMPTY
    return UNKNOWN_BY_NULL


def _raw_column_entry(raw_geo, col: str) -> dict | None:
    """The unsanitized ``geo`` entry for ``col``, or ``None`` when it is malformed."""
    columns = raw_geo.get("columns") if isinstance(raw_geo, dict) else None
    entry = columns.get(col) if isinstance(columns, dict) else None
    return entry if isinstance(entry, dict) else None


def unknown_crs_reason(parquet_file, geometry_column: str | None = None) -> str | None:
    """Why a RAW path's primary geometry CRS is unknown (an ``UNKNOWN_BY_*`` phrase), else ``None``.
    The ``geo`` block's ``crs`` key decides; without one, a Parquet type of ``srid:0`` does.
    """
    from geoparquet_io.core.duckdb_metadata import get_kv_metadata

    # The raw entry is asked too: an empty crs reads as null once sanitized.
    kv = get_kv_metadata(str(parquet_file))
    raw_geo = read_raw_geo(kv).value
    # An explicit unknown already answers this predicate. Inspect it before
    # sanitizing so a read-only check does not emit a write-path warning.
    raw_entry = _raw_column_entry(raw_geo, geometry_column)
    if entry_crs_is_unknown(raw_entry):
        return _unknown_reason_of_entry(raw_entry)
    geo_meta = sanitized_carried_geo(kv, source=str(parquet_file))
    columns = geo_meta.get("columns") or {}
    col = geometry_column if geometry_column in columns else None
    if col is None and columns:
        col = primary_geometry_column(parquet_file, geo=geo_meta)
    target = geometry_column
    if col in columns and not _block_omits_requested_column(parquet_file, col, geometry_column):
        if "crs" in columns[col]:
            return _unknown_reason_of_entry(columns[col], _raw_column_entry(raw_geo, col))
        target = col
    if is_unknown_type_crs(_native_type_crs_value(parquet_file, target)):
        return UNKNOWN_BY_SRID0
    return None


def source_crs_is_unknown(parquet_file, geometry_column: str | None = None) -> bool:
    """True when :func:`unknown_crs_reason` finds the file's CRS unknown."""
    return unknown_crs_reason(parquet_file, geometry_column) is not None


def table_crs_is_unknown(table, geometry_column: str | None) -> bool:
    """:func:`source_crs_is_unknown` for an in-memory Arrow table.
    With no ``crs`` key in the ``geo`` entry, the field's GeoArrow crs decides (``srid:0``).
    """
    if not geometry_column or geometry_column not in table.schema.names:
        return False
    geo_meta = sanitized_carried_geo(table.schema.metadata)
    col_meta = ((geo_meta or {}).get("columns") or {}).get(geometry_column)
    if isinstance(col_meta, dict) and "crs" in col_meta:
        return entry_crs_is_unknown(col_meta)
    return field_type_crs_is_unknown(table.schema.field(geometry_column))


def field_type_crs_is_unknown(field) -> bool:
    """Whether a GeoArrow field's crs is ``srid:0``, on the type or in raw metadata."""
    if is_unknown_type_crs(getattr(getattr(field.type, "crs", None), "_crs", None)):
        return True
    raw = getattr(field.type, "extension_metadata", None) or (field.metadata or {}).get(
        b"ARROW:extension:metadata"
    )
    if not raw:
        return False
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return False
    return isinstance(parsed, dict) and is_unknown_type_crs(srid_crs_as_text(parsed).get("crs"))


def _block_names_the_default(raw) -> bool:
    """True when a ``geo`` entry's ``crs`` explicitly names OGC:CRS84 / EPSG:4326."""
    return raw is not None and not is_empty_crs_value(raw) and is_default_crs(raw)


def _crs_sources_disagree(geo_block_crs, native_crs) -> bool:
    """True only when both sources name a CRS and the two are demonstrably different.
    Silent when neither has an id: two PROJJSON texts can render the same CRS.
    """
    left = crs_authority_code(geo_block_crs)
    right = crs_authority_code(native_crs)
    if left and right:
        return left != right
    if not (left or right) or not (geo_block_crs and native_crs):
        return False
    left_crs, right_crs = load_crs(geo_block_crs), load_crs(native_crs)
    if left_crs is None or right_crs is None:
        return False
    return not left_crs.equals(right_crs, ignore_axis_order=True)


@lru_cache(maxsize=256)
def _emit_crs_disagreement_warning(key: str, winner: str, loser: str) -> None:
    """Emit the two-sources-disagree warning exactly once per ``key`` (LRU-bounded)."""
    # Say what was read and which half won, not what the output will hold: some callers
    # reproject, and the GDAL writers write no `geo` block at all.
    warn(
        f"{key}: the geo metadata says the CRS is {winner} but the Parquet geometry "
        f"logical type says {loser}. Using {winner}, per the documented preference "
        "for the geo metadata; the coordinates themselves are read as-is. "
        "Run `gpio check spec` on the input and fix whichever half is wrong."
    )


def reset_crs_disagreement_warnings() -> None:
    """Clear the disagreement warn-once dedup cache. Intended for tests."""
    _emit_crs_disagreement_warning.cache_clear()


def _crs_of_file(parquet_file, verbose=False, geometry_column=None, *, quiet=False):
    """The CRS (as PROJJSON dict) of a RAW Parquet path's primary geometry column.
    ``None`` stands for the default. ``quiet`` drops the null, srid:0 and disagreement warnings.
    """
    geo_block_crs, block_col, block_stated, block_raw = _crs_from_geo_block(
        parquet_file, geometry_column, quiet=quiet
    )
    if _block_omits_requested_column(parquet_file, block_col, geometry_column):
        # The block answered for its primary, not for the column asked about.
        # It says nothing about that column, so its native type is the answer.
        geo_block_crs, block_col, block_stated, block_raw = None, geometry_column, False, None
    # Compare like with like: hold the block's answer against that same column's logical type,
    # or a second geometry column in another CRS makes a valid file look contradictory.
    native_crs, type_unknown = _crs_from_native_geo_type(
        parquet_file, column=block_col or geometry_column
    )

    if geo_block_crs is not None:
        if not quiet and _crs_sources_disagree(geo_block_crs, native_crs):
            _emit_crs_disagreement_warning(
                str(parquet_file),
                _format_crs_display(geo_block_crs),
                _format_crs_display(native_crs),
            )
        if verbose:
            debug(f"Found CRS in GeoParquet metadata: {_format_crs_display(geo_block_crs)}")
        return geo_block_crs

    if native_crs is not None and _block_names_the_default(block_raw):
        # The block names the default on purpose and the type says something else. The block wins,
        # so the type's answer must not be read as "the block had nothing to say".
        if not quiet:
            _emit_crs_disagreement_warning(
                str(parquet_file), _format_crs_display(block_raw), _format_crs_display(native_crs)
            )
        return None

    if block_stated:
        return None

    if native_crs is not None:
        if verbose:
            debug(f"Found CRS in Parquet geo type: {_format_crs_display(native_crs)}")
        return native_crs

    if type_unknown and not block_stated and not quiet:
        # `srid:0` is the only word on this column, and it says "unknown". The caller gets
        # None like any other no-CRS answer, so say it here.
        warn_srid0_crs_once(str(parquet_file))
    return None


def _detect_crs_from_filegdb(gdb_path, con, verbose=False):
    """Detect CRS from a FileGDB directory by iterating internal .gdbtable files."""
    gdb_path = gdb_path.rstrip("/\\")

    if not os.path.isdir(gdb_path):
        return None

    try:
        gdbtable_files = sorted(
            [f for f in os.listdir(gdb_path) if f.endswith(".gdbtable")],
            reverse=True,
        )
    except OSError:
        return None

    for gdbtable_file in gdbtable_files:
        gdbtable_path = os.path.join(gdb_path, gdbtable_file)
        try:
            result = fetch_one(
                con.execute(f"""
                SELECT * FROM ST_Read_Meta({sql_path(gdbtable_path)})
            """)
            )

            if not result or not result[3]:
                continue

            for layer in result[3]:
                layer_name = layer.get("name", "")
                if layer_name.startswith("GDB_"):
                    continue

                geometry_fields = layer.get("geometry_fields", [])
                if not geometry_fields:
                    continue

                crs_info = geometry_fields[0].get("crs", {})

                projjson_str = crs_info.get("projjson")
                if projjson_str:
                    crs = json.loads(projjson_str)
                    if verbose:
                        debug(
                            f"Found CRS in FileGDB layer '{layer_name}': {_format_crs_display(crs)}"
                        )
                    return crs

                auth_name = crs_info.get("auth_name")
                auth_code = crs_info.get("auth_code")
                if auth_name and auth_code:
                    crs = {"id": {"authority": auth_name, "code": int(auth_code)}}
                    if verbose:
                        debug(f"Found CRS in FileGDB layer '{layer_name}': {auth_name}:{auth_code}")
                    return crs

        except Exception:
            continue

    return None


def _crs_from_read_type(input_file, con):
    """The CRS in the type of ``ST_Read``'s geometry column, or None.
    ``ST_Read_Meta`` refuses a layer with a non-UTF-8 field name; ISO-8859-1 binds any bytes.
    """
    try:
        described = describe_query(
            con,
            f"SELECT * FROM ST_Read({sql_path(input_file)}, open_options=['ENCODING=ISO-8859-1'])",
        )
    except Exception:
        return None
    for _, column_type in described:
        parsed = parse_duckdb_geo_type(column_type)
        if parsed is None or parsed[0] != "GEOMETRY" or not parsed[1]:
            continue
        value = parsed[1]
        if not value.startswith("{"):
            try:
                return projjson_for_label(value)
            except UnresolvableCRSError:
                # Runs inside the caller's handler: a raise would skip the FileGDB fallback.
                # The caller refuses a spatial file with no CRS.
                return None
        try:
            return json.loads(value)
        except ValueError:
            # Runs inside the caller's handler, so a raise here would skip the
            # FileGDB fallback and abort the conversion.
            return None
    return None


def detect_crs_from_spatial_file(input_file, con, verbose=False):
    """Detect CRS from a spatial file (GeoJSON, GPKG, Shapefile, FileGDB)."""
    try:
        result = fetch_one(
            con.execute(f"""
            SELECT * FROM ST_Read_Meta({sql_path(input_file)})
        """)
        )

        if result:
            layers = result[3]
            if layers and len(layers) > 0:
                layer = layers[0]
                geometry_fields = layer.get("geometry_fields", [])
                if geometry_fields:
                    crs_info = geometry_fields[0].get("crs", {})
                    projjson_str = crs_info.get("projjson")
                    if projjson_str:
                        crs = json.loads(projjson_str)
                        if verbose:
                            debug(f"Found CRS in spatial file: {_format_crs_display(crs)}")
                        return crs
                    auth_name = crs_info.get("auth_name")
                    auth_code = crs_info.get("auth_code")
                    if auth_name and auth_code:
                        crs = projjson_for_label(f"{auth_name}:{auth_code}")
                        if verbose:
                            debug(f"Found CRS: {auth_name}:{auth_code}")
                        return crs
    except Exception as e:
        if verbose:
            warn(f"Could not detect CRS from spatial file: {e}")
        crs = _crs_from_read_type(input_file, con)
        if crs is not None:
            return crs

    if input_file.rstrip("/\\").lower().endswith(".gdb"):
        if verbose:
            debug("ST_Read_Meta returned empty for FileGDB, trying workaround...")
        return _detect_crs_from_filegdb(input_file, con, verbose)

    return None


def _format_crs_display(crs):
    """Format CRS for display (extract EPSG code if possible)."""
    if not crs:
        return "None"
    identifier = _extract_crs_identifier(crs)
    if identifier:
        return f"{identifier[0]}:{identifier[1]}"
    return str(crs)[:50] + "..." if len(str(crs)) > 50 else str(crs)


def get_crs_display_name(crs_info: dict | str | None) -> str:
    """Get human-readable CRS name with authority code."""
    if crs_info is CRS_ABSENT:
        return "OGC:CRS84 (default)"

    # An explicit ``"crs": null`` means the CRS is *unknown*, not the default. Calling it
    # OGC:CRS84 here would contradict the validation failure this string explains.
    if crs_info is None:
        return "null (CRS unknown)"

    if isinstance(crs_info, str):
        return crs_info

    if isinstance(crs_info, dict):
        name = crs_info.get("name", "")
        crs_id = crs_info.get("id", {})
        if isinstance(crs_id, dict):
            authority = crs_id.get("authority", "EPSG")
            code = crs_id.get("code")
            if code:
                return f"{name} ({authority}:{code})" if name else f"{authority}:{code}"
        if name:
            return name
        return "PROJJSON object"

    return "unknown"


#: The EPSG code in every spelling a CRS label takes: short form, OGC URN, the ``urn:EPSG:def``
#: form OWSLib writes, OGC and GML URLs, and the horizontal part of a compound URN.
_EPSG_LABEL = re.compile(r"(?:^|[:/,])EPSG[^,]*?[:/#]([0-9]{1,9})\s*(?:,|$)", re.IGNORECASE)

#: A label longer than this is not a CRS name. It is never parsed.
_MAX_CRS_LABEL_CHARS = 1024

#: The WMS-style ``CRS:84`` label, which pyproj does not read.
_CRS_84_LABEL = re.compile(r"^\s*CRS:84\s*$", re.IGNORECASE)

#: An OGC URL or URN, such as ``http://www.opengis.net/def/crs/ESRI/0/102100``.
_OGC_CRS_NAME = re.compile(
    r"^(?:https?://(?:www\.)?opengis\.net/def/crs/|urn:ogc:def:crs:)"
    r"([^/:,]+)(?:[/:][^/:,]*)?[/:]([^/:,]+)$",
    re.IGNORECASE,
)


#: Codes EPSG does not define that name Web Mercator: Google's 900913 and Esri's WKIDs.
#: For numeric codes read off a service; a label is read as written.
_WEB_MERCATOR_ALIASES = {900913: 3857, 102100: 3857, 102113: 3785}


def canonical_crs_code(code: int) -> int:
    """The EPSG code a service's numeric CRS code stands for (Web Mercator aliases mapped)."""
    return _WEB_MERCATOR_ALIASES.get(code, code)


def _label_too_long(text: str) -> bool:
    """A label longer than a CRS name that is not a WKT or JSON body: never parsed."""
    return len(text) > _MAX_CRS_LABEL_CHARS and not any(mark in text for mark in "[{")


def epsg_code_of_label(label: object) -> str | None:
    """The EPSG code a CRS label names, in any spelling listed at ``_EPSG_LABEL``."""
    if not isinstance(label, str) or len(label) > _MAX_CRS_LABEL_CHARS:
        return None
    match = _EPSG_LABEL.search(label)
    return match.group(1) if match else None


def _label_authority_pair(label: str) -> tuple[str, str] | None:
    """The ``(authority, code)`` a text label names, aliases applied, else None.
    ``srid:`` and ``projjson:`` share the ``AUTH:CODE`` shape but are not authorities.
    """
    code = epsg_code_of_label(label)
    if code:
        pair = ("EPSG", code)
    elif _CRS_84_LABEL.match(label):
        pair = ("OGC", "CRS84")
    else:
        text = _OGC_CRS_NAME.sub(r"\1:\2", label.strip())
        if text.lower().startswith(("srid:", "projjson:")) or not AUTHORITY_CODE_CRS.match(text):
            return None
        authority, _, code = text.partition(":")
        pair = (authority.upper(), code)
    return pair


@lru_cache(maxsize=256)
def _load_crs_cached(kind: str, key: str):
    """The pyproj CRS for a cached key, or None when pyproj cannot read it."""
    from pyproj import CRS

    try:
        if kind == "authority":
            return CRS.from_authority(*key.split(":", 1))
        if kind == "json" or "{" in key:
            # Classified by its decoded shape: pyproj decodes any text with a
            # "{" and reads a non-PROJJSON dict as PROJ parameters.
            return CRS.from_json(key) if _is_projjson_crs(json.loads(key)) else None
        # PROJ opens (or fetches) whatever an init= parameter names, and this
        # text comes from files and servers: refused before pyproj sees it.
        if names_proj_init_file(key):
            return None
        return CRS.from_user_input(key)
    except Exception:  # pyproj raises CRSError, ValueError, TypeError
        return None


def load_crs(value: object):
    """The pyproj CRS a CRS value names, or None when nothing can read it.
    ``None`` and an omitted key name no CRS here. Results are cached on the value.
    """
    if value is None or value is CRS_ABSENT:
        return None
    if hasattr(value, "to_json_dict") and hasattr(value, "is_geographic"):
        return value  # already a pyproj CRS
    if isinstance(value, dict):
        try:
            text = json.dumps(value, sort_keys=True)
        except (TypeError, ValueError):
            return None
        if len(text) > MAX_PROJJSON_CHARS:
            return None
        loaded = _load_crs_cached("json", text)
        if loaded is not None:
            return loaded
        identifier = _extract_crs_identifier(value)
        if identifier:  # an id-only stub: the authority defines the CRS
            return _load_crs_cached("authority", f"{identifier[0]}:{identifier[1]}")
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text or len(text) > MAX_PROJJSON_CHARS or _label_too_long(text):
            return None
        pair = _label_authority_pair(text)
        if pair is not None:
            loaded = _load_crs_cached("authority", ":".join(pair))
            if loaded is not None:
                return loaded
        return _load_crs_cached("user", text)
    return None


def authority_of(crs: object) -> tuple[str, str] | None:
    """The ``(authority, code)`` PROJ matches a CRS to, or None."""
    loaded = load_crs(crs)
    return loaded.to_authority() if loaded is not None else None


def is_geographic(crs: object) -> bool:
    """Whether pyproj reads a CRS as geographic; an omitted or null ``crs`` counts as lon/lat.
    False for an unreadable CRS too, so ask :func:`is_projected` to tell the two apart.
    """
    if crs is None or crs is CRS_ABSENT:
        return True
    loaded = load_crs(crs)
    return bool(loaded is not None and loaded.is_geographic)


def is_projected(crs: object) -> bool:
    """Whether a CRS is *definitely* projected: pyproj reads it and it is.
    ``None``, an omitted key and an unreadable CRS are all False.
    """
    loaded = load_crs(crs)
    return bool(loaded is not None and loaded.is_projected)


def column_is_geographic(parquet_file, geometry_column: str | None = None) -> bool:
    """Whether a file's geometry column is in a geographic CRS; an unreadable CRS counts as one.
    Ask before reading xmin > xmax as an antimeridian wrap.
    """
    try:
        crs = crs_of(parquet_file, geometry_column=geometry_column, quiet=True)
    except Exception:
        return True
    return is_geographic(crs)


def _label_identity(crs: object) -> tuple[str, str] | None:
    """``(AUTHORITY, CODE)`` upper-cased, for the equality rule, or None."""
    if isinstance(crs, str):
        pair = _label_authority_pair(crs)
        if pair is not None:
            return pair[0].upper(), pair[1].upper()
    identifier = _extract_crs_identifier(crs)
    if identifier is not None:
        return str(identifier[0]).upper(), str(identifier[1]).upper()
    return None


def crs_equal(crs1: object, crs2: object) -> bool:
    """Whether two CRS values name the same CRS; an unreadable one only equals itself.
    :data:`CRS_ABSENT` is OGC:CRS84 and ``None`` is unknown, so pass the right one.
    """
    if crs1 is CRS_ABSENT or crs2 is CRS_ABSENT:
        if crs1 is CRS_ABSENT and crs2 is CRS_ABSENT:
            return True
        return _is_crs84_equivalent(crs2 if crs1 is CRS_ABSENT else crs1)
    if crs1 is None or crs2 is None:
        return crs1 is None and crs2 is None
    crs1, crs2 = _as_comparable(crs1), _as_comparable(crs2)
    id1, id2 = _label_identity(crs1), _label_identity(crs2)
    if id1 is not None and id2 is not None:
        if is_crs84_identifier(id1) and is_crs84_identifier(id2):
            return True
        return id1 == id2
    if _is_crs84_equivalent(crs1) and _is_crs84_equivalent(crs2):
        return True
    if crs1 == crs2:
        return True
    if not (isinstance(crs1, dict) and isinstance(crs2, dict)):
        # A free-form string never matches a different value: no reader can be
        # relied on to interpret "WGS 84" or "4326", so equality fails closed.
        return False
    left, right = load_crs(crs1), load_crs(crs2)
    if left is None or right is None:
        return False
    return bool(left.equals(right, ignore_axis_order=True))


def _as_comparable(crs: object):
    """A pyproj CRS handed in is compared as the PROJJSON it renders."""
    if hasattr(crs, "to_json_dict") and hasattr(crs, "is_geographic"):
        return crs.to_json_dict()
    return crs


def merge_longitude_ranges(ranges: list[tuple[float, float]]) -> tuple[float, float]:
    """Union of ``(xmin, xmax)`` longitude ranges, where ``xmin > xmax`` wraps the antimeridian.
    Only for a geographic CRS: ranges are split at +/-180. Use plain min/max when projected.
    """
    if not ranges:
        raise ValueError("merge_longitude_ranges() needs at least one range")
    boxes = [BBox(xmin, 0.0, xmax, 0.0) for xmin, xmax in ranges]
    if not any(box.crosses_antimeridian(geographic=True) for box in boxes):
        return min(r[0] for r in ranges), max(r[1] for r in ranges)

    arcs: list[list[float]] = []
    for box in boxes:
        arcs.extend([piece.xmin, piece.xmax] for piece in box.pieces(geographic=True))
    arcs.sort()

    merged = [arcs[0]]
    for start, end in arcs[1:]:
        if start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])

    if len(merged) == 1:
        return merged[0][0], merged[0][1]

    # The widest gap is what the data does not cover, so the answer is everything else. Some range
    # wrapped, so the -180/180 seam is covered and only gaps between merged arcs are candidates.
    _, at = max((merged[i + 1][0] - merged[i][1], i) for i in range(len(merged) - 1))
    return merged[at + 1][0], merged[at][1]


#: Real WKT definitions are a few kilobytes; a remote service can send anything.
MAX_WKT_CHARS = 65_536


def projjson_from_wkt(wkt: object) -> dict | None:
    """PROJJSON for a WKT1/WKT2 definition, or None when pyproj cannot parse it.
    Untrusted remote text, so it is capped at :data:`MAX_WKT_CHARS` before PROJ sees it.
    """
    if not isinstance(wkt, str) or not wkt.strip() or len(wkt) > MAX_WKT_CHARS:
        return None
    from pyproj import CRS
    from pyproj.exceptions import CRSError

    try:
        return CRS.from_wkt(wkt).to_json_dict()
    except CRSError:
        return None


def projjson_for_label(label: object) -> dict:
    """The complete PROJJSON a CRS label (AUTH:CODE, URN, URL, WKT, PROJJSON) names.
    Raises :class:`UnresolvableCRSError`, never None, which a writer reads as OGC:CRS84.
    """
    if not isinstance(label, str) or not label.strip():
        raise _unresolvable_label(label)
    text = label.strip()
    pair = _label_authority_pair(text)
    if pair is not None:
        cached = _projjson_from_authority(*pair)
        if cached is not None:
            found = json.loads(cached)
            if isinstance(found, dict):
                return found
    if len(text) <= MAX_WKT_CHARS and not _label_too_long(text):
        loaded = _load_crs_cached("user", text)
        if loaded is not None:
            return loaded.to_json_dict()
    raise _unresolvable_label(label)


def _unresolvable_label(label: object) -> "UnresolvableCRSError":
    return UnresolvableCRSError(
        f"gpio could not resolve the CRS {_shown_crs(label)!r}: no authority defines it and "
        "PROJ cannot read it as a definition. Use a CRS PROJ knows, such as 'EPSG:<code>'."
    )


#: Canonical lon/lat target CRS for grid keying and admin spatial joins.
#: With ``SET geometry_always_xy = true`` this is interchangeable with EPSG:4326.
DEFAULT_TARGET_CRS = "OGC:CRS84"

#: The one shape of a bare ``<authority>:<code>`` CRS. Strict and quote-free because it is bound
#: for SQL in ``ST_Transform``: free-form ``crs`` strings from a file must not match.
AUTHORITY_CODE_CRS = re.compile(r"^[A-Za-z][A-Za-z0-9_.\-]*:[A-Za-z0-9_.\-]+$")

#: The largest CRS definition handed to pyproj. Real PROJJSON is a few kilobytes.
MAX_PROJJSON_CHARS = 262_144

_REPROJECT_HINT = (
    "Reproject the input with an explicit source CRS first, for example "
    "'gpio convert reproject <input> <output> --src-crs <CRS> --dst-crs EPSG:4326'."
)


class UnresolvableCRSError(GeoParquetError):
    """A CRS that cannot be turned into an ``ST_Transform`` source.
    Reading such coordinates as lon/lat instead would silently write wrong output.
    """


def _shown_crs(crs) -> str:
    """A bounded, printable rendering of a CRS value for an error message."""
    if isinstance(crs, str):
        shown = crs
    elif isinstance(crs, dict):
        shown = json.dumps(crs, default=str)
    else:
        shown = repr(crs)
    return shown if len(shown) <= 200 else f"{shown[:200]}..."


def _unresolvable(crs, reason: str) -> UnresolvableCRSError:
    return UnresolvableCRSError(
        f"Cannot use the input CRS {_shown_crs(crs)!r} as a transform source, "
        f"{reason}. {_REPROJECT_HINT}"
    )


def crs_authority_code(crs) -> str | None:
    """Return the ``"AUTH:CODE"`` that ``crs`` names, or ``None`` for absent, default or no code.
    For comparing declarations only; a transform uses :func:`transform_source_crs`.
    """
    if not crs or is_default_crs(crs):
        return None
    identifier = _transform_identifier(crs)
    if not identifier:
        return None
    authority, code = identifier
    candidate = f"{authority}:{code}"
    if not AUTHORITY_CODE_CRS.match(candidate):
        return None
    return candidate


@lru_cache(maxsize=64)
def _canonical_projjson(key: str) -> tuple[bool, str | None]:
    """``(parsed, projjson)`` for a JSON-encoded CRS body; ``parsed`` is False if unreadable.
    ``projjson`` is ``None`` when the body equals OGC:CRS84 (no transform needed).
    """
    from pyproj import CRS
    from pyproj.exceptions import CRSError

    try:
        if not _is_projjson_crs(json.loads(key)):
            return False, None
        parsed = CRS.from_json(key)
    except (CRSError, TypeError, ValueError):
        return False, None
    if parsed.equals(CRS.from_user_input("OGC:CRS84"), ignore_axis_order=True):
        return True, None
    return True, parsed.to_json()


def _resolvable_authority_code(crs: dict) -> str | None:
    """``crs``'s own id as ``"AUTH:CODE"`` when PROJ knows it, else ``None``.
    Warns about an unusable id, because the body is used instead.
    """
    if "id" not in crs:
        return None
    identifier = _extract_crs_identifier({"id": crs["id"]})
    if identifier is None:
        _emit_ignored_crs_id_warning(_shown_crs_id(crs["id"]), known_shape=False)
        return None
    authority, code = identifier
    candidate = f"{authority}:{code}"
    if not AUTHORITY_CODE_CRS.match(candidate):
        _emit_ignored_crs_id_warning(_shown_crs_id(candidate), known_shape=False)
        return None
    if _projjson_from_authority(str(authority), str(code)) is not None:
        return candidate
    _emit_ignored_crs_id_warning(_shown_crs_id(candidate), known_shape=True)
    return None


def _shown_crs_id(value) -> str:
    """A CRS id bounded to about 80 characters for a warning line."""
    shown = value if isinstance(value, str) else json.dumps(value, default=str)
    return shown if len(shown) <= 80 else f"{shown[:80]}..."


@lru_cache(maxsize=256)
def _emit_ignored_crs_id_warning(shown: str, known_shape: bool) -> None:
    """Warn once per distinct ignored id that the CRS definition is used instead."""
    reason = "PROJ does not know it" if known_shape else "it is not a valid authority code"
    warn(f"Ignoring CRS id {shown}, {reason}. Using the CRS definition instead")


def _transform_source_from_dict(crs: dict) -> str | None:
    if is_default_crs(crs):
        return None
    target = crs
    if "id" not in crs:
        component = horizontal_component(crs)
        if component is not None:
            target = component
            if is_default_crs(component):
                return None
    code = _resolvable_authority_code(target)
    if code is not None:
        return code
    body = {key: value for key, value in target.items() if key != "id"}
    if not body:
        raise _unresolvable(crs, "it has no usable authority code and no CRS definition")
    try:
        key = json.dumps(body, sort_keys=True)
    except (TypeError, ValueError) as exc:
        raise _unresolvable(crs, "its definition is not JSON") from exc
    if len(key) > MAX_PROJJSON_CHARS:
        raise _unresolvable(crs, f"its definition is too large ({len(key):,} characters)")
    parsed, projjson = _canonical_projjson(key)
    if not parsed:
        raise _unresolvable(crs, "PROJ cannot read its definition")
    return projjson


def _transform_source_from_string(text: str) -> str | None:
    stripped = text.strip()
    if _is_crs84_equivalent(stripped):
        return None
    if stripped.startswith("{"):
        raise _unresolvable(text, "it is not valid PROJJSON")
    identifier = _extract_crs_identifier(stripped)
    if identifier is not None:
        authority, code = identifier
        candidate = f"{authority}:{code}"
        if AUTHORITY_CODE_CRS.match(candidate):
            if _projjson_from_authority(str(authority), str(code)) is None:
                raise _unresolvable(text, "PROJ does not know that authority code")
            return candidate
    if names_proj_init_file(stripped):
        raise _unresolvable(text, "it names a PROJ init= file, which gpio does not read")
    body = projjson_from_wkt(stripped)
    if body is not None:
        return _transform_source_from_dict(body)
    parsed, source = _free_form_source(stripped)
    if not parsed:
        raise _unresolvable(text, "PROJ cannot read it as a CRS")
    return source


#: A PROJ ``init=`` parameter. PROJ opens the file (or, with PROJ_NETWORK=ON, fetches the URL)
#: it names, so a string from an untrusted file is refused before pyproj sees it.
_PROJ_INIT_PARAM = re.compile(r"init\s*=", re.IGNORECASE)


def names_proj_init_file(text: str) -> bool:
    """True when ``text`` carries a PROJ ``init=`` parameter that would read a file."""
    return bool(_PROJ_INIT_PARAM.search(text))


@lru_cache(maxsize=64)
def _free_form_source(text: str) -> tuple[bool, str | None]:
    """``(parsed, source)`` for a free-form CRS string; ``source`` is ``None`` for lon/lat.
    Never returns the raw string, so it cannot reach SQL. The caller has refused ``init=``.
    """
    from pyproj import CRS
    from pyproj.exceptions import CRSError

    try:
        crs = CRS.from_user_input(text)
    except (CRSError, TypeError, ValueError):
        return False, None
    horizontal = crs.sub_crs_list[0] if crs.is_compound and crs.sub_crs_list else crs
    if horizontal.equals(CRS.from_user_input("OGC:CRS84"), ignore_axis_order=True):
        return True, None
    authority = crs.to_authority(min_confidence=100)
    if authority is not None:
        candidate = f"{authority[0]}:{authority[1]}"
        if AUTHORITY_CODE_CRS.match(candidate):
            return True, candidate
    return True, _transform_source_from_dict(crs.to_json_dict())


def transform_source_crs(crs) -> str | None:
    """Resolve any CRS value to an ``ST_Transform`` source: ``None`` if lon/lat, a code or PROJJSON.
    Idempotent; never returns a raw string. Raises :class:`UnresolvableCRSError` if unreadable.
    """
    if is_empty_crs_value(crs):
        warn_empty_crs_once(crs)
        return None
    if not crs:
        return None
    if isinstance(crs, str) and len(crs) > MAX_PROJJSON_CHARS:
        raise _unresolvable(crs, f"it is too large ({len(crs):,} characters)")
    crs = _parse_crs_value(crs)
    if isinstance(crs, dict):
        return _transform_source_from_dict(crs)
    if isinstance(crs, str):
        return _transform_source_from_string(crs)
    raise _unresolvable(crs, "it is neither PROJJSON nor a CRS string")


#: An ANSI/VT escape sequence (CSI or a two-byte escape).
_ANSI_ESCAPE = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|[@-Z\\-_])")
_LABEL_MAX_CHARS = 80


def _printable_label(text: str, limit: int = _LABEL_MAX_CHARS) -> str:
    """``text`` without escape sequences or unprintable characters, cut to ``limit``."""
    text = _ANSI_ESCAPE.sub("", text)
    text = "".join(ch if ch.isprintable() else " " for ch in text)
    text = " ".join(text.split())
    return text if len(text) <= limit else f"{text[:limit]}..."


def transform_source_label(source: str | None) -> str:
    """A short, printable name for a :func:`transform_source_crs` result, for log lines.
    The name comes from the input file, so control characters are dropped and it is bounded.
    """
    if not source:
        return "OGC:CRS84"
    if not source.startswith("{"):
        return _printable_label(source)
    try:
        body = json.loads(source)
    except ValueError:
        return _printable_label(source)
    name = (body.get("name") if isinstance(body, dict) else None) or "unnamed CRS"
    suffix = " (no authority code)"
    return f"{_printable_label(str(name), _LABEL_MAX_CHARS - len(suffix))}{suffix}"


def lonlat_source_name(crs) -> str:
    """The ``ST_Transform`` source to name for a lon/lat ``crs``, ``"EPSG:4326"`` when absent."""
    if not crs or crs is CRS_ABSENT:
        return "EPSG:4326"
    identifier = _transform_identifier(_parse_crs_value(crs))
    if identifier is not None:
        candidate = f"{identifier[0]}:{identifier[1]}"
        if candidate in ("EPSG:4326", "OGC:CRS84"):
            return candidate
    return "OGC:CRS84"


def transform_geom_sql(geom_expr: str, source_crs, target_crs: str = DEFAULT_TARGET_CRS) -> str:
    """Wrap ``geom_expr`` in ``ST_Transform``, unless the source is absent or lon/lat.
    Needs ``geometry_always_xy = true``; raises :class:`UnresolvableCRSError` on a bad source.
    """
    src = transform_source_crs(source_crs)
    if src is None:
        return geom_expr
    return f"ST_Transform({geom_expr}, {sql_literal(src)}, {sql_literal(target_crs)})"


def source_crs_string(
    parquet_file, verbose: bool = False, geometry_column: str | None = None
) -> str | None:
    """Detect ``parquet_file``'s CRS as an ``ST_Transform`` source, ``None`` for lon/lat input."""
    return transform_source_crs(crs_of(parquet_file, verbose, geometry_column=geometry_column))


def source_crs_name(source, verbose: bool = False, geometry_column: str | None = None) -> str:
    """``source``'s CRS as an ``ST_Transform`` source, naming lon/lat too instead of ``None``.
    ``source`` is a RAW path/URL or a table.
    """
    crs = crs_of(source, verbose, geometry_column=geometry_column)
    resolved = transform_source_crs(crs)
    if resolved:
        return resolved
    if verbose and not crs:
        debug("No CRS found in metadata, assuming EPSG:4326 (WGS84)")
    return lonlat_source_name(crs)


def reproject_to_source_sql(geom_expr: str, source_crs, base_crs: str = DEFAULT_TARGET_CRS) -> str:
    """Wrap ``geom_expr`` to reproject ``base_crs`` to ``source_crs``; a no-op for the default.
    Moving the small admin side keeps the bbox pre-filter and avoids a per-row input transform.
    """
    src = transform_source_crs(source_crs)
    if src is None:
        return geom_expr
    return f"ST_Transform({geom_expr}, {sql_literal(base_crs)}, {sql_literal(src)})"


#: GeoArrow geometry extension names (registered by ``geoarrow.pyarrow``).
_GEOARROW_EXTENSION_NAMES = frozenset(
    {
        "geoarrow.wkb",
        "ogc.wkb",
        "geoarrow.point",
        "geoarrow.linestring",
        "geoarrow.polygon",
        "geoarrow.multipoint",
        "geoarrow.multilinestring",
        "geoarrow.multipolygon",
        "geoarrow.geometry",
    }
)


def _is_srid_text(value: str) -> bool:
    return value.strip().lower().startswith("srid:")


def _srid_text_or_none(value: str) -> str | None:
    """``None`` for an empty string or ``srid:0`` (unknown), else ``value``."""
    if not value or is_unknown_type_crs(value):
        return None
    return value


def _crs_from_extension_metadata(parsed: object):
    """The ``crs`` in parsed ``ARROW:extension:metadata``, ``srid`` kept as ``srid:<N>``.
    ``srid:0`` (unknown) is ``None``; an empty value is returned so the caller can warn.
    """
    if not isinstance(parsed, dict):
        return None
    crs = srid_crs_as_text(parsed).get("crs")
    return None if is_unknown_type_crs(crs) else crs


def geoarrow_crs_to_projjson(crs: object) -> dict | str | None:
    """Return an Arrow extension type's ``.crs`` as PROJJSON or a string, or warn and return None.
    Never ``str()`` a geoarrow CRS object: that is its repr, not a CRS.
    """
    if crs is None:
        return None

    # Already usable: a PROJJSON dict, or a string such as "EPSG:3857". An *empty* one is rejected,
    # because it would shadow the real `geo` metadata on the caller's ``is not None`` check.
    if isinstance(crs, dict | str):
        return _srid_text_or_none(crs) if isinstance(crs, str) else crs or None
    # A geoarrow ``StringCrs`` hands its text to pyproj, which opens the file an ``init=``
    # names and cannot read ``srid:<N>``. Return the text unparsed for the resolver.
    raw = getattr(crs, "_crs", None)
    if isinstance(raw, str) and (names_proj_init_file(raw) or _is_srid_text(raw)):
        return _srid_text_or_none(raw)
    if isinstance(crs, bytes | bytearray):
        try:
            decoded = crs.decode("utf-8")
        except UnicodeDecodeError as exc:
            warn(f"Ignoring geometry CRS: {len(crs)} bytes that are not valid UTF-8 ({exc})")
            return None
        return decoded or None

    # The geoarrow ``Crs`` protocol (and pyproj.CRS) expose PROJJSON directly:
    # ``to_json_dict()`` returns a Mapping, ``to_json()`` the same as a string.
    for accessor, parse in (("to_json_dict", dict), ("to_json", json.loads)):
        method = getattr(crs, accessor, None)
        if not callable(method):
            continue
        try:
            resolved = parse(method())
        except Exception as exc:  # pyproj lookup failure, malformed PROJJSON, ...
            warn(f"Could not read PROJJSON from CRS object {type(crs).__name__}: {exc}")
            return None
        # An empty PROJJSON object is not a CRS; let the caller fall back.
        return resolved if isinstance(resolved, dict) and resolved else None

    warn(
        f"Ignoring geometry CRS of unsupported type {type(crs).__name__}: it exposes no "
        "PROJJSON accessor, and its text form is not a coordinate reference system."
    )
    return None


def _crs_from_extension_type(field_type):
    """Extract a ``crs`` from a registered GeoArrow type, or ``None``.
    Importing ``geoarrow.pyarrow`` moves the CRS here and off ``field.metadata``.
    """
    if getattr(field_type, "extension_name", None) not in _GEOARROW_EXTENSION_NAMES:
        return None
    resolved = geoarrow_crs_to_projjson(getattr(field_type, "crs", None))
    if resolved is not None:
        return resolved
    ext_meta = getattr(field_type, "extension_metadata", None)
    if ext_meta:
        try:
            parsed = json.loads(ext_meta)
        except (json.JSONDecodeError, TypeError):
            return None
        return _crs_from_extension_metadata(parsed)
    return None


def _crs_from_geoarrow_field(table, geom_col: str):
    """Return the raw ``crs`` from a geometry field's GeoArrow type or metadata, or ``None``.
    Both are checked because importing ``geoarrow.pyarrow`` anywhere moves the CRS.
    """
    try:
        field = getattr(table, "schema", table).field(geom_col)
    except (KeyError, ValueError):
        return None

    # Case 1: geoarrow-pyarrow registered the type and consumed the metadata.
    crs = _crs_from_extension_type(field.type)
    if crs is not None:
        return crs

    # Any extension type with a ``crs`` attribute. An unreadable object falls through
    # to the raw metadata rather than being returned as if it were a CRS.
    carried = getattr(field.type, "crs", None)
    if carried is not None:
        resolved = geoarrow_crs_to_projjson(carried)
        if resolved is not None:
            return resolved

    # Case 2: plain binary field — CRS is in the raw extension metadata.
    md = getattr(field, "metadata", None)
    if not md:
        return None
    ext = md.get(b"ARROW:extension:metadata") or md.get("ARROW:extension:metadata")
    if not ext:
        return None
    try:
        if isinstance(ext, bytes):
            ext = ext.decode("utf-8")
        ext_dict = json.loads(ext)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    return _crs_from_extension_metadata(ext_dict)


def _table_unknown_by_field_only(table, geo_meta: dict | None, geom_col: str) -> bool:
    """True when only the field's ``srid:0`` speaks for ``geom_col``, saying "unknown"."""
    columns = geo_meta.get("columns") if isinstance(geo_meta, dict) else None
    entry = columns.get(geom_col) if isinstance(columns, dict) else None
    if isinstance(entry, dict) and "crs" in entry:
        return False
    schema = getattr(table, "schema", table)
    return geom_col in schema.names and field_type_crs_is_unknown(schema.field(geom_col))
