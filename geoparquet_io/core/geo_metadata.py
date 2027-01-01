"""GeoParquet metadata handling functions: the only decoders and composer of ``geo``."""

from __future__ import annotations

import contextlib
import copy
import json
import math
import re
import reprlib
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import cache, lru_cache
from typing import TYPE_CHECKING, TypedDict

from geoparquet_io.core.column_selection import fold
from geoparquet_io.core.duckdb_utils import (
    _geoarrow_coord_exprs,
    _strip_trailing_order_by,
    describe_query,
    fetch_one,
    query_schema,
    quote_identifier,
    sql_literal,
)
from geoparquet_io.core.edges import (
    COUNTERCLOCKWISE,
    EDGES,
    carry_edges,
    declares_edges,
    edges_for_version,
    edges_of,
    implied_orientation,
    strip_edges,
)
from geoparquet_io.core.logging_config import debug, warn

if TYPE_CHECKING:
    import duckdb
    import pyarrow as pa


class _GeoParquetVersion(TypedDict):
    duckdb_param: str
    metadata_version: str | None
    rewrite_metadata: bool


GEOPARQUET_VERSIONS: dict[str, _GeoParquetVersion] = {
    "1.0": {"duckdb_param": "V1", "metadata_version": "1.0.0", "rewrite_metadata": True},
    "1.1": {"duckdb_param": "V1", "metadata_version": "1.1.0", "rewrite_metadata": True},
    "1.1-geoarrow": {"duckdb_param": "V1", "metadata_version": "1.1.0", "rewrite_metadata": True},
    "2.0": {"duckdb_param": "V2", "metadata_version": "2.0.0", "rewrite_metadata": False},
    "parquet-geo-only": {
        "duckdb_param": "NONE",
        "metadata_version": None,
        "rewrite_metadata": False,
    },
}

DEFAULT_GEOPARQUET_VERSION = "1.1"

#: The output versions whose geometry columns are native Parquet GEOMETRY types. The type holds
#: each column's CRS, so every geometry column must be typed, not just the primary.
NATIVE_GEOMETRY_VERSIONS = frozenset({"2.0", "parquet-geo-only"})

#: The spec's single-geometry-type GeoArrow encodings, legal in GeoParquet 1.1 only and
#: always lowercase.
GEOARROW_ENCODINGS = (
    "point",
    "linestring",
    "polygon",
    "multipoint",
    "multilinestring",
    "multipolygon",
)


def geoarrow_primary_encoding(geo_meta) -> str | None:
    """The GeoArrow encoding a block declares for its primary column, or None.
    The version cannot tell: native and WKB files both declare 1.1.0.
    """
    if not isinstance(geo_meta, dict):
        return None
    columns = geo_meta.get("columns")
    if not isinstance(columns, dict):
        return None
    primary = geo_meta.get("primary_column")
    entry = columns.get(primary) if isinstance(primary, str) else None
    if not isinstance(entry, dict):
        return None
    encoding = entry.get("encoding")
    return encoding if encoding in GEOARROW_ENCODINGS else None


#: Footer key marking a levelled overview GeoParquet: pyramid levels stacked as rows, told
#: apart by an INT32 ``level`` column. The overviews spec requires one named constant.
OVERVIEWS_KEY = "geo:overviews"
OVERVIEW_LEVEL_COLUMN = "level"


def is_levelled_overview(schema_or_metadata) -> bool:
    """True when the footer (a ``pyarrow.Schema`` or KV mapping) carries the overviews key.
    Never infer it from a ``level`` column, which ordinary data may have.
    """
    metadata = getattr(schema_or_metadata, "metadata", schema_or_metadata) or {}
    return OVERVIEWS_KEY in metadata or OVERVIEWS_KEY.encode("utf-8") in metadata


#: The one geometry-type table: WKB base type code -> GeoParquet spec name. Code 0 (type
#: unknown) has no entry, so readers drop it rather than invent an "Unknown" type.
_GEOMETRY_TYPE_CODES = {
    1: "Point",
    2: "LineString",
    3: "Polygon",
    4: "MultiPoint",
    5: "MultiLineString",
    6: "MultiPolygon",
    7: "GeometryCollection",
}

# Dimensional suffixes based on WKB type code modifier
_DIMENSION_SUFFIXES = {
    0: "",  # 2D (no suffix)
    1: " Z",  # Z dimension (codes 1001-1007)
    2: " M",  # M dimension (codes 2001-2007)
    3: " ZM",  # ZM dimensions (codes 3001-3007)
}

#: The same names keyed by their upper-case spelling, which is how DuckDB's
#: ``ST_GeometryType`` and the Parquet statistics' strings ("polygon_z") name them.
_SPEC_TYPE_BY_UPPER = {name.upper(): name for name in _GEOMETRY_TYPE_CODES.values()}

# geoarrow's Dimensions enum (XY=1, XYZ=2, XYM=3, XYZM=4) to the WKB dimensional modifier.
# UNSPECIFIED (-1) and UNKNOWN (0) have no entry and fall back to 2D.
_GEOARROW_DIMENSION_CODES = {1: 0, 2: 1, 3: 2, 4: 3}

#: The same two tables read the other way: a spec suffix -> geoarrow Dimensions.
_GEOARROW_DIMENSION_BY_SUFFIX = {
    _DIMENSION_SUFFIXES[code]: dim for dim, code in _GEOARROW_DIMENSION_CODES.items()
}


def geoarrow_dimension(suffix: str) -> int:
    """The geoarrow ``Dimensions`` value (XY=1, XYZ=2, XYM=3, XYZM=4) of a spec
    dimension suffix as :func:`split_zm_suffix` returns it ('', ' Z', ' M', ' ZM')."""
    return _GEOARROW_DIMENSION_BY_SUFFIX[suffix]


def geoarrow_wkb_codes(types_struct) -> list[int]:
    """WKB type codes for a geoarrow ``unique_geometry_types`` result.
    Combines both struct fields: ``geometry_type`` alone drops the Z/M suffix.
    """
    bases = types_struct.field("geometry_type").to_pylist()
    dims = types_struct.field("dimensions").to_pylist()
    return [
        1000 * _GEOARROW_DIMENSION_CODES.get(dim, 0) + base
        for base, dim in zip(bases, dims, strict=True)
    ]


#: Python type -> the JSON type name a user would recognize in their own file.
_JSON_TYPE_NAMES = {
    type(None): "null",
    bool: "boolean",
    int: "number",
    float: "number",
    str: "string",
    list: "array",
    tuple: "array",
    dict: "object",
}


def _json_type_name(value) -> str:
    """Name ``value``'s JSON type, so a warning can say what the file actually holds."""
    return _JSON_TYPE_NAMES.get(type(value), type(value).__name__)


@lru_cache(maxsize=256)
def _emit_malformed_geo_warning(detail: str, source: str | None = None) -> None:
    """Emit the malformed-block warning once per ``(detail, source)``, LRU-bounded.
    ``source`` is part of the key, so a second malformed file in one process still warns.
    """
    warn(f"Ignoring malformed 'geo' metadata on {source or 'the input'}: {detail}")


def reset_malformed_geo_warnings() -> None:
    """Clear the malformed-``geo`` warn-once cache. Intended for tests."""
    _emit_malformed_geo_warning.cache_clear()


def carried_column_name(
    value, key: str = "primary_column", source: str | None = None
) -> str | None:
    """A carried geometry-column *name*, or ``None`` when the block does not give a usable one.
    Warns about a non-string value, but not about an absent key.
    """
    if isinstance(value, str):
        return value or None
    if value is None:
        return None
    _emit_malformed_geo_warning(
        f"'{key}' is {_article(_json_type_name(value))}, expected a string", source
    )
    return None


def carried_version(value, source: str | None = None) -> str | None:
    """A carried ``geo.version`` *string*, or None; never raises, so ``gpio check`` can report it.
    Warns once about a non-string value, but not about an absent key.
    """
    if isinstance(value, str):
        return value or None
    if value is None:
        return None
    _emit_malformed_geo_warning(
        f"'version' is {_article(_json_type_name(value))}, expected a string", source
    )
    return None


def declared_version(
    geo_meta: Mapping | None, default: str | None = "", source: str | None = None
) -> str | None:
    """The ``version`` a decoded ``geo`` block declares (*default* when it gives none).
    For an *input* only; ``resolve_output_geoparquet_version`` chooses the output's.
    """
    if not isinstance(geo_meta, Mapping):
        return default
    return carried_version(geo_meta.get("version"), source=source) or default


def _decode_geo_json(raw) -> tuple[object, str | None, str]:
    """Decode a raw ``geo`` value: ``(value, None, "")``, or ``(None, why, detail)``.
    Never raises, never warns. A value that is not bytes or ``str`` passes through untouched.
    """
    try:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        if isinstance(raw, str):
            return json.loads(raw), None, ""
    except UnicodeDecodeError as exc:
        return None, "the value is not valid UTF-8", str(exc)
    except (ValueError, RecursionError) as exc:  # also too deep, or a number too long
        return None, "the value is not valid JSON", str(exc)
    return raw, None, ""


def _decode_carried_geo(raw, source: str | None = None):
    """Decode a raw carried ``geo`` value (bytes or str) to JSON, or None.
    Bad UTF-8 or JSON warns once instead of aborting the write; decoded values pass through.
    """
    value, problem, _detail = _decode_geo_json(raw)
    if problem is not None:
        _emit_malformed_geo_warning(problem, source)
    return value


def _is_json_number(value) -> bool:
    """A JSON number: int or float, but not the bool subtype of int."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


#: Carried per-column keys that writes pass through verbatim: (predicate, expected phrase). A
#: rejected value is dropped with a warning. ``crs: null`` stays: it means "CRS is unknown".
_COLUMN_VALUE_CHECKS: dict[str, tuple] = {
    "crs": (lambda v: v is None or isinstance(v, (dict, str)), "an object, a string or null"),
    "encoding": (lambda v: isinstance(v, str), "a string"),
    "epoch": (_is_json_number, "a number"),
    "orientation": (lambda v: isinstance(v, str), "a string"),
    "edges": (lambda v: isinstance(v, str), "a string"),
    "covering": (lambda v: isinstance(v, dict), "an object"),
    "geometry_types": (
        lambda v: isinstance(v, list) and all(isinstance(t, str) for t in v),
        "an array of strings",
    ),
    "bbox": (
        lambda v: isinstance(v, list) and len(v) in (4, 6) and all(_is_json_number(x) for x in v),
        "an array of 4 or 6 numbers",
    ),
}


def _empty_crs_as_null(entry: dict) -> dict:
    """``entry`` with an empty ``crs`` (``""``, ``{}``, ``[]``, ``0``) read as null, with a warning.
    Never drop it instead: an *absent* ``crs`` means OGC:CRS84.
    """
    from geoparquet_io.core.crs_utils import is_empty_crs_value, warn_empty_crs_once

    if "crs" not in entry or not is_empty_crs_value(entry["crs"]):
        return entry
    warn_empty_crs_once(entry["crs"])
    return {**entry, "crs": None}


def _sanitize_column_entry(name: str, entry: dict) -> tuple[dict, list[str]]:
    """Drop wrong-typed carried values from one column entry; never mutates.
    Returns the entry (itself when clean) and the problems to warn about.
    """
    problems: list[str] = []
    cleaned = _empty_crs_as_null(entry)
    for key, (accepts, expected) in _COLUMN_VALUE_CHECKS.items():
        if key in cleaned and not accepts(cleaned[key]):
            problems.append(
                f"'{key}' on column '{name}' is "
                f"{_article(_json_type_name(cleaned[key]))}, expected {expected}"
            )
            if cleaned is entry:
                cleaned = dict(entry)
            cleaned.pop(key)
    return cleaned, problems


def _sanitize_columns(columns: dict) -> tuple[dict, list[str]]:
    """Sanitize a ``columns`` mapping known to be a dict; never mutates.
    Returns the mapping (itself when clean) and the problems to warn about.
    """
    problems: list[str] = []
    kept: dict = {}
    dropped: list[str] = []
    changed = False
    for name, entry in columns.items():
        if not (isinstance(name, str) and isinstance(entry, dict)):
            dropped.append(str(name))
            changed = True
            continue
        entry_clean, entry_problems = _sanitize_column_entry(name, entry)
        changed = changed or entry_clean is not entry
        problems.extend(entry_problems)
        kept[name] = entry_clean
    if dropped:
        problems.append(
            f"'columns' entries {', '.join(repr(n) for n in sorted(dropped))} "
            "are not objects, expected an object per column"
        )
    return (kept if changed else columns), problems


def sanitize_geo_metadata(geo_meta, source: str | None = None):
    """Drop the parts of a carried ``geo`` block that readers cannot accept, with one warning.
    Returns the block itself, a repaired copy, or None. Check paths must read the raw block instead.
    """
    if geo_meta is None:
        return None

    if not isinstance(geo_meta, dict):
        _emit_malformed_geo_warning(
            f"the block is {_article(_json_type_name(geo_meta))}, expected an object", source
        )
        return None

    problems: list[str] = []
    cleaned = geo_meta

    primary = geo_meta.get("primary_column")
    # An empty string is not a column name either: left in place, it matches no column,
    # so pruning drops the whole block and the CRS with it.
    dropped_primary = "primary_column" in geo_meta and not (isinstance(primary, str) and primary)
    if dropped_primary:
        problems.append(
            "'primary_column' is an empty string, expected a column name"
            if isinstance(primary, str)
            else f"'primary_column' is {_article(_json_type_name(primary))}, expected a string"
        )
        cleaned = dict(cleaned)
        cleaned.pop("primary_column")

    if "columns" in geo_meta:
        columns = geo_meta["columns"]
        if not isinstance(columns, dict):
            problems.append(
                f"'columns' is {_article(_json_type_name(columns))}, "
                "expected an object keyed by column name"
            )
            cleaned = dict(cleaned)
            cleaned.pop("columns")
        else:
            kept, column_problems = _sanitize_columns(columns)
            problems.extend(column_problems)
            if kept is not columns:
                cleaned = dict(cleaned)
                cleaned["columns"] = kept

    if dropped_primary:
        _repair_primary_column(cleaned)

    for problem in problems:
        _emit_malformed_geo_warning(problem, source)
    return cleaned


def _repair_primary_column(cleaned: dict) -> None:
    """Name the primary column again when exactly one candidate survives sanitizing.
    With two or more it stays unset: callers ask the file's schema rather than guess.
    """
    columns = cleaned.get("columns")
    if isinstance(columns, dict) and len(columns) == 1:
        cleaned["primary_column"] = next(iter(columns))


def _geo_key_value(metadata, name: str = "geo"):
    """``(True, value)`` for the ``name`` key of a metadata mapping, else ``(False, None)``.
    Accepts bytes and str keys; the bytes one wins when both are present.
    """
    if not metadata:
        return False, None
    for key in (name.encode(), name):
        if key in metadata:
            return True, metadata[key]
    return False, None


def sanitized_carried_geo(metadata, source: str | None = None) -> dict:
    """The sanitized ``geo`` block of a metadata mapping, for write and transform paths.
    Returns ``{}``, never ``None``, when it is absent or unusable; ``source`` names the file.
    """
    present, raw = _geo_key_value(metadata)
    if not present:
        return {}
    cleaned = sanitize_geo_metadata(_decode_carried_geo(raw, source), source)
    return cleaned if isinstance(cleaned, dict) else {}


def sanitized_carried_geo_of_file(parquet_file, con=None) -> dict:
    """:func:`sanitized_carried_geo` of a RAW Parquet path's footer, warning with its path."""
    from geoparquet_io.core.duckdb_metadata import get_kv_metadata

    return sanitized_carried_geo(get_kv_metadata(str(parquet_file), con), source=str(parquet_file))


def geo_info_from_metadata(metadata, column: str | None = None, source: str | None = None) -> dict:
    """The ``geo`` facts ``gpio inspect`` and ``Table.metadata`` both report.
    ``column_meta`` is the entry for ``column``, else for the block's own primary, or None.
    """
    from geoparquet_io.core.geometry_detection import primary_geometry_column

    geo = sanitized_carried_geo(metadata, source)
    primary = column if column is not None else primary_geometry_column(None, geo=geo)
    return {
        "geo": geo,
        "version": declared_version(geo, default=None),
        "primary_column": primary,
        "column_meta": geo.get("columns", {}).get(primary),
    }


def geo_info_of_file(parquet_file, con=None) -> dict:
    """:func:`geo_info_from_metadata` of a Parquet file's footer, warning with its path."""
    from geoparquet_io.core.duckdb_metadata import get_kv_metadata

    return geo_info_from_metadata(get_kv_metadata(str(parquet_file), con), source=str(parquet_file))


def raw_geo_of_file(parquet_file, con=None) -> RawGeo:
    """:func:`read_raw_geo` of a RAW Parquet path's footer, for check paths: never sanitized."""
    from geoparquet_io.core.duckdb_metadata import get_kv_metadata

    return read_raw_geo(get_kv_metadata(str(parquet_file), con))


@dataclass(frozen=True)
class RawGeo:
    """What a ``geo`` or ``geo:overviews`` key literally holds, never sanitized.
    ``value`` is None when the key is absent or undecodable; ``error`` says why it was undecodable.
    """

    present: bool
    value: object = None
    error: str | None = None

    @property
    def block(self) -> dict | None:
        """``value`` when it is a JSON object, else ``None``."""
        return self.value if isinstance(self.value, dict) else None


def read_raw_geo(metadata, key: str = "geo") -> RawGeo:
    """What a mapping's ``geo`` key literally holds, for check paths; never raises or warns.
    A write path must not carry a block from here: use :func:`sanitized_carried_geo`.
    """
    present, raw = _geo_key_value(metadata, key)
    if not present:
        return RawGeo(present=False)
    value, problem, detail = _decode_geo_json(raw)
    return RawGeo(present=True, value=value, error=problem and f"{problem}: {detail}")


_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")
_SHORT = reprlib.Repr()
_SHORT.maxstring = 80
_SHORT.maxlist = _SHORT.maxdict = 8
_SHORT.maxother = 80


def short_repr(value: object) -> str:
    """``repr`` of a metadata value, bounded and printable.
    The value comes from the file, so terminal escapes and huge strings are cut.
    """
    return _CONTROL_CHARS.sub("", _SHORT.repr(value))


def is_finite_number(value: object) -> bool:
    """A real, finite JSON number that fits a double: not a bool, NaN, infinity or a 400-digit int."""
    if not _is_json_number(value):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:  # an int too large for float(): json.loads makes those
        return False


def _bbox_problem(bbox: object) -> str | None:
    """Why a declared ``bbox`` is not 4, 6 or 8 finite numbers; None when it is.
    The caller must check that 8 values (XYZM) appear only in 2.0.
    """
    if not isinstance(bbox, list):
        return "bbox must be an array"
    if len(bbox) not in (4, 6, 8):
        return f"bbox must have 4, 6 or 8 elements (got {len(bbox)})"
    if not all(is_finite_number(value) for value in bbox):
        return f"bbox elements must be numbers (found: {short_repr(bbox)})"
    return None


def _geometry_types_problem(value: list | object) -> str:
    if not isinstance(value, list):
        return 'must have a "geometry_types" list'
    return f"has invalid geometry_types: {short_repr([t for t in value if not isinstance(t, str)])}"


#: The FAILED text for a value :data:`_COLUMN_VALUE_CHECKS` rejects, per key.
#: Worded as ``check spec`` has always reported these values.
_PROBLEM_TEXT: dict[str, Callable[[object], str]] = {
    "encoding": lambda v: f"must have valid encoding (got: {short_repr(v)})",
    "geometry_types": _geometry_types_problem,
    "crs": lambda v: "CRS must be null or valid PROJJSON object",
    "orientation": lambda v: f"orientation must be one of {[COUNTERCLOCKWISE]}",
    "edges": lambda v: f"edges must be a string (found: {short_repr(v)})",
    "epoch": lambda v: "epoch must be a number",
    "covering": lambda v: f"covering must be an object (found: {short_repr(v)})",
}


@dataclass(frozen=True)
class CoveringBbox:
    """What a column's ``covering.bbox`` says, parsed once for the four covering checks."""

    paths: dict | None = None
    #: Root column named by the ``xmin`` path, once it is known to be one.
    column: str | None = None
    #: Why the covering cannot be used, as the FAILED message; None when it can.
    problem: str | None = None


@dataclass(frozen=True)
class ColumnMeta:
    """One ``geo`` column entry, parsed once for the checks that read it.
    A wrong-typed field is None and its key maps to a message in ``problems``; ``raw`` is as stored.
    """

    name: str
    raw: dict
    problems: dict[str, str]
    encoding: str | None = None
    geometry_types: list[str] | None = None
    crs: dict | str | None = None
    orientation: str | None = None
    edges: str | None = None
    bbox: list | None = None
    epoch: int | float | None = None
    covering: dict | None = None
    #: None when the column declares no bbox covering.
    covering_bbox: CoveringBbox | None = None


def _covering_bbox(covering: dict | None) -> CoveringBbox | None:
    """Parse ``covering.bbox`` without indexing anything whose shape is unproven.
    A string path would pass every length test and read character-wise.
    """
    if covering is None or "bbox" not in covering:
        return None
    paths = covering["bbox"]
    if not isinstance(paths, dict):
        return CoveringBbox(
            problem="covering bbox must be an object of [column, field] paths "
            f"(found: {short_repr(paths)})"
        )
    xmin = paths.get("xmin")
    if not is_covering_path(xmin):
        detail = (
            "it has no xmin path"
            if "xmin" not in paths
            else f"its xmin must be a path array [column, field] (found: {short_repr(xmin)})"
        )
        return CoveringBbox(
            paths=paths, problem=f"cannot determine bbox column name from covering: {detail}"
        )
    return CoveringBbox(paths=paths, column=xmin[0])


def parse_column_meta(name: str, raw: object) -> ColumnMeta:
    """``raw``, one ``geo`` ``columns`` entry, as a :class:`ColumnMeta`.
    JSON null reads as absent, and an entry that is not an object as an empty one.
    """
    entry = raw if isinstance(raw, dict) else {}
    problems = {}
    for key, describe in _PROBLEM_TEXT.items():
        value = entry.get(key)
        if value is not None and not _COLUMN_VALUE_CHECKS[key][0](value):
            problems[key] = f'column "{name}" {describe(value)}'
    bbox_problem = None if entry.get("bbox") is None else _bbox_problem(entry["bbox"])
    if bbox_problem:
        problems["bbox"] = f'column "{name}" {bbox_problem}'
    typed = {key: None if key in problems else entry.get(key) for key in (*_PROBLEM_TEXT, "bbox")}
    return ColumnMeta(
        name=name,
        raw=entry,
        covering_bbox=_covering_bbox(typed["covering"]),
        problems=problems,
        **typed,
    )


def _article(type_name: str) -> str:
    """``"a list"`` / ``"an object"`` -- correct article for a JSON type name."""
    if type_name == "null":
        return "null"
    return f"{'an' if type_name[0] in 'aeiou' else 'a'} {type_name}"


def is_geoparquet_1x(geo_version: object) -> bool:
    """Whether ``geo_version`` is a string whose first dotted part is ``1``.
    A missing or unparsable version is not 1.x.
    """
    return isinstance(geo_version, str) and geo_version.startswith("1.")


def covering_supported(version: str | None) -> bool:
    """Whether a GeoParquet version may carry ``covering``, which 1.1 introduced.
    Unknown or absent versions count as supporting it. A bbox *column* is legal at 1.0.
    """
    return not str(version or "").startswith("1.0")


def strip_unsupported_covering(geo_meta: dict, version: str | None, verbose: bool = False) -> dict:
    """Return ``geo_meta`` without ``covering`` on any column when ``version`` predates 1.1.
    Never mutates its input: partition loops reuse one metadata dict across many writes.
    """
    if covering_supported(version):
        return geo_meta
    return _strip_covering_where(
        geo_meta,
        lambda col_meta: "covering" in col_meta,
        f"1.1-only covering metadata (version {version})",
        verbose,
    )


def _strip_covering_where(geo_meta: dict, drop, reason: str, verbose: bool) -> dict:
    """``geo_meta`` without the ``covering`` of every column dict ``drop`` selects.
    Never mutates its input, which partition loops share across writes.
    """
    columns = geo_meta.get("columns")
    if not isinstance(columns, dict):
        return geo_meta
    if not any(isinstance(col, dict) and drop(col) for col in columns.values()):
        return geo_meta

    stripped = {}
    for col_name, col_meta in columns.items():
        if isinstance(col_meta, dict) and drop(col_meta):
            col_meta = {k: v for k, v in col_meta.items() if k != "covering"}
            if verbose:
                debug(f"Dropped {reason} for column '{col_name}'")
        stripped[col_name] = col_meta

    result = dict(geo_meta)
    result["columns"] = stripped
    return result


def covering_lacks_bbox(col_meta: object) -> bool:
    """Is this column's ``covering`` an object with no ``bbox`` member?
    False for a non-object: ``"bbox" in covering`` would test a string character-wise.
    """
    if not isinstance(col_meta, dict):
        return False
    covering = col_meta.get("covering")
    return isinstance(covering, dict) and "bbox" not in covering


def bboxless_covering_columns(geo_meta: object) -> list[str]:
    """Names of the columns whose ``covering`` carries no ``bbox`` member."""
    if not isinstance(geo_meta, dict):
        return []
    columns = geo_meta.get("columns")
    if not isinstance(columns, dict):
        return []
    return [str(name) for name, col_meta in columns.items() if covering_lacks_bbox(col_meta)]


def strip_bboxless_covering(geo_meta: dict, verbose: bool = False) -> dict:
    """Return ``geo_meta`` without any ``covering`` that has no ``bbox`` member; never mutates.
    The spec requires ``bbox``, and geopandas cannot open a file without it.
    """

    return _strip_covering_where(
        geo_meta,
        covering_lacks_bbox,
        "covering metadata with no bbox member (spec allows only the bbox encoding)",
        verbose,
    )


def _with_covering(col_meta: dict, remaining: dict) -> dict:
    """``col_meta`` with its ``covering`` replaced by ``remaining`` where it stood.
    The key goes when nothing is left. Never mutates its input.
    """
    return {
        key: (remaining if key == "covering" else value)
        for key, value in col_meta.items()
        if key != "covering" or remaining
    }


def strip_illegal_bbox_covering(geo_meta: dict, schema: pa.Schema) -> dict:
    """Return ``geo_meta`` without any ``covering.bbox`` naming a struct the spec forbids.
    Never mutates. Run :func:`strip_bboxless_covering` after it on whatever entries are left.
    """
    columns = geo_meta.get("columns")
    if not isinstance(columns, dict):
        return geo_meta

    stripped: dict = {}
    changed = False
    for col_name, col_meta in columns.items():
        covering = col_meta.get("covering") if isinstance(col_meta, dict) else None
        bbox_column = _covering_column(covering.get("bbox")) if isinstance(covering, dict) else None
        field = _unambiguous_field(schema, bbox_column) if bbox_column is not None else None
        problem = arrow_bbox_covering_problem(bbox_column, field) if field is not None else None
        if problem is None:
            stripped[col_name] = col_meta
            continue
        _note_undeclarable_bbox_column(bbox_column, problem, True)
        stripped[col_name] = _with_covering(
            col_meta, {k: v for k, v in covering.items() if k != "bbox"}
        )
        changed = True

    if not changed:
        return geo_meta
    result = dict(geo_meta)
    result["columns"] = stripped
    return result


def strip_absent_covering(geo_meta: dict, columns: Collection[str]) -> dict:
    """Return ``geo_meta`` without any ``covering`` entry naming a column not in ``columns``.
    The ``covering`` key goes when nothing is left. Never mutates its input.
    """
    col_entries = geo_meta.get("columns")
    if not isinstance(col_entries, dict):
        return geo_meta

    present = set(columns)
    stripped: dict = {}
    changed = False
    for col_name, col_meta in col_entries.items():
        covering = col_meta.get("covering") if isinstance(col_meta, dict) else None
        if not isinstance(covering, dict):
            stripped[col_name] = col_meta
            continue
        remaining = {k: v for k, v in covering.items() if _covering_column(v) in present}
        if len(remaining) == len(covering):
            stripped[col_name] = col_meta
            continue
        stripped[col_name] = _with_covering(col_meta, remaining)
        changed = True

    if not changed:
        return geo_meta
    result = dict(geo_meta)
    result["columns"] = stripped
    return result


#: Per-column geo metadata keys derived from the data itself. Anything that changes which
#: rows or coordinates are written invalidates them.
DERIVED_STAT_KEYS = ("bbox", "geometry_types")

#: Sentinel returned by a rewrite callback to mean "drop the geo key entirely".
_DROP_GEO = object()


def _decode_geo_value(raw):
    """Decode a KV ``geo`` value (bytes/str/dict) to a dict, or ``None``.
    Bad UTF-8 or bad JSON warns once.
    """
    value = _decode_carried_geo(raw)
    return value if isinstance(value, dict) else None


def _encode_geo_value(geo_dict: dict, like):
    """Re-encode ``geo_dict`` in the same form (bytes/str/dict) as ``like``."""
    if isinstance(like, bytes):
        return geo_key_value(geo_dict).encode("utf-8")
    if isinstance(like, str):
        return geo_key_value(geo_dict)
    return geo_dict


def _rewrite_geo_metadata(metadata: dict | None, rewrite) -> dict | None:
    """Return a deep copy of KV ``metadata`` with ``geo`` passed through ``rewrite``.
    :data:`_DROP_GEO` removes the key; an unparsable value is left untouched.
    """
    if not metadata:
        return metadata

    result = copy.deepcopy(metadata)
    for geo_key in ("geo", b"geo"):
        if geo_key not in result:
            continue
        raw = result[geo_key]
        geo_dict = _decode_geo_value(raw)
        if geo_dict is None:
            continue
        rewritten = rewrite(geo_dict)
        if rewritten is _DROP_GEO:
            del result[geo_key]
        else:
            result[geo_key] = _encode_geo_value(rewritten, raw)
    return result


def compose_carried_geo(
    metadata: dict | None,
    schema: pa.Schema,
    version: str,
    verbose: bool = False,
    *,
    custom_metadata: dict | None = None,
) -> dict | None:
    """A copy of KV ``metadata`` with its carried ``geo`` block composed for ``schema``.
    For Arrow IPC streams, which are saved as files, so they need the same covering gates.
    """

    def _compose(geo: dict) -> dict:
        primary = geo.get("primary_column")
        if not isinstance(primary, str) or primary not in (geo.get("columns") or {}):
            return geo
        return compose_geo_block(
            SchemaSource(schema, with_geo_key(None, geo)),
            GeoBlockOptions(
                geometry_column=primary,
                version=version,
                verbose=verbose,
                custom_metadata=custom_metadata,
            ),
        )

    return _rewrite_geo_metadata(metadata, _compose)


def strip_derived_stats(
    metadata: dict | None,
    columns: Collection[str] | None = None,
    recomputed_columns: Collection[str] | None = None,
) -> dict | None:
    """Copy KV ``metadata`` without derived geo stats, for writes that change rows or coordinates.
    Columns outside ``recomputed_columns`` keep ``geometry_types: []``, which 1.1 requires.
    """

    def _drop(geo_dict: dict) -> dict:
        for col_name, col_meta in (geo_dict.get("columns") or {}).items():
            if columns is not None and col_name not in columns:
                continue
            if not isinstance(col_meta, dict):
                continue
            for key in DERIVED_STAT_KEYS:
                col_meta.pop(key, None)
            if recomputed_columns is not None and col_name not in recomputed_columns:
                col_meta["geometry_types"] = []
        return geo_dict

    return _rewrite_geo_metadata(metadata, _drop)


def strip_orientation(metadata: dict | None, column: str) -> dict | None:
    """Return a copy of KV ``metadata`` without ``column``'s ``orientation``.
    A repair (``ST_MakeValid``) can rewind rings, and gpio does not re-orient them.
    """

    def _drop(geo_dict: dict) -> dict:
        col_meta = (geo_dict.get("columns") or {}).get(column)
        if isinstance(col_meta, dict):
            col_meta.pop("orientation", None)
        return geo_dict

    return _rewrite_geo_metadata(metadata, _drop)


def strip_nonplanar_edges(
    metadata: dict | None, columns: Collection[str] | None = None
) -> dict | None:
    """Return a copy of KV ``metadata`` without non-planar ``edges`` on ``columns`` (None: all).
    Projected output has straight edges: reprojection moves vertices and does not densify.
    """

    return _rewrite_geo_metadata(metadata, lambda geo: strip_edges(geo, columns))


def backfill_derived_stats(
    metadata: dict | None,
    table: pa.Table | QuerySource,
    verbose: bool = False,
) -> dict | None:
    """Return a copy of KV ``metadata`` with missing ``bbox`` and ``geometry_types`` computed.
    ``geometry_types: []`` counts as missing. Without the key, DuckDB refuses to open the file.
    """

    import pyarrow as pa

    from geoparquet_io.core.duckdb_utils import describe_query

    def _fill(geo_dict: dict) -> dict:
        names = (
            table.column_names
            if isinstance(table, pa.Table)
            else [name for name, _ in describe_query(table.con, table.query)]
        )
        for name, col_meta in (geo_dict.get("columns") or {}).items():
            if not isinstance(col_meta, dict) or name not in names:
                continue
            if not col_meta.get("geometry_types") and "bbox" not in col_meta:
                stats = geometry_stats_of(table, name, verbose=verbose)
                col_meta["geometry_types"] = stats.geometry_types
                if stats.bbox:
                    col_meta["bbox"] = stats.bbox
                continue
            if not col_meta.get("geometry_types"):
                col_meta["geometry_types"] = geometry_types_of(table, name, verbose=verbose)
            if "bbox" not in col_meta:
                bbox = bounds_of(table, name, verbose=verbose)
                if bbox:
                    col_meta["bbox"] = bbox
        return geo_dict

    return _rewrite_geo_metadata(metadata, _fill)


def is_covering_path(path: object) -> bool:
    """A ``[column, field]`` covering path: a list of two strings.
    Test the types, not only the length: a two-character string also has ``len()`` 2.
    """
    return isinstance(path, list) and len(path) == 2 and all(isinstance(p, str) for p in path)


def _covering_column(covering_entry) -> str | None:
    """Return the data column a single ``covering`` entry points at, if any."""
    if not isinstance(covering_entry, dict):
        return None
    # Spatial-index coverings (h3/s2/a5/quadkey): {"column": name, ...}
    column = covering_entry.get("column")
    if isinstance(column, str):
        return column
    # bbox covering: {"xmin": [column, "xmin"], ...}
    for ref in covering_entry.values():
        if isinstance(ref, (list, tuple)) and ref and isinstance(ref[0], str):
            return ref[0]
    return None


def _prune_geo_dict_to_columns(geo_dict: dict, columns: set[str], repoint_primary: bool = False):
    """Drop column entries and coverings that reference absent columns.
    :data:`_DROP_GEO` means none survives. ``repoint_primary`` names a survivor as the new primary.
    """
    # Sanitize before comparing: a non-string `primary_column` would otherwise drop the whole
    # block and its CRS. Read the raw key first, because sanitizing removes a malformed one.
    declared_primary = "primary_column" in geo_dict
    geo_dict = sanitized_carried_geo({b"geo": geo_dict})

    col_entries = geo_dict.get("columns")
    if not isinstance(col_entries, dict):
        return geo_dict

    for name in [n for n in col_entries if n not in columns]:
        del col_entries[name]

    primary = geo_dict.get("primary_column")
    if primary is None and declared_primary:
        # A malformed `primary_column` could not be repaired while `columns` held several
        # entries; pruning may have left exactly one, which is an unambiguous primary.
        _repair_primary_column(geo_dict)
        primary = geo_dict.get("primary_column")

    if primary is not None and primary not in col_entries:
        if not (repoint_primary and col_entries):
            return _DROP_GEO
        from geoparquet_io.core.geometry_detection import primary_geometry_column

        resolved = primary_geometry_column(list(columns), geo=geo_dict)
        if resolved not in col_entries:
            resolved = primary_geometry_column(list(col_entries), geo=geo_dict)
        geo_dict["primary_column"] = resolved

    return strip_absent_covering(geo_dict, columns)


def prune_geo_metadata_to_columns(
    metadata: dict | None, columns: list[str], repoint_primary: bool = False
) -> dict | None:
    """Return a copy of KV ``metadata`` with references to columns not in ``columns`` removed.
    Losing the primary drops the ``geo`` key, unless ``repoint_primary`` finds another geometry.
    """
    present = set(columns)
    return _rewrite_geo_metadata(
        metadata, lambda geo: _prune_geo_dict_to_columns(geo, present, repoint_primary)
    )


@dataclass(frozen=True)
class ArrowTableSource:
    """:func:`compose_geo_block` source: an Arrow table (its schema and metadata)."""

    table: pa.Table


@dataclass(frozen=True)
class SchemaSource:
    """:func:`compose_geo_block` source: an output schema plus the carried KV metadata."""

    schema: pa.Schema
    metadata: Mapping | None = None


@dataclass(frozen=True)
class QuerySource:
    """:func:`compose_geo_block` source: a DuckDB query (its output schema) plus carried metadata."""

    con: duckdb.DuckDBPyConnection
    query: str
    metadata: Mapping | None = None


GeoBlockSource = ArrowTableSource | SchemaSource | QuerySource


class _Sentinel:
    """A named option value no caller can spell by accident."""

    def __init__(self, name: str) -> None:
        self._name = name

    def __repr__(self) -> str:
        return self._name


#: ``GeoBlockOptions.covering``: decide the bbox covering from the source's schema.
DETECT_BBOX_COLUMN = _Sentinel("DETECT_BBOX_COLUMN")
#: ``custom_metadata`` that stops a column named ``bbox`` from being declared on its name alone.
_NO_BBOX_COVERING = {"covering": {"bbox": None}}
#: ``GeoBlockOptions.crs``: leave the carried ``crs`` exactly as it is.
KEEP_CRS = _Sentinel("KEEP_CRS")


@dataclass(frozen=True)
class GeoBlockOptions:
    """What a write asks :func:`compose_geo_block` to declare.
    ``version=None`` or ``describe=True`` describes a table; a written block always has a version.
    """

    #: The column these options describe; not necessarily the block's primary.
    geometry_column: str
    #: Output-version key from the write facade; the composer never decides one.
    version: str | None = None
    #: ``DETECT_BBOX_COLUMN``, a column name, or None for none; every value runs every gate.
    covering: object = DETECT_BBOX_COLUMN
    #: ``covering`` entries merge into the primary's; any other key goes to the top level.
    custom_metadata: Mapping | None = None
    #: Requested edges for the primary, made representable in ``version``.
    edges: str | None = None
    #: Edges each column's data already has; contradicting ``edges`` raises ValueError.
    column_edges: Mapping[str, str | None] | None = None
    #: The primary's output encoding, as the writer knows it.
    encoding: str | None = None
    #: Requested output CRS, or the declared CRS for a description; ``KEEP_CRS`` keeps it as is.
    crs: object = KEEP_CRS
    #: CRS for other columns, by the same rule as ``crs``.
    column_crs: Mapping[str, object] | None = None
    #: Measured ``bbox``/``geometry_types`` per column; a None value removes the key.
    stats: Mapping[str, Mapping[str, object]] | None = None
    #: Declared entries of the secondary geometry columns; naming the primary raises.
    geometry_info: Mapping | None = None
    #: KV metadata naming the covering column when the source carries no block.
    covering_provenance: Mapping | None = None
    #: Describe a table: record ``crs`` and ``edges`` as declared. Never set for a written block.
    describe: bool = False
    #: Relabels the block's primary; None keeps the carried one.
    primary_column: str | None = None
    #: Called with the composed block; returns the stats it still lacks.
    measure_missing: Callable[[dict], Mapping] | None = None
    verbose: bool = False


class _SourceView:
    """The carried metadata and the output schema of a source, probed at most once."""

    def __init__(self, source: GeoBlockSource) -> None:
        if isinstance(source, ArrowTableSource):
            self.metadata, self._schema = source.table.schema.metadata, source.table.schema
        elif isinstance(source, SchemaSource):
            self.metadata, self._schema = source.metadata, source.schema
        elif isinstance(source, QuerySource):
            self.metadata, self._schema = source.metadata, None
        else:
            raise TypeError(f"compose_geo_block: unsupported source {type(source).__name__}")
        self._source = source

    @property
    def schema(self) -> pa.Schema:
        if self._schema is None:
            self._schema = query_schema(self._source.con, self._source.query)
        return self._schema


def _metadata_version(options: GeoBlockOptions, carried: dict) -> str | None:
    """The block's ``version`` for an output-version key.
    A description keeps the carried version, else takes the caller's; it raises with neither.
    """
    version = options.version
    if version is None or options.describe:
        declared = declared_version(carried, default=None)
        if declared is not None:
            return declared
    if version is None:
        raise ValueError(
            "compose_geo_block: a description keeps the carried block's version, and "
            "this source declares none; pass the version "
            "parquet_writer.version_to_describe resolves"
        )
    if version not in GEOPARQUET_VERSIONS:
        raise ValueError(
            f"compose_geo_block: version must be one of {sorted(GEOPARQUET_VERSIONS)}, "
            f"not {version!r}"
        )
    return GEOPARQUET_VERSIONS[version]["metadata_version"]


#: Facts DuckDB generates for each column; a verbatim carried block needs all.
GENERATED_COLUMN_FIELDS = frozenset({"encoding", "bbox", "geometry_types"})
#: Keys the composer decides rather than carrying declarations verbatim.
_STEP_KEYS = GENERATED_COLUMN_FIELDS | {"edges", "crs"}


def declared_write_metadata(
    metadata: dict | None, only: Collection[str] | None = None
) -> dict | None:
    """Carry declarations and sidecars; the composer rebuilds encoding, edges, CRS and stats.
    ``only`` limits the column entries to these names.
    """
    if not metadata:
        return metadata
    carried = sanitized_carried_geo(metadata)
    columns = {
        name: {key: value for key, value in entry.items() if key not in _STEP_KEYS}
        for name, entry in (carried.get("columns") or {}).items()
        if only is None or name in only
    }
    result = {key: value for key, value in metadata.items() if key not in ("geo", b"geo")}
    if not any(columns.values()) and not (
        carried.keys() - {"version", "primary_column", "columns"}
    ):
        return result
    # A dict-valued `geo` decodes to the caller's own object: build a new block.
    carried = {**carried, "columns": columns}
    return _rewrite_geo_metadata(metadata, lambda _: carried)


@dataclass
class _Secondaries:
    """What ``geometry_info`` declares for the secondaries, as inputs to steps 3/4/5/8."""

    edges: dict
    crs: dict
    stats: dict
    other: dict


def _secondary_inputs(
    geo_meta: dict, geometry_info: Mapping | None, primary: str, described: bool
) -> _Secondaries:
    """Step 2's secondary entries, and what each column's declared entry says for later steps.
    Carried keys win over declared ones, and an option the caller set wins over both.
    """
    found = _Secondaries({}, {}, {}, {})
    if not geometry_info:
        return found
    declared_by_col = geometry_info.get("metadata") or {}
    columns = geo_meta["columns"]
    for column in geometry_info.get("secondary") or ():
        if column == primary:
            raise ValueError(
                f"compose_geo_block: {column!r} is the primary geometry column, not a secondary"
            )
        entry = columns.setdefault(column, {})
        declared = declared_by_col.get(column) or {}
        if "encoding" not in entry:
            entry["encoding"] = declared.get("encoding") or "WKB"
        _declared_gaps(found, column, entry, declared)
        found.other[column] = {k: v for k, v in declared.items() if k not in _STEP_KEYS}
    # Derived fields go through their owning steps; other declarations survive.
    declared_primary = declared_by_col.get(primary) or {}
    if not isinstance(declared_primary, Mapping):
        declared_primary = {}
    found.other[primary] = {k: v for k, v in declared_primary.items() if k not in _STEP_KEYS}
    if described and isinstance(declared_by_col.get(primary), Mapping):
        _declared_gaps(found, primary, columns[primary], declared_by_col[primary])
    return found


def _declared_gaps(found: _Secondaries, column: str, entry: dict, declared: Mapping) -> None:
    """``declared``'s edges, crs and stats where the carried ``entry`` says nothing."""
    if declares_edges(declared) and not declares_edges(entry):
        # A value outside the vocabulary says nothing.
        if edges_of(declared) in EDGES:
            found.edges[column] = edges_of(declared)
    if "crs" in declared and "crs" not in entry:
        found.crs[column] = declared["crs"]
    stats = {k: declared[k] for k in ("bbox", "geometry_types") if k in declared}
    stats = {k: v for k, v in stats.items() if k not in entry}
    if stats:
        found.stats[column] = stats


def _merge_custom_metadata(geo_meta: dict, col_meta: dict, custom_metadata, verbose) -> None:
    """Step 6: ``custom_metadata``'s coverings onto the primary, its other keys on top.
    Merge ``covering`` per entry, never replace it: callers supply only the kind they produced.
    """
    for key, value in (custom_metadata or {}).items():
        if key != "covering":
            geo_meta[key] = value
            continue
        if not isinstance(value, Mapping):
            continue
        existing = col_meta.get("covering")
        col_meta["covering"] = {**existing, **value} if isinstance(existing, dict) else dict(value)
        if verbose:
            for name in value:
                debug(f"Added {name} covering metadata")


def _apply_stats(geo_meta: dict, stats) -> None:
    """Step 8: each column's measured ``bbox`` and ``geometry_types``, in that order.
    A measured ``None`` removes the key.
    """
    for column, measured in (stats or {}).items():
        col_meta = geo_meta["columns"].setdefault(column, {})
        for key in ("bbox", "geometry_types"):
            if key not in measured:
                continue
            if measured[key] is None:
                col_meta.pop(key, None)
            else:
                col_meta[key] = measured[key]


def _declare_bbox_covering(
    geo_meta, col_meta, covering, view, version, provenance, verbose
) -> None:
    """Step 9: the bbox covering request, for a version that can say it.
    A ``covering.bbox`` that already names the chosen column is left as it came.
    """
    if covering is None or not covering_supported(version):
        return
    if (col_meta.get("covering") or {}).get("bbox", covering) is None:
        return  # _NO_BBOX_COVERING; the gates remove the empty member.
    if covering is DETECT_BBOX_COLUMN:
        name = bbox_column_to_declare(view.schema, provenance, verbose=verbose)
        if name is None or _declared_bbox_column(geo_meta) == name:
            return
    else:
        name = covering
    col_meta.setdefault("covering", {})["bbox"] = build_bbox_covering(name)
    if verbose:
        debug(f"Added bbox covering metadata for column '{name}'")


def _covering_gates(geo_meta: dict, view: _SourceView, version, verbose: bool) -> dict:
    """Steps 10-13, the covering gates, in their one order. Each returns a copy."""
    geo_meta = strip_unsupported_covering(geo_meta, version, verbose)
    if _declares_a_covering(geo_meta):
        geo_meta = strip_absent_covering(geo_meta, view.schema.names)
    if _declares_a_bbox_covering(geo_meta):
        geo_meta = strip_illegal_bbox_covering(geo_meta, view.schema)
    return strip_bboxless_covering(geo_meta, verbose)


def declares_covering_member(col_meta: object, member: str | None = None) -> bool:
    """Is this column's ``covering`` an object (with a ``member`` key, when named)?
    Test for an object first: a string also satisfies ``"bbox" in covering``.
    """
    covering = col_meta.get("covering") if isinstance(col_meta, dict) else None
    return isinstance(covering, dict) and (member is None or member in covering)


def _declares_a_covering(geo_meta: dict, member: str | None = None) -> bool:
    return any(
        declares_covering_member(col_meta, member)
        for col_meta in (geo_meta.get("columns") or {}).values()
    )


def _declares_a_bbox_covering(geo_meta: dict) -> bool:
    return _declares_a_covering(geo_meta, "bbox")


_COLUMN_KEY_ORDER = (
    "encoding",
    "geometry_types",
    "crs",
    "orientation",
    "edges",
    "bbox",
    "epoch",
    "covering",
)


def _in_column_key_order(entry):
    """One key order for every column entry, whichever step added a key; other keys follow, sorted."""
    if not isinstance(entry, dict):
        return entry
    return {key: entry[key] for key in _COLUMN_KEY_ORDER if key in entry} | dict(
        sorted(entry.items())
    )


def compose_geo_block(source: GeoBlockSource, options: GeoBlockOptions) -> dict:
    """Compose the ``geo`` block a write declares. The only composer; never mutates the source.
    The steps run in this fixed order, and the four covering gates come last and always run.
    """
    from geoparquet_io.core.crs_utils import apply_output_crs

    view = _SourceView(source)
    # Step 1.
    carried = sanitized_carried_geo(view.metadata)
    geo_meta = copy.deepcopy(carried)
    primary = options.geometry_column
    described = options.version is None or options.describe
    # Step 2.
    version = _metadata_version(options, geo_meta)
    geo_meta["version"] = version
    if options.primary_column is not None:
        geo_meta["primary_column"] = options.primary_column
    else:
        geo_meta.setdefault("primary_column", primary)
    geo_meta.setdefault("columns", {})
    col_meta = geo_meta["columns"].setdefault(primary, {})
    secondaries = _secondary_inputs(geo_meta, options.geometry_info, primary, described)
    if options.crs is not KEEP_CRS:
        secondaries.crs.pop(primary, None)  # the caller's CRS wins over the declared one
    # Step 3.
    col_meta["encoding"] = _primary_encoding(options, col_meta)
    # Step 4. A description (``version=None``) records the requested edges as declared;
    # the write that re-composes it maps them to what the output can say.
    carry_edges(geo_meta, None)
    _refuse_contradicting_edges(options, primary)
    by_col = {**secondaries.edges, **(options.column_edges or {})}
    if options.edges:
        by_col[primary] = options.edges
    by_col = {column: edges for column, edges in by_col.items() if edges}
    if not described:
        by_col = {c: edges_for_version(e, is_geoparquet_1x(version)) for c, e in by_col.items()}
    carry_edges(geo_meta, by_col)
    orientation = None if described else implied_orientation(options.edges)
    if orientation:
        col_meta["orientation"] = orientation
    # Step 5. A description records the CRS its source declares; a write's
    # block says it the way the output rule does (the default by omission).
    if options.crs is KEEP_CRS:
        pass
    elif described:
        col_meta["crs"] = options.crs
    else:
        apply_output_crs(col_meta, options.crs)
    for column, crs in secondaries.crs.items():
        geo_meta["columns"][column]["crs"] = crs
        if not described:
            apply_output_crs(geo_meta["columns"][column], None)
    for column, crs in (options.column_crs or {}).items():
        entry = geo_meta["columns"].get(column)
        if not isinstance(entry, dict):
            continue
        if described:
            entry["crs"] = crs
        else:
            apply_output_crs(entry, crs)
    # Steps 6-9.
    _merge_custom_metadata(geo_meta, col_meta, options.custom_metadata, options.verbose)
    for column, other in secondaries.other.items():
        for key, value in other.items():
            geo_meta["columns"][column].setdefault(key, value)
    _apply_stats(geo_meta, secondaries.stats)
    _apply_stats(geo_meta, options.stats)
    for name, entry in geo_meta["columns"].items():
        _name_geoarrow_geometry_types(entry, view, name)
    if options.measure_missing is not None:
        _apply_stats(geo_meta, options.measure_missing(geo_meta))
    provenance = geo_meta if carried else sanitized_carried_geo(options.covering_provenance)
    _declare_bbox_covering(
        geo_meta, col_meta, options.covering, view, version, provenance, options.verbose
    )
    # Steps 10-13.
    geo_meta = _covering_gates(geo_meta, view, version, options.verbose)
    columns = {name: _in_column_key_order(entry) for name, entry in geo_meta["columns"].items()}
    return {**geo_meta, "columns": columns}


def geoarrow_geometry_types(encoding: str, arrow_type) -> list[str]:
    """``geometry_types`` of a GeoArrow-native column: one entry, from its encoding and dimensions.
    ``[]`` when the encoding is unknown or ``arrow_type`` is not a coordinate struct.
    """
    import pyarrow as pa

    if encoding not in GEOARROW_ENCODINGS:
        return []
    # pyarrow resolves a GeoArrow column into its extension type once ``geoarrow.pyarrow``
    # is imported. Unwrap it, or it reads as "not a struct" and is declared WKB.
    if isinstance(arrow_type, pa.ExtensionType):
        arrow_type = arrow_type.storage_type
    while isinstance(arrow_type, pa.DataType) and (
        pa.types.is_list(arrow_type)
        or pa.types.is_large_list(arrow_type)
        or pa.types.is_fixed_size_list(arrow_type)
    ):
        arrow_type = arrow_type.value_type
    if not (isinstance(arrow_type, pa.DataType) and pa.types.is_struct(arrow_type)):
        return []
    children = {fold(field.name) for field in arrow_type}
    if not {"x", "y"} <= children:
        return []
    suffix = {
        (True, True): " ZM",
        (True, False): " Z",
        (False, True): " M",
        (False, False): "",
    }[("z" in children, "m" in children)]
    name = geometry_type_name(f"{encoding}{suffix}")
    return [name] if name else []


def _name_geoarrow_geometry_types(col_meta: dict, view: _SourceView, primary: str) -> None:
    """Step 8b: a GeoArrow-native primary's ``geometry_types``, named by its encoding.
    Only when the measured answer is absent or ``[]``; a measured list is kept.
    """
    if col_meta.get("geometry_types"):
        return
    encoding = col_meta.get("encoding")
    if encoding not in GEOARROW_ENCODINGS:
        return
    try:
        field_index = view.schema.get_field_index(primary)
    except Exception as e:  # an unprobeable query: leave the measured answer
        from geoparquet_io.core.duckdb_utils import reraise_interrupt

        reraise_interrupt(e)
        debug(f"Could not read the output schema to name {primary}'s geometry type: {e}")
        return
    if field_index < 0:
        return
    types = geoarrow_geometry_types(encoding, view.schema.field(field_index).type)
    if types:
        col_meta["geometry_types"] = types


def _refuse_contradicting_edges(options: GeoBlockOptions, primary: str) -> None:
    """``edges`` (the request) and ``column_edges`` (the data) must agree on the primary."""
    data = (options.column_edges or {}).get(primary, options.edges)
    if options.edges and primary in (options.column_edges or {}) and data != options.edges:
        raise ValueError(
            f"compose_geo_block: edges={options.edges!r} is requested for '{primary}' "
            f"but column_edges says its data has {data!r}"
        )


def composes_a_covering(source: GeoBlockSource, options: GeoBlockOptions) -> bool:
    """Whether the composer's block for ``source``, every gate run, declares a covering."""
    return "covering" in compose_geo_block(source, options)["columns"][options.geometry_column]


def _primary_encoding(options: GeoBlockOptions, col_meta: dict) -> str:
    """Step 3: the primary's ``encoding``: the writer's own answer when it gives one.
    Otherwise the input's native encoding for 1.1-geoarrow, else the carried one, else WKB.
    """
    if options.encoding is not None:
        return options.encoding
    if options.version == "1.1-geoarrow":
        declared = ((options.geometry_info or {}).get("metadata") or {}).get(
            options.geometry_column
        ) or {}
        if declared.get("encoding"):
            return declared["encoding"]
    return col_meta.get("encoding") or "WKB"


# NULL and EMPTY geometries contribute no bbox, though EMPTY still contributes its type. With
# nothing located the bbox is None; an infinite coordinate raises GeometryError.

#: How close to +/-180 data must reach before the antimeridian scan runs.
_ANTIMERIDIAN_EPS = 1e-6


def split_zm_suffix(name: str) -> tuple[str, str]:
    """Split a spec geometry type into (base, suffix): 'Point ZM' -> ('Point', ' ZM').

    Names without a dimension suffix (and non-string inputs) return ('' suffix).
    """
    if isinstance(name, str):
        for suffix in (" ZM", " Z", " M"):
            if name.endswith(suffix):
                return name[: -len(suffix)], suffix
    return name, ""


def zm_suffix_sql(geom_expr: str, sep: str = " ") -> str:
    """SQL fragment producing the dimension suffix (''/'{sep}Z'/'{sep}M'/'{sep}ZM').
    Append it to ST_GeometryType(): the spec treats "LineString" and "LineString ZM" as distinct.
    """
    return (
        f"CASE WHEN ST_HasZ({geom_expr}) AND ST_HasM({geom_expr}) THEN '{sep}ZM' "
        f"WHEN ST_HasZ({geom_expr}) THEN '{sep}Z' "
        f"WHEN ST_HasM({geom_expr}) THEN '{sep}M' "
        f"ELSE '' END"
    )


@dataclass(frozen=True)
class GeometryStats:
    """What :func:`geometry_stats_of` measured: ``[xmin, ymin, xmax, ymax]`` or None, and the types."""

    bbox: list[float] | None
    geometry_types: list[str]


_NO_STATS = GeometryStats(None, [])


def merged_geometry_stats(parts, *, geographic: bool) -> GeometryStats:
    """Fold the stats of ``parts`` into the stats of their union; Z is kept where a part has it.
    When ``geographic``, X merges on the circle, so xmin > xmax reads as an antimeridian wrap.
    """
    from geoparquet_io.core.crs_utils import merge_longitude_ranges

    parts = list(parts)
    boxes = [p.bbox for p in parts if p.bbox is not None]
    types = sorted({t for p in parts for t in p.geometry_types})
    if not boxes:
        return GeometryStats(None, types)
    xy = [bbox_xy(b) for b in boxes]
    if geographic:
        xmin, xmax = merge_longitude_ranges([(b[0], b[2]) for b in xy])
    else:
        xmin, xmax = min(b[0] for b in xy), max(b[2] for b in xy)
    bbox = [xmin, min(b[1] for b in xy), xmax, max(b[3] for b in xy)]
    zs = [(b[2], b[5]) for b in boxes if len(b) == 6]
    if zs:
        bbox = [bbox[0], bbox[1], min(z[0] for z in zs), bbox[2], bbox[3], max(z[1] for z in zs)]
    return GeometryStats(bbox, types)


def bbox_xy(bbox) -> tuple[float, float, float, float]:
    """``(xmin, ymin, xmax, ymax)`` of a 4-, 6- or 8-value spec bbox.
    Dimensions are interleaved, so indices 2 and 3 are xmax/ymax only in the 4-value form.
    """
    half = len(bbox) // 2
    return float(bbox[0]), float(bbox[1]), float(bbox[half]), float(bbox[half + 1])


def bbox_xy_or_none(bbox: object) -> tuple[float, float, float, float] | None:
    """:func:`bbox_xy` of a declared bbox; None unless it is a list of 4, 6 or 8 finite numbers.
    The values go into SQL, so nothing else may pass.
    """
    return bbox_xy(bbox) if _bbox_problem(bbox) is None else None


def row_group_geometry_stats(chunks, *, geographic: bool) -> GeometryStats:
    """The file's stats from its per-row-group statistics.
    A chunk without an extent still contributes its types.
    """
    parts = []
    for chunk in chunks:
        bbox = None
        if all(chunk.get(k) is not None for k in ("xmin", "ymin", "xmax", "ymax")):
            bbox = [chunk["xmin"], chunk["ymin"], chunk["xmax"], chunk["ymax"]]
            if chunk.get("zmin") is not None:
                bbox = [bbox[0], bbox[1], chunk["zmin"], bbox[2], bbox[3], chunk["zmax"]]
        names = {geometry_type_name(t) for t in chunk.get("geometry_types") or []}
        parts.append(GeometryStats(bbox, sorted(n for n in names if n)))
    return merged_geometry_stats(parts, geographic=geographic)


def _non_finite_message(column: str | None, example: str | None = None) -> str:
    """The one sentence for a located geometry with an infinite coordinate."""
    where = f", {example}," if example else ","
    subject = f"Column '{column}' holds a geometry" if column is not None else "A geometry"
    return (
        f"{subject} with a non-finite (infinite) coordinate"
        f"{where} so its bounds cannot be measured. Fix or remove that geometry and "
        "try again."
    )


def _non_finite_error(column: str | None, example: str) -> Exception:
    from geoparquet_io.core.exceptions import GeometryError

    return GeometryError(_non_finite_message(column, example))


def _located_sql(x0: str, y0: str, x1: str, y1: str) -> str:
    """The SQL rule for "this envelope is a location": not NULL, not NaN, not inverted.
    NaN is tested explicitly, because DuckDB orders it last and calls ``NaN <= NaN`` true.
    """
    no_nan = " AND ".join(f"NOT isnan({v})" for v in (x0, y0, x1, y1))
    return f"({no_nan} AND {x0} <= {x1} AND {y0} <= {y1})"


def _finite_sql(*envelope: str) -> str:
    """The SQL rule for a located envelope whose bounds can be measured."""
    return " AND ".join(f"isfinite({v})" for v in envelope)


# -- DuckDB ------------------------------------------------------------------


def _envelope_columns(read) -> tuple[str, list[str]]:
    """``(type expression, the four envelope expressions)`` of one row.
    The type is NULL for a GeoArrow struct, which ``ST_GeometryType`` does not take.
    """
    if read.kind == "geoarrow":
        enc = read.geoarrow_encoding
        xmin_e, ymin_e, xmax_e, ymax_e, _, _ = _geoarrow_coord_exprs(read.quoted, enc)
        # A GeoArrow EMPTY carries NaN coordinates instead of none.
        xmin_e, ymin_e = (f"nullif({e}, 'NaN'::DOUBLE)" for e in (xmin_e, ymin_e))
        xmax_e, ymax_e = (f"nullif({e}, 'NaN'::DOUBLE)" for e in (xmax_e, ymax_e))
        return "NULL::VARCHAR", [xmin_e, ymin_e, xmax_e, ymax_e]
    g = read.shape_expr
    return (
        f"ST_GeometryType({g}) || {zm_suffix_sql(g)}",
        [f"ST_{axis}({g})" for axis in ("XMin", "YMin", "XMax", "YMax")],
    )


def _geometry_rows_sql(con, query: str, geometry_column: str, bbox_column: str | None):
    """A SELECT of ``(__t, __x0, __y0, __x1, __y1, __g)`` over all rows.
    None when the column is not in the query's output; a query that cannot bind raises.
    """
    target = bbox_column or geometry_column
    col_type = dict(describe_query(con, query)).get(target)
    if col_type is None:
        return None
    type_expr, env, geom = _geometry_stats_columns(target, col_type, bbox_column)
    return f"""
        SELECT * FROM (
            SELECT {type_expr} AS __t, {", ".join(env)}, {geom} AS __g
            FROM ({query})
        ) AS __m(__t, __x0, __y0, __x1, __y1, __g)
    """


def _geometry_stats_columns(target, col_type, bbox_column):
    from geoparquet_io.core.geometry_detection import GeometryRead

    quoted = quote_identifier(target)
    if bbox_column is not None:
        type_expr, env = (
            "NULL::VARCHAR",
            [f"{quoted}.{f}" for f in ("xmin", "ymin", "xmax", "ymax")],
        )
        geom = "NULL::GEOMETRY"
    else:
        read = GeometryRead.for_type(target, col_type)
        type_expr, env = _envelope_columns(read)
        geom = "NULL::GEOMETRY" if read.kind == "geoarrow" else read.shape_expr
    return type_expr, env, geom


_FINITE_SQL = _finite_sql("__x0", "__y0", "__x1", "__y1")


def _query_stats(
    con, query: str, geometry_column: str, bbox_column: str | None, need_bbox: bool
) -> tuple[GeometryStats, str | None]:
    """The stats of a query, and the located-rows SQL they came from (None: nothing to read)."""
    query = _strip_trailing_order_by(query)
    measured = _geometry_rows_sql(con, query, geometry_column, bbox_column)
    if measured is None:
        return _NO_STATS, None
    if not need_bbox:
        # Project only types so DuckDB prunes the unused envelope expressions.
        rows = con.execute(f"SELECT DISTINCT __t FROM ({measured})").fetchall()
        names = {geometry_type_name(row[0]) for row in rows}
        return GeometryStats(None, sorted(name for name in names if name)), None
    located = f"SELECT * FROM ({measured}) WHERE {_located_sql('__x0', '__y0', '__x1', '__y1')}"
    # Keep unlocated rows for their types; aggregate filters avoid pushing the
    # envelope predicate through the source and re-evaluating its geometry.
    is_located = _located_sql("__x0", "__y0", "__x1", "__y1")
    rows = con.execute(f"""
        SELECT __t,
               MIN(__x0) FILTER (WHERE {is_located}),
               MIN(__y0) FILTER (WHERE {is_located}),
               MAX(__x1) FILTER (WHERE {is_located}),
               MAX(__y1) FILTER (WHERE {is_located}),
               COUNT(*) FILTER (WHERE {is_located} AND NOT ({_FINITE_SQL}))
        FROM ({measured})
        GROUP BY 1
    """).fetchall()
    return _stats_from_rows(con, rows, located, geometry_column)


def _stats_from_rows(con, rows, located, geometry_column):
    if any(r[5] for r in rows):
        example = fetch_one(
            con.execute(f"""
            SELECT COALESCE(ST_AsText(__g),
                   'envelope [' || __x0 || ', ' || __y0 || ', ' || __x1 || ', ' || __y1 || ']')
            FROM ({located}) WHERE NOT ({_FINITE_SQL}) LIMIT 1
        """)
        )
        raise _non_finite_error(geometry_column, example[0] if example else "")
    # EMPTY geometries still name a type; only the envelope excludes unlocated rows.
    types = sorted({n for n in (geometry_type_name(r[0]) for r in rows) if n})
    rows = [r for r in rows if r[1] is not None]
    if not rows:
        return GeometryStats(None, types), located
    bbox = [
        min(r[1] for r in rows),
        min(r[2] for r in rows),
        max(r[3] for r in rows),
        max(r[4] for r in rows),
    ]
    return GeometryStats(bbox, types), located


def _query_stats_many(con, query: str, columns: dict[str, bool]) -> dict[str, GeometryStats]:
    """Measure all requested columns in one projected aggregate over the file."""
    if len(columns) == 1:
        name, need_bbox = next(iter(columns.items()))
        return {name: _query_stats(con, query, name, None, need_bbox)[0]}
    types = dict(describe_query(con, query))
    measured, aggregates = [], []
    for index, (name, need_bbox) in enumerate(columns.items()):
        type_expr, env, _ = _geometry_stats_columns(name, types[name], None)
        aliases = [f"__c{index}_{part}" for part in ("t", "x0", "y0", "x1", "y1")]
        measured.extend(
            f"{expr} AS {alias}" for expr, alias in zip((type_expr, *env), aliases, strict=True)
        )
        t, x0, y0, x1, y1 = aliases
        located = _located_sql(x0, y0, x1, y1)
        aggregates.append(f"list(DISTINCT {t})")
        if need_bbox:
            aggregates.extend(
                f"{op}({col}) FILTER (WHERE {located})"
                for op, col in (("min", x0), ("min", y0), ("max", x1), ("max", y1))
            )
            aggregates.append(
                f"COUNT(*) FILTER (WHERE {located} AND NOT ({_finite_sql(x0, y0, x1, y1)}))"
            )
        else:
            # Geodesic edges cannot be bounded by a planar vertex envelope.
            aggregates.extend(("NULL", "NULL", "NULL", "NULL", "0"))
    row = fetch_one(
        con.execute(
            f"SELECT {', '.join(aggregates)} FROM (SELECT {', '.join(measured)} FROM ({query}))"
        )
    )
    result = {}
    for index, name in enumerate(columns):
        names, *bounds = row[index * 6 : (index + 1) * 6]
        rows = [(type_, *bounds) for type_ in (names or [])]
        located = None
        if bounds[-1]:
            # Only an error needs the diagnostic query over offending geometries.
            measured_sql = _geometry_rows_sql(con, query, name, None)
            located = f"SELECT * FROM ({measured_sql}) WHERE {_located_sql('__x0', '__y0', '__x1', '__y1')}"
        result[name], _ = _stats_from_rows(con, rows, located, name)
    return result


#: The widest longitude gap between the parts of the located geometries. Use the parts, not
#: whole geometries: a cut cell's own extent spans -180 to 180 and hides the gap.
_WIDEST_LON_GAP_SQL = """
WITH parts AS (
    SELECT ST_XMin(p) AS lo, ST_XMax(p) AS hi
    FROM (SELECT UNNEST(ST_Dump(__g)).geom AS p FROM ({located}) WHERE __g IS NOT NULL)
    WHERE NOT ST_IsEmpty(p)
), merged AS (
    SELECT lo, max(hi) OVER (ORDER BY lo ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev
    FROM parts
)
SELECT lo, prev FROM merged WHERE prev IS NOT NULL AND lo > prev ORDER BY lo - prev DESC LIMIT 1
"""


def _antimeridian_wrap(con, located: str, bbox: list[float]) -> list[float]:
    """``bbox`` as xmin > xmax (RFC 7946) when the data sits astride the antimeridian.
    Longitudes are assumed: the caller must establish a geographic CRS.
    """
    xmin, ymin, xmax, ymax = bbox
    # Only data reaching both edges can be hiding a crossing; anything else is
    # already reported tightly and must not pay for the part-level scan.
    if xmin > -180.0 + _ANTIMERIDIAN_EPS or xmax < 180.0 - _ANTIMERIDIAN_EPS:
        return bbox
    gap = fetch_one(con.execute(_WIDEST_LON_GAP_SQL.format(located=located)))
    if gap is None or (gap[0] - gap[1]) <= (xmin + 360.0) - xmax:
        return bbox
    return [gap[0], ymin, gap[1], ymax]


# -- Arrow ------------------------------------------------------------------


def _arrow_types(wkb, verbose: bool) -> list[str]:
    import geoarrow.pyarrow as ga
    import pyarrow.compute as pc

    try:
        parsed = ga.as_wkb(wkb)
        codes = geoarrow_wkb_codes(ga.unique_geometry_types(parsed))
        # GeoArrow's unique-types kernel visits coordinates, so EMPTY shapes
        # contribute no type. Their WKB headers still declare type/dimensions.
        for header in pc.unique(pc.binary_slice(parsed.storage, 0, 5)).to_pylist():
            if header is None or len(header) != 5 or header[0] not in (0, 1):
                continue
            raw = int.from_bytes(header[1:], "little" if header[0] else "big")
            code = raw & 0x0FFFFFFF
            dimensions, base = divmod(code, 1000)
            dimensions |= (1 if raw & 0x80000000 else 0) | (2 if raw & 0x40000000 else 0)
            codes.append(base + dimensions * 1000)
    except Exception as e:  # geoarrow C++ errors, e.g. a type code of 0
        if verbose:
            debug(f"Could not compute geometry_types: {e}")
        return []
    names = sorted({n for n in map(_get_geometry_type_name, codes) if n})
    if verbose:
        debug(f"Computed geometry_types from data: {names}")
    return names


def bbox_struct_type():
    """The bbox struct gpio computes: four doubles, in the spec's field order."""
    import pyarrow as pa

    return pa.struct([(f, pa.float64()) for f in ("xmin", "ymin", "xmax", "ymax")])


#: ``(x0, y0, x1, y1)``: the order every envelope tuple here is in.
_ENVELOPE_ORDER = ("xmin", "ymin", "xmax", "ymax")


def _geoarrow_typed_column(table: pa.Table, geometry_column: str):
    """``table``'s ``geometry_column`` in a form ``geoarrow.pyarrow`` can read.
    A native column is a plain struct with no extension type; only the ``geo`` block names it.
    """
    import geoarrow.pyarrow as ga
    import pyarrow as pa

    from geoparquet_io.core.streaming import _ensure_at_least_one_chunk

    column = _ensure_at_least_one_chunk(table.column(geometry_column))
    encoding = geoarrow_primary_encoding(sanitized_carried_geo(table.schema.metadata))
    if not encoding or not geoarrow_geometry_types(encoding, column.type):
        return column
    # A ChunkedArray back, as the caller's own column is: the readers that take
    # this combine chunks on it.
    wrapped = getattr(ga, encoding)().wrap_array(column.combine_chunks())
    return pa.chunked_array([wrapped], type=wrapped.type)


def _row_envelopes(table: pa.Table, geometry_column: str):
    """``(storage, x0, y0, x1, y1)``: every row's WKB and envelope, NULL rows null."""
    import geoarrow.pyarrow as ga
    import pyarrow as pa
    import pyarrow.compute as pc

    wkb = ga.as_wkb(_geoarrow_typed_column(table, geometry_column)).combine_chunks()
    storage = wkb.storage if isinstance(wkb, pa.ExtensionArray) else wkb
    box = ga.box(ga.as_wkb(storage)).storage
    return (storage, *(pc.struct_field(box, f) for f in _ENVELOPE_ORDER))


def _row_envelopes_of_readable(table: pa.Table, geometry_column: str):
    """:func:`_row_envelopes`, with a row whose bytes are not WKB measured as NULL."""
    try:
        return _row_envelopes(table, geometry_column)
    except Exception:  # geoarrow C++ errors on malformed WKB
        import geoarrow.pyarrow as ga
        import pyarrow as pa
        import pyarrow.compute as pc

        wkb = ga.as_wkb(_geoarrow_typed_column(table, geometry_column)).combine_chunks()
        storage = wkb.storage if isinstance(wkb, pa.ExtensionArray) else wkb
        readable = []
        for i in range(len(storage)):
            try:
                ga.box(ga.as_wkb(storage.slice(i, 1)))
                readable.append(storage[i].is_valid)
            except Exception:
                readable.append(False)
        storage = pc.if_else(pa.array(readable), storage, pa.scalar(None, storage.type))
        box = ga.box(ga.as_wkb(storage)).storage
        return (storage, *(pc.struct_field(box, f) for f in _ENVELOPE_ORDER))


def _located(x0, y0, x1, y1):
    """The one EMPTY rule: an envelope is a location when it is not inverted (or NULL)."""
    import pyarrow.compute as pc

    return pc.fill_null(pc.and_(pc.less_equal(x0, x1), pc.less_equal(y0, y1)), False)


def _unusable(located, x0, y0, x1, y1):
    """The located rows with an infinite coordinate: no bbox anyone can use."""
    import pyarrow.compute as pc

    finite = pc.and_(
        pc.and_(pc.is_finite(x0), pc.is_finite(y0)), pc.and_(pc.is_finite(x1), pc.is_finite(y1))
    )
    return pc.and_(located, pc.invert(finite))


def _raise_unusable(geometry_column: str, storage, bad, envelope) -> None:
    """Raise the degenerate-geometry error naming the first unusable row."""
    import pyarrow.compute as pc

    example = "envelope " + str([pc.filter(v, bad)[0].as_py() for v in envelope])
    if storage is not None:
        import geoarrow.pyarrow as ga

        example = ga.as_wkt(ga.as_wkb(pc.filter(storage, bad)))[0].as_py()
    raise _non_finite_error(geometry_column, example)


def _arrow_envelopes(table: pa.Table, geometry_column: str, bbox_column: str | None):
    """``(storage, x0, y0, x1, y1)`` of the non-NULL rows as flat arrays, or None."""
    import pyarrow.compute as pc

    if bbox_column is not None:
        storage = table.column(bbox_column).combine_chunks()
        storage = storage.filter(pc.is_valid(storage))
        fields = [pc.struct_field(storage, f) for f in ("xmin", "ymin", "xmax", "ymax")]
        return (None, *fields)
    storage, *envelope = _row_envelopes(table, geometry_column)
    valid = pc.is_valid(storage)
    if not pc.any(valid).as_py():
        return None
    return (storage.filter(valid), *(pc.filter(v, valid) for v in envelope))


def geo_key_value(geo: dict) -> str:
    """``geo`` serialized as a ``geo`` key's value (the footer-patch form)."""
    return json.dumps(geo)


def with_geo_key(metadata: Mapping | None, geo: dict) -> dict:
    """A copy of KV ``metadata`` with ``geo`` as its ``geo`` key, every other key kept."""
    out = dict(metadata or {})
    out.pop("geo", None)
    out[b"geo"] = geo_key_value(geo).encode("utf-8")
    return out


def with_geo_block(table: pa.Table, geo: dict) -> pa.Table:
    """``table`` with ``geo`` as its schema's ``geo`` key, every other key kept."""
    return table.replace_schema_metadata(with_geo_key(table.schema.metadata, geo))


def bbox_struct_array(
    table: pa.Table, geometry_column: str, struct_type: pa.DataType, carried: pa.Array | None = None
):
    """Each row's bbox of ``geometry_column`` as a bbox struct of ``struct_type``.
    NULL, EMPTY or unreadable gives NULL; infinite raises; float32 rounds outward; Z is ``carried``.
    """
    import pyarrow as pa
    import pyarrow.compute as pc

    from geoparquet_io.core.optional_deps import load_module

    np = load_module("numpy")
    storage, *envelope = _row_envelopes_of_readable(table, geometry_column)
    located = _located(*envelope)
    bad = _unusable(located, *envelope)
    if bad.true_count:
        _raise_unusable(geometry_column, storage, bad, envelope)
    mask = located.to_numpy(zero_copy_only=False)
    corners = dict(zip(_ENVELOPE_ORDER, envelope, strict=True))
    children = []
    for field in struct_type:
        if field.name not in corners:
            values = (
                pa.nulls(len(mask), field.type)
                if carried is None
                else pc.struct_field(carried, field.name)
            )
            # Zero under a NULL box, as below: a required field may hold no null.
            children.append(pc.if_else(pa.array(mask), values, pa.scalar(0, field.type)))
            continue
        values = np.where(mask, corners[field.name].to_numpy(zero_copy_only=False), 0.0)
        if pa.types.is_float32(field.type):
            values = _outward_float32(np, values, field.name.endswith("min"))
        children.append(pa.array(values, type=field.type))
    return pa.StructArray.from_arrays(
        children, fields=list(struct_type), mask=pa.array(~mask) if not mask.all() else None
    )


def bbox_struct_sql(geometry_sql: str, column: str, read=None) -> str:
    """SQL for each row's bbox struct of a GEOMETRY expression.
    NULL or EMPTY gives a NULL struct; an infinite coordinate stops the query with an error.
    """
    if read is not None and read.kind == "geoarrow":
        _, envelope = _envelope_columns(read)
    else:
        envelope = [f"ST_{axis}({geometry_sql})" for axis in ("XMin", "YMin", "XMax", "YMax")]
    x0, y0, x1, y1 = envelope
    message = sql_literal(_non_finite_message(column))
    return f"""(CASE
        WHEN {_located_sql(x0, y0, x1, y1)} IS NOT TRUE THEN NULL
        WHEN NOT ({_finite_sql(*envelope)}) THEN error({message})
        ELSE STRUCT_PACK(xmin := {x0}, ymin := {y0}, xmax := {x1}, ymax := {y1})
    END)"""


def _outward_float32(np, values, is_min: bool):
    """``values`` as float32, each rounded away from the box's inside."""
    cast = values.astype(np.float32)
    short = cast.astype(np.float64) > values if is_min else cast.astype(np.float64) < values
    toward = np.float32(-np.inf) if is_min else np.float32(np.inf)
    return np.where(short, np.nextafter(cast, toward), cast)


def _arrow_stats(
    table: pa.Table, geometry_column: str, bbox_column: str | None, need_bbox: bool, verbose: bool
) -> GeometryStats:
    import pyarrow.compute as pc

    target = bbox_column or geometry_column
    if target not in table.column_names or table.num_rows == 0:
        return _NO_STATS
    try:
        found = _arrow_envelopes(table, geometry_column, bbox_column)
    except Exception as e:  # geoarrow C++ errors on malformed WKB
        if verbose:
            debug(f"Could not compute bbox: {e}")
        return _NO_STATS
    if found is None:
        return _NO_STATS
    storage, x0, y0, x1, y1 = found
    located = _located(x0, y0, x1, y1)
    types = (
        [] if storage is None else _arrow_types(pc.filter(storage, pc.is_valid(storage)), verbose)
    )
    if not pc.any(located).as_py():
        return GeometryStats(None, types)
    bad = _unusable(located, x0, y0, x1, y1)
    if need_bbox and pc.any(bad).as_py():
        _raise_unusable(geometry_column, storage, bad, (x0, y0, x1, y1))
    bbox = [
        pc.min(pc.filter(x0, located)).as_py(),
        pc.min(pc.filter(y0, located)).as_py(),
        pc.max(pc.filter(x1, located)).as_py(),
        pc.max(pc.filter(y1, located)).as_py(),
    ]
    if verbose:
        debug(
            f"Computed bbox from data: [{bbox[0]:.6f}, {bbox[1]:.6f}, {bbox[2]:.6f}, {bbox[3]:.6f}]"
        )
    return GeometryStats(bbox, types)


# -- the owner ----------------------------------------------------------------


def _stats(
    source,
    geometry_column: str | None,
    *,
    antimeridian: bool,
    bbox_column: str | None,
    need_bbox: bool,
    verbose: bool,
    memory_limit: str | None = None,
) -> GeometryStats:
    import pyarrow as pa

    if isinstance(source, ArrowTableSource):
        source = source.table
    if isinstance(source, pa.Table):
        if not antimeridian:
            return _arrow_stats(source, geometry_column, bbox_column, need_bbox, verbose)
        from geoparquet_io.core.duckdb_utils import get_duckdb_connection, register_arrow

        con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
        try:
            keep = [c for c in (geometry_column, bbox_column) if c in source.column_names]
            register_arrow(con, "__stats_source", source.select(keep))
            return _stats(
                QuerySource(con, "SELECT * FROM __stats_source"),
                geometry_column,
                antimeridian=True,
                bbox_column=bbox_column,
                need_bbox=need_bbox,
                verbose=verbose,
            )
        finally:
            con.close()
    if isinstance(source, QuerySource):
        stats, located = _query_stats(
            source.con, source.query, geometry_column, bbox_column, need_bbox
        )
        if antimeridian and stats.bbox is not None and bbox_column is None:
            stats = GeometryStats(
                _antimeridian_wrap(source.con, located, stats.bbox), stats.geometry_types
            )
        return stats
    return _file_stats(
        source,
        geometry_column,
        antimeridian=antimeridian,
        bbox_column=bbox_column,
        need_bbox=need_bbox,
        verbose=verbose,
        memory_limit=memory_limit,
    )


def _footer_stats(
    path: str, geometry_column: str, bbox_column: str | None, *, need_bbox: bool
) -> GeometryStats | None:
    """Complete physical footer facts; never fold a subset of the row groups."""
    from geoparquet_io.core.file_utils import get_all_parquet_files, is_partition_path

    if is_partition_path(path):
        parts = [
            _file_footer_stats(file, geometry_column, bbox_column, need_bbox=need_bbox)
            for file in get_all_parquet_files(path)
        ]
        if not parts or any(part is None for part in parts):
            return None
        return merged_geometry_stats(parts, geographic=False)

    return _file_footer_stats(path, geometry_column, bbox_column, need_bbox=need_bbox)


def _file_footer_stats(
    path: str,
    geometry_column: str,
    bbox_column: str | None,
    *,
    need_bbox: bool,
    geographic: bool = False,
) -> GeometryStats | None:
    """Read one listed file's footer without classifying its path again."""
    from geoparquet_io.core.duckdb_metadata import (
        get_file_metadata,
        get_native_geo_stats_by_row_group,
        get_row_group_bbox_stats,
    )

    groups = get_file_metadata(path)["num_row_groups"]
    if bbox_column is not None:
        chunks, _ = get_row_group_bbox_stats(
            path, bbox_column=lambda: bbox_column, native=lambda: []
        )
    else:
        chunks = get_native_geo_stats_by_row_group(path, geometry_column) or []
    if len(chunks) != groups:
        return None
    if need_bbox and any(
        any(c.get(k) is None or not math.isfinite(c[k]) for k in ("xmin", "ymin", "xmax", "ymax"))
        for c in chunks
    ):
        return None
    # A wrapped spherical range cannot supply Cartesian min/max to this API.
    if need_bbox and not geographic and any(c["xmin"] > c["xmax"] for c in chunks):
        return None
    if bbox_column is None and any(not c.get("geometry_types") for c in chunks):
        return None
    return row_group_geometry_stats(chunks, geographic=geographic)


@contextlib.contextmanager
def _bounded_file_scan(path: str, memory_limit: str | None) -> Iterator[QuerySource]:
    """*path*'s rows under the write's own memory limit (None: gpio's default).

    DuckDB holds whole vectors of WKB, so the need follows geometry size and no constant fits.
    """
    from geoparquet_io.core.duckdb_utils import disable_geoparquet_conversion, sql_path
    from geoparquet_io.core.file_utils import resolve_file_url
    from geoparquet_io.core.memory_limits import _EAGER_BYTES_PER_THREAD, scoped_bounded_connection
    from geoparquet_io.core.remote import needs_httpfs

    # The scan keeps only types and four bounds: more threads add buffers and save no time.
    with scoped_bounded_connection(
        memory_limit=memory_limit,
        load_httpfs=needs_httpfs(path),
        per_thread=_EAGER_BYTES_PER_THREAD,
    ) as con:
        # Inspect stored WKB through the guarded geometry reader, including malformed values.
        disable_geoparquet_conversion(con)
        url = resolve_file_url(path, verbose=False)
        yield QuerySource(con, f"SELECT * FROM read_parquet({sql_path(url)})")


def _file_stats(
    path, geometry_column: str | None, *, memory_limit: str | None, **kwargs
) -> GeometryStats:
    from geoparquet_io.core.geometry_detection import primary_geometry_column

    path = str(path)
    if geometry_column is None:
        geometry_column = primary_geometry_column(path)
    if not kwargs["antimeridian"]:
        footer = _footer_stats(
            path, geometry_column, kwargs["bbox_column"], need_bbox=kwargs["need_bbox"]
        )
        if footer is not None:
            return footer
        # An incomplete or wrapped covering cannot establish Cartesian bounds.
        # Measure the geometry rather than filtering inverted covering rows out.
        kwargs["bbox_column"] = None
    with _bounded_file_scan(path, memory_limit) as source:
        return _stats(source, geometry_column, **kwargs)


def _file_stats_many(
    path: str, columns: dict[str, bool], *, memory_limit: str | None = None
) -> dict[str, GeometryStats]:
    """Footer facts first, then one bounded scan for all incomplete columns.
    ``columns`` values say whether Cartesian bounds are safe; False requests types only.
    """
    result = {}
    pending = {}
    for name, need_bbox in columns.items():
        footer = _footer_stats(path, name, None, need_bbox=need_bbox)
        if footer is None:
            pending[name] = need_bbox
        else:
            result[name] = footer if need_bbox else GeometryStats(None, footer.geometry_types)
    if pending:
        with _bounded_file_scan(path, memory_limit) as source:
            result.update(_query_stats_many(source.con, source.query, pending))
    return result


def geometry_stats_of(
    source,
    geometry_column: str | None,
    *,
    antimeridian: bool = False,
    bbox_column: str | None = None,
    verbose: bool = False,
    memory_limit: str | None = None,
) -> GeometryStats:
    """Measure ``bbox`` and ``geometry_types`` of a table, query or RAW Parquet path, in one scan.
    ``bbox_column`` measures that struct instead, without types. Infinity raises GeometryError.
    """
    return _stats(
        source,
        geometry_column,
        antimeridian=antimeridian,
        bbox_column=bbox_column,
        need_bbox=True,
        verbose=verbose,
        memory_limit=memory_limit,
    )


def bounds_of(
    source,
    geometry_column: str | None,
    *,
    antimeridian: bool = False,
    bbox_column: str | None = None,
    verbose: bool = False,
) -> list[float] | None:
    """``[xmin, ymin, xmax, ymax]`` of ``geometry_column`` in ``source``, or None.

    :func:`geometry_stats_of`'s bbox; the same sources and the same policy.
    """
    bbox = geometry_stats_of(
        source,
        geometry_column,
        antimeridian=antimeridian,
        bbox_column=bbox_column,
        verbose=verbose,
    ).bbox
    return list(bbox_xy(bbox)) if bbox is not None else None


def geometry_types_of(
    source,
    geometry_column: str | None,
    *,
    verbose: bool = False,
    memory_limit: str | None = None,
) -> list[str]:
    """The sorted GeoParquet ``geometry_types`` of ``geometry_column``, such as "Point Z".
    Needs no envelope, so a non-finite coordinate does not stop it.
    """
    return _stats(
        source,
        geometry_column,
        antimeridian=False,
        bbox_column=None,
        need_bbox=False,
        verbose=verbose,
        memory_limit=memory_limit,
    ).geometry_types


def missing_geometry_types(
    source, block: dict, *, memory_limit: str | None = None
) -> dict[str, dict]:
    """Measure every entry with no ``geometry_types`` key, which a 1.x entry requires.
    A present ``[]`` ("not known") is left alone; a None source supplies ``[]``.
    """
    return {
        name: {
            "geometry_types": geometry_types_of(source, name, memory_limit=memory_limit)
            if source is not None
            else []
        }
        for name, meta in block["columns"].items()
        if isinstance(meta, dict) and "geometry_types" not in meta
    }


# The struct fields GeoParquet requires of a bbox column. Fields alone do not prove that
# the values bound the geometry: ask `_self_evident_bbox_column` about the name.
_BBOX_STRUCT_FIELDS = frozenset({"xmin", "ymin", "xmax", "ymax"})

#: The struct shapes a GeoParquet 1.1 ``covering.bbox`` may point at. The spec fixes the
#: field order, so compare ordered tuples, never membership.
BBOX_COVERING_FIELD_ORDERS = (
    ("xmin", "ymin", "xmax", "ymax"),
    ("xmin", "ymin", "zmin", "xmax", "ymax", "zmax"),
)

#: What every "cannot declare a covering" message ends with.
BBOX_REWRITE_HINT = "Rewrite it in the spec's order: gpio add bbox --force IN.parquet OUT.parquet"


def bbox_field_order_is_covering_legal(field_names: Sequence[str]) -> bool:
    """Whether a bbox struct's field names, in this order, may carry a covering."""
    return tuple(field_names) in BBOX_COVERING_FIELD_ORDERS


def bbox_struct_child_names_match(names: Collection[str]) -> bool:
    """Whether a struct's children, **as spelled**, are a bbox column's four corners.
    Case-sensitive, as Parquet names are. Order is not checked: see :func:`bbox_covering_problem`.
    """
    return not missing_bbox_struct_fields(names)


def missing_bbox_struct_fields(names: Collection[str]) -> list[str]:
    """The bbox corners a struct's children, as spelled, lack (sorted; empty: none)."""
    return sorted(_BBOX_STRUCT_FIELDS - set(names))


def is_bbox_struct_field(field: pa.Field) -> bool:
    """Whether an Arrow field is a struct whose children are a bbox's four corners."""
    import pyarrow as pa

    return pa.types.is_struct(field.type) and bbox_struct_child_names_match(
        [child.name for child in field.type]
    )


def bbox_covering_problem(
    column: str, field_names: Sequence[str] | None, field_types: Sequence[str] | None = None
) -> str | None:
    """Why a ``covering`` may not name ``column``, or None when it may.
    ``field_names`` are in schema order (None: not a struct); types must be FLOAT/DOUBLE.
    """
    if field_names is None:
        return f"bbox column '{column}' is not a struct"
    if not bbox_field_order_is_covering_legal(field_names):
        legal = " or ".join(", ".join(order) for order in BBOX_COVERING_FIELD_ORDERS)
        return (
            f"bbox column '{column}' has struct fields {list(field_names)}; a GeoParquet 1.1 "
            f"'covering' may only point at {legal}, in that order"
        )
    if field_types is not None:
        floats = {"float", "double", "float32", "float64", "halffloat", "float16"}
        wrong = [
            f"{n}: {t}"
            for n, t in zip(field_names, field_types, strict=True)
            if str(t).lower() not in floats
        ]
        if wrong:
            return f"bbox column '{column}' has non-float fields ({', '.join(wrong)}); a 'covering' requires FLOAT or DOUBLE"
    return None


def _unambiguous_field(schema: pa.Schema, name: str) -> pa.Field | None:
    """``schema``'s field called ``name``, or None when there is not exactly one.
    Parquet allows duplicate names, for which ``Schema.field(name)`` raises KeyError.
    """
    indices = schema.get_all_field_indices(name)
    return schema.field(indices[0]) if len(indices) == 1 else None


def arrow_bbox_covering_problem(column: str, field: pa.Field) -> str | None:
    """:func:`bbox_covering_problem` read off an Arrow field."""
    import pyarrow as pa

    if not pa.types.is_struct(field.type):
        return bbox_covering_problem(column, None)
    children = list(field.type)
    return bbox_covering_problem(
        column, [c.name for c in children], [str(c.type) for c in children]
    )


@cache
def _note_undeclarable_bbox_column(column: str, problem: str, declared: bool) -> None:
    """Warn once per process per (column, reason): a partition write says it once, not N times."""
    if declared:
        warn(
            f"Dropping the 'covering' declared over '{column}': {problem}. "
            f"gpio check spec rejects it, so it is not written. {BBOX_REWRITE_HINT}"
        )
    else:
        warn(f"Not declaring a 'covering' over '{column}': {problem}. {BBOX_REWRITE_HINT}")


def _declared_bbox_column(geo_meta: object) -> str | None:
    """The column the primary column's ``covering.bbox`` names, if the block is well-formed.
    ``primary_column`` comes from the file, so it may be unhashable.
    """
    if not isinstance(geo_meta, dict):
        return None
    primary = geo_meta.get("primary_column")
    if not isinstance(primary, str):
        return None
    columns = geo_meta.get("columns")
    col_meta = columns.get(primary) if isinstance(columns, dict) else None
    covering = col_meta.get("covering") if isinstance(col_meta, dict) else None
    return _covering_column(covering.get("bbox")) if isinstance(covering, dict) else None


def carried_covering_as_provenance(
    table_metadata: dict | None, geometry_column: str | None, column_names: Collection[str]
) -> dict | None:
    """The ``covering`` an Arrow table's own ``geo`` block declares, or ``None``.
    Entries naming a column the table lacks are dropped; the shape gate still runs downstream.
    """
    geo_meta = sanitized_carried_geo(table_metadata)
    columns = geo_meta.get("columns")
    if not isinstance(columns, dict):
        return None
    col_meta = columns.get(geometry_column or geo_meta.get("primary_column"))
    covering = col_meta.get("covering") if isinstance(col_meta, dict) else None
    if not isinstance(covering, dict):
        return None
    present = set(column_names)
    carried = {key: entry for key, entry in covering.items() if _covering_column(entry) in present}
    return carried or None


def may_hold_a_self_evident_bbox(output_columns: Collection[str] | None) -> bool:
    """Whether an output with these names could carry a bbox column declared by name alone.
    ``None`` (names not known) could.
    """
    return output_columns is None or SELF_EVIDENT_BBOX_COLUMN in output_columns


def bbox_column_to_declare(
    schema: pa.Schema, geo_meta: dict | None = None, *, verbose: bool = False
) -> str | None:
    """The bbox column this write may put in the primary's ``covering``, or None. The one gate.
    Needs a legal struct, plus the primary's own covering or the unclaimed name ``bbox``.
    """
    declared = _declared_bbox_column(geo_meta)
    name = declared if declared in schema.names else _self_evident_bbox_column(schema, verbose)
    if name is None:
        return None
    if name != declared and _bbox_claimed_by_another_column(geo_meta, name):
        if verbose:
            debug(f"Not declaring '{name}' for the primary: another column's covering names it")
        return None
    field = _unambiguous_field(schema, name)
    if field is None:
        if verbose:
            debug(f"Not declaring '{name}': the schema holds that name more than once")
        return None
    problem = arrow_bbox_covering_problem(name, field)
    if problem is None:
        return name
    _note_undeclarable_bbox_column(name, problem, name == declared)
    return None


def build_bbox_covering(column: str) -> dict:
    """The ``covering.bbox`` entry describing ``column``'s four struct fields.
    Use it only for a column known to bound the geometry, because readers prune on it.
    """
    return {axis: [column, axis] for axis in ("xmin", "ymin", "xmax", "ymax")}


def _with_rebuilt_bbox_covering(
    metadata: dict | None,
    column: str,
    bbox_column: str,
    fields: Collection[str] = _ENVELOPE_ORDER,
) -> dict | None:
    """A copy of KV ``metadata`` for a ``bbox_column`` rebuilt with ``fields`` over ``column`` alone.
    ``column``'s covering loses the axes the struct lacks; any other column's over it goes.
    """

    def _claim(geo_dict: dict) -> dict:
        columns = geo_dict.get("columns")
        for name, entry in columns.items() if isinstance(columns, dict) else ():
            covering = entry.get("covering") if isinstance(entry, dict) else None
            bbox = covering.get("bbox") if isinstance(covering, dict) else None
            if _covering_column(bbox) != bbox_column:
                continue
            if name == column:
                covering["bbox"] = {axis: ref for axis, ref in bbox.items() if axis in fields}
            else:
                del entry["covering"]
        return geo_dict

    return _rewrite_geo_metadata(metadata, _claim)


#: The only column name a writer treats as the geometry's bounding box without provenance.
#: Broader names (`bounds`, `*_bbox`) may be unrelated, and readers would prune matching rows.
SELF_EVIDENT_BBOX_COLUMN = "bbox"


def _bbox_claimed_by_another_column(geo_meta: object, column: str) -> bool:
    """Whether a non-primary column's ``covering.bbox`` names ``column``.
    The primary must not claim that column on name alone.
    """
    if not isinstance(geo_meta, dict) or not isinstance(geo_meta.get("columns"), dict):
        return False
    primary = geo_meta.get("primary_column")
    for name, col_meta in geo_meta["columns"].items():
        if name == primary or not isinstance(col_meta, dict):
            continue
        covering = col_meta.get("covering")
        if isinstance(covering, dict) and _covering_column(covering.get("bbox")) == column:
            return True
    return False


def _self_evident_bbox_column(schema: pa.Schema, verbose: bool = False) -> str | None:
    """The one column a writer may declare, or a reader may read, with no provenance.
    The caller must still check the struct shape and whether another column claims it.
    """

    field = _unambiguous_field(schema, SELF_EVIDENT_BBOX_COLUMN)
    if field is None or not is_bbox_struct_field(field):
        return None
    if verbose:
        debug(f"Found conventional bbox column in table: {SELF_EVIDENT_BBOX_COLUMN}")
    return SELF_EVIDENT_BBOX_COLUMN


def _get_geometry_type_name(code: int) -> str | None:
    """WKB type code -> spec name ("Point Z" for 1001), or None for no spec type."""
    dimension, base_type = divmod(int(code), 1000)
    base_name = _GEOMETRY_TYPE_CODES.get(base_type)
    suffix = _DIMENSION_SUFFIXES.get(dimension)
    if base_name is None or suffix is None:
        return None
    return base_name + suffix


def geometry_type_name(raw) -> str | None:
    """The spec's name for a WKB code or a DuckDB type string, or None if it has none.
    ``1003``, ``'polygon_z'`` and ``'POLYGON Z'`` all read as ``'Polygon Z'``.
    """
    if isinstance(raw, int) and not isinstance(raw, bool):
        return _get_geometry_type_name(raw)
    if not isinstance(raw, str):
        return None
    text = raw.replace("_", " ").strip().upper().removeprefix("ST ")
    for suffix in (" ZM", " Z", " M", ""):
        if suffix and not text.endswith(suffix):
            continue
        base = _SPEC_TYPE_BY_UPPER.get(text[: len(text) - len(suffix)].strip())
        if base:
            return base + suffix
    return None
