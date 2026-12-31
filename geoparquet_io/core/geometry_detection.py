"""Geometry column detection for GeoParquet files."""

from __future__ import annotations

import contextlib
import os
import re
import struct
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal, overload

from geoparquet_io.core.column_selection import find_column, fold, has_column
from geoparquet_io.core.duckdb_utils import (
    _geoarrow_coord_exprs,
    describe_query,
    duckdb_type_is_geometry,
    fetch_one,
    geom_from_wkb_sql,
    is_interrupt,
    parse_duckdb_geo_type,
    quote_identifier,
    register_arrow,
    sql_path,
)
from geoparquet_io.core.exceptions import GeometryError, InvalidParameterError, redact_credentials
from geoparquet_io.core.file_utils import get_first_parquet_file, resolve_file_url
from geoparquet_io.core.geo_metadata import carried_column_name, sanitized_carried_geo
from geoparquet_io.core.logging_config import debug
from geoparquet_io.core.optional_deps import load_module
from geoparquet_io.core.remote import is_remote_url, needs_httpfs, open_url
from geoparquet_io.core.sizing import mb_to_bytes

#: The name gpio gives a geometry column it builds itself: an output name, never a guess
#: at an input's column.
BUILT_GEOMETRY_COLUMN = "geometry"

#: Column names that mean "the geometry", in priority order. ``geo`` is excluded because it
#: is often a country code; BigQuery passes :data:`GEOGRAPHY_SOURCE_NAMES` instead.
STANDARD_GEOMETRY_NAMES = ["geometry", "geom", "wkb_geometry", "shape", "the_geom"]

#: The extra candidates for a source whose geometry type is GEOGRAPHY
#: (BigQuery): passed as ``extra_names``, so the names live here too.
GEOGRAPHY_SOURCE_NAMES = ("geo", "geography")


def _name_match(column_names, extra_names=()) -> str | None:
    """The first standard geometry name present, case-insensitive, in the schema's spelling.

    Tries :data:`STANDARD_GEOMETRY_NAMES` in priority order, then ``extra_names``.
    """
    names = list(column_names)
    for std_name in (*STANDARD_GEOMETRY_NAMES, *extra_names):
        found = find_column(std_name, names)
        if found is not None:
            return found
    return None


def _crs_short(crs) -> str:
    """Short CRS label (e.g. 'EPSG:28992') for verbose output, avoiding full PROJJSON."""
    if crs is None:
        return "none"
    if isinstance(crs, str):
        return crs
    if isinstance(crs, dict):
        cid = crs.get("id")
        if isinstance(cid, dict):
            return f"{cid.get('authority', '?')}:{cid.get('code', '?')}"
        return crs.get("name", "custom")
    return "custom"


def _summarize_geo_metadata(geo_meta) -> str:
    """One-line geo-metadata summary for verbose output (no full CRS dump)."""
    if not isinstance(geo_meta, dict):
        return str(geo_meta)
    columns = geo_meta.get("columns", {})
    cols = (
        "; ".join(
            f"{name}(encoding={col.get('encoding', '?')}, crs={_crs_short(col.get('crs'))}, "
            f"types={col.get('geometry_types', [])})"
            for name, col in columns.items()
        )
        if isinstance(columns, dict)
        else ""
    )
    return (
        f"version={geo_meta.get('version', '?')}, "
        f"primary_column={geo_meta.get('primary_column', '?')}, columns=[{cols}]"
    )


class GeometryColumnNotFoundError(GeometryError):
    """The one error for "this source has no geometry column"."""

    def __init__(self, source=None):
        where = f" in {source}" if source is not None else ""
        names = ", ".join(f"'{n}'" for n in STANDARD_GEOMETRY_NAMES[:-1])
        names += f" or '{STANDARD_GEOMETRY_NAMES[-1]}'"
        super().__init__(
            f"No geometry column found{where}. Expected a 'geo' primary_column, a column "
            f"named {names}, or a native geometry column. Name one with --geometry-column."
        )
        self.source = source


def _block_primary(block, source: str | None) -> str | None:
    """The primary column a ``geo`` block names, in either the current or legacy list form.

    A non-string name is ignored with a warning.
    """
    if isinstance(block, dict):
        return carried_column_name(block.get("primary_column"), source=source)
    if isinstance(block, list):
        for col in block:
            if isinstance(col, dict) and col.get("primary", False):
                name = carried_column_name(col.get("name"), key="name", source=source)
                if name:
                    return name
    return None


def _is_geometry_type(type_name) -> bool:
    """A DuckDB GEOMETRY/GEOGRAPHY type, or a Parquet GEOMETRY/GEOGRAPHY logical type."""
    if isinstance(type_name, bool):
        return type_name
    if not type_name:
        return False
    from geoparquet_io.core.duckdb_metadata import is_geometry_column

    return duckdb_type_is_geometry(type_name) or is_geometry_column(str(type_name))


def _geometry_evidence(type_name) -> bool | None:
    """True for a geometry type, False for one that may hold geometry, None for one that cannot.

    An unknown type may hold geometry, and so may a Parquet list, which GeoArrow nests.
    """
    if _is_geometry_type(type_name):
        return True
    text = str(type_name or "BLOB")
    return None if _read_kind(text) == "unsupported" and not text.startswith("List") else False


def _block_declared(block) -> list[str]:
    """The geometry columns a ``geo`` block declares, in its order."""
    if isinstance(block, dict) and isinstance(block.get("columns"), dict):
        return [name for name in block["columns"] if isinstance(name, str)]
    if isinstance(block, list):
        return [c["name"] for c in block if isinstance(c, dict) and isinstance(c.get("name"), str)]
    return []


def _resolve_primary(primary: str | None, declared, columns, extra_names=()) -> str | None:
    """The one rule. ``columns`` is ``[(name, geometry evidence)]``, or None when
    the schema could not be read (then the block's word is all there is)."""
    if columns is None:
        return primary
    names = [name for name, _ in columns]
    for candidate in ([primary] if primary is not None else []) + list(declared):
        found = find_column(candidate, names)
        if found is not None:
            return found
    # By name, a geometry type beats bytes that may be anything. A text or number column called
    # ``geometry`` is only an answer when nothing better exists.
    return (
        _name_match([name for name, typed in columns if typed], extra_names)
        or _name_match([name for name, typed in columns if typed is not None], extra_names)
        or next((name for name, typed in columns if typed), None)
        or _name_match(names, extra_names)
    )


def _arrow_columns(schema) -> list[tuple[str, bool | None]]:
    """``[(name, geometry evidence)]``: a GeoArrow extension field is geometry."""
    return [(field.name, _arrow_evidence(field)) for field in schema]


def _arrow_evidence(field) -> bool | None:
    """:func:`_geometry_evidence` of an Arrow field."""
    import pyarrow.types as pat

    if _is_geoarrow_field(field):
        return True
    type_ = field.type.value_type if pat.is_dictionary(field.type) else field.type
    is_text = pat.is_string(type_) or pat.is_large_string(type_) or pat.is_string_view(type_)
    is_number = pat.is_primitive(type_) or pat.is_decimal(type_)
    return None if is_text or is_number else False


def _is_geoarrow_field(field) -> bool:
    name = getattr(field.type, "extension_name", None)
    return isinstance(name, str) and name.startswith("geoarrow.")


def _file_columns(raw_url: str, con, verbose: bool) -> list[tuple[str, bool | None]] | None:
    """``[(name, geometry evidence)]`` for a Parquet file's columns, None when unreadable.

    Falls back to the footer schema when DuckDB refuses the file over a malformed ``geo`` block.
    """
    own = con is None
    try:
        if own:
            from geoparquet_io.core.duckdb_utils import get_duckdb_connection

            con = get_duckdb_connection(load_spatial=None, load_httpfs=needs_httpfs(raw_url))
        described = describe_query(con, f"SELECT * FROM read_parquet({sql_path(raw_url)})")
        return [(name, _geometry_evidence(type_)) for name, type_ in described]
    except Exception as e:  # noqa: BLE001 - the footer, or the block, still answers
        if is_interrupt(e):
            raise
        if verbose:
            debug(f"Failed to read schema: {e}")
    finally:
        if own and con is not None:
            con.close()
    try:
        from geoparquet_io.core.duckdb_metadata import get_schema_info
        from geoparquet_io.core.parquet_schema import root_schema_columns

        return [
            (col["name"], _geometry_evidence(col.get("logical_type")))
            for col in root_schema_columns(get_schema_info(raw_url, con=None if own else con))
        ]
    except Exception as e:  # noqa: BLE001 - nothing readable: the block's word stands
        if is_interrupt(e):
            raise
        return None


def _described_columns(source) -> list[tuple[str, bool | None]]:
    columns = []
    for item in source:
        if isinstance(item, (tuple, list)):
            columns.append((item[0], _geometry_evidence(item[1] if len(item) > 1 else None)))
        else:
            columns.append((item, False))
    return columns


def _source_schema(source, geo, con, verbose):
    """``(block, label, [(name, geometry evidence)] or None)`` of any source the
    resolver takes: "typed columns of a source", spelled once."""
    import pyarrow as pa

    if source is None:
        # The block alone (no schema to read): its declared columns stand.
        return geo, None, [(name, False) for name in _block_declared(geo)]
    if isinstance(source, (str, os.PathLike)):
        label = str(source)
        if geo is None:
            from geoparquet_io.core.geo_metadata import raw_geo_of_file

            geo = raw_geo_of_file(label, con).value
            if verbose and geo:
                debug(f"Geo metadata: {_summarize_geo_metadata(geo)}")
        return geo, label, _file_columns(resolve_file_url(label, verbose=False), con, verbose)
    if isinstance(source, (pa.Table, pa.Schema)):
        schema = source.schema if isinstance(source, pa.Table) else source
        if geo is None:
            geo = sanitized_carried_geo(schema.metadata)
        return geo, None, _arrow_columns(schema)
    return geo, None, _described_columns(source)


def primary_geometry_column(
    source,
    *,
    geo=None,
    preferred: str | None = None,
    extra_names=(),
    con=None,
    verbose: bool = False,
) -> str | None:
    """The primary geometry column of a file, Arrow table, schema or typed columns, or ``None``.

    Tries the ``geo`` block, a standard name, a native type, then a standard name on text.
    """
    geo, label, columns = _source_schema(source, geo, con, verbose)
    primary = _block_primary(geo, label)
    if preferred is not None and columns is not None:
        present = find_column(preferred, [name for name, _ in columns])
        if present is not None:
            primary = present
    resolved = _resolve_primary(primary, _block_declared(geo), columns, extra_names)
    if verbose:
        debug(
            f"Primary geometry column: {resolved}"
            if resolved
            else "No geometry column found in the source"
        )
    return resolved


def require_geometry_column(column: str | None, source=None) -> str:
    """``column``, or :class:`GeometryColumnNotFoundError` naming ``source`` when it is None.

    Takes :func:`primary_geometry_column`'s *answer*, never a source.
    """
    if column is None:
        raise GeometryColumnNotFoundError(source)
    return column


@overload
def resolve_geometry_column(
    source,
    named: str | None = None,
    *,
    geo=None,
    where=None,
    required: Literal[True] = True,
    con=None,
    verbose: bool = False,
) -> str: ...


@overload
def resolve_geometry_column(
    source,
    named: str | None = None,
    *,
    geo=None,
    where=None,
    required: bool,
    con=None,
    verbose: bool = False,
) -> str | None: ...


def resolve_geometry_column(
    source,
    named: str | None = None,
    *,
    geo=None,
    where=None,
    required: bool = True,
    con=None,
    verbose: bool = False,
) -> str | None:
    """The geometry column a command runs on; raises if there is none, unless not ``required``.

    A ``named`` column that ``source`` lacks always raises, and is never swapped for another.
    """
    if named is None:
        found = primary_geometry_column(source, geo=geo, con=con, verbose=verbose)
        if not required:
            return found
        label = where if where is not None else _label_of(source)
        return require_geometry_column(found, label)
    _, label, columns = _source_schema(source, {} if geo is None else geo, con, verbose)
    if columns is None or any(name == named for name, _ in columns):
        return named
    label = where if where is not None else label
    in_where = f" in {label}" if label is not None else ""
    # The columns it does have, so a typo or a stale name is fixable.
    available = ", ".join(repr(name) for name, _ in columns) or "none"
    raise InvalidParameterError(
        "geometry_column",
        f"geometry column '{named}' not found{in_where}; its columns are: {available}",
    )


def _label_of(source) -> str | None:
    return str(source) if isinstance(source, (str, os.PathLike)) else None


def native_geometry_types_from_query(con, query: str, verbose: bool = False) -> dict[str, str]:
    """``{column: logical type string}`` for every geometry column the query emits.

    Returns ``{}`` if ``DESCRIBE`` fails. Never reports ``edges``: DuckDB has no ``GEOGRAPHY``.
    """

    try:
        described = describe_query(con, query)
    except Exception as e:  # noqa: BLE001 - a probe, never the write's failure
        if is_interrupt(e):
            raise
        if verbose:
            debug(f"Could not read geometry types off the output query: {e}")
        return {}

    native: dict[str, str] = {}
    for name, col_type in described:
        parsed = parse_duckdb_geo_type(col_type)
        if not name or parsed is None:
            continue
        family = "Geography" if parsed[0] == "GEOGRAPHY" else "Geometry"
        crs = parsed[1]
        native[name] = f"{family}Type(crs={crs})" if crs else f"{family}Type()"
    return native


def _detect_geometry_from_query(
    con, query: str, original_metadata: dict | None = None, verbose: bool = False
) -> str | None:
    """:func:`primary_geometry_column` of a query's output, its block read from the KV metadata
    ``original_metadata``. ``None`` when the query does not bind."""
    try:
        described = describe_query(con, query)
    except Exception as e:
        if is_interrupt(e):
            raise
        if verbose:
            debug(f"Error detecting geometry from query: {e}")
        return None
    geo = sanitized_carried_geo(original_metadata)
    return primary_geometry_column(described, geo=geo, verbose=verbose)


# A GeoArrow coordinate struct, bare (a point) or wrapped in one list level per
# nesting step, so `STRUCT(x DOUBLE, y DOUBLE)[][]` is a polygon's rings.
_GEOARROW_STRUCT_TYPE = re.compile(r"^STRUCT\((.*)\)((?:\[\])*)$", re.IGNORECASE | re.DOTALL)

# List depth of a GeoArrow column -> an encoding with the same coordinate path. Depth cannot
# tell linestring from multipoint, nor polygon from multilinestring, but the path matches.
_GEOARROW_ENCODING_BY_DEPTH = {0: "point", 1: "linestring", 2: "polygon", 3: "multipolygon"}

_READABLE_KINDS = frozenset({"native", "wkb", "geoarrow"})


def _geoarrow_struct_depth(duckdb_type: str) -> int | None:
    """List depth of a GeoArrow coordinate struct type, None when it is not one."""
    match = _GEOARROW_STRUCT_TYPE.match(duckdb_type.strip())
    if not match:
        return None
    fields = {fold(f.strip().split(" ")[0].strip('"')) for f in match.group(1).split(",")}
    if not {"x", "y"} <= fields:
        return None
    return len(match.group(2)) // 2


def _read_kind(duckdb_type: str | None) -> str:
    if duckdb_type is None:
        return "missing"

    text = duckdb_type.strip()
    if parse_duckdb_geo_type(text) is not None:
        return "native"
    if text.upper() == "BLOB":
        return "wkb"
    if _geoarrow_struct_depth(text) in _GEOARROW_ENCODING_BY_DEPTH:
        return "geoarrow"
    return "unsupported"


@dataclass(frozen=True)
class GeometryRead:
    """How SQL reads one geometry column: ``native``, ``wkb``, ``geoarrow`` or unreadable.

    ``expr`` maps zero-length and unparsable WKB to NULL. ``flat`` means no dictionary vectors.
    """

    column: str
    kind: str
    duckdb_type: str = ""
    flat: bool = False
    encoding: str | None = None

    @classmethod
    def for_type(cls, column: str, duckdb_type: str | None, *, flat: bool = False) -> GeometryRead:
        return cls(column, _read_kind(duckdb_type), duckdb_type or "", flat)

    @classmethod
    def for_geoarrow(cls, column: str, encoding: str) -> GeometryRead:
        """A GeoArrow column whose native encoding the ``geo`` block already names
        (``point`` ... ``multipolygon``), so no DuckDB type has to be probed."""
        return cls(column, "geoarrow", encoding=encoding.lower())

    @property
    def readable(self) -> bool:
        return self.kind in _READABLE_KINDS

    @property
    def native(self) -> bool:
        """The column already reaches SQL as GEOMETRY (or GEOGRAPHY): no decode."""
        return self.kind == "native"

    @property
    def quoted(self) -> str:
        return quote_identifier(self.column)

    @property
    def expr(self) -> str:
        """SQL for the value as GEOMETRY (NULL for a NULL or zero-length value).

        For a GeoArrow column this is only a representative point; see ``shape_expr``.
        """
        if self.kind == "wkb" and self.flat:
            q = self.quoted
            return f"(CASE WHEN octet_length({q}) > 0 THEN TRY({geom_from_wkb_sql(q)}) END)"
        if self.kind == "wkb":
            # CASE, not WHERE, so ST_GeomFromWKB never gets a bad value. The list_extract is
            # needed: on a dictionary vector DuckDB evaluates a bare call despite the CASE.
            flat = f"list_extract([{self.quoted}], 1)"
            return f"(CASE WHEN {self.parseable_sql} THEN {geom_from_wkb_sql(flat)} END)"
        if self.kind == "geoarrow":
            return self._geoarrow_point_expr()
        return self.quoted

    @property
    def shape_expr(self) -> str:
        """SQL for the whole value as GEOMETRY, never a representative point.

        A GeoArrow column is passed bare, so a function that needs a real shape fails on it.
        """
        return self.expr if self.kind in ("native", "wkb") else self.quoted

    @property
    def present_sql(self) -> str:
        """Predicate for a row that holds a geometry value to read."""
        return f"{self.quoted} IS NOT NULL AND {self.parseable_sql}"

    @property
    def parseable_sql(self) -> str:
        """Predicate for a value SQL can read as geometry; ``TRY(ST_GeomFromWKB(''))`` is not NULL.

        ``list_extract`` keeps one failing row from nulling a whole dictionary vector.
        """
        if self.kind != "wkb":
            return "TRUE"
        q = self.quoted
        if self.flat:
            return f"(octet_length({q}) > 0 AND TRY({geom_from_wkb_sql(q)}) IS NOT NULL)"
        flat = geom_from_wkb_sql(f"list_extract([{q}], 1)")
        return f"(octet_length({q}) > 0 AND TRY({flat}) IS NOT NULL)"

    @property
    def empty_sql(self) -> str:
        """Predicate for a value that is present but zero-length (never valid WKB)."""
        if self.kind == "wkb":
            return f"octet_length({self.quoted}) = 0"
        return "FALSE"

    @property
    def unparsable_sql(self) -> str:
        """Predicate for a non-empty value that is not valid WKB."""
        if self.kind == "wkb":
            return f"(octet_length({self.quoted}) > 0 AND NOT {self.parseable_sql})"
        return "FALSE"

    @property
    def problem(self) -> str | None:
        """Why this column cannot be read, or None when it can."""
        if self.kind == "missing":
            return f'geometry column "{self.column}" not found in the file'
        if self.kind == "unsupported":
            return (
                f'geometry column "{self.column}" has type {self.duckdb_type}, '
                "which is not WKB, a GEOMETRY type or a GeoArrow coordinate struct"
            )
        return None

    @property
    def geoarrow_encoding(self) -> str | None:
        """The GeoArrow native encoding (``point`` ... ``multipolygon``) of a
        ``geoarrow`` column, from its coordinate struct's list depth; else None."""
        if self.kind != "geoarrow":
            return None
        if self.encoding is not None:
            return self.encoding
        return _GEOARROW_ENCODING_BY_DEPTH[_geoarrow_struct_depth(self.duckdb_type) or 0]

    def _geoarrow_point_expr(self) -> str:
        encoding = self.geoarrow_encoding or "point"
        _, _, _, _, cx, cy = _geoarrow_coord_exprs(self.quoted, encoding)
        return f"ST_Point({cx}, {cy})"


@dataclass(frozen=True)
class ExtendedWkb:
    """How many stored values are extended WKB, the first 0-based row, and the SRIDs they name.

    ``unread`` says why the bytes of a remote file could not be read, so nothing was looked for.
    """

    count: int = 0
    first_row: int | None = None
    srids: tuple[int, ...] = ()
    unread: str | None = None


def _extended_parts(wkb: bytes) -> set[int | None]:
    """The SRID, or None, of each part whose type word has a flag that ISO WKB never sets.

    Raises ``struct.error``, ``IndexError`` or ``ValueError`` for a value that is not WKB.
    """
    found: set[int | None] = set()
    pos, parts = 0, 1
    while parts:
        order = "<" if wkb[pos] == 1 else ">"
        (word,) = struct.unpack_from(f"{order}I", wkb, pos + 1)
        pos, parts, srid = pos + 5, parts - 1, None
        band, kind = divmod(word & 0x1FFFFFFF, 1000)
        if band > 3 or not 1 <= kind <= 17:
            raise ValueError(f"unknown WKB type {word}")
        if word & 0x20000000:
            (srid,) = struct.unpack_from(f"{order}I", wkb, pos)
            pos += 4
        if word & 0xE0000000:
            found.add(srid)
        has_z = bool(word & 0x80000000) or band in (1, 3)
        has_m = bool(word & 0x40000000) or band in (2, 3)
        vertex = 8 * (2 + has_z + has_m)
        if kind == 1:
            pos += vertex
            continue
        (count,) = struct.unpack_from(f"{order}I", wkb, pos)
        pos += 4
        if kind in (2, 8):
            pos += count * vertex
        elif kind in (3, 17):
            for _ in range(count):
                (vertices,) = struct.unpack_from(f"{order}I", wkb, pos)
                pos += 4 + vertices * vertex
        else:
            parts += count
    if pos > len(wkb):
        raise ValueError("truncated WKB")
    return found


def _rows_with_type_flags(array):
    """The rows of a large-binary ``array`` that may hold an extended type word, found by bytes."""
    np = load_module("numpy")
    if not len(array) or array.buffers()[2] is None:
        return []
    offsets = np.frombuffer(array.buffers()[1], np.int64)[array.offset :][: len(array) + 1]
    data = np.frombuffer(array.buffers()[2], np.uint8)[offsets[0] : offsets[-1]]
    # A part starts with its byte order, 0 or 1, and then the four bytes of its type word.
    first, a, b, c, d = (data[i : max(len(data) - 4, 0) + i] for i in range(5))
    little = (first == 1) & (d >= 0x20) & (c == 0) & (b < 16)
    big = (first == 0) & (a >= 0x20) & (b == 0) & (c < 16)
    hits = np.flatnonzero(little | big) + offsets[0]
    return np.unique(np.searchsorted(offsets, hits, side="right") - 1).tolist()


#: Few enough rows that a batch of large polygons stays small in memory.
_SCAN_BATCH_ROWS = 64


@contextlib.contextmanager
def open_stored_parquet(parquet_file: str):
    """A PyArrow reader of RAW ``parquet_file``, local or remote; of a dataset, its first file."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    with contextlib.ExitStack() as stack:
        # Arrow would keep a large page's gigabytes, on top of what the caller needs next.
        stack.callback(pa.default_memory_pool().release_unused)
        path = get_first_parquet_file(parquet_file) or parquet_file
        handle = path
        if is_remote_url(path):  # A few rows, so read no more ahead than fsspec does over HTTP.
            handle = stack.enter_context(open_url(path, s3_block_size=mb_to_bytes(5)))
        # Buffered, so one huge row group is not read whole.
        yield stack.enter_context(
            pq.ParquetFile(handle, buffer_size=mb_to_bytes(1), pre_buffer=False)
        )


def find_extended_wkb(
    parquet_file: str, column: str, limit: int = 0, *, open_reader=open_stored_parquet
) -> ExtendedWkb:
    """Find extended WKB in the stored bytes of RAW ``parquet_file``, in ``limit`` rows (0: all).

    PyArrow reads them, because DuckDB rewrites a native GEOMETRY value as ISO WKB.
    """
    try:
        with open_reader(parquet_file) as reader:
            return _scan_extended_wkb(reader, column, limit)
    except Exception as error:
        if not is_remote_url(parquet_file):
            raise
        return ExtendedWkb(unread=redact_credentials(str(error) or type(error).__name__))


def _scan_extended_wkb(reader, column: str, limit: int) -> ExtendedWkb:
    import pyarrow as pa

    count, first_row, seen = 0, None, 0
    srids: set[int] = set()
    stored = find_column(column, reader.schema_arrow.names)
    if stored is None:
        return ExtendedWkb()
    rows = min(limit or _SCAN_BATCH_ROWS, _SCAN_BATCH_ROWS)
    for batch in reader.iter_batches(batch_size=rows, columns=[stored]):
        if limit:
            batch = batch.slice(0, limit - seen)
        values = batch.column(0)
        values = values.storage if isinstance(values, pa.ExtensionArray) else values
        if pa.types.is_nested(values.type) or pa.types.is_string(values.type):
            return ExtendedWkb()  # GeoArrow coordinates or WKT, neither of which is WKB.
        values = values.cast(pa.large_binary())
        for row in _rows_with_type_flags(values):
            try:
                parts = _extended_parts(values[row].as_py() or b"")
            except (struct.error, IndexError, ValueError):
                continue  # Not WKB at all, which is counted as unparsable instead.
            if parts:
                count += 1
                first_row = seen + row if first_row is None else first_row
                srids.update(srid for srid in parts if srid)
        seen += len(values)
        if limit and seen >= limit:
            break
    return ExtendedWkb(count, first_row, tuple(sorted(srids)))


@dataclass(frozen=True)
class GeometryPresence:
    """Row counts for a geometry column, and how many hold no readable value.

    The ``first_*_row`` fields are 0-based row indexes in the file.
    """

    total: int
    nulls: int
    empties: int
    first_empty_row: int | None
    unparsable: int = 0
    first_unparsable_row: int | None = None


def _find_described_type(described, column: str) -> str | None:
    by_name = {row[0]: str(row[1]) for row in described if row and row[0]}
    found = find_column(column, by_name)
    return by_name[found] if found is not None else None


def resolve_geometry_read(
    con, raw_url: str, column: str, *, relation: bool = False
) -> GeometryRead:
    """How ``column`` of RAW ``raw_url`` (or SQL, with ``relation``) is read on ``con``.

    To see the stored WKB bytes, call ``disable_geoparquet_conversion`` on ``con`` first.
    """
    source = raw_url if relation else f"read_parquet({sql_path(raw_url)})"
    described = describe_query(con, f"SELECT * FROM {source}")
    return GeometryRead.for_type(column, _find_described_type(described, column))


def geometry_value_sql(con, relation: str, column: str) -> str:
    """SQL for ``column`` of SQL ``relation`` as GEOMETRY. A damaged WKB value raises."""
    read = resolve_geometry_read(con, relation, column, relation=True)
    return geom_from_wkb_sql(read.quoted) if read.kind == "wkb" else read.quoted


def file_geometry_value_sql(parquet_file: str, column: str, source: str | None = None) -> str:
    """:func:`geometry_value_sql` for RAW ``parquet_file``, read as SQL ``source`` if given."""
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection_for_s3

    con = get_duckdb_connection_for_s3(parquet_file, load_spatial=True)
    try:
        url = resolve_file_url(parquet_file, verbose=False)
        relation = source or f"read_parquet({sql_path(url)})"
        return geometry_value_sql(con, relation, column)
    finally:
        con.close()


def _query_with_native_geometry(
    con, query: str, columns, *, native_output: bool, types: dict[str, str] | None = None
) -> str:
    """Decode surviving WKB/WKT declarations before native output or query statistics.

    ``types`` is the query's DESCRIBE, when the caller already has it.
    """
    if not native_output:
        return query
    if types is None:
        types = dict(describe_query(con, query))
    replacements = []
    for name in sorted(column for column in columns if column in types):
        read = GeometryRead.for_type(name, types[name])
        if read.kind == "wkb":
            replacements.append(f"{read.expr} AS {read.quoted}")
        elif read.duckdb_type == "VARCHAR":
            replacements.append(f"ST_GeomFromText({read.quoted}) AS {read.quoted}")
    if not replacements:
        return query
    return f"SELECT * REPLACE ({', '.join(replacements)}) FROM ({query})"


def create_geometry_view(con, relation: str, column: str, view: str | None = None) -> str:
    """The relation to read ``column`` from as GEOMETRY: ``relation`` or a new view.

    Only a WKB column needs a view. Malformed WKB raises when the view is read.
    """
    read = resolve_geometry_read(con, relation, column, relation=True)
    if read.kind != "wkb":
        return relation
    view = view or f"__gpio_geometry_{uuid.uuid4().hex}"
    quoted = read.quoted
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW {quote_identifier(view)} AS "
        f"SELECT * REPLACE ({geom_from_wkb_sql(quoted)} AS {quoted}) FROM {relation}"
    )
    return view


def register_geometry_column(
    con, name: str, table, column: str, *, row_index: str | None = None
) -> GeometryRead:
    """Register only ``column`` of the Arrow ``table`` as ``name``; return how SQL reads it.

    With ``row_index``, an int64 column of that name numbers the rows from 0.
    """
    np = load_module("numpy")
    import pyarrow as pa

    geometry = table.column(column)
    if pa.types.is_dictionary(geometry.type):
        geometry = geometry.cast(geometry.type.value_type)
    columns = {}
    if row_index is not None:
        columns[row_index] = pa.array(np.arange(table.num_rows, dtype=np.int64))
    columns[column] = geometry
    register_arrow(con, name, pa.table(columns))
    described = describe_query(con, f"SELECT * FROM {quote_identifier(name)}")
    return GeometryRead.for_type(column, _find_described_type(described, column), flat=True)


def numbered_rows(columns: Iterable[str], raw_url: str) -> tuple[str, str]:
    """``(table expression, 0-based row-index expression)`` for a file with these root columns.

    DuckDB refuses ``file_row_number`` on a file with a column of that name; that uses a window.
    """
    path = sql_path(raw_url)
    if has_column(columns, "file_row_number"):
        return f"read_parquet({path})", "row_number() OVER () - 1"
    return f"read_parquet({path}, file_row_number = true)", "file_row_number"


def count_geometry_presence(
    con, raw_url: str, read: GeometryRead, limit_clause: str
) -> GeometryPresence:
    """Count rows, NULL, zero-length and unparsable values over the sampled rows."""
    q = read.quoted
    empty, bad = read.empty_sql, read.unparsable_sql
    described = describe_query(con, f"SELECT * FROM read_parquet({sql_path(raw_url)})")
    source, row_number = numbered_rows((name for name, _ in described), raw_url)
    row = fetch_one(
        con.execute(f"""
        SELECT COUNT(*),
               COUNT(*) FILTER (WHERE {q} IS NULL),
               COUNT(*) FILTER (WHERE {empty}),
               MIN(__row) FILTER (WHERE {empty}),
               COUNT(*) FILTER (WHERE {bad}),
               MIN(__row) FILTER (WHERE {bad})
        FROM (
            SELECT {q}, {row_number} AS __row
            FROM {source}
            {limit_clause}
        )
    """)
    )
    return GeometryPresence(*row) if row else GeometryPresence(0, 0, 0, None)
