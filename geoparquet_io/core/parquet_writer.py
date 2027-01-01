"""The write facade: the decisions every gpio write shares, owned in one place."""

from __future__ import annotations

import math
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass, fields, replace
from typing import TYPE_CHECKING, Any, cast, overload

from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.crs_utils import (
    PARQUET_UNKNOWN_CRS,
    crs_of,
    source_crs_is_unknown,
)
from geoparquet_io.core.duckdb_utils import build_kv_metadata_clause, reraise_interrupt
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.file_type import detect_geoparquet_file_type
from geoparquet_io.core.geo_metadata import (
    DEFAULT_GEOPARQUET_VERSION,
    GEOPARQUET_VERSIONS,
    OVERVIEWS_KEY,
    carried_version,
    geoarrow_primary_encoding,
    is_geoparquet_1x,
    sanitized_carried_geo,
    sanitized_carried_geo_of_file,
)
from geoparquet_io.core.geoarrow_encoding import is_geoarrow_extension_field
from geoparquet_io.core.logging_config import debug, info
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.remote import RemoteOptions, remote_options_from_keywords
from geoparquet_io.core.sizing import mb_to_bytes

if TYPE_CHECKING:
    import duckdb
    import pyarrow as pa

# The unit DuckDB's Parquet writer emits row groups in. It rounds a ``ROW_GROUP_SIZE``
# request *up* to a multiple of this, never to the nearest.
WRITER_VECTOR_ROWS = 2_048

# The top of the 10,000-50,000 rows-per-group band ``gpio check`` advises. A copy of
# ``SPATIAL_ROW_COUNT_RANGE[1]``, because importing it would be a cycle; a test compares them.
SPATIAL_BAND_TOP_ROWS = 50_000


def align_to_writer_vector(rows: int, band_top: int = SPATIAL_BAND_TOP_ROWS) -> int:
    """Round a row-group row count up to a whole writer vector, as the writer would.
    Except 49,153-50,000, which rounds down to 49,152 so the result stays inside ``band_top``.
    """
    ceiling = max(1, math.ceil(rows / WRITER_VECTOR_ROWS)) * WRITER_VECTOR_ROWS
    if rows <= band_top < ceiling:
        return max(WRITER_VECTOR_ROWS, ceiling - WRITER_VECTOR_ROWS)
    return ceiling


# The row-group size every gpio write uses by default: the top of the spatial band as the writer
# can express it. Derived, so the number asked for is the number that lands.
DEFAULT_ROW_GROUP_ROWS = align_to_writer_vector(SPATIAL_BAND_TOP_ROWS)  # 49,152


@overload
def resolve_row_group_rows(
    row_group_rows: None,
    row_group_size_mb: None,
    param_name: str = ...,
    mb_param_name: str = ...,
) -> int: ...


@overload
def resolve_row_group_rows(
    row_group_rows: int | None,
    row_group_size_mb: float | None,
    param_name: str = ...,
    mb_param_name: str = ...,
) -> int | None: ...


def resolve_row_group_rows(
    row_group_rows: int | None,
    row_group_size_mb: float | None,
    param_name: str = "--row-group-size",
    mb_param_name: str = "--row-group-size-mb",
) -> int | None:
    """Decide a row group's rows: explicit count, else None for an MB target, else the default.
    Rounds to whole writer vectors, but keeps a count smaller than one; refuses rows below 1.
    """
    if row_group_rows is not None and row_group_rows < 1:
        raise InvalidParameterError(param_name, "must be at least 1")
    if row_group_size_mb is not None and row_group_size_mb <= 0:
        raise InvalidParameterError(mb_param_name, "must be greater than 0")
    if row_group_rows is None and row_group_size_mb is None:
        return DEFAULT_ROW_GROUP_ROWS
    if row_group_rows is None:
        return None
    if row_group_rows <= WRITER_VECTOR_ROWS:
        return row_group_rows

    aligned = align_to_writer_vector(row_group_rows)
    if aligned != row_group_rows:
        info(_rounding_note(row_group_rows, aligned))
    return aligned


def estimate_row_size(table) -> int:
    """Bytes per row of an in-memory Arrow table, never below 1.
    Counts large_* columns at 32-bit offsets, so DuckDB and pyarrow tables measure the same.
    """
    default_row_size = 100
    num_rows = max(1, table.num_rows)

    for accessor in ("get_total_buffer_size", "nbytes"):
        try:
            value = getattr(table, accessor)
            total_bytes = value() if callable(value) else value
            if total_bytes > 0:
                return max(1, total_bytes // num_rows - _large_offset_surplus(table))
        except Exception:
            continue

    return default_row_size


def _large_offset_surplus(table) -> int:
    """Bytes per row a table's 64-bit offsets add over the 32-bit ones."""
    import pyarrow as pa

    schema = getattr(table, "schema", None)
    if not isinstance(schema, pa.Schema):
        return 0
    large = 0
    for field in schema:
        arrow_type = field.type
        while isinstance(arrow_type, pa.BaseExtensionType):
            arrow_type = arrow_type.storage_type
        if (
            pa.types.is_large_string(arrow_type)
            or pa.types.is_large_binary(arrow_type)
            or pa.types.is_large_list(arrow_type)
        ):
            large += 1
    return 4 * large


#: Rows sampled from a query to measure bytes per row for an MB target. Large
#: enough to be representative, small enough to stay cheap.
_MB_ESTIMATE_SAMPLE_ROWS = 20_000


def _rows_for_byte_target(sample, row_group_size_mb: float, verbose: bool = False) -> int:
    """Turn an MB target into a row count from ``sample``'s bytes per row.
    Snapped to a whole writer vector, and never below one.
    """
    bytes_per_row = estimate_row_size(sample)
    rows = max(WRITER_VECTOR_ROWS, int(mb_to_bytes(row_group_size_mb) // bytes_per_row))
    rows = align_to_writer_vector(rows)
    if verbose:
        debug(
            f"Resolved --row-group-size-mb {row_group_size_mb} to {rows:,} rows/group "
            f"(~{bytes_per_row} bytes/row)"
        )
    return rows


def resolve_row_group_rows_for_table(
    table,
    row_group_rows: int | None,
    row_group_size_mb: float | None,
    param_name: str = "--row-group-size",
    mb_param_name: str = "--row-group-size-mb",
    verbose: bool = False,
) -> int:
    """:func:`resolve_row_group_rows`, with an MB target turned into rows from the first 20,000.
    Never capped at the table's row count; an empty table gets the default.
    """
    resolved = resolve_row_group_rows(row_group_rows, row_group_size_mb, param_name, mb_param_name)
    if resolved is not None:
        return resolved
    if table.num_rows <= 0:
        return DEFAULT_ROW_GROUP_ROWS
    # resolve answers None only for an MB target, so there is one here.
    # A compact prefix makes chunking and retained slice buffers irrelevant.
    import pyarrow as pa
    import pyarrow.compute as pc

    if not isinstance(table, (pa.Table, pa.RecordBatch)):
        # Table-like measurement adapters expose bytes directly, without Arrow buffers.
        return _rows_for_byte_target(table, cast(float, row_group_size_mb), verbose)
    sample = pc.take(table, pa.array(range(min(table.num_rows, _MB_ESTIMATE_SAMPLE_ROWS))))
    return _rows_for_byte_target(sample, cast(float, row_group_size_mb), verbose)


def regroup(chunks, rows):
    """Yield groups of ``rows`` (one count or successive counts); the last takes the remainder.
    ``chunks`` are record batches or tables, and groups come back as the same kind.
    """
    import itertools

    import pyarrow as pa

    targets = itertools.repeat(rows) if isinstance(rows, int) else iter(rows)
    target = next(targets, None)
    pending: list = []
    held = 0

    def joined():
        if isinstance(pending[0], pa.Table):
            return pa.concat_tables(pending)
        return pa.concat_batches(pending)

    for chunk in chunks:
        while chunk.num_rows:
            take = min(target - held, chunk.num_rows)
            pending.append(chunk.slice(0, take))
            held += take
            chunk = chunk.slice(take)
            if held == target:
                yield joined()
                pending, held = [], 0
                target = next(targets, None)
    if held:
        yield joined()


def located_row_group_layout(parquet_file, geometry_column: str) -> list[int] | None:
    """Merge unlocated groups into their nearest preceding located group, keeping row order.
    None when no rewrite is needed, including when the whole file is unlocated.
    """
    from geoparquet_io.core.geo_metadata import geometry_stats_of

    original = [
        parquet_file.metadata.row_group(i).num_rows for i in range(parquet_file.num_row_groups)
    ]
    layout: list[int] = []
    leading = 0
    for index, rows in enumerate(original):
        group = parquet_file.read_row_group(index, columns=[geometry_column])
        if geometry_stats_of(group, geometry_column).bbox is not None:
            layout.append(leading + rows)
            leading = 0
        elif layout:
            layout[-1] += rows
        else:
            leading += rows
    return layout if layout and layout != original else None


def resolve_row_group_rows_for_sample(
    table,
    row_group_rows: int | None,
    row_group_size_mb: float | None,
    *,
    final: bool = True,
    verbose: bool = False,
) -> int | None:
    """:func:`resolve_row_group_rows_for_table` on a bounded sample of ``table``'s leading rows.
    With ``final=False``, returns ``None`` (keep buffering) until the sample is full.
    """
    resolved = resolve_row_group_rows(row_group_rows, row_group_size_mb)
    if resolved is not None:
        return resolved
    if not final and table.num_rows < _MB_ESTIMATE_SAMPLE_ROWS:
        return None
    return resolve_row_group_rows_for_table(
        table, row_group_rows, row_group_size_mb, verbose=verbose
    )


def sized_stream(chunks, row_group_rows: int | None, row_group_size_mb: float | None, schema):
    """``(chunks, rows)`` for :func:`regroup`: a stream and its row-group count.
    For a byte target, buffers leading chunks to measure and puts them back in order.
    """
    import itertools

    import pyarrow as pa

    rows = resolve_row_group_rows(row_group_rows, row_group_size_mb)
    if rows is not None:
        return chunks, rows

    def joined(head):
        if isinstance(head[0], pa.Table):
            return pa.concat_tables(head)
        return pa.Table.from_batches(head)

    chunks = iter(chunks)
    head: list = []
    for chunk in chunks:
        head.append(chunk)
        rows = resolve_row_group_rows_for_sample(joined(head), None, row_group_size_mb, final=False)
        if rows is not None:
            return itertools.chain(head, chunks), rows
    sample = joined(head) if head else schema.empty_table()
    rows = resolve_row_group_rows_for_sample(sample, None, row_group_size_mb)
    return itertools.chain(head, chunks), rows


def resolve_row_group_rows_for_query(
    con: duckdb.DuckDBPyConnection,
    query: str,
    row_group_rows: int | None,
    row_group_size_mb: float | None,
    verbose: bool = False,
) -> int:
    """:func:`resolve_row_group_rows_for_table` for a query, measured on its first output rows.
    Keep ORDER BY, or the sample differs from the other resolvers'. On failure, the default.
    """
    resolved = resolve_row_group_rows(row_group_rows, row_group_size_mb)
    if resolved is not None:
        return resolved
    try:
        sample = (
            con.sql(f"SELECT * FROM ({query}) LIMIT {_MB_ESTIMATE_SAMPLE_ROWS}").arrow().read_all()
        )
    except Exception as exc:  # pragma: no cover - defensive, fall back to the default
        reraise_interrupt(exc)
        debug(f"Could not sample rows for the --row-group-size-mb estimate: {exc}")
        return DEFAULT_ROW_GROUP_ROWS
    if sample.num_rows == 0:
        return DEFAULT_ROW_GROUP_ROWS
    # resolve answers None only for an MB target, so there is one here.
    return resolve_row_group_rows_for_table(sample, None, row_group_size_mb, verbose=verbose)


def resolve_row_group_rows_for_write(
    con: duckdb.DuckDBPyConnection,
    query: str,
    row_group_rows: int | None,
    row_group_size_mb: float | None,
    memory_limit: str | None,
    verbose: bool = False,
) -> int:
    """:func:`resolve_row_group_rows_for_query` for a write, its MB sample under the write's cap.
    The sample runs before any strategy's memory scope, so it takes its own.
    """
    if row_group_rows is not None or row_group_size_mb is None:
        return resolve_row_group_rows_for_query(
            con, query, row_group_rows, row_group_size_mb, verbose
        )
    with scoped_write_memory_limit(con, memory_limit, verbose):
        return resolve_row_group_rows_for_query(con, query, None, row_group_size_mb, verbose)


def resolve_row_group_rows_for_rewrite(num_rows: int, input_row_groups: int) -> int:
    """Rows per group for a rewrite that must not lose the input's row groups.
    The spatial check cannot judge a file with too few. Never below one writer vector.
    """
    if input_row_groups <= 1 or math.ceil(num_rows / DEFAULT_ROW_GROUP_ROWS) >= input_row_groups:
        return DEFAULT_ROW_GROUP_ROWS
    per_group = num_rows // input_row_groups
    return max(WRITER_VECTOR_ROWS, per_group // WRITER_VECTOR_ROWS * WRITER_VECTOR_ROWS)


def _rounding_note(requested: int, landed: int) -> str:
    """The one sentence gpio says when a row-group request does not land."""
    return (
        f"Writing {landed:,} rows per row group rather than the requested "
        f"{requested:,}: the Parquet writer emits row groups in whole "
        f"{WRITER_VECTOR_ROWS:,}-row vectors, so {requested:,} is not a "
        "size a row group can have."
    )


def note_duckdb_copy_rounding(row_group_rows: int | None) -> None:
    """Say that DuckDB's ``COPY`` rounds a sub-vector request up to 2,048 rows.
    Call it only where ``COPY`` has the last word on the file; ``None`` says nothing.
    """
    if row_group_rows is None:
        return
    landed = align_to_writer_vector(row_group_rows)
    if landed != row_group_rows:
        info(_rounding_note(row_group_rows, landed))


def resolve_output_geoparquet_version(
    requested: str | None,
    *,
    input_file: str | None = None,
    original_metadata: Mapping | None = None,
    table: pa.Table | None = None,
    source_version: str | None = None,
    file_type: Mapping | None = None,
    preserve_input: bool = False,
    verbose: bool = False,
) -> str:
    """Decide the output version: explicit, else from file, metadata, table, source, then default.
    ``input_file`` must hold the rows the write reads. ``preserve_input`` keeps the exact version.
    """
    if requested is not None:
        if requested not in GEOPARQUET_VERSIONS:
            raise InvalidParameterError(
                "geoparquet_version",
                f"Unknown GeoParquet version {requested!r}; expected one of "
                f"{', '.join(GEOPARQUET_VERSIONS)}",
            )
        return requested

    if file_type is not None:
        from_file = _version_of_file_type(file_type, preserve_input)
    elif input_file:
        from_file = _version_of_file(input_file, verbose, preserve_input)
    else:
        from_file = None
    detected = (
        from_file
        or carried_geoparquet_version(original_metadata, preserve_input=preserve_input)
        or (_version_of_table(table, verbose, preserve_input) if table is not None else None)
        or source_version
    )
    if detected:
        if verbose:
            debug(f"Auto-detected GeoParquet version from input: {detected}")
        return detected
    return DEFAULT_GEOPARQUET_VERSION


def carried_geoparquet_version(
    metadata: Mapping | None, *, preserve_input: bool = False
) -> str | None:
    """The version a carried ``geo`` key resolves to: ``"1.1"``, ``"2.0"`` or None.
    None for no key, no version, a non-string version, or a major this writer cannot write.
    """
    return writable_geoparquet_version(
        carried_version(sanitized_carried_geo(metadata).get("version")),
        preserve_input=preserve_input,
    )


def writable_geoparquet_version(
    declared: str | None, *, preserve_input: bool = False
) -> str | None:
    """A declared ``geo.version`` as the version written for it (1.x -> 1.1, 2.x -> 2.0), or None.
    ``preserve_input`` keeps a 1.0.x as 1.0.
    """
    if is_geoparquet_1x(declared):
        return _declared_1x(declared) if preserve_input else "1.1"
    parts = declared.split(".") if declared else []
    return "2.0" if len(parts) >= 2 and parts[0] == "2" else None


def _version_of_file_type(info: Mapping, preserve_input: bool = False) -> str | None:
    """Step 1 from an already-detected file (``file_type`` and ``geo_version``)."""
    return _version_for_file_type(
        info.get("file_type"), info.get("geo_version"), preserve_input=preserve_input
    )


def _version_for_file_type(
    file_type: str | None, declared: str | None = None, *, preserve_input: bool = False
) -> str | None:
    """The version a file of this kind writes, or None for a file that is not GeoParquet.
    Auto mode upgrades 1.x to 1.1 and native-geo-only to 2.0; ``preserve_input`` keeps both.
    """
    if file_type == "geoparquet_v2":
        return "2.0"
    if file_type == "parquet_geo_only":
        return "parquet-geo-only" if preserve_input else "2.0"
    if file_type == "geoparquet_v1":
        return _declared_1x(declared) if preserve_input else "1.1"
    return None


def _declared_1x(declared: str | None) -> str:
    """A 1.x file's own minor version as a writable key: "1.0" for 1.0.x, else "1.1"."""
    return "1.0" if (declared or "").split(".")[:2] == ["1", "0"] else "1.1"


#: The output version for a GeoArrow-native primary column: the one key of
#: ``GEOPARQUET_VERSIONS`` whose writers pass a coordinate struct through and name its encoding.
GEOARROW_CARRIER_VERSION = "1.1-geoarrow"

#: Requests a GeoArrow primary can satisfy: both write version 1.1.0, which permits GeoArrow
#: encodings. 1.0 and 2.0 are WKB-only, and parquet-geo-only has no ``geo`` block.
_GEOARROW_REQUESTS = frozenset({"1.1", GEOARROW_CARRIER_VERSION})


def geoarrow_output_version(
    requested: str, encoding: str | None, geometry_column: str | None
) -> str:
    """The version an output whose primary holds GeoArrow-native geometry declares.
    Never re-encodes to WKB, so it refuses requests other than 1.1. ``encoding`` None means WKB.
    """
    if not encoding:
        return requested
    if requested in _GEOARROW_REQUESTS:
        return GEOARROW_CARRIER_VERSION
    column = geometry_column or "the geometry column"
    raise InvalidParameterError(
        "geoparquet_version",
        f'{requested} stores geometry as WKB, but "{column}" holds GeoArrow-native '
        f"{encoding} geometry, which gpio does not re-encode as WKB. Write "
        f"--geoparquet-version {GEOARROW_CARRIER_VERSION} (what auto mode picks for "
        "this input) to keep the native encoding.",
    )


def _version_of_file(
    parquet_file: str, verbose: bool = False, preserve_input: bool = False
) -> str | None:
    """What a parquet file says about its version: ``2.0``, ``1.1``, ``1.1-geoarrow`` or None.
    None when the file cannot be inspected or says nothing.
    """
    try:
        info = detect_geoparquet_file_type(parquet_file, verbose)
    except Exception as e:
        reraise_interrupt(e)
        debug(f"Version auto-detect failed for {parquet_file}: {e}; falling back to default")
        return None

    file_type = info.get("file_type")
    # Keep the declared 1.x as is, except over native data: "1.1" names the WKB carrier, and
    # only 1.1-geoarrow preserves a coordinate struct.
    if file_type == "geoparquet_v1" and _declares_geoarrow_encoding(parquet_file):
        # A GeoArrow-native file also declares 1.1.0, but "1.1" would write its nested-list
        # geometry under `encoding: WKB`, contradicting the schema.
        return GEOARROW_CARRIER_VERSION
    return _version_of_file_type(info, preserve_input)


def _declares_geoarrow_encoding(parquet_file: str) -> bool:
    """Whether the file's ``geo`` block declares native GeoArrow for its primary column."""
    try:
        return geoarrow_primary_encoding(sanitized_carried_geo_of_file(parquet_file)) is not None
    except Exception as e:  # unreadable footer: the version decision stands as made
        reraise_interrupt(e)
        debug(f"GeoArrow encoding check failed for {parquet_file}: {e}")
        return False


def _version_of_table(
    table: pa.Table, verbose: bool = False, preserve_input: bool = False
) -> str | None:
    """What an Arrow table's own schema says about its version.
    With no ``geo`` key, a GeoArrow column is native data, read off the field and not only the type.
    """
    metadata = table.schema.metadata
    if metadata and b"geo" in metadata:
        block = sanitized_carried_geo(metadata)
        declared_1x = is_geoparquet_1x(carried_version(block.get("version")))
        if declared_1x and geoarrow_primary_encoding(block):
            # Keep the encoding: plain "1.1" would label the coordinate struct `WKB`.
            return GEOARROW_CARRIER_VERSION
        return carried_geoparquet_version(metadata, preserve_input=preserve_input)
    if any(is_geoarrow_extension_field(field) for field in table.schema):
        if verbose:
            debug("Native geo types with no geo key: native-geo-only data")
        return _version_for_file_type("parquet_geo_only", preserve_input=preserve_input)
    return None


def version_to_describe(schema: pa.Schema) -> str:
    """The ``version=`` an in-memory description of ``schema`` composes with.
    The carried block's version, else 2.0 for a GeoArrow column, else the default.
    """
    return resolve_output_geoparquet_version(None, table=schema.empty_table())


def resolve_input_crs(
    input_crs: dict | str | None,
    *,
    input_file: str | None = None,
    original_metadata: Mapping | None = None,
    geometry_column: str | None = None,
    verbose: bool = False,
) -> dict | str | None:
    """Decide the output's CRS: none without a geometry column, else the caller's, else the input's.
    None means the default CRS or an unreadable input; an unknown CRS is PARQUET_UNKNOWN_CRS.
    """
    if not geometry_column:
        return None
    if input_crs is not None:
        return input_crs
    if not input_file:
        from geoparquet_io.core.write_strategies.base import type_crs_for

        # A piped input has no file. The output keeps its block's CRS, and the type must agree.
        columns = sanitized_carried_geo(original_metadata).get("columns") or {}
        return type_crs_for(columns.get(geometry_column))

    try:
        # RAW path: crs_of escapes its own argument. The geometry column picks which native
        # column's CRS a block-less input means; the first in schema order can be a secondary's.
        crs = crs_of(input_file, verbose=verbose, geometry_column=geometry_column)
        if crs is None and source_crs_is_unknown(input_file, geometry_column):
            # An unknown CRS is a fact about the output too.
            return PARQUET_UNKNOWN_CRS
        return crs
    except Exception as exc:  # pragma: no cover - defensive, see docstring
        reraise_interrupt(exc)
        debug(f"CRS auto-detect failed for {input_file}: {exc}; leaving the CRS unstated")
        return None


# Schema-metadata keys that describe the *input's* schema or row groups, so they must never
# ride into a write. A stale `pandas` block relabels rows and can shift naive timestamps.
_CARRIED_SCHEMA_METADATA_KEYS = frozenset({"geo", "ARROW:schema", "pandas", OVERVIEWS_KEY})
_CARRIED_SCHEMA_METADATA_KEYS_BYTES = frozenset(
    key.encode("utf-8") for key in _CARRIED_SCHEMA_METADATA_KEYS
)


def _as_bytes(value: str | bytes) -> bytes:
    return value.encode("utf-8") if isinstance(value, str) else value


def output_schema_metadata(
    metadata: Mapping[str | bytes, str | bytes] | Mapping[bytes, bytes] | None,
    geoparquet_version: str | None,
    extra_kv_metadata: Mapping[str, str] | Mapping[str | bytes, str | bytes] | None = None,
) -> dict[bytes, bytes]:
    """The file-level KV metadata an output gets from its table's metadata, as ``bytes``.
    Drops keys describing the input's rows; the generated ``geo`` wins over ``extra_kv_metadata``.
    """
    dropped = _CARRIED_SCHEMA_METADATA_KEYS_BYTES
    if geoparquet_version != "parquet-geo-only":
        dropped = dropped - {b"geo"}

    result = {
        _as_bytes(key): _as_bytes(value)
        for key, value in (metadata or {}).items()
        if _as_bytes(key) not in dropped
    }
    for key, value in (extra_kv_metadata or {}).items():
        encoded_key = _as_bytes(key)
        if encoded_key == b"geo":
            if geoparquet_version == "parquet-geo-only" or b"geo" in result:
                continue
        result[encoded_key] = _as_bytes(value)
    return result


def apply_output_kv_metadata(
    table: pa.Table,
    geoparquet_version: str | None,
    extra_kv_metadata: dict[str, str] | None = None,
) -> pa.Table:
    """Give ``table`` its output's file-level KV metadata (zero-copy).
    Call it before any early return in ``write_from_table``, or the input's stale keys survive.
    """
    metadata = output_schema_metadata(table.schema.metadata, geoparquet_version, extra_kv_metadata)
    return table.replace_schema_metadata(metadata)


def geoparquet_copy_options(duckdb_version: str, kv_pairs: Mapping[str, str] | None) -> list[str]:
    """The ``GEOPARQUET_VERSION`` and ``KV_METADATA`` options of one DuckDB ``COPY`` (RAW pairs).
    DuckDB appends its own ``geo`` to a supplied one unless 'NONE', so V1 and BOTH refuse one.
    """
    pairs = dict(kv_pairs or {})
    if "geo" in pairs and duckdb_version != "NONE":
        if duckdb_version != "V2":
            raise ValueError(
                f"a supplied geo block cannot be written beside GEOPARQUET_VERSION "
                f"'{duckdb_version}': DuckDB would append its own geo key, and 'NONE' "
                f"would write the geometry column native"
            )
        duckdb_version = "NONE"
    options = [f"GEOPARQUET_VERSION '{duckdb_version}'"]
    kv_clause = build_kv_metadata_clause(pairs)
    if kv_clause:
        options.append(kv_clause)
    return options


def _leaf_paths(name: str, arrow_type) -> Iterator[str]:
    """The Parquet leaf paths an Arrow column is written as, in schema order.
    pyarrow names a dictionary-encoding request by leaf path, so ``bbox`` misses ``bbox.xmin``.
    """
    import pyarrow as pa

    while isinstance(arrow_type, pa.BaseExtensionType):
        arrow_type = arrow_type.storage_type
    if pa.types.is_dictionary(arrow_type):
        arrow_type = arrow_type.value_type
    if pa.types.is_struct(arrow_type):
        for i in range(arrow_type.num_fields):
            child = arrow_type.field(i)
            yield from _leaf_paths(f"{name}.{child.name}", child.type)
    elif pa.types.is_map(arrow_type):
        yield from _leaf_paths(f"{name}.key_value.key", arrow_type.key_type)
        yield from _leaf_paths(f"{name}.key_value.value", arrow_type.item_type)
    elif (
        pa.types.is_list(arrow_type)
        or pa.types.is_large_list(arrow_type)
        or pa.types.is_fixed_size_list(arrow_type)
    ):
        yield from _leaf_paths(f"{name}.list.element", arrow_type.value_type)
    else:
        yield name


def dictionary_columns(schema: pa.Schema, geometry_columns: Collection[str] = ()) -> list[str]:
    """The leaf columns a pyarrow write may dictionary-encode: all but the geometry.
    WKB is unique per row, so a dictionary is a second copy. Pass it as ``use_dictionary``.
    """
    geometry = set(geometry_columns)
    geometry.update((sanitized_carried_geo(schema.metadata).get("columns") or {}).keys())
    geometry.update(field.name for field in schema if is_geoarrow_extension_field(field))
    return [
        path
        for field in schema
        if field.name not in geometry
        for path in _leaf_paths(field.name, field.type)
    ]


def without_geometry_dictionary(
    writer_kwargs: dict, schema: pa.Schema, geometry_columns: Collection[str] = ()
) -> dict:
    """``writer_kwargs`` with ``use_dictionary`` limited to the non-geometry columns.
    Every pyarrow write must ask here: pyarrow's default dictionary-encodes every column.
    """
    return {**writer_kwargs, "use_dictionary": dictionary_columns(schema, geometry_columns)}


@dataclass
class ParquetWriteSettings:
    """
    Central configuration for Parquet write best practices.
    Single source of truth for compression, row groups, and other settings.
    """

    #: ``None`` means the owner's default (``compression.resolve_codec``):
    #: ZSTD, at the codec's documented level.
    compression: str | None = None
    compression_level: int | None = None

    DEFAULT_PARQUET_VERSION = "2.6"

    def get_pyarrow_kwargs(
        self,
        row_group_rows: int,
        schema: pa.Schema | None = None,
        geometry_columns: Collection[str] = (),
    ) -> dict:
        """Get kwargs dict for PyArrow write_table(), from an already resolved ``row_group_rows``.
        Without ``schema``, pyarrow's default dictionary encoding applies to every column.
        """
        # The owner validates the codec and level and drops a level the codec
        # does not take; it is the only codec list in the package.
        codec_kwargs = resolve_codec(
            self.compression, self.compression_level, context="write"
        ).pyarrow_kwargs()

        kwargs = {
            "row_group_size": row_group_rows,
            **codec_kwargs,
            "write_statistics": True,
            "use_dictionary": (
                True if schema is None else dictionary_columns(schema, geometry_columns)
            ),
            "version": self.DEFAULT_PARQUET_VERSION,
        }

        return kwargs


def write_arrow_table(
    table: pa.Table,
    output_path: str,
    compression: str | None,
    compression_level: int | None,
    row_group_rows: int | None,
    row_group_size_mb: float | None,
    geoparquet_version: str | None,
    geometry_column: str | None,
    verbose: bool = False,
    extra_kv_metadata: dict[str, str] | None = None,
) -> None:
    """Write an Arrow table as the facade says: the one final pyarrow table write.
    The table's ``geo`` block is the caller's, written as given.
    """
    # Resolving again is harmless, and covers paths that arrive here without a decided count.
    rows_per_group = resolve_row_group_rows_for_table(table, row_group_rows, row_group_size_mb)

    # Use central configuration for write settings
    settings = ParquetWriteSettings(compression=compression, compression_level=compression_level)
    write_kwargs = settings.get_pyarrow_kwargs(
        rows_per_group,
        schema=table.schema,
        geometry_columns=[geometry_column] if geometry_column else (),
    )

    if verbose:
        codec = resolve_codec(compression, compression_level, context="write")
        debug(f"Writing with {codec.description} compression")
        debug(f"Row group size: {rows_per_group:,} rows")

    # The last word on file-level keys: some helpers call this without passing through a strategy.
    table = apply_output_kv_metadata(table, geoparquet_version, extra_kv_metadata)

    import pyarrow.parquet as pq

    pq.write_table(table, output_path, **write_kwargs)


#: The keywords every funnel takes; :meth:`WriteOptions.funnel_kwargs` emits these.
_FUNNEL_FIELDS = (
    "compression",
    "compression_level",
    "row_group_size_mb",
    "row_group_rows",
    "profile",
    "geoparquet_version",
    "memory_limit",
)
#: CLI parameter -> WriteOptions field, where the two spell it differently.
_CLI_SPELLINGS = {"row_group_size": "row_group_rows", "write_memory": "memory_limit"}
#: The fields that decide the written bytes (:meth:`WriteOptions.sets_output_layout`).
_LAYOUT_FIELDS = (
    "compression",
    "compression_level",
    "row_group_size_mb",
    "row_group_rows",
    "geoparquet_version",
)


@dataclass(frozen=True, kw_only=True)
class WriteOptions:
    """How a GeoParquet file is written, as one value (``gpio.WriteOptions``).
    None means "not asked", so an explicit default stays visible. ``profile`` is deprecated.
    """

    #: Parquet codec (ZSTD, GZIP, BROTLI, LZ4, SNAPPY, UNCOMPRESSED); None writes ZSTD.
    compression: str | None = None
    #: Codec level; None takes the codec's default.
    compression_level: int | None = None
    #: Target row-group size in MB; exclusive with ``row_group_rows``.
    row_group_size_mb: float | None = None
    #: Rows per row group.
    row_group_rows: int | None = None
    #: Deprecated: use ``remote=gpio.RemoteOptions(profile=...)``.
    profile: str | None = None
    #: Output version; None preserves or auto-detects.
    geoparquet_version: str | None = None
    #: DuckDB memory cap for the write, such as ``"2GB"``; None takes gpio's default.
    memory_limit: str | None = None
    #: ``"duckdb-kv"``, ``"in-memory"``, ``"streaming"``, ``"disk-rewrite"`` or ``"auto"``.
    write_strategy: str | None = None
    #: How the destination's object store is reached; does not change the written bytes.
    remote: RemoteOptions | None = RemoteOptions()

    def __post_init__(self) -> None:
        """Reconcile the deprecated ``profile`` field with ``remote``, so both read the same value.
        Warns only for ``profile`` with no ``remote``, so ``dataclasses.replace`` stays quiet.
        """
        if self.remote is None:  # a caller that forwards `remote=None` by name
            object.__setattr__(self, "remote", RemoteOptions())
        if self.profile is None:
            if self.remote.profile is not None:
                object.__setattr__(self, "profile", self.remote.profile)
            return
        if not self.remote:
            built = remote_options_from_keywords("WriteOptions", None, profile=self.profile)
            object.__setattr__(self, "remote", built)
            return
        if self.remote.profile is None:
            object.__setattr__(self, "remote", replace(self.remote, profile=self.profile))
        elif self.remote.profile != self.profile:
            raise TypeError(
                f"WriteOptions got profile={self.profile!r} and "
                f"remote=RemoteOptions(profile={self.remote.profile!r}); "
                "set the AWS profile in one place"
            )

    def remote_access(self) -> RemoteOptions:
        """``remote``, never None: how the destination's object store is reached."""
        return self.remote if self.remote is not None else RemoteOptions()

    @classmethod
    def pick(cls, values: Mapping[str, Any]) -> WriteOptions:
        """The options named in *values*; other keys are ignored, absent fields stay unset."""
        return cls(**{f.name: values[f.name] for f in fields(cls) if f.name in values})

    @classmethod
    def from_cli(cls, **params: Any) -> WriteOptions:
        """The one ``WriteOptions`` a CLI write command builds from its Click parameters.
        An unset flag is None. Other parameters are ignored, ``threads`` included.
        """
        return cls.pick({_CLI_SPELLINGS.get(name, name): value for name, value in params.items()})

    def sets_output_layout(self) -> bool:
        """Whether any option that decides the written bytes was asked for.
        A writer may copy its input verbatim only when this is False.
        """
        return any(getattr(self, name) is not None for name in _LAYOUT_FIELDS)

    def funnel_kwargs(self) -> dict[str, Any]:
        """The keywords every funnel takes, for ``funnel(..., **options.funnel_kwargs())``.
        Unset fields are left out, and ``write_strategy`` is never included.
        """
        return {
            name: value for name in _FUNNEL_FIELDS if (value := getattr(self, name)) is not None
        }
