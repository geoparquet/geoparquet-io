"""Catalog-free Apache Iceberg output: the version gate and the writer.

DuckDB's own COPY (``COPY ... TO '<dir>' (FORMAT iceberg, "format-version" 3)``)
is the only writer gpio has verified produces a conformant Iceberg
format-version-3 table with a native ``geometry(<crs>)`` schema field (plan:
docs/superpowers/plans/2026-12-02-iceberg-output.md, "Hands-on results").
There is no append and no in-place replace: one COPY writes one snapshot with
one data file into a fresh directory.

DuckDB 1.5.x accepts the exact same COPY syntax and "succeeds" -- but silently
drops the ``"format-version"`` option (every spelling other than the
quoted, hyphenated ``"format-version"`` is ignored, not rejected) and writes a
spec-invalid format-version-2 table that DuckDB 2.0 then refuses to read back
(verified empirically 2026-12-02). Nothing about that COPY's result says it
happened, so :func:`require_iceberg_write_support` gates on
``duckdb_capabilities()`` alone, before any write is attempted.
"""

from __future__ import annotations

import contextlib
import json
import re
import shlex
import shutil
from collections.abc import Callable
from pathlib import Path, PurePosixPath, PureWindowsPath
from types import ModuleType
from urllib.parse import urlparse

from geoparquet_io.core.column_selection import find_column, fold
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.crs_utils import crs_equal, crs_of
from geoparquet_io.core.duckdb_utils import (
    _install_and_load_extension,
    describe_query,
    duckdb_capabilities,
    duckdb_type_is_geometry,
    fetch_one,
    get_duckdb_connection,
    quote_identifier,
    sql_literal,
    sql_path,
)
from geoparquet_io.core.exceptions import GeoParquetError, InvalidParameterError
from geoparquet_io.core.file_utils import (
    atomic_write,
    guard_input_not_inside_output_dir,
    handle_output_overwrite,
    has_glob_pattern,
    replacing_output_dir,
)
from geoparquet_io.core.format_writers import _reject_stdin_input
from geoparquet_io.core.geometry_detection import (
    primary_geometry_column,
    require_geometry_column,
)
from geoparquet_io.core.geometry_repair import require_planar_export_file
from geoparquet_io.core.logging_config import info, success, warn
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.optional_deps import require_fastavro
from geoparquet_io.core.partition.reader import require_single_file
from geoparquet_io.core.remote import is_remote_url, needs_httpfs
from geoparquet_io.core.sizing import format_size, mb_to_bytes

__all__ = [
    "relocate_iceberg_table",
    "require_iceberg_write_support",
    "write_iceberg_snapshot",
    "write_iceberg_table",
]


def _require_duckdb_v2() -> None:
    """The version half of the gate: refuse outright on DuckDB < 2.0.

    DuckDB 1.5.x silently ignores the ``"format-version"`` COPY option and
    writes a corrupt, spec-invalid table instead of refusing, so this is
    checked from version detection alone -- never by attempting the COPY and
    inspecting the result. Split out from :func:`require_iceberg_write_support`
    so :func:`write_iceberg_table` can run it, and the geometry/planar
    refusals, before the ``iceberg`` extension is ever installed or anything
    existing is deleted.
    """
    caps = duckdb_capabilities()
    if not caps.is_v2:
        raise GeoParquetError(
            "Iceberg output requires DuckDB >= 2.0 (installed: "
            f"{caps.version}). DuckDB 1.5.x silently ignores the "
            '"format-version" 3 COPY option and writes a corrupt, '
            "spec-invalid table instead of refusing, so this version floor "
            "is enforced before any write is attempted."
        )


def _load_iceberg_extension(con) -> None:
    """The extension half of the gate: INSTALL/LOAD ``iceberg`` on ``con``."""
    try:
        _install_and_load_extension(con, "iceberg")
    except Exception as e:
        raise GeoParquetError(
            "Iceberg output requires the DuckDB 'iceberg' extension, which "
            f"could not be installed or loaded: {e}"
        ) from e


def require_iceberg_write_support(con) -> None:
    """Refuse an Iceberg write before it starts: DuckDB < 2.0, or no 'iceberg' extension.

    The hard gate (plan "Global Constraints"), as a single call for a caller
    that wants both halves at once (as the tests do). :func:`write_iceberg_table`
    itself calls :func:`_require_duckdb_v2` and :func:`_load_iceberg_extension`
    separately, with the geometry and planar-edges refusals run in between, so
    the extension is never installed -- and nothing existing is ever deleted
    -- before every cheaper refusal has already passed.

    Args:
        con: A DuckDB connection the ``iceberg`` extension is loaded onto.

    Raises:
        GeoParquetError: DuckDB is older than 2.0, or the ``iceberg``
            extension could not be installed or loaded.
    """
    _require_duckdb_v2()
    _load_iceberg_extension(con)


def _is_absolute_anywhere(text: str) -> bool:
    """Is *text* an absolute path under POSIX **or** Windows rules?

    Both flavours, deliberately, because this path is not one gpio opens: it
    is baked into the table's metadata for some other machine's reader to
    resolve. ``/srv/data/table`` is a perfectly good location to publish from
    a Windows box when the table will be served from Linux, and
    ``Path.is_absolute()`` -- which follows whichever platform happens to be
    running -- calls it relative there. That is what failed all three Windows
    legs the first time this refusal shipped.
    """
    return PurePosixPath(text).is_absolute() or PureWindowsPath(text).is_absolute()


def _require_absolute_location(location: str) -> None:
    """Refuse a ``location`` that is not an absolute URL or an absolute path.

    ``location``'s whole job is to produce the paths a *remote* reader
    resolves, and nothing rebases an Iceberg path: a relative one is written
    into metadata.json verbatim and resolved against whatever directory the
    reader happens to be in. Given ``--location table_dir``, the write
    succeeded, reported "Created", and left a table whose manifest list
    ``iceberg_scan`` could not open -- the value echoed back in the success
    line as if it had been understood. An empty or blank one is worse still:
    every path becomes root-absolute (``/metadata/...``).

    So the shape is checked rather than the destination: a scheme (``://``)
    makes it a URL -- which this cannot and must not try to reach, since the
    table is uploaded there *after* the rewrite -- and otherwise it has to be
    an absolute filesystem path.
    """
    text = (location or "").strip()
    if urlparse(text).scheme or _is_absolute_anywhere(text):
        return
    raise GeoParquetError(
        f"--location must be an absolute URL or an absolute path, got {location!r}. "
        "Iceberg paths are never rebased by a reader, so a relative one would "
        "be resolved against whatever directory the reader runs in and the "
        "table would not open. Give the root the table will be served from, "
        "e.g. https://data.source.coop/account/repo/table/ or /srv/data/table."
    )


def _require_local_output_dir(output_dir: str) -> None:
    """Refuse a remote OUTPUT_DIR: gpio writes Iceberg tables locally only.

    An Iceberg table is a directory of files whose contents name each other
    by absolute path, and gpio finishes one in two steps: DuckDB's
    directory-shaped COPY, then (for ``location``) a read-decode-rewrite pass
    over the metadata Avro through
    :func:`~geoparquet_io.core.file_utils.atomic_write`, which has no remote
    implementation. Neither half is verified against object storage, and a
    half-written table is indistinguishable from a whole one, so this refuses
    rather than half-supporting it -- and names the route that does work.
    """
    if is_remote_url(output_dir):
        raise GeoParquetError(
            f"Iceberg output must be a local directory, not {output_dir}. An "
            "Iceberg table's files name each other by absolute path, so write "
            "it locally, rewrite those paths to the URL it will be served "
            "from with --location, then upload the directory:\n"
            "  gpio convert iceberg in.parquet table_dir/ --location "
            f"{output_dir}\n"
            f"  gpio publish upload table_dir/ {output_dir}"
        )


def _require_replaceable_output_dir(output_dir: str) -> None:
    """Refuse to delete something at OUTPUT_DIR that is not an Iceberg table.

    :func:`~geoparquet_io.core.file_utils.replacing_output_dir`, the
    replacement owner, is deliberately generic: it moves aside whatever tree
    it is given and deletes it on success. Recognising this command's own
    output is this command's job, so the guard lives here, and runs before
    that scope is entered: a mistyped OUTPUT_DIR
    plus ``--overwrite`` must not ``rmtree`` an unrelated directory, and a
    plain file there must refuse cleanly rather than surface
    ``NotADirectoryError`` from the rmtree.

    An *empty* directory is replaceable -- ``mkdir table_dir`` followed by a
    write is ordinary -- and so is one that holds a ``metadata/*.metadata.json``,
    which is what an Iceberg table (gpio-written or not) looks like.
    """
    path = Path(output_dir)
    if not path.exists():
        return

    if not path.is_dir():
        raise GeoParquetError(
            f"{output_dir} exists and is not a directory. Iceberg output is a "
            "directory (data/ + metadata/): point OUTPUT_DIR somewhere else, "
            "or delete that file yourself."
        )

    if not any(path.iterdir()):
        return

    if not any(path.glob("metadata/*.metadata.json")):
        raise GeoParquetError(
            f"{output_dir} is not empty and is not an Iceberg table (no "
            "metadata/*.metadata.json inside), so gpio will not delete it, "
            "even with --overwrite. Check OUTPUT_DIR, or delete it yourself "
            "first."
        )


#: The Iceberg table properties gpio's own write options resolve to, and the
#: only ones it sets. DuckDB applies a property it knows and silently records
#: one it does not in ``metadata.json``'s ``properties`` -- no error, no
#: effect -- so a misspelling here would be invisible except in the bytes.
#: Verified against duckdb 2.0.1 on 2026-12-03: each of these four changes the
#: written files, while ``COMPRESSION``, ``ROW_GROUP_SIZE``,
#: ``ROW_GROUP_SIZE_BYTES``, ``FILE_SIZE_BYTES`` and ``TABLE_PROPERTIES`` --
#: the spellings every other gpio COPY uses -- are accepted and ignored by
#: ``FORMAT iceberg``, which is why this writer cannot share them.
_CODEC_PROPERTY = "write.parquet.compression-codec"
_CODEC_LEVEL_PROPERTY = "write.parquet.compression-level"
_ROW_GROUP_BYTES_PROPERTY = "write.parquet.row-group-size-bytes"
_TARGET_FILE_BYTES_PROPERTY = "write.target-file-size-bytes"


def _size_bytes(size_mb: float | None, param_name: str) -> int | None:
    """One positive size in bytes from a size in MB, or ``None`` when unset."""
    if size_mb is None:
        return None
    if size_mb <= 0:
        raise InvalidParameterError(param_name, f"must be positive, got {size_mb}")
    return mb_to_bytes(size_mb)


def _write_properties(
    *,
    compression: str | None,
    compression_level: int | None,
    row_group_size_mb: float | None,
    target_file_size_mb: float | None,
) -> dict[str, str]:
    """The table properties one write sets, resolved through gpio's own owners.

    The codec comes from :func:`~geoparquet_io.core.compression.resolve_codec`,
    so an Iceberg table gets ZSTD and gpio's validation rather than DuckDB's
    Iceberg default of SNAPPY -- measured on real data, the difference is a
    table 1.5x the size of its own source. The level comes from that owner's
    ``"iceberg"`` context (:data:`~geoparquet_io.core.compression.ICEBERG_ZSTD_LEVEL`,
    9 rather than the global 15): this command's wall clock is entirely its
    write, so 15 cost 3.2x the time for 1.2% fewer bytes. The sizes are
    stated in bytes because that is the only unit the Iceberg properties take:
    there is no row-count equivalent (``write.parquet.row-group-size-rows`` is
    accepted and ignored), which is why this command offers no
    ``--row-group-size`` in rows the way every other gpio write command does.
    """
    codec = resolve_codec(compression, compression_level, context="iceberg")
    properties = {_CODEC_PROPERTY: codec.name.lower()}
    if codec.level is not None and codec.name == "ZSTD":
        # DuckDB's Iceberg writer takes a level for ZSTD only ("Compression
        # level is only supported for the ZSTD compression codec"), while
        # resolve_codec also resolves one for GZIP and BROTLI. Passing theirs
        # is a hard BinderException, so the level is dropped for them and
        # those codecs write at DuckDB's own default level.
        properties[_CODEC_LEVEL_PROPERTY] = str(codec.level)
    row_group_bytes = _size_bytes(row_group_size_mb, "row_group_size_mb")
    if row_group_bytes is not None:
        properties[_ROW_GROUP_BYTES_PROPERTY] = str(row_group_bytes)
    target_file_bytes = _size_bytes(target_file_size_mb, "target_file_size_mb")
    if target_file_bytes is not None:
        properties[_TARGET_FILE_BYTES_PROPERTY] = str(target_file_bytes)
    return properties


def _current_schema_fields(metadata: dict) -> list[dict]:
    """The fields of the schema ``metadata`` says is current (first one as a fallback)."""
    schemas = [schema for schema in metadata.get("schemas") or [] if isinstance(schema, dict)]
    if not schemas:
        return []
    current = metadata.get("current-schema-id")
    chosen = next((s for s in schemas if s.get("schema-id") == current), schemas[0])
    return [field for field in chosen.get("fields") or [] if isinstance(field, dict)]


def _read_table_metadata(output_dir: str) -> tuple[Path, dict] | None:
    """The written table's single current metadata.json, as ``(path, parsed)``.

    ``None`` when there is no metadata file or it will not parse. Both
    callers run *after* a COPY that has already succeeded, so neither treats
    an unreadable metadata.json as a reason to fail the write: the reporter
    degrades to its bare line, and the CRS check cannot see a disagreement it
    has no schema to read.
    """
    metadata_files = sorted((Path(output_dir) / "metadata").glob("*.metadata.json"))
    try:
        return metadata_files[0], json.loads(metadata_files[0].read_text(encoding="utf-8"))
    except (IndexError, OSError, ValueError):
        return None


def _declared_geometry_types(metadata: dict) -> list[str]:
    """The ``geometry(<crs>)`` type strings ``metadata``'s current schema declares."""
    return sorted(
        {
            field["type"]
            for field in _current_schema_fields(metadata)
            if isinstance(field.get("type"), str) and field["type"].startswith("geometry(")
        }
    )


def _declared_type_of(metadata: dict, geometry_column: str) -> str | None:
    """The ``geometry(<crs>)`` type ``metadata``'s current schema gives one column.

    ``None`` when that column is not typed as geometry there. A table with
    several geometry columns is why this exists rather than a set of every
    declared type: the CRS the caller compares against is the *primary*
    column's, so the type it is compared with has to be that column's too.
    A name the schema does not carry at all falls back to the one type every
    geometry field shares, and to ``None`` when they disagree -- there is then
    no field this can honestly claim is the primary's.
    """
    geometry_fields = [
        field
        for field in _current_schema_fields(metadata)
        if isinstance(field.get("type"), str) and field["type"].startswith("geometry(")
    ]
    names = [str(field.get("name")) for field in geometry_fields]
    match = find_column(geometry_column, names, option_name="geometry column")
    if match is not None:
        return str(geometry_fields[names.index(match)]["type"])
    distinct = {str(field["type"]) for field in geometry_fields}
    return distinct.pop() if len(distinct) == 1 else None


def _report_written_table(output_dir: str, location: str | None) -> None:
    """One success line saying what was written, and a warning if nothing is typed as geometry.

    A write with no summary is a write a mistyped ``location`` can go
    unnoticed in, which is the whole reason this exists: the line names the
    metadata.json a reader is pointed at, what is inside it, and -- when
    ``location`` was given -- the root the paths were rewritten to, so the
    URL is on screen to be checked.

    The numbers are read from the table's own metadata.json (the snapshot
    summary DuckDB wrote), never recomputed, and anything unreadable degrades
    to the bare "created" line rather than failing a write that has already
    succeeded.

    The warning covers the one case a success line can otherwise hide: an
    input with no rows, which DuckDB writes as a table with no snapshot and
    no data file at all. (An earlier version of this warned instead that such
    a write types the geometry column ``binary``; measured against duckdb
    2.0.1 it does not -- the schema still declares ``geometry(...)`` -- so
    that guard could never fire and the emptiness is what is worth saying.)
    """
    read = _read_table_metadata(output_dir)
    if read is None:
        success(f"Created Iceberg v3 table: {output_dir}")
        return
    metadata_path, metadata = read

    snapshots = [snap for snap in metadata.get("snapshots") or [] if isinstance(snap, dict)]
    if not snapshots:
        # No snapshot at all is the zero-row write: DuckDB's COPY then emits
        # metadata/ only -- no data file, no Avro -- so the summary the facts
        # below come from is absent rather than zero, and reporting it as
        # "? rows, ? data files" said nothing about the one thing that
        # happened. The table is valid and readable; it is just empty.
        success(f"Created Iceberg v3 table: {metadata_path} (no rows, no data files)")
        warn(
            f"{metadata_path.name} holds no snapshot: the input had no rows, so "
            "the table is empty. It is a valid Iceberg table and reads back as "
            "zero rows -- check that the input was the file you meant."
        )
        return
    summary = snapshots[-1].get("summary") or {}
    rows = summary.get("total-records", "?")
    files = summary.get("total-data-files", "?")
    written_bytes = summary.get("total-files-size")
    facts = [
        f"{rows} row{'' if rows == '1' else 's'}",
        f"{files} data file{'' if files == '1' else 's'}",
    ]
    if written_bytes is not None and str(written_bytes).isdigit():
        facts.append(format_size(int(written_bytes)))
    geometry_types = _declared_geometry_types(metadata)
    facts.extend(geometry_types)
    if location is not None:
        facts.append(f"paths rewritten to {location}")
    success(f"Created Iceberg v3 table: {metadata_path} ({', '.join(facts)})")


#: The type string DuckDB writes for Iceberg's default CRS -- and the one it
#: falls back to for an input CRS it cannot turn into an authority code.
_CRS84_GEOMETRY_TYPE = "geometry(OGC:CRS84)"


def _require_the_crs_was_carried(input_path: str, geometry_column: str, output_dir: str) -> None:
    """Refuse a written table that declares OGC:CRS84 over data in another CRS.

    DuckDB resolves an *inline* PROJJSON geometry CRS to its authority code
    (``geometry(EPSG:5070)``), but a Parquet geometry CRS written in either
    indirect form -- ``srid:5070``, or ``projjson:<key>`` naming a key in the
    file's own footer metadata -- falls back to Iceberg's default
    ``OGC:CRS84`` with no error (verified against duckdb 2.0.1, 2026-12-03,
    with ``tests/data/crs-srid.parquet`` and ``tests/data/crs-projjson.parquet``,
    both of which gpio itself reads as EPSG:5070). The coordinates are
    unchanged, so nothing downstream notices: the table simply claims lon/lat
    WGS84 over projected metres, and every reader doing geography on it is
    wrong.

    gpio cannot make DuckDB's writer read those forms, but it knows the real
    answer -- ``crs_of`` is the CRS owner and resolves all three forms -- so
    it refuses rather than warns. A table whose declared CRS contradicts its
    own coordinates is wrong in the one way a reader cannot detect, and a
    warning on stderr is not a guard against publishing it; the error names
    the one-command fix instead (``gpio convert geoparquet`` rewrites the CRS
    inline, after which this write carries it -- measured).

    The oracle is the table DuckDB actually wrote, not a prediction of what
    it would write, which is why this runs after the COPY rather than with
    the up-front refusals: the comparison is then exact and carries no risk
    of refusing a write DuckDB would have got right. To keep that from
    costing the caller anything, it is called from inside
    :func:`~geoparquet_io.core.file_utils.replacing_output_dir` -- raising
    there restores an ``overwrite`` caller's previous table -- and it removes
    the table it is refusing, so no run of this command ever leaves one
    behind. The removal needs DuckDB's connection already closed: Windows
    will not unlink a data file a connection still holds open (#1008).

    A table declaring no ``geometry(...)`` column at all is left to
    :func:`_report_written_table`'s own warning: that is the zero-row case,
    where there is no geometry typing to disagree with.
    """
    read = _read_table_metadata(output_dir)
    if read is None or _declared_type_of(read[1], geometry_column) != _CRS84_GEOMETRY_TYPE:
        return
    crs = crs_of(input_path, geometry_column=geometry_column, quiet=True)
    if crs is None or crs_equal(crs, "OGC:CRS84"):
        return

    shutil.rmtree(output_dir, ignore_errors=True)
    raise _indirect_crs_error(output_dir, input_path, crs, then="convert")


def _crs_label(crs: object) -> str:
    """``AUTHORITY:code`` for a PROJJSON CRS that carries an id, else its text, cut short."""
    identifier = crs.get("id") if isinstance(crs, dict) else None
    if isinstance(identifier, dict) and identifier.get("authority") and identifier.get("code"):
        return f"{identifier['authority']}:{identifier['code']}"
    return str(crs)[:80]


def _indirect_crs_error(target: str, input_path: str, crs: object, *, then: str) -> GeoParquetError:
    """The refusal of an input whose CRS DuckDB's Iceberg writer would read as OGC:CRS84."""
    return GeoParquetError(
        f"Refusing to write {target}: the table would declare "
        f"{_CRS84_GEOMETRY_TYPE}, but {input_path}'s geometry is in {_crs_label(crs)}. "
        "DuckDB's Iceberg writer only resolves an inline PROJJSON CRS; an "
        "'srid:<n>' or 'projjson:<key>' one falls back to Iceberg's "
        "OGC:CRS84 default, which would leave the coordinates correct and "
        "the declared CRS wrong. Rewrite the CRS inline first:\n"
        "  gpio convert geoparquet <input> rewritten.parquet\n"
        f"then {then} rewritten.parquet instead."
    )


#: The DuckDB type a uint64 is cast to, by ``uint64_as``. Iceberg has no
#: unsigned type, and DuckDB's Iceberg writer refuses UBIGINT ("Column type
#: UBIGINT is not a valid Iceberg Type"), while it widens UTINYINT, USMALLINT
#: and UINTEGER to int and long itself. DECIMAL(20,0) holds every value from 0
#: to 2^64-1 exactly, and it is the type Spark reads a Parquet UINT_64 as. A
#: string holds every value too, and a reader that maps a decimal to a float
#: (icebird gives a JS number) cannot round it.
_UINT64_TARGETS = {"decimal": "DECIMAL(20,0)", "string": "VARCHAR"}

#: The Iceberg type each DuckDB target is written as, for the log line.
_UINT64_TARGET_LABELS = {"DECIMAL(20,0)": "decimal(20, 0)", "VARCHAR": "string"}

#: A quoted identifier, kept whole, or a UBIGINT in a type position: one
#: followed by ``[``, ``,``, ``)`` or the end. DuckDB prints a field *named*
#: UBIGINT unquoted (``STRUCT(UBIGINT UBIGINT)``), and a space follows a name.
_UBIGINT_IN_TYPE = re.compile(r'"(?:[^"]|"")*"|(?<!\w)UBIGINT(?=[\[,)]|$)')

#: DuckDB's two wordings (2.0.1) of "this column type has no Iceberg type".
_NOT_AN_ICEBERG_TYPE = re.compile(r"(?:Column type|Type) (.+?) is not a valid Iceberg Type")

#: A quoted identifier or an enum value in a DuckDB type string, each with its quote doubled.
_QUOTED_IN_TYPE = re.compile(r"\"(?:[^\"]|\"\")*\"|'(?:[^']|'')*'")


def _uint64_target(uint64_as: str) -> str:
    """The DuckDB type for ``uint64_as`` (``"decimal"`` or ``"string"``)."""
    target = _UINT64_TARGETS.get(uint64_as)
    if target is None:
        raise InvalidParameterError(
            "uint64_as", f"must be 'decimal' or 'string', got {uint64_as!r}"
        )
    return target


def _uint64_cast(duckdb_type: str, target: str) -> str | None:
    """``duckdb_type`` with every UBIGINT in it made ``target``; ``None`` if it has none.

    Nested types included (``STRUCT(id UBIGINT)``, ``UBIGINT[]``, a MAP key):
    DuckDB accepts the rewritten string back as a CAST target, on 1.5 and 2.0.
    """
    rewritten = _UBIGINT_IN_TYPE.sub(
        lambda match: match.group(0) if match.group(0).startswith('"') else target,
        duckdb_type,
    )
    return None if rewritten == duckdb_type else rewritten


def _iceberg_select(
    con, input_path: str, uint64_target: str = _UINT64_TARGETS["decimal"]
) -> tuple[str, list[tuple[str, str]], list[str]]:
    """The COPY's SELECT, the input's described columns, and the uint64 columns it casts.

    Every column holding a UBIGINT is cast to ``uint64_target`` in place
    (``SELECT * REPLACE``), so the column order and every other column stay as
    they are.
    """
    source = sql_path(input_path)
    described = describe_query(con, f"SELECT * FROM {source}")
    casts: list[str] = []
    cast_columns: list[str] = []
    for name, duckdb_type in described:
        target = _uint64_cast(duckdb_type, uint64_target)
        if target is not None:
            column = quote_identifier(name)
            casts.append(f"CAST({column} AS {target}) AS {column}")
            cast_columns.append(name)
    replace = f" REPLACE ({', '.join(casts)})" if casts else ""
    return f"SELECT *{replace} FROM {source}", described, cast_columns


def _columns_holding(described: list[tuple[str, str]], type_name: str) -> list[str]:
    """The columns whose DuckDB type is or contains ``type_name`` in a type position.

    As for UBIGINT, a field *named* ``type_name`` is followed by a space, so it does not match.
    """
    pattern = re.compile(rf"(?<!\w){re.escape(type_name)}(?=[\[,)]|$)")
    return [
        name
        for name, duckdb_type in described
        if pattern.search(_QUOTED_IN_TYPE.sub('""', duckdb_type))
    ]


def _refuse_a_type_iceberg_cannot_hold(
    exc: Exception, input_path: str, described: list[tuple[str, str]]
) -> None:
    """Re-raise DuckDB's "not a valid Iceberg Type" error with the columns named.

    DuckDB names the type only, so a user with a wide table cannot tell which
    column to drop. Any other error is left for the caller to re-raise.
    """
    match = _NOT_AN_ICEBERG_TYPE.search(str(exc))
    if match is None:
        return
    type_name = match.group(1)
    columns = _columns_holding(described, type_name)
    if not columns:
        raise GeoParquetError(
            f"Cannot write {input_path} as Iceberg: a column holds {type_name}, "
            "which has no Iceberg type. Drop that column first with "
            "`gpio extract --exclude-cols`, then convert the result."
        ) from exc
    refusal = (
        f"Cannot write {input_path} as Iceberg: {_columns_phrase(columns)} "
        f"{type_name}, which has no Iceberg type. Drop {'it' if len(columns) == 1 else 'them'} "
    )
    if any("," in name or name != name.strip() for name in columns):
        # --exclude-cols splits on commas and strips each name, so it cannot spell these.
        raise GeoParquetError(
            f"{refusal}first. `gpio extract --exclude-cols` cannot name a column with a comma "
            "or with spaces at its ends. Rename the column, then drop it and convert the result."
        ) from exc
    raise GeoParquetError(
        f"{refusal}first, for example:\n"
        f"  gpio extract {shlex.quote(input_path)} without.parquet "
        f"--exclude-cols {shlex.quote(','.join(columns))}\n"
        "then convert without.parquet instead. DuckDB reports one refused type at a time, "
        "so another column can still hold a type that Iceberg refuses."
    ) from exc


def _columns_phrase(columns: list[str]) -> str:
    """``"column a holds"`` or ``"columns a, b hold"``."""
    if len(columns) == 1:
        return f"column {columns[0]} holds"
    return f"columns {', '.join(columns)} hold"


def write_iceberg_table(
    input_path: str,
    output_dir: str,
    *,
    overwrite: bool = False,
    verbose: bool = False,
    location: str | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    target_file_size_mb: float | None = None,
    uint64_as: str = "decimal",
) -> None:
    """Write ``input_path`` as a catalog-free, static Apache Iceberg v3 table.

    Always format-version 3 -- the fv2 fallback (geometry CAST to BLOB)
    writes untyped geometry with garbage bounds, so no ``format_version``
    parameter is exposed (plan ruling, Task 1 pre-flight).

    Refuses before writing -- and, critically, before anything existing at
    ``output_dir`` is deleted -- when: ``output_dir`` is a remote URL
    (:func:`_require_local_output_dir`); ``input_path`` is ``-`` (there is no
    stdin-consuming path into DuckDB's COPY); ``input_path`` lies inside
    ``output_dir``, whose whole tree is replaced
    (:func:`~geoparquet_io.core.file_utils.guard_input_not_inside_output_dir`);
    ``location`` is given but
    ``fastavro`` is not installed, the prerequisite relocation needs
    (:func:`~geoparquet_io.core.optional_deps.require_fastavro`);
    ``output_dir`` already exists and ``overwrite`` is not set
    (:func:`~geoparquet_io.core.file_utils.handle_output_overwrite`);
    ``output_dir`` holds something that is not an Iceberg table, even with
    ``overwrite`` set (:func:`_require_replaceable_output_dir`); this DuckDB
    is older than 2.0; ``input_path`` has no resolvable geometry column
    (:func:`~geoparquet_io.core.geometry_detection.require_geometry_column`);
    or ``input_path`` declares non-planar (geodesic/spherical) edges, which
    DuckDB cannot write as Iceberg's planar ``geometry`` type
    (:func:`~geoparquet_io.core.geometry_repair.require_planar_export_file`).

    One refusal cannot be made up front, because its oracle is the table
    DuckDB actually wrote: an input whose geometry CRS is written in an
    indirect Parquet form (``srid:<n>`` or ``projjson:<key>``) is read by
    DuckDB's Iceberg writer as Iceberg's ``OGC:CRS84`` default, producing a
    table that declares lon/lat WGS84 over, say, EPSG:5070 metres.
    :func:`_require_the_crs_was_carried` compares what was written against
    what ``crs_of`` reads from the input and refuses the mismatch -- from
    *inside* ``replacing_output_dir`` and after removing the table it is
    refusing, so an ``overwrite`` caller still gets their previous table
    back and no run leaves a wrong table behind. The error names the fix
    (rewrite the CRS inline with ``gpio convert geoparquet`` first).
    Every one of those is checked -- and the ``iceberg`` extension is
    loaded -- before an existing ``output_dir`` is touched at all, and the
    COPY itself runs inside
    :func:`~geoparquet_io.core.file_utils.replacing_output_dir`, which keeps
    the previous tree until the COPY has succeeded and puts it back if it has
    not. So an ``overwrite=True`` table is left exactly as it was whether the
    run refuses up front or the write fails halfway, matching
    ``handle_output_overwrite``'s own contract ("Existing outputs remain in
    place until the writer replaces them on success"). ``fastavro`` is part
    of the up-front list anyway, because the alternative is discovering the
    missing extra after a successful COPY -- past the point where the
    previous table could be restored without discarding the new one.

    Args:
        input_path: A single GeoParquet file, or a QUOTED glob matching
            several that share a schema (``'dir/*.parquet'``, read through
            DuckDB as one relation); a bare directory path is not read. Must
            have a resolvable geometry column.
        output_dir: The table's root directory, local only; created fresh.
            Must not already exist unless ``overwrite`` is set, in which case
            any prior contents are removed -- only once every refusal above
            has already passed.
        overwrite: Replace an existing ``output_dir``.
        verbose: Passed through to the write's memory-limit scope.
        compression: Parquet codec for the data files (ZSTD, GZIP, BROTLI,
            LZ4, SNAPPY, UNCOMPRESSED); ``None`` writes gpio's default, ZSTD,
            *not* DuckDB's Iceberg default of SNAPPY.
        compression_level: Codec level; ``None`` takes this path's own
            default, :data:`~geoparquet_io.core.compression.ICEBERG_ZSTD_LEVEL`
            for ZSTD (9, not the global 15 -- see that constant).
        row_group_size_mb: APPROXIMATE target row-group size in MB, measured
            by DuckDB against the rows it holds rather than the bytes it
            writes: the groups on disk land well under it, and a row is never
            split, so very large rows overshoot (numbers in
            ``docs/guide/convert.md``). ``None`` leaves DuckDB's own default,
            which on a table written as one file is one row group holding
            everything -- nothing a reader can prune. There is no row-count
            form: the Iceberg property takes bytes only.
        target_file_size_mb: APPROXIMATE target size per data file in MB,
            which is what splits the table into several; approximate for the
            same reason as ``row_group_size_mb``. ``None`` writes one data
            file, so the manifest holds one bounds entry for the whole table
            and a spatial sort of the input buys no file-level pruning.
        uint64_as: The Iceberg type a uint64 column (DuckDB ``UBIGINT``) is
            written as, top-level or nested: ``"decimal"`` (``decimal(20, 0)``,
            the default) or ``"string"``. Both hold every value exactly. A
            reader that maps a decimal to a float rounds a value above 2^53.
        location: If given, :func:`relocate_iceberg_table` is run against
            ``output_dir`` immediately after the write, rewriting every
            absolute path the write baked in to point at this URL/path
            instead -- the step that makes a locally written table servable
            once it is uploaded there (e.g. with ``gpio publish upload``).

    Raises:
        GeoParquetError: On any of the refusals above, with ``output_dir``
            untouched -- including the post-COPY CRS refusal, which removes
            the table it wrote and restores the previous one.
            A column type Iceberg cannot hold is refused from the COPY's own
            error, with the columns named. Any other COPY failure is **not**
            translated: DuckDB's own exception propagates to a Python API
            caller (the CLI's ``error_boundary`` turns it into a clean
            message), and whatever the COPY left behind at ``output_dir``
            stays there.
        OptionalDependencyError: ``location`` was given and ``fastavro`` is
            not installed -- raised up front, before any side effect.
        InvalidParameterError: An unknown codec or an out-of-range level
            (:func:`~geoparquet_io.core.compression.resolve_codec`), a
            non-positive size, or a ``uint64_as`` other than ``"decimal"`` or
            ``"string"``.
    """
    _require_local_output_dir(output_dir)
    _reject_stdin_input(input_path, "Iceberg", "iceberg", "table_dir/")
    # A directory (a partition tree, or any bare directory) is not something
    # DuckDB's COPY can read: `SELECT * FROM '<dir>'` is a Catalog Error whose
    # "Did you mean pg_am?" suggestion reached the user as a traceback. Every
    # other single-file command refuses it by name through this. Only for a
    # non-glob input, though: `is_partition_path` counts a glob as partitioned
    # too, and a quoted glob is a documented input here (DuckDB reads it as one
    # relation), so it must not be refused as a partition.
    if not has_glob_pattern(input_path):
        require_single_file(input_path, "convert iceberg")
    guard_input_not_inside_output_dir(input_path, output_dir)
    # Resolved here, with the other refusals, rather than beside the COPY: a
    # misspelled codec or a zero size is the cheapest thing to refuse, and
    # refusing it after an overwrite had moved the previous table aside would
    # be the one gratuitous risk in that path.
    properties = _write_properties(
        compression=compression,
        compression_level=compression_level,
        row_group_size_mb=row_group_size_mb,
        target_file_size_mb=target_file_size_mb,
    )
    uint64_target = _uint64_target(uint64_as)
    if location is not None:
        # Before handle_output_overwrite and the COPY: relocation is the last
        # step, but its prerequisites are cheap and failing either after the
        # write (and after an overwrite deletion) is the expensive way to find
        # out. The shape check is repeated inside relocate_iceberg_table, for
        # the Python API door into it; here it is what keeps a mistyped
        # --location from costing a whole write.
        require_fastavro()
        _require_absolute_location(location)

    handle_output_overwrite(output_dir, overwrite, input_path)
    _require_replaceable_output_dir(output_dir)

    # output_dir is local (refused above), so only the input can need httpfs.
    con = get_duckdb_connection(load_httpfs=needs_httpfs(input_path))
    try:
        _require_duckdb_v2()

        geometry_column = require_geometry_column(
            primary_geometry_column(input_path, con=con), input_path
        )
        require_planar_export_file(input_path, target="iceberg", geometry_column=geometry_column)

        _load_iceberg_extension(con)

        property_clause = "".join(
            f", {quote_identifier(key)} {sql_literal(value)}" for key, value in properties.items()
        )
        select_sql, described, uint64_columns = _iceberg_select(con, input_path, uint64_target)
        copy_sql = (
            f"COPY ({select_sql}) TO {sql_path(output_dir)} "
            f'(FORMAT iceberg, "format-version" 3{property_clause})'
        )
        # Every refusal above has passed: only now is a pre-existing table
        # directory (overwrite=True) moved aside -- and it is only deleted
        # once the COPY inside this scope has succeeded.
        with replacing_output_dir(output_dir, overwrite):
            try:
                with scoped_write_memory_limit(con, None, verbose):
                    con.execute(copy_sql)
            except Exception as exc:
                # Raised inside the scope, so an overwrite caller's previous
                # table is put back. A type refusal comes before any file is written.
                _refuse_a_type_iceberg_cannot_hold(exc, input_path, described)
                raise
            finally:
                # Closed here, inside the scope, because everything that can
                # unlink or rename what the COPY wrote happens next: the CRS
                # check below (which removes the table it refuses) and, on a
                # failed COPY, replacing_output_dir's own rollback. Windows
                # refuses to unlink a file a connection still holds open
                # (#1008), which would strand the previous table in the
                # staging directory. Closing a cursor twice is a no-op, so
                # the outer `finally` stays the one guaranteed close.
                con.close()
            # Inside the block on purpose: this is the last thing that can
            # refuse, and raising here is what puts an overwrite caller's
            # previous table back.
            _require_the_crs_was_carried(input_path, geometry_column, output_dir)
    finally:
        con.close()

    if location is not None:
        relocate_iceberg_table(output_dir, location)

    if uint64_columns:
        label = _UINT64_TARGET_LABELS[uint64_target]
        info(
            f"Wrote uint64 values as {label}: {_columns_phrase(uint64_columns)} "
            "uint64 (DuckDB UBIGINT), at the top level or nested. Iceberg has no "
            f"unsigned integer type, and {label} holds every uint64 value exactly."
        )
    _report_written_table(output_dir, location)


#: What ``write_iceberg_snapshot`` does to the table, and so how many snapshots it commits.
_SNAPSHOT_MODES = ("create", "append", "replace")


def _table_sql(table: str) -> str:
    """``catalog.namespace.table`` as three quoted identifiers, or a refusal naming the shape."""
    parts = table.split(".")
    if len(parts) != 3 or not all(parts):
        raise InvalidParameterError(
            "table",
            f"must be 'catalog.namespace.table' (the catalog as the caller attached it), "
            f"got {table!r}",
        )
    return ".".join(quote_identifier(part) for part in parts)


def _require_a_crs_duckdb_reads(
    described: list[tuple[str, str]], geometry_column: str, input_path: str, table: str
) -> None:
    """Refuse, before any statement, an input DuckDB would write as OGC:CRS84 over another CRS.

    DuckDB types a geometry column whose CRS it resolved as ``GEOMETRY('<crs>')``
    and one whose CRS it could not read -- ``srid:<n>``, ``projjson:<key>`` -- as
    a bare ``GEOMETRY``, which the table then declares as Iceberg's OGC:CRS84
    default (measured on DuckDB 1.5.6 and 2.0.1). ``convert iceberg`` checks the
    table it wrote and removes it. A catalog commit cannot be taken back that
    way, so this check reads the input's own CRS through ``crs_of`` first.
    """
    if not duckdb_type_is_geometry(dict(described).get(geometry_column), allow_crs=False):
        return
    crs = crs_of(input_path, geometry_column=geometry_column, quiet=True)
    if crs is None or crs_equal(crs, "OGC:CRS84"):
        return
    raise _indirect_crs_error(table, input_path, crs, then="write")


def _require_no_open_transaction(con, table: str) -> None:
    """Refuse a call inside the caller's open transaction, before any statement can fail in it.

    A failed statement, a nested ``BEGIN`` included, aborts the caller's transaction
    and loses its uncommitted work. Inside one transaction ``txid_current()`` gives
    the same id twice. In autocommit each statement gets a new id.
    """
    first = fetch_one(con.execute("SELECT txid_current()"))[0]
    if fetch_one(con.execute("SELECT txid_current()"))[0] == first:
        raise GeoParquetError(
            f"Cannot write {table} inside an open transaction. "
            "Commit or roll back the transaction first, then write the snapshot."
        )


def _require_one_crs(con, input_path: str, geometry_column: str, table: str) -> None:
    """Refuse a glob whose files differ in geometry CRS.

    DuckDB types the column from one file, so the table would declare that CRS
    over the coordinates of every file (measured on DuckDB 1.5.6 and 2.0.1).
    """
    if not has_glob_pattern(input_path):
        return
    rows = con.execute("SELECT file FROM glob(?) ORDER BY file", [input_path]).fetchall()
    files = [row[0] for row in rows]
    if len(files) < 2:
        return

    def crs_of_file(path: str) -> object:
        # No CRS in GeoParquet metadata means OGC:CRS84.
        return crs_of(path, geometry_column=geometry_column, quiet=True) or "OGC:CRS84"

    first = crs_of_file(files[0])
    for path in files[1:]:
        other = crs_of_file(path)
        if not crs_equal(first, other):
            raise GeoParquetError(
                f"Refusing to write {table}: {files[0]} has its geometry in "
                f"{_crs_label(first)}, but {path} has it in {_crs_label(other)}. "
                "DuckDB types the column from one file, so the table would declare "
                "one CRS over both. Write each CRS to its own table, or reproject "
                "the files to one CRS first."
            )


#: The casts an INSERT makes with no loss, as (input type, table type).
_WIDENING_CASTS = frozenset(
    {(narrow, "INTEGER") for narrow in ("TINYINT", "SMALLINT", "UTINYINT", "USMALLINT")}
    | {
        (narrow, "BIGINT")
        for narrow in ("TINYINT", "SMALLINT", "INTEGER", "UTINYINT", "USMALLINT", "UINTEGER")
    }
    | {("FLOAT", "DOUBLE")}
)


def _require_the_table_columns(con, table_sql: str, table: str, select_sql: str) -> None:
    """Refuse an input that lacks a table column, or has a type the INSERT would cast with a loss.

    ``INSERT ... BY NAME`` fills a missing column with NULL and casts any type it
    can: a DOUBLE 1.9 into an INTEGER column becomes 2. A geometry column is left
    to DuckDB, which refuses a different CRS itself.
    """
    given = dict(describe_query(con, select_sql))
    for name, kind in describe_query(con, f"SELECT * FROM {table_sql}"):
        match = find_column(name, given)
        source = None if match is None else given[match]
        if source is None:
            raise GeoParquetError(
                f"Refusing to write {table}: the input has no column {name}, "
                "and the write would fill it with NULL. Add the column to the input first."
            )
        if source == kind or (source, kind) in _WIDENING_CASTS:
            continue
        if duckdb_type_is_geometry(source) and duckdb_type_is_geometry(kind):
            continue
        raise GeoParquetError(
            f"Refusing to write {table}: column {name} is {kind} in the table but "
            f"{source} in the input, and the cast can change the values. "
            f"Cast the column to {kind} in the input first."
        )


def _require_the_table(con, table: str) -> None:
    """Refuse an append or a replace to a table the attached catalog does not list.

    Without it, ``iceberg_snapshots`` reads an unknown name as a path and fails
    on a missing version hint, which names neither the table nor the fix.
    """
    catalog, namespace, name = table.split(".")
    rows = con.execute(
        "SELECT database_name FROM duckdb_tables() WHERE schema_name = ? AND table_name = ?",
        [namespace, name],
    ).fetchall()
    # DuckDB matches an attached database name without case. Iceberg names keep it.
    if not any(fold(row[0]) == fold(catalog) for row in rows):
        raise GeoParquetError(
            f"Table {table} does not exist in the attached catalog. "
            "Write its first snapshot with mode='create'."
        )


def _snapshot_ids(con, table_sql: str) -> list[int]:
    """The table's snapshot ids, in commit order."""
    rows = con.execute(
        f"SELECT snapshot_id FROM iceberg_snapshots({table_sql}) ORDER BY sequence_number"
    ).fetchall()
    return [int(row[0]) for row in rows]


def write_iceberg_snapshot(
    con,
    input_path: str,
    table: str,
    *,
    mode: str = "append",
    compression: str | None = None,
    compression_level: int | None = None,
    target_file_size_mb: float | None = None,
    uint64_as: str = "decimal",
) -> list[int]:
    """Write ``input_path`` into ``table`` through a catalog ``con`` has attached.

    The catalog half of :func:`write_iceberg_table`: the same type, CRS and
    write-property rules, but the write goes through an Iceberg REST catalog
    (a hosted one, or a local stand-in), so a table gets a second snapshot.
    DuckDB writes past the first snapshot only through a catalog
    (duckdb/duckdb-iceberg#668). The caller owns ``con``: it attached the
    catalog, with its secret, and it keeps any tag or property it commits on
    the snapshots this returns. This function opens no catalog and commits
    nothing but rows. Each call runs in a transaction of its own, so it refuses
    a call inside the caller's open transaction. It works on DuckDB 1.5.6 and 2.0.

    DuckDB's own error propagates for a create of a table that exists, an input
    with a column the table lacks, an input whose geometry CRS is not the
    table's, and any catalog failure. None of these commits a snapshot.

    Args:
        con: A DuckDB connection with the ``iceberg`` extension loaded and
            the catalog attached.
        input_path: A single GeoParquet file, or a quoted glob matching
            several that share a schema. Must have a resolvable geometry column.
        table: ``catalog.namespace.table``, the catalog by the name ``con``
            attached it as. Each part is quoted, so a part holds no dot.
        mode: ``"create"`` makes the table and writes its first snapshot in
            one commit. ``"append"`` adds the rows as one snapshot.
            ``"replace"`` deletes every row and adds the new ones in one
            commit, as two snapshots: a ``delete`` and an ``append``. The
            earlier snapshots stay readable.
        compression, compression_level, target_file_size_mb:
            The table properties of :func:`write_iceberg_table`, for
            ``"create"`` only. A later snapshot follows the table's own
            properties, so these are refused with another mode. There is no
            row-group size: DuckDB refuses that property on an ``INSERT``
            while ``preserve_insertion_order`` is on, and turning it off can
            undo a spatial sort of the input.
        uint64_as: The type a uint64 column is cast to, as in
            :func:`write_iceberg_table`: ``"decimal"`` or ``"string"``. With
            ``"create"`` it sets the table's column type. Give an append or a
            replace the value the table was created with.

    Returns:
        The ids of the snapshots that are new since the call started, in commit
        order. Another writer's commit in that time is in the list too. An
        input with no rows adds no append snapshot, and a replace of a table
        with no rows adds no delete snapshot, so the list can be shorter.

    Raises:
        InvalidParameterError: An unknown mode, a table name that is not three
            parts, a write property with a mode other than ``"create"``, an
            invalid codec, level or size, or an unknown ``uint64_as``.
        GeoParquetError: ``input_path`` is ``-`` or a directory, has no
            resolvable geometry column, declares non-planar edges, holds a
            column type Iceberg cannot hold (the columns named), or has a
            geometry CRS DuckDB's Iceberg writer reads as OGC:CRS84
            (``srid:<n>`` or ``projjson:<key>``). Also a call inside an open
            transaction, a glob whose files differ in CRS, and an append or a
            replace whose input lacks a table column or would change a value
            in a cast. Each is refused before any statement reaches the catalog.
    """
    if mode not in _SNAPSHOT_MODES:
        raise InvalidParameterError("mode", f"must be one of {', '.join(_SNAPSHOT_MODES)}")
    table_sql = _table_sql(table)
    options = {
        "compression": compression,
        "compression_level": compression_level,
        "target_file_size_mb": target_file_size_mb,
    }
    given = [name for name, value in options.items() if value is not None]
    if given and mode != "create":
        raise InvalidParameterError(
            given[0],
            f"sets a table property, so it applies with mode='create' only; "
            f"a {mode} follows the properties the table already has",
        )
    properties = _write_properties(**options, row_group_size_mb=None) if mode == "create" else {}
    uint64_target = _uint64_target(uint64_as)
    _reject_stdin_input(input_path, "Iceberg", "iceberg", "catalog.namespace.table")
    if not has_glob_pattern(input_path):
        require_single_file(input_path, "write an Iceberg snapshot")
    _require_no_open_transaction(con, table)

    geometry_column = require_geometry_column(
        primary_geometry_column(input_path, con=con), input_path
    )
    require_planar_export_file(input_path, target="iceberg", geometry_column=geometry_column)
    select_sql, described, uint64_columns = _iceberg_select(con, input_path, uint64_target)
    _require_a_crs_duckdb_reads(described, geometry_column, input_path, table)
    _require_one_crs(con, input_path, geometry_column, table)

    statements: list[str] = []
    if mode == "create":
        columns = ", ".join(
            f"{quote_identifier(name)} {_uint64_cast(duckdb_type, uint64_target) or duckdb_type}"
            for name, duckdb_type in described
        )
        property_clause = "".join(
            f", {sql_literal(key)} = {sql_literal(value)}" for key, value in properties.items()
        )
        statements.append(
            f"CREATE TABLE {table_sql} ({columns}) WITH ('format-version' = 3{property_clause})"
        )
    elif mode == "replace":
        statements.append(f"DELETE FROM {table_sql}")
    statements.append(f"INSERT INTO {table_sql} BY NAME {select_sql}")

    if mode != "create":
        _require_the_table(con, table)
        _require_the_table_columns(con, table_sql, table, select_sql)
    before = [] if mode == "create" else _snapshot_ids(con, table_sql)
    begun = False
    try:
        with scoped_write_memory_limit(con, None, False):
            con.execute("BEGIN TRANSACTION")
            begun = True
            for statement in statements:
                con.execute(statement)
            con.execute("COMMIT")
    except Exception as exc:
        if begun:
            # A failed COMMIT has already ended the transaction; nothing to roll back then.
            with contextlib.suppress(Exception):
                con.execute("ROLLBACK")
        _refuse_a_type_iceberg_cannot_hold(exc, input_path, described)
        raise

    if uint64_columns:
        label = _UINT64_TARGET_LABELS[uint64_target]
        info(
            f"Wrote uint64 values as {label}: {_columns_phrase(uint64_columns)} "
            "uint64 (DuckDB UBIGINT), at the top level or nested. Iceberg has no "
            f"unsigned integer type, and {label} holds every uint64 value exactly."
        )
    return [snapshot for snapshot in _snapshot_ids(con, table_sql) if snapshot not in before]


def relocate_iceberg_table(table_dir: str, new_root: str) -> None:
    """Rewrite every path a DuckDB-written Iceberg table carries, in place.

    DuckDB's Iceberg writer bakes its write-time location in as absolute
    ``file://`` URIs in several places: ``metadata.json``'s own ``location``
    field, its ``snapshots[].manifest-list`` entries (and any
    ``metadata-log`` entries), the manifest-list Avro's ``manifest_path``
    records, and the manifest Avro's ``data_file.file_path`` records. None of
    those is relative, and no Iceberg reader rebases them, so a table moved
    to a new root -- uploaded to object storage, served over static
    HTTP/HTTPS -- is unreadable until every one of them is rewritten to
    match. A naive byte-level rewrite cannot reach the Avro files at all:
    they are deflate-compressed and length-prefixed, so this re-emits them
    with ``fastavro`` instead.

    The *old* root is read from ``metadata.json``'s own ``location`` field,
    never guessed from a caller-remembered write-time path -- so this also
    works against a *copy* of a table whose original directory is already
    gone. Matching is exact-prefix and segment-aware: a string is rewritten
    only when it equals the old root or starts with ``f"{old_root}/"``, so
    relocating ``file:///tmp/x`` to ``https://host/a`` never touches
    ``file:///tmp/xyz/...`` merely because the former is a string-prefix of
    the latter. Both ``new_root`` and the ``location`` read from
    ``metadata.json`` have a trailing slash stripped before comparison, so a
    caller passing either form gets the same result.

    Calling this twice with the same ``new_root`` is a no-op, not an error:
    if ``metadata.json``'s ``location`` already equals the (trailing-slash
    normalized) ``new_root``, the table is returned untouched -- the
    friendlier half of "no-op or a clean error" for a caller that reruns a
    publish step. That same no-op check is also what makes a *partial*
    failure retry-safe: every Avro file is rewritten (each through
    :func:`~geoparquet_io.core.file_utils.atomic_write`, so a crash mid-write
    of any one file leaves that file exactly as it was) **before**
    ``metadata.json`` -- the file the no-op check reads -- is touched, and
    ``metadata.json`` itself is rewritten through ``atomic_write`` too. So if
    this raises partway through the Avro loop, ``metadata.json`` still names
    the *old* root; an identical retry re-reads that old root (never short-
    circuits into the no-op) and finishes the job, re-processing every Avro
    file -- including ones already switched to ``new_root`` by the failed
    attempt, which is itself a no-op per file (their strings no longer start
    with ``old_root``).

    That per-file no-op holds only because the two roots cannot overlap: a
    ``new_root`` *inside* ``old_root`` (``file:///t/table`` ->
    ``file:///t/table/published``) leaves every rewritten path still starting
    with ``old_root/``, so a retry would prefix it a second time
    (``.../published/published/data/...``) and then commit that, since
    ``metadata.json``'s ``location`` now matches and every later call
    short-circuits. There is no rewrite rule that is both correct for a fresh
    run and idempotent for that shape, so it is refused outright instead.

    Avro re-emission preserves the exact writer schema
    (``fastavro.reader.writer_schema``), every Iceberg-defined header
    metadata key (``schema``, ``schema-id``, ``partition-spec``,
    ``format-version``, and friends -- everything except the
    ``avro.schema``/``avro.codec`` pair ``fastavro.writer`` regenerates from
    the ``schema``/``codec`` arguments) and the deflate codec.

    The rewrite is two-phase, because re-emitting a manifest changes its
    size: its records carry the data file's absolute path, so a new root of a
    different length (or a different deflate result) lands at a different
    byte count, while the manifest *list*'s record of that manifest still
    declares ``manifest_length`` from before. A reader is entitled to
    ranged-read a manifest using exactly that number, and a stale one
    truncates the read. So every manifest is rewritten first, its new size
    stat'd, and only then is the manifest list re-emitted -- with both
    ``manifest_path`` and ``manifest_length`` patched to match what is now on
    disk. ``file_size_in_bytes`` inside a manifest's ``data_file`` record is
    left alone: it describes the Parquet data file, which relocation does not
    touch. A manifest-list entry naming a manifest that is not in this
    directory keeps its declared length, there being nothing to measure.

    Manifest lists are told from manifests by their Avro writer schema -- a
    ``manifest_path`` field, i.e. Iceberg's ``manifest_file`` record -- not by
    DuckDB's ``snap-`` filename convention, which is a convention and not
    part of the spec.

    Args:
        table_dir: The table's root directory (a local path), holding
            ``metadata/*.metadata.json`` and ``metadata/*.avro``.
        new_root: The URL or path the table will be served from after this
            call, e.g. ``https://data.source.coop/acct/repo/table`` or
            ``file:///abs/new/path``. A trailing slash is accepted and
            stripped.

    Raises:
        GeoParquetError: ``table_dir`` does not hold exactly one
            ``*.metadata.json``, that file has no ``location`` field to
            relocate from, or ``new_root`` lies inside the root that file
            names (see above).
        OptionalDependencyError: ``fastavro`` is not installed (the
            ``iceberg`` extra) -- raised by :func:`require_fastavro`.
    """
    fastavro = require_fastavro()
    _require_absolute_location(new_root)

    metadata_dir = Path(table_dir) / "metadata"
    metadata_files = sorted(metadata_dir.glob("*.metadata.json"))
    if len(metadata_files) != 1:
        raise GeoParquetError(
            f"Expected exactly one metadata.json under {metadata_dir}, found "
            f"{len(metadata_files)}: relocation needs the single current "
            "metadata file to read the table's existing root from."
        )
    metadata_path = metadata_files[0]

    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    old_root = str(metadata.get("location") or "").rstrip("/")
    if not old_root:
        raise GeoParquetError(
            f"{metadata_path} has no 'location' field: cannot relocate "
            "without knowing the table's current root."
        )

    new_root = str(new_root).rstrip("/")
    if old_root == new_root:
        return  # already at new_root: a no-op, not an error (rerun-safe)

    if new_root.startswith(f"{old_root}/"):
        raise GeoParquetError(
            f"Cannot relocate {table_dir} to {new_root}: that root is inside "
            f"the table's current one ({old_root}). Rewritten paths would "
            "still start with the old root, so a retry after a partial "
            "failure would prefix them a second time and commit a table "
            "naming data files that do not exist. Relocate to a root outside "
            "the current one, or copy the table there and relocate the copy."
        )

    def rewrite(value):
        if isinstance(value, str):
            if value == old_root:
                return new_root
            prefix = f"{old_root}/"
            if value.startswith(prefix):
                return new_root + "/" + value[len(prefix) :]
            return value
        if isinstance(value, dict):
            return {key: rewrite(val) for key, val in value.items()}
        if isinstance(value, list):
            return [rewrite(val) for val in value]
        return value

    # Avro files first, metadata.json LAST: metadata.json's `location` is the
    # field the no-op check above reads, so it must be the last thing this
    # function touches. A crash here leaves it still naming old_root, and a
    # retry of this same call re-processes every Avro file -- including ones
    # a failed attempt already switched to new_root, which is a no-op for
    # each of those (see the docstring).
    #
    # Manifests before manifest lists, so each list is patched with sizes
    # that have already been written. A retry re-stats them, so a crash in
    # between -- the one window in which a declared length can go stale --
    # self-heals: the no-op short-circuit above is gated on metadata.json,
    # which is still naming old_root at that point.
    manifests: list[Path] = []
    manifest_lists: list[Path] = []
    for avro_path in sorted(metadata_dir.glob("*.avro")):
        target = manifest_lists if _is_manifest_list(fastavro, avro_path) else manifests
        target.append(avro_path)

    manifest_sizes: dict[str, int] = {}
    for avro_path in manifests:
        _relocate_avro_file(fastavro, avro_path, rewrite)
        manifest_sizes[avro_path.name] = avro_path.stat().st_size

    for avro_path in manifest_lists:
        _relocate_avro_file(fastavro, avro_path, rewrite, manifest_sizes=manifest_sizes)

    with atomic_write(str(metadata_path), suffix=".json") as staged:
        Path(staged).write_text(json.dumps(rewrite(metadata)), encoding="utf-8")


def _is_manifest_list(fastavro: ModuleType, avro_path: Path) -> bool:
    """Is this Avro file a manifest *list* (Iceberg's ``manifest_file`` records)?

    Decided from the writer schema's own field names -- a ``manifest_path``
    field is what a manifest-list record has and a manifest entry does not --
    rather than from DuckDB's ``snap-`` filename prefix, which is a writer
    convention the Iceberg spec does not mandate. Reads only the Avro header;
    the records are never decoded here.
    """
    with open(avro_path, "rb") as fh:
        schema = fastavro.reader(fh).writer_schema
    fields = schema.get("fields", []) if isinstance(schema, dict) else []
    return any(field.get("name") == "manifest_path" for field in fields)


def _relocate_avro_file(
    fastavro: ModuleType,
    avro_path: Path,
    rewrite: Callable[[object], object],
    *,
    manifest_sizes: dict[str, int] | None = None,
) -> None:
    """Rewrite one manifest/manifest-list Avro file's path fields, atomically.

    Split out of :func:`relocate_iceberg_table` so a test can monkeypatch
    this one call to simulate a crash after some files and before others,
    pinning the retry contract described there. Reads and decodes the whole
    file before opening anything for writing (closing the reader first), so
    no handle on *avro_path* stays open across the replace -- the same
    discipline :func:`~geoparquet_io.core.file_utils.atomic_write` requires
    on Windows.

    *manifest_sizes* is given only for a manifest list, mapping each
    already-rewritten manifest's file name to its new size on disk: each
    record's ``manifest_length`` is patched from it, keyed on the file name
    at the end of its (already rewritten) ``manifest_path``.
    """
    with open(avro_path, "rb") as in_fh:
        reader = fastavro.reader(in_fh)
        schema = reader.writer_schema
        header_metadata = {
            key: val
            for key, val in reader.metadata.items()
            if key not in ("avro.schema", "avro.codec")
        }
        codec = reader.codec
        records = [rewrite(record) for record in reader]

    if manifest_sizes is not None:
        records = [_with_manifest_length(record, manifest_sizes) for record in records]

    with atomic_write(str(avro_path), suffix=".avro") as staged:
        with open(staged, "wb") as out_fh:
            fastavro.writer(out_fh, schema, records, codec=codec, metadata=header_metadata)


def _with_manifest_length(record: object, manifest_sizes: dict[str, int]) -> object:
    """One manifest-list record with ``manifest_length`` set to the manifest's real size.

    Keyed on the file name ending the record's ``manifest_path`` (a URI, so
    always ``/``-separated). A record naming a manifest that is not in the
    table's own metadata directory is returned unchanged: there is nothing
    local to measure, and a wrong length is worse than a stale one.
    """
    if not isinstance(record, dict):
        return record
    path = record.get("manifest_path")
    if not isinstance(path, str):
        return record
    size = manifest_sizes.get(path.rsplit("/", 1)[-1])
    if size is None:
        return record
    return {**record, "manifest_length": size}
