"""Catalog-free Apache Iceberg output: the version gate and the writer.

DuckDB 1.5.x ignores the ``"format-version"`` COPY option and silently writes an invalid table.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Callable
from pathlib import Path, PurePosixPath, PureWindowsPath
from types import ModuleType
from urllib.parse import urlparse

from geoparquet_io.core.column_selection import find_column
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.crs_utils import crs_equal, crs_of
from geoparquet_io.core.duckdb_metadata import resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    _install_and_load_extension,
    duckdb_capabilities,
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
from geoparquet_io.core.logging_config import success, warn
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.optional_deps import require_fastavro
from geoparquet_io.core.partition.reader import require_single_file
from geoparquet_io.core.remote import is_remote_url, needs_httpfs
from geoparquet_io.core.sizing import format_size, mb_to_bytes

__all__ = ["relocate_iceberg_table", "require_iceberg_write_support", "write_iceberg_table"]


def _require_duckdb_v2() -> None:
    """Refuse outright on DuckDB < 2.0, from version detection alone.

    DuckDB 1.5.x writes an invalid table without an error, so never test by attempting the COPY.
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
    """Raise GeoParquetError on DuckDB < 2.0, or if the ``iceberg`` extension cannot be loaded.

    :func:`write_iceberg_table` runs the two halves apart, so cheaper refusals come first.
    """
    _require_duckdb_v2()
    _load_iceberg_extension(con)


def _is_absolute_anywhere(text: str) -> bool:
    """Is *text* an absolute path under POSIX **or** Windows rules?

    Both, because another machine's reader resolves this path from the table's metadata.
    """
    return PurePosixPath(text).is_absolute() or PureWindowsPath(text).is_absolute()


def _require_absolute_location(location: str) -> None:
    """Refuse a ``location`` that is not an absolute URL or an absolute path.

    Iceberg paths are never rebased: a relative one makes a table no reader can open.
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

    A half-written remote table cannot be told from a whole one.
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

    An empty directory is replaceable, and so is one with ``metadata/*.metadata.json``.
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


#: The Iceberg table properties gpio sets. DuckDB silently ignores an unknown one, such as
#: ``ROW_GROUP_SIZE`` from its other COPY formats, so check a new spelling in the bytes.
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

    Sizes are in bytes: Iceberg has no row-count property, and DuckDB's own codec default is SNAPPY.
    """
    codec = resolve_codec(compression, compression_level, context="iceberg")
    properties = {_CODEC_PROPERTY: codec.name.lower()}
    if codec.level is not None and codec.name == "ZSTD":
        # DuckDB's Iceberg writer takes a level for ZSTD only and raises BinderException for any
        # other codec, so drop the level that resolve_codec gives GZIP and BROTLI.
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

    ``None`` when missing or unparsable: callers run after a successful COPY and must not fail it.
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
    """The ``geometry(<crs>)`` type the current schema gives one column, or ``None``.

    An unknown name falls back to the type all geometry fields share, if they agree.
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
    """Report what was written, and warn when an input with no rows left no data files.

    Unreadable metadata degrades to a bare line: the write has already succeeded.
    """
    read = _read_table_metadata(output_dir)
    if read is None:
        success(f"Created Iceberg v3 table: {output_dir}")
        return
    metadata_path, metadata = read

    snapshots = [snap for snap in metadata.get("snapshots") or [] if isinstance(snap, dict)]
    if not snapshots:
        # For zero rows DuckDB's COPY writes metadata/ only, with no snapshot, so the summary is
        # absent rather than zero. The table is valid and readable.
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
    """Remove and refuse a table DuckDB declared OGC:CRS84 over data in another CRS.

    DuckDB misreads ``srid:<n>`` and ``projjson:<key>`` CRSs. Close its connection before calling.
    """
    read = _read_table_metadata(output_dir)
    if read is None or _declared_type_of(read[1], geometry_column) != _CRS84_GEOMETRY_TYPE:
        return
    crs = crs_of(input_path, geometry_column=geometry_column, quiet=True)
    if crs is None or crs_equal(crs, "OGC:CRS84"):
        return

    identifier = crs.get("id") if isinstance(crs, dict) else None
    if isinstance(identifier, dict) and identifier.get("authority") and identifier.get("code"):
        label = f"{identifier['authority']}:{identifier['code']}"
    else:
        label = str(crs)[:80]
    shutil.rmtree(output_dir, ignore_errors=True)
    raise GeoParquetError(
        f"Refusing to write {output_dir}: the table would declare "
        f"{_CRS84_GEOMETRY_TYPE}, but {input_path}'s geometry is in {label}. "
        "DuckDB's Iceberg writer only resolves an inline PROJJSON CRS; an "
        "'srid:<n>' or 'projjson:<key>' one falls back to Iceberg's "
        "OGC:CRS84 default, which would leave the coordinates correct and "
        "the declared CRS wrong. Rewrite the CRS inline first:\n"
        "  gpio convert geoparquet <input> rewritten.parquet\n"
        "then convert rewritten.parquet instead."
    )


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
) -> None:
    """Write ``input_path`` (a file or quoted glob) as a local, static Iceberg v3 table.

    On any refusal or failed COPY, the prior ``output_dir`` is restored. MB sizes are approximate.
    """
    _require_local_output_dir(output_dir)
    _reject_stdin_input(input_path, "Iceberg", "iceberg", "table_dir/")
    # DuckDB's COPY cannot read a directory. A quoted glob is a valid input, but
    # `is_partition_path` counts it as partitioned, so check only a non-glob path.
    if not has_glob_pattern(input_path):
        require_single_file(input_path, "convert iceberg")
    guard_input_not_inside_output_dir(input_path, output_dir)
    # Resolve here, with the other refusals, so a bad codec or size is refused before an
    # overwrite moves the previous table aside.
    properties = _write_properties(
        compression=compression,
        compression_level=compression_level,
        row_group_size_mb=row_group_size_mb,
        target_file_size_mb=target_file_size_mb,
    )
    if location is not None:
        # Relocation is the last step, but check its cheap prerequisites before the write and
        # before any overwrite.
        require_fastavro()
        _require_absolute_location(location)

    handle_output_overwrite(output_dir, overwrite, input_path)
    _require_replaceable_output_dir(output_dir)

    # output_dir is local (refused above), so only the input can need httpfs.
    con = get_duckdb_connection(load_httpfs=needs_httpfs(input_path))
    try:
        _require_duckdb_v2()
        resolve_rewrite_url(input_path)

        geometry_column = require_geometry_column(
            primary_geometry_column(input_path, con=con), input_path
        )
        require_planar_export_file(input_path, target="iceberg", geometry_column=geometry_column)

        _load_iceberg_extension(con)

        property_clause = "".join(
            f", {quote_identifier(key)} {sql_literal(value)}" for key, value in properties.items()
        )
        copy_sql = (
            f"COPY (SELECT * FROM {sql_path(input_path)}) TO {sql_path(output_dir)} "
            f'(FORMAT iceberg, "format-version" 3{property_clause})'
        )
        # Every refusal above has passed. The old table is moved aside here, and deleted only
        # once the COPY has succeeded.
        with replacing_output_dir(output_dir, overwrite):
            try:
                with scoped_write_memory_limit(con, None, verbose):
                    con.execute(copy_sql)
            finally:
                # Close in the scope: Windows cannot unlink a file a connection holds, which would
                # strand the previous table. Closing twice is a no-op, so the outer `finally` stays.
                con.close()
            # Must stay inside the block: raising here restores the previous table.
            _require_the_crs_was_carried(input_path, geometry_column, output_dir)
    finally:
        con.close()

    if location is not None:
        relocate_iceberg_table(output_dir, location)

    _report_written_table(output_dir, location)


def relocate_iceberg_table(table_dir: str, new_root: str) -> None:
    """Rewrite every absolute path a DuckDB-written Iceberg table carries to ``new_root``, in place.

    Safe to retry. ``new_root`` inside the old root is refused: a retry would prefix paths twice.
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

    # metadata.json goes LAST: the no-op check above reads its `location`, so a crash here stays
    # retryable. Manifests go before manifest lists, which record the manifests' new sizes.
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

    Decided by the schema's ``manifest_path`` field: the ``snap-`` file prefix is not in the spec.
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
    """Rewrite one manifest or manifest-list Avro file's path fields, atomically.

    Pass *manifest_sizes* for a manifest list only, to patch each record's ``manifest_length``.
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

    A manifest that is not in this table's directory is returned unchanged.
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
