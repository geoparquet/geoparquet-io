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

import json
from collections.abc import Callable
from pathlib import Path
from types import ModuleType

from geoparquet_io.core.duckdb_utils import (
    _install_and_load_extension,
    duckdb_capabilities,
    get_duckdb_connection,
    sql_path,
)
from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.file_utils import (
    atomic_write,
    clear_existing_output_dir,
    handle_output_overwrite,
)
from geoparquet_io.core.geometry_detection import (
    primary_geometry_column,
    require_geometry_column,
)
from geoparquet_io.core.geometry_repair import require_planar_export_file
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.optional_deps import require_fastavro
from geoparquet_io.core.remote import needs_httpfs

__all__ = ["relocate_iceberg_table", "require_iceberg_write_support", "write_iceberg_table"]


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


def write_iceberg_table(
    input_path: str,
    output_dir: str,
    *,
    overwrite: bool = False,
    verbose: bool = False,
    location: str | None = None,
) -> None:
    """Write ``input_path`` as a catalog-free, static Apache Iceberg v3 table.

    Always format-version 3 -- the fv2 fallback (geometry CAST to BLOB)
    writes untyped geometry with garbage bounds, so no ``format_version``
    parameter is exposed (plan ruling, Task 1 pre-flight).

    Refuses before writing -- and, critically, before anything existing at
    ``output_dir`` is deleted -- when: ``output_dir`` already exists and
    ``overwrite`` is not set (:func:`~geoparquet_io.core.file_utils.handle_output_overwrite`);
    this DuckDB is older than 2.0; ``input_path`` has no resolvable geometry
    column (:func:`~geoparquet_io.core.geometry_detection.require_geometry_column`);
    or ``input_path`` declares non-planar (geodesic/spherical) edges, which
    DuckDB cannot write as Iceberg's planar ``geometry`` type
    (:func:`~geoparquet_io.core.geometry_repair.require_planar_export_file`).
    Every one of those is checked -- and the ``iceberg`` extension is
    loaded -- before an existing ``output_dir`` is ever removed: an
    ``overwrite=True`` table that fails one of these gates is left exactly as
    it was, matching ``handle_output_overwrite``'s own contract ("Existing
    outputs remain in place until the writer replaces them on success").

    Args:
        input_path: A GeoParquet file (or glob/directory gpio can read) with
            a resolvable geometry column.
        output_dir: The table's root directory; created fresh. Must not
            already exist unless ``overwrite`` is set, in which case any
            prior contents are removed -- only once every refusal above has
            already passed.
        overwrite: Replace an existing ``output_dir``.
        verbose: Passed through to the write's memory-limit scope.
        location: If given, :func:`relocate_iceberg_table` is run against
            ``output_dir`` immediately after the write, rewriting every
            absolute path the write baked in to point at this URL/path
            instead -- the step that makes a locally written table servable
            once it is uploaded there (e.g. with ``gpio publish upload``).

    Raises:
        GeoParquetError: On any of the refusals above, or a failure from the
            underlying COPY. ``output_dir`` is untouched in every case.
    """
    handle_output_overwrite(output_dir, overwrite, input_path)

    con = get_duckdb_connection(
        load_httpfs=needs_httpfs(input_path) or needs_httpfs(output_dir),
    )
    try:
        _require_duckdb_v2()

        geometry_column = require_geometry_column(
            primary_geometry_column(input_path, con=con), input_path
        )
        require_planar_export_file(input_path, target="iceberg", geometry_column=geometry_column)

        _load_iceberg_extension(con)

        # Every refusal above has passed: only now is it safe to clear a
        # pre-existing table directory (overwrite=True) before the write.
        clear_existing_output_dir(output_dir, overwrite)

        copy_sql = (
            f"COPY (SELECT * FROM {sql_path(input_path)}) TO {sql_path(output_dir)} "
            '(FORMAT iceberg, "format-version" 3)'
        )
        with scoped_write_memory_limit(con, None, verbose):
            con.execute(copy_sql)
    finally:
        con.close()

    if location is not None:
        relocate_iceberg_table(output_dir, location)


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

    Avro re-emission preserves the exact writer schema
    (``fastavro.reader.writer_schema``), every Iceberg-defined header
    metadata key (``schema``, ``schema-id``, ``partition-spec``,
    ``format-version``, and friends -- everything except the
    ``avro.schema``/``avro.codec`` pair ``fastavro.writer`` regenerates from
    the ``schema``/``codec`` arguments) and the deflate codec. It does not
    update ``manifest_length``/``file_size_in_bytes`` inside the
    manifest-list's own record of each manifest -- unchanged from the
    pre-relocation byte count, which no reader this was verified against
    (DuckDB's ``iceberg_scan``) validates, matching the proven research-spike
    reference this follows.

    Args:
        table_dir: The table's root directory (a local path), holding
            ``metadata/*.metadata.json`` and ``metadata/*.avro``.
        new_root: The URL or path the table will be served from after this
            call, e.g. ``https://data.source.coop/acct/repo/table`` or
            ``file:///abs/new/path``. A trailing slash is accepted and
            stripped.

    Raises:
        GeoParquetError: ``table_dir`` does not hold exactly one
            ``*.metadata.json``, or that file has no ``location`` field to
            relocate from.
        OptionalDependencyError: ``fastavro`` is not installed (the
            ``iceberg`` extra) -- raised by :func:`require_fastavro`.
    """
    fastavro = require_fastavro()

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
    for avro_path in sorted(metadata_dir.glob("*.avro")):
        _relocate_avro_file(fastavro, avro_path, rewrite)

    with atomic_write(str(metadata_path), suffix=".json") as staged:
        Path(staged).write_text(json.dumps(rewrite(metadata)), encoding="utf-8")


def _relocate_avro_file(
    fastavro: ModuleType, avro_path: Path, rewrite: Callable[[object], object]
) -> None:
    """Rewrite one manifest/manifest-list Avro file's path fields, atomically.

    Split out of :func:`relocate_iceberg_table` so a test can monkeypatch
    this one call to simulate a crash after some files and before others,
    pinning the retry contract described there. Reads and decodes the whole
    file before opening anything for writing (closing the reader first), so
    no handle on *avro_path* stays open across the replace -- the same
    discipline :func:`~geoparquet_io.core.file_utils.atomic_write` requires
    on Windows.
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

    with atomic_write(str(avro_path), suffix=".avro") as staged:
        with open(staged, "wb") as out_fh:
            fastavro.writer(out_fh, schema, records, codec=codec, metadata=header_metadata)
