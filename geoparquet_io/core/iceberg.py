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

import shutil
from pathlib import Path

from geoparquet_io.core.duckdb_utils import (
    _install_and_load_extension,
    duckdb_capabilities,
    get_duckdb_connection,
    sql_path,
)
from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.file_utils import handle_output_overwrite
from geoparquet_io.core.geometry_detection import (
    primary_geometry_column,
    require_geometry_column,
)
from geoparquet_io.core.geometry_repair import require_planar_export_file
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.remote import is_remote_url, needs_httpfs

__all__ = ["require_iceberg_write_support", "write_iceberg_table"]


def require_iceberg_write_support(con) -> None:
    """Refuse an Iceberg write before it starts: DuckDB < 2.0, or no 'iceberg' extension.

    The hard gate (plan "Global Constraints"): DuckDB 1.5.x silently ignores
    the ``"format-version"`` COPY option and writes a corrupt, spec-invalid
    table instead of refusing, so this is checked from version detection
    alone -- never by attempting the COPY and inspecting the result.

    Args:
        con: A DuckDB connection the ``iceberg`` extension is loaded onto.

    Raises:
        GeoParquetError: DuckDB is older than 2.0, or the ``iceberg``
            extension could not be installed or loaded.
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
    try:
        _install_and_load_extension(con, "iceberg")
    except Exception as e:
        raise GeoParquetError(
            "Iceberg output requires the DuckDB 'iceberg' extension, which "
            f"could not be installed or loaded: {e}"
        ) from e


def _clear_existing_table_dir(output_dir: str, overwrite: bool) -> None:
    """Remove a pre-existing local Iceberg table directory before a fresh write.

    :func:`~geoparquet_io.core.file_utils.handle_output_overwrite` only
    validates *permission* to overwrite -- it is file-only, and never deletes
    anything. DuckDB's iceberg COPY has no append mode and no in-place
    replace: writing into a directory that already holds a table's
    ``data/``/``metadata/`` files would leave two snapshots' worth of files
    behind, with only the newest named by the fresh ``version-hint.text``
    (plan "Hands-on results": "No append -- a second COPY to the same
    location errors"). A remote output directory is left alone; gpio has no
    delete-tree primitive for one.
    """
    if is_remote_url(output_dir):
        return
    path = Path(output_dir)
    if overwrite and path.exists():
        shutil.rmtree(path)


def write_iceberg_table(
    input_path: str,
    output_dir: str,
    *,
    overwrite: bool = False,
    verbose: bool = False,
) -> None:
    """Write ``input_path`` as a catalog-free, static Apache Iceberg v3 table.

    Always format-version 3 -- the fv2 fallback (geometry CAST to BLOB)
    writes untyped geometry with garbage bounds, so no ``format_version``
    parameter is exposed (plan ruling, Task 1 pre-flight).

    Refuses before writing anything when: ``output_dir`` already exists and
    ``overwrite`` is not set (:func:`~geoparquet_io.core.file_utils.handle_output_overwrite`);
    this DuckDB cannot write a conformant v3 table
    (:func:`require_iceberg_write_support`); ``input_path`` has no resolvable
    geometry column (:func:`~geoparquet_io.core.geometry_detection.require_geometry_column`);
    or ``input_path`` declares non-planar (geodesic/spherical) edges, which
    DuckDB cannot write as Iceberg's planar ``geometry`` type
    (:func:`~geoparquet_io.core.geometry_repair.require_planar_export_file`).

    Args:
        input_path: A GeoParquet file (or glob/directory gpio can read) with
            a resolvable geometry column.
        output_dir: The table's root directory; created fresh. Must not
            already exist unless ``overwrite`` is set, in which case any
            prior contents are removed first.
        overwrite: Replace an existing ``output_dir``.
        verbose: Passed through to the write's memory-limit scope.

    Raises:
        GeoParquetError: On any of the refusals above, or a failure from the
            underlying COPY.
    """
    handle_output_overwrite(output_dir, overwrite, input_path)
    _clear_existing_table_dir(output_dir, overwrite)

    con = get_duckdb_connection(
        load_httpfs=needs_httpfs(input_path) or needs_httpfs(output_dir),
    )
    try:
        require_iceberg_write_support(con)

        geometry_column = require_geometry_column(
            primary_geometry_column(input_path, con=con), input_path
        )
        require_planar_export_file(input_path, target="iceberg", geometry_column=geometry_column)

        copy_sql = (
            f"COPY (SELECT * FROM {sql_path(input_path)}) TO {sql_path(output_dir)} "
            '(FORMAT iceberg, "format-version" 3)'
        )
        with scoped_write_memory_limit(con, None, verbose):
            con.execute(copy_sql)
    finally:
        con.close()
