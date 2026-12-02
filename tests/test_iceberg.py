"""Catalog-free Apache Iceberg v3 output (DuckDB >= 2.0 gate).

DuckDB's ``COPY ... (FORMAT iceberg, "format-version" 3)`` is the only writer
gpio has verified produces a conformant v3 table with a native
``geometry(<crs>)`` schema field (plan: docs/superpowers/plans/
2026-12-02-iceberg-output.md). DuckDB 1.5.x accepts the same COPY and
"succeeds" -- but silently drops the ``"format-version"`` option and writes a
corrupt format-version-2 table, with no result to inspect that proves it
happened. So the gate has to fire from version detection
(``duckdb_capabilities()``) before any write is attempted, never from trying
the COPY and inspecting what came out.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from geoparquet_io.core.duckdb_utils import duckdb_capabilities, get_duckdb_connection
from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.iceberg import require_iceberg_write_support, write_iceberg_table
from tests.test_duckdb_capabilities import pretend_duckdb_version

TEST_DATA_DIR = Path(__file__).parent / "data"
PLACES_PARQUET = TEST_DATA_DIR / "places_test.parquet"

#: Runtime capability skip (not a hard fail): the CI matrix also runs a
#: duckdb 1.5.x leg, where a real Iceberg v3 write cannot happen at all.
requires_iceberg_v3 = pytest.mark.skipif(
    not duckdb_capabilities().is_v2, reason="needs DuckDB >= 2.0 for a conformant Iceberg v3 write"
)


def test_refuses_duckdb_1_5(tmp_path):
    """The gate fires from capability detection alone, before any write.

    Faking the installed version to 1.5.6 (whatever DuckDB is actually
    installed here) must raise a clear error naming the >= 2.0 floor, and the
    output directory must stay empty: nothing was written, so no COPY ever
    reached DuckDB's corrupt-but-"successful" 1.5.x path.
    """
    output_dir = tmp_path / "table"
    with pretend_duckdb_version("1.5.6"):
        con = get_duckdb_connection()
        try:
            with pytest.raises(GeoParquetError, match=r"(?i)duckdb.*(>=|at least)\s*2\.0"):
                require_iceberg_write_support(con)

            with pytest.raises(GeoParquetError, match=r"(?i)duckdb.*(>=|at least)\s*2\.0"):
                write_iceberg_table(str(PLACES_PARQUET), str(output_dir))
        finally:
            con.close()

    assert not output_dir.exists()


def test_overwrite_preserves_existing_output_on_refusal(tmp_path):
    """``overwrite=True`` must not delete an existing table before a refusal fires.

    ``_clear_existing_table_dir`` only runs after every cheaper refusal (the
    version gate, the geometry-column check, the planar-edges check) has
    already passed. Deleting first and refusing second would silently
    destroy a working table and write nothing in its place -- the exact
    contract ``handle_output_overwrite`` documents ("Existing outputs remain
    in place until the writer replaces them on success"). The version gate
    is the cheapest refusal to force deterministically, so it stands in here
    for "any pre-write refusal".
    """
    output_dir = tmp_path / "table"
    output_dir.mkdir()
    sentinel = output_dir / "sentinel.txt"
    sentinel.write_text("keep me")

    with pretend_duckdb_version("1.5.6"):
        with pytest.raises(GeoParquetError, match=r"(?i)duckdb.*(>=|at least)\s*2\.0"):
            write_iceberg_table(str(PLACES_PARQUET), str(output_dir), overwrite=True)

    assert sentinel.exists()
    assert sentinel.read_text() == "keep me"


@requires_iceberg_v3
def test_writes_v3_table_locally(tmp_path):
    """A places fixture becomes a static Iceberg v3 table with typed geometry."""
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir))

    assert (output_dir / "metadata" / "version-hint.text").exists()

    metadata_files = list((output_dir / "metadata").glob("*.metadata.json"))
    assert len(metadata_files) == 1
    metadata_text = metadata_files[0].read_text(encoding="utf-8")
    assert '"geometry(OGC:CRS84)"' in metadata_text

    data_files = list((output_dir / "data").glob("*.parquet"))
    assert len(data_files) >= 1
