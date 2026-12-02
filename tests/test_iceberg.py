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

import json
import struct
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from geoparquet_io.core.duckdb_utils import duckdb_capabilities, get_duckdb_connection
from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.geo_metadata import bounds_of
from geoparquet_io.core.geometry_detection import (
    GeometryColumnNotFoundError,
    primary_geometry_column,
)
from geoparquet_io.core.iceberg import require_iceberg_write_support, write_iceberg_table
from geoparquet_io.core.validate import CheckStatus, validate_geoparquet
from tests.fixtures.multi_geometry import create_multi_geometry_geoparquet
from tests.test_duckdb_capabilities import pretend_duckdb_version

TEST_DATA_DIR = Path(__file__).parent / "data"
PLACES_PARQUET = TEST_DATA_DIR / "places_test.parquet"
PROJECTED_5070_PARQUET = TEST_DATA_DIR / "fields_pgo_5070_snappy.parquet"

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


# ---------------------------------------------------------------------------
# Manifest-reading helpers (test-only: production code never decodes Avro)
# ---------------------------------------------------------------------------


def _current_schema_fields(output_dir) -> list[dict]:
    """The table's current schema fields, read straight from its metadata.json."""
    metadata_files = list((Path(output_dir) / "metadata").glob("*.metadata.json"))
    assert len(metadata_files) == 1, f"expected exactly one metadata.json, found {metadata_files}"
    metadata = json.loads(metadata_files[0].read_text(encoding="utf-8"))
    return metadata["schemas"][0]["fields"]


def _geometry_field_ids(output_dir) -> dict[str, int]:
    """Column name -> Iceberg field id, for every ``geometry(...)``-typed field."""
    return {
        field["name"]: field["id"]
        for field in _current_schema_fields(output_dir)
        if isinstance(field.get("type"), str) and field["type"].startswith("geometry(")
    }


def _manifest_bounds_for_field(output_dir, field_id: int) -> list[float]:
    """The ``[xmin, ymin, xmax, ymax]`` the manifest's data-file entry declares for ``field_id``.

    Decodes the manifest's ``*-m0.avro`` (not the manifest list, ``snap-*.avro``)
    with fastavro, then the 16 raw bytes DuckDB wrote for that field's
    ``lower_bounds``/``upper_bounds`` entry as two little-endian float64:
    lower = (xmin, ymin), upper = (xmax, ymax) (verified empirically
    2026-12-02 against this writer's own output).
    """
    fastavro = pytest.importorskip("fastavro")

    manifest_files = list((Path(output_dir) / "metadata").glob("*-m0.avro"))
    assert len(manifest_files) == 1, f"expected exactly one manifest, found {manifest_files}"
    with open(manifest_files[0], "rb") as f:
        records = list(fastavro.reader(f))
    assert len(records) == 1, f"expected exactly one manifest entry, found {len(records)}"

    data_file = records[0]["data_file"]
    lower = next(entry["value"] for entry in data_file["lower_bounds"] if entry["key"] == field_id)
    upper = next(entry["value"] for entry in data_file["upper_bounds"] if entry["key"] == field_id)
    xmin, ymin = struct.unpack("<2d", lower)
    xmax, ymax = struct.unpack("<2d", upper)
    return [xmin, ymin, xmax, ymax]


@requires_iceberg_v3
def test_manifest_bounds_match_bbox(tmp_path):
    """The manifest's geometry bounds must equal the input's own computed bbox.

    ``bounds_of`` (the bbox owner, ``core/geo_metadata.py``) is the oracle: no
    hard-coded expected numbers. The manifest encodes lower=(xmin, ymin),
    upper=(xmax, ymax) as raw float64 pairs -- not a GeoParquet bbox struct --
    so a wrong byte order or axis order here would silently mis-describe the
    file to any Iceberg reader that prunes on it.
    """
    pytest.importorskip("fastavro")
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir))

    geometry_column = primary_geometry_column(str(PLACES_PARQUET))
    expected_bbox = bounds_of(str(PLACES_PARQUET), geometry_column)
    assert expected_bbox is not None

    field_id = _geometry_field_ids(output_dir)[geometry_column]
    actual_bbox = _manifest_bounds_for_field(output_dir, field_id)

    for actual, expected in zip(actual_bbox, expected_bbox, strict=True):
        assert actual == pytest.approx(expected, abs=1e-6)


@requires_iceberg_v3
def test_projected_crs_carried(tmp_path):
    """A projected input CRS (EPSG:5070) must survive as an exact schema type string.

    The fixture's own data sits geographically in Europe despite its CONUS-ish
    CRS label (fields-5070 fixture quirk) -- this test asserts only the CRS
    string, never a US bounding box.
    """
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PROJECTED_5070_PARQUET), str(output_dir))

    fields = _current_schema_fields(output_dir)
    types_by_name = {field["name"]: field["type"] for field in fields}
    assert types_by_name.get("geometry") == "geometry(EPSG:5070)"


@requires_iceberg_v3
def test_data_file_passes_check_spec(tmp_path):
    """The written data file must carry the Parquet GEOMETRY logical type and geo stats.

    Driven through gpio's own spec-check oracle (``core/validate.py``) rather
    than shelling out to the CLI: a written Iceberg data file is an ordinary
    Parquet file with no ``geo`` key, so it is judged against the
    ``parquet-geo-only`` target -- the same oracle
    ``test_pgo_validates_against_target_version_oracle`` uses for a gpio-
    written parquet-geo-only file.
    """
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir))

    data_files = list((output_dir / "data").glob("*.parquet"))
    assert len(data_files) == 1, f"expected exactly one data file, found {data_files}"

    result = validate_geoparquet(str(data_files[0]), target_version="parquet-geo-only")
    failed = [check.name for check in result.checks if check.status == CheckStatus.FAILED]
    assert not failed, f"spec-check failures on the Iceberg data file: {failed}"

    passed = {check.name for check in result.checks if check.status == CheckStatus.PASSED}
    assert any(name.startswith("native_geo_type_present") for name in passed)
    assert any(name.startswith("native_geo_stats") for name in passed)


# ---------------------------------------------------------------------------
# Refusals: these must hold on DuckDB 1.5 as well as 2.0, so each wraps the
# version-gate check in ``pretend_duckdb_version("2.0.0")`` -- the gate itself
# is already pinned by ``test_refuses_duckdb_1_5``, and faking it past here
# isolates the refusal actually under test (geometry/edges detection, or the
# pre-write overwrite check) from whichever DuckDB happens to be installed.
# Neither refusal below reaches the ``iceberg`` extension or a real COPY, so
# the fake capability never has to survive contact with the real engine.
# ---------------------------------------------------------------------------


def _write_crs84_points(path) -> None:
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(f"""
            COPY (
              SELECT * FROM (VALUES
                (1, ST_Point(1, 1)),
                (2, ST_Point(3, 3))
              ) t(id, geometry)
            ) TO '{Path(path).as_posix()}' (FORMAT PARQUET)
        """)
    finally:
        con.close()


def _set_edges(path, edges: str) -> None:
    """Stamp an ``edges`` value onto the file's geo metadata, in place."""
    table = pq.read_table(str(path))
    kv = dict(table.schema.metadata or {})
    geo = json.loads(kv[b"geo"].decode("utf-8"))
    for col_meta in geo["columns"].values():
        col_meta["edges"] = edges
    kv[b"geo"] = json.dumps(geo).encode("utf-8")
    pq.write_table(table.replace_schema_metadata(kv), str(path))


def test_refuses_spherical_edges(tmp_path):
    """Non-planar ``edges`` must be refused before any write -- on any DuckDB version.

    Iceberg's ``geometry`` type is planar-only, the same contract GeoJSON and
    the other planar-only export targets share, so this is the same
    ``require_planar_export_file`` gate already proven for those targets
    (``test_reproject_spherical_edges.py``), pinned here for the Iceberg
    target name.
    """
    input_path = tmp_path / "spherical.parquet"
    _write_crs84_points(input_path)
    _set_edges(input_path, "spherical")

    output_dir = tmp_path / "table"

    with pretend_duckdb_version("2.0.0"):
        with pytest.raises(GeoParquetError, match=r"(?i)non-planar|spherical"):
            write_iceberg_table(str(input_path), str(output_dir))

    assert not output_dir.exists()


def test_refuses_no_geometry_input(tmp_path):
    """A plain Parquet file with no geometry column must be refused cleanly."""
    input_path = tmp_path / "no_geometry.parquet"
    pq.write_table(pa.table({"id": pa.array([1, 2, 3], type=pa.int32())}), str(input_path))

    output_dir = tmp_path / "table"

    with pretend_duckdb_version("2.0.0"):
        with pytest.raises(GeometryColumnNotFoundError):
            write_iceberg_table(str(input_path), str(output_dir))

    assert not output_dir.exists()


def test_refuses_existing_table_without_overwrite(tmp_path):
    """A second write to an existing output directory refuses and leaves it intact.

    This is the overwrite-policy half of the contract that
    ``test_overwrite_preserves_existing_output_on_refusal`` exercises through
    the version gate: here the refusal is ``handle_output_overwrite`` itself,
    firing on plain pre-existence, before ``write_iceberg_table`` even opens a
    DuckDB connection -- so, unlike the two refusals above, this needs no
    version fake at all.
    """
    output_dir = tmp_path / "table"
    output_dir.mkdir()
    sentinel = output_dir / "sentinel.txt"
    sentinel.write_text("keep me")

    with pytest.raises(GeoParquetError, match=r"(?i)already exists"):
        write_iceberg_table(str(PLACES_PARQUET), str(output_dir))

    assert sentinel.exists()
    assert sentinel.read_text() == "keep me"


@requires_iceberg_v3
def test_overwrite_replaces_existing_table(tmp_path):
    """``overwrite=True`` on a real, already-written table replaces it with a fresh one.

    The positive half of the overwrite contract: unlike
    ``test_refuses_existing_table_without_overwrite`` (a bare sentinel
    directory, so it needs no real write), proving the *replacement* table is
    valid requires an actual conformant v3 write on both sides, hence the
    version gate here.
    """
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir))
    first_metadata_files = list((output_dir / "metadata").glob("*.metadata.json"))
    assert len(first_metadata_files) == 1

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir), overwrite=True)

    second_metadata_files = list((output_dir / "metadata").glob("*.metadata.json"))
    assert len(second_metadata_files) == 1
    metadata_text = second_metadata_files[0].read_text(encoding="utf-8")
    assert '"geometry(OGC:CRS84)"' in metadata_text

    data_files = list((output_dir / "data").glob("*.parquet"))
    assert len(data_files) >= 1


@requires_iceberg_v3
def test_multiple_geometry_columns_all_typed(tmp_path):
    """Every geometry column of a multi-geometry input must become ``geometry(...)``.

    Built from the shared multi-geometry fixture (``tests/fixtures/
    multi_geometry.py``, the same builder ``tests/test_multi_geometry.py``
    uses): a primary ``geometry`` (Point) column and a secondary ``boundary``
    (Polygon) column, both WGS84.
    """
    input_path = tmp_path / "multi_geom.parquet"
    create_multi_geometry_geoparquet(str(input_path))

    output_dir = tmp_path / "table"
    write_iceberg_table(str(input_path), str(output_dir))

    types_by_name = {field["name"]: field["type"] for field in _current_schema_fields(output_dir)}
    assert types_by_name.get("geometry") == "geometry(EPSG:4326)"
    assert types_by_name.get("boundary") == "geometry(EPSG:4326)"
