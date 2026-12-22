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
import shutil
import struct
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from geoparquet_io.core import iceberg as iceberg_module
from geoparquet_io.core.compression import ICEBERG_ZSTD_LEVEL
from geoparquet_io.core.duckdb_utils import (
    describe_query,
    duckdb_capabilities,
    fetch_one,
    get_duckdb_connection,
    sql_literal,
)
from geoparquet_io.core.exceptions import (
    GeoParquetError,
    InvalidParameterError,
    OptionalDependencyError,
)
from geoparquet_io.core.geo_metadata import bounds_of
from geoparquet_io.core.geometry_detection import (
    GeometryColumnNotFoundError,
    primary_geometry_column,
)
from geoparquet_io.core.iceberg import (
    relocate_iceberg_table,
    require_iceberg_write_support,
    write_iceberg_table,
)
from geoparquet_io.core.validate import CheckStatus, validate_geoparquet
from tests.fixtures.multi_geometry import create_multi_geometry_geoparquet
from tests.test_duckdb_capabilities import pretend_duckdb_version

TEST_DATA_DIR = Path(__file__).parent / "data"
PLACES_PARQUET = TEST_DATA_DIR / "places_test.parquet"
PROJECTED_5070_PARQUET = TEST_DATA_DIR / "fields_pgo_5070_snappy.parquet"
UNSORTED_PARQUET = TEST_DATA_DIR / "unsorted.parquet"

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

    ``replacing_output_dir`` (``core/file_utils.py``) is only entered after every cheaper refusal (the
    version gate, the geometry-column check, the planar-edges check) has
    already passed. Deleting first and refusing second would silently
    destroy a working table and write nothing in its place -- the exact
    contract ``handle_output_overwrite`` documents ("Existing outputs remain
    in place until the writer replaces them on success"). The version gate
    is the cheapest refusal to force deterministically, so it stands in here
    for "any pre-write refusal".

    The directory is shaped like a real prior table (a
    ``metadata/*.metadata.json`` inside), so the refusal under test is the
    version gate and not the non-Iceberg-table guard, which has its own test.
    """
    output_dir = tmp_path / "table"
    (output_dir / "metadata").mkdir(parents=True)
    (output_dir / "metadata" / "v1.metadata.json").write_text("{}", encoding="utf-8")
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


@pytest.mark.parametrize(
    "location",
    [None, "https://data.source.coop/acct/repo/table"],
    ids=["without-location", "with-location"],
)
def test_refuses_a_remote_output_dir(location):
    """A remote OUTPUT_DIR is refused outright, with or without ``location``.

    gpio writes an Iceberg table through DuckDB's directory-shaped COPY and
    then rewrites the paths inside it with fastavro -- neither of which gpio
    has verified against object storage, and the relocation step reads and
    atomically replaces local files. So rather than half-support it, this
    refuses and names the supported route: write locally, ``--location`` the
    paths, upload. The refusal is the FIRST thing ``write_iceberg_table``
    does, so it needs no DuckDB version fake and touches nothing.
    """
    with pytest.raises(GeoParquetError, match=r"(?i)local"):
        write_iceberg_table(str(PLACES_PARQUET), "s3://bucket/table", location=location)


def test_refuses_stdin_input(tmp_path):
    """``-`` is refused with the same actionable message every non-streaming writer gives.

    DuckDB's COPY has no stdin-consuming path here, so without this guard
    ``-`` reached the engine as an ordinary relative path and came back as a
    confusing catalog error naming a table called ``-``.
    """
    output_dir = tmp_path / "table"

    with pytest.raises(GeoParquetError, match=r"stdin \('-'\) is not supported"):
        write_iceberg_table("-", str(output_dir))

    assert not output_dir.exists()


def test_refuses_a_non_iceberg_output_dir_even_with_overwrite(tmp_path):
    """``overwrite=True`` must not ``rmtree`` a directory that is not an Iceberg table.

    ``replacing_output_dir`` (the replacement owner) is deliberately
    generic: it moves aside whatever tree it is pointed at and deletes it on
    success. A mistyped OUTPUT_DIR
    plus ``--overwrite`` would therefore destroy an unrelated directory, so
    the recognisability check belongs here, at the one caller that knows what
    its own output is supposed to look like: a non-empty directory with no
    ``metadata/*.metadata.json`` inside is not this command's to delete.
    """
    output_dir = tmp_path / "my_photos"
    output_dir.mkdir()
    (output_dir / "important.txt").write_text("keep me", encoding="utf-8")
    (output_dir / "nested").mkdir()

    with pytest.raises(GeoParquetError, match=r"(?i)not an iceberg table"):
        write_iceberg_table(str(PLACES_PARQUET), str(output_dir), overwrite=True)

    assert (output_dir / "important.txt").read_text(encoding="utf-8") == "keep me"
    assert (output_dir / "nested").is_dir()


def test_refuses_a_file_at_the_output_path(tmp_path):
    """An existing FILE at OUTPUT_DIR refuses cleanly, not with a NotADirectoryError.

    ``shutil.rmtree`` on a file raises ``NotADirectoryError``, which the CLI
    boundary cannot turn into anything useful.
    """
    output_path = tmp_path / "table"
    output_path.write_text("I am a file, not a table", encoding="utf-8")

    with pytest.raises(GeoParquetError, match=r"(?i)not a directory"):
        write_iceberg_table(str(PLACES_PARQUET), str(output_path), overwrite=True)

    assert output_path.read_text(encoding="utf-8") == "I am a file, not a table"


def test_location_requires_fastavro_before_any_side_effect(tmp_path, monkeypatch):
    """``location`` needs fastavro, and that is checked BEFORE anything is written or deleted.

    ``relocate_iceberg_table`` calls ``require_fastavro`` as its own first
    line -- but it only runs *after* the COPY, and after an ``overwrite=True``
    run has already deleted the prior table. Discovering the missing extra
    there leaves the user with a freshly written table whose paths still name
    the local directory and, worse, with their previous table gone. So
    ``write_iceberg_table`` re-checks the same prerequisite up front.

    ``require_fastavro`` imports on every call, so a poisoned ``sys.modules``
    entry decides what it sees regardless of what is installed -- the same
    technique ``tests/test_optional_deps.py`` uses. The gate runs before the
    DuckDB >= 2.0 check too, so this needs no real Iceberg write.
    """
    monkeypatch.setitem(sys.modules, "fastavro", None)

    output_dir = tmp_path / "table"
    (output_dir / "metadata").mkdir(parents=True)
    # Shaped like a real prior table, so the non-Iceberg guard is not what fires.
    (output_dir / "metadata" / "v1.metadata.json").write_text("{}", encoding="utf-8")
    sentinel = output_dir / "metadata" / "version-hint.text"
    sentinel.write_text("1", encoding="utf-8")

    with pytest.raises(OptionalDependencyError, match="fastavro"):
        write_iceberg_table(
            str(PLACES_PARQUET),
            str(output_dir),
            overwrite=True,
            location="https://data.source.coop/acct/repo/table",
        )

    assert sentinel.read_text(encoding="utf-8") == "1"  # the prior table survived
    assert not (output_dir / "data").exists()  # no COPY was attempted


@requires_iceberg_v3
def test_allows_an_empty_existing_output_dir_with_overwrite(tmp_path):
    """An empty pre-existing directory is harmless: ``overwrite=True`` replaces it.

    The non-Iceberg-table guard keys on *non-empty* contents, so the common
    ``mkdir table_dir && gpio convert iceberg ... table_dir --overwrite`` is
    not collateral damage from it.
    """
    output_dir = tmp_path / "table"
    output_dir.mkdir()

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir), overwrite=True)

    assert list((output_dir / "data").glob("*.parquet"))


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


# ---------------------------------------------------------------------------
# relocate_iceberg_table: making a locally written table servable elsewhere.
# ---------------------------------------------------------------------------


def _iceberg_scan_summary(metadata_path) -> tuple[int, str]:
    """``(row count, the geometry column's DuckDB type string)`` via a fresh ``iceberg_scan``.

    Opens its own connection (cursor on the shared database;
    ``get_duckdb_connection`` loads spatial once per process either way) and
    installs/loads the ``iceberg`` extension, matching what
    ``write_iceberg_table`` does for the write side.
    """
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute("INSTALL iceberg; LOAD iceberg;")
        target = sql_literal(str(metadata_path))
        count = (
            con.sql(f"SELECT count(*) AS n FROM iceberg_scan({target})")
            .arrow()
            .read_all()
            .to_pydict()["n"][0]
        )
        column_types = dict(describe_query(con, f"SELECT * FROM iceberg_scan({target})"))
        return count, column_types["geometry"]
    finally:
        con.close()


@requires_iceberg_v3
def test_relocate_then_read_from_new_path(tmp_path):
    """A relocated table reads back correctly from its new root after the old one is gone.

    Writes locally, copies the table to a second directory, relocates that
    *copy's* paths to point at itself, then deletes the original -- the
    actual "write locally, publish elsewhere" scenario ``--location`` exists
    for. ``iceberg_scan`` over the new metadata.json must return every row,
    with the geometry column still typed ``GEOMETRY``.
    """
    pytest.importorskip("fastavro")
    source_dir = tmp_path / "source"
    moved_dir = tmp_path / "moved"

    write_iceberg_table(str(PLACES_PARQUET), str(source_dir))
    shutil.copytree(source_dir, moved_dir)

    new_root = f"file://{moved_dir.as_posix()}"
    relocate_iceberg_table(str(moved_dir), new_root)

    shutil.rmtree(source_dir)  # the old root must be unreachable

    metadata_files = list((moved_dir / "metadata").glob("*.metadata.json"))
    assert len(metadata_files) == 1

    count, geometry_type = _iceberg_scan_summary(metadata_files[0])
    assert count == 766
    assert "GEOMETRY" in geometry_type.upper()


@requires_iceberg_v3
def test_relocate_rewrites_all_path_carriers(tmp_path):
    """No old-prefix bytes survive in metadata.json or any decoded Avro record."""
    fastavro = pytest.importorskip("fastavro")
    table_dir = tmp_path / "table"
    write_iceberg_table(str(PLACES_PARQUET), str(table_dir))

    old_root = f"file://{table_dir.as_posix()}"
    new_root = "https://data.source.coop/acct/repo/table"

    relocate_iceberg_table(str(table_dir), new_root)

    metadata_files = list((table_dir / "metadata").glob("*.metadata.json"))
    metadata_text = metadata_files[0].read_text(encoding="utf-8")
    assert old_root not in metadata_text
    assert new_root in metadata_text

    avro_files = sorted((table_dir / "metadata").glob("*.avro"))
    assert avro_files
    for avro_path in avro_files:
        with open(avro_path, "rb") as fh:
            records = list(fastavro.reader(fh))
        dumped = json.dumps(records, default=str)
        assert old_root not in dumped
        assert new_root in dumped


def _assert_manifest_lengths_match_disk(fastavro, table_dir) -> int:
    """Every manifest-list entry's ``manifest_length`` equals the manifest's real size.

    A reader is entitled to ranged-read a manifest using the byte count the
    manifest list declares for it (that is what the field is for), so a stale
    length -- the pre-relocation size of a file the relocation re-emitted at a
    different size -- truncates the read. Returns the number of entries
    checked, so a caller can assert it checked anything at all.
    """
    metadata_dir = Path(table_dir) / "metadata"
    checked = 0
    for list_path in sorted(metadata_dir.glob("snap-*.avro")):
        with open(list_path, "rb") as fh:
            records = list(fastavro.reader(fh))
        for record in records:
            manifest = metadata_dir / record["manifest_path"].rsplit("/", 1)[-1]
            assert manifest.exists(), f"{record['manifest_path']} is not in {metadata_dir}"
            assert record["manifest_length"] == manifest.stat().st_size, (
                f"{manifest.name}: manifest list says {record['manifest_length']} bytes, "
                f"on disk it is {manifest.stat().st_size}"
            )
            checked += 1
    return checked


@requires_iceberg_v3
def test_relocate_patches_manifest_length(tmp_path):
    """Relocation re-emits the manifests at a NEW size, so the manifest list must be repatched.

    The manifest's own records carry the data file's absolute path, so
    rewriting them to a longer (or shorter) root changes the re-emitted
    Avro's byte count -- while the manifest *list* still declared the
    pre-relocation count. The new root here is deliberately much longer than
    the ``tmp_path`` it replaces, so the size genuinely moves: the assertion
    bites rather than passing by coincidence.
    """
    fastavro = pytest.importorskip("fastavro")
    table_dir = tmp_path / "table"
    write_iceberg_table(str(PLACES_PARQUET), str(table_dir))

    manifests = sorted(p for p in (table_dir / "metadata").glob("*.avro") if "snap-" not in p.name)
    assert len(manifests) == 1
    size_before = manifests[0].stat().st_size

    relocate_iceberg_table(
        str(table_dir),
        "https://data.source.coop/account/repository/a/deliberately/much/longer/path/table",
    )

    assert manifests[0].stat().st_size != size_before, (
        "the manifest's size did not change, so this test could not detect a stale length"
    )
    assert _assert_manifest_lengths_match_disk(fastavro, table_dir) >= 1


@requires_iceberg_v3
def test_relocate_preserves_avro_metadata_and_codec(tmp_path):
    """Writer schema, Iceberg header-metadata keys/values, and the deflate codec all survive."""
    fastavro = pytest.importorskip("fastavro")
    table_dir = tmp_path / "table"
    write_iceberg_table(str(PLACES_PARQUET), str(table_dir))

    avro_files = sorted((table_dir / "metadata").glob("*.avro"))
    assert avro_files

    def read_identity(path):
        with open(path, "rb") as fh:
            reader = fastavro.reader(fh)
            schema = reader.writer_schema
            metadata = {
                key: val
                for key, val in reader.metadata.items()
                if key not in ("avro.schema", "avro.codec")
            }
            codec = reader.codec
            list(reader)  # drain
        return schema, metadata, codec

    before = {path.name: read_identity(path) for path in avro_files}

    relocate_iceberg_table(str(table_dir), "https://example.test/relocated/table")

    for path in avro_files:
        schema, metadata, codec = read_identity(path)
        before_schema, before_metadata, before_codec = before[path.name]
        assert schema == before_schema
        assert metadata == before_metadata
        assert codec == before_codec == "deflate"


def test_relocate_prefix_substring_safety(tmp_path):
    """A URI that merely *contains* the old root as a substring must not be rewritten.

    Guards the exact-prefix, segment-aware match: relocating
    ``file:///tmp/x`` must not touch ``file:///tmp/xyz/...`` just because the
    former is a string-prefix of the latter. Builds its own metadata.json
    rather than a real Iceberg write, so this runs on every DuckDB version --
    no ``requires_iceberg_v3`` skip needed.
    """
    pytest.importorskip("fastavro")
    old_root = "file:///tmp/x"
    new_root = "https://host/a"
    table_dir = tmp_path / "table"
    metadata_dir = table_dir / "metadata"
    metadata_dir.mkdir(parents=True)
    metadata_path = metadata_dir / "v1.metadata.json"
    metadata_path.write_text(
        json.dumps(
            {
                "location": old_root,
                "snapshots": [{"manifest-list": f"{old_root}/metadata/snap.avro"}],
                # Substring collision, not a path segment: must be left alone.
                "decoy": f"{old_root}yz/metadata/other.avro",
            }
        ),
        encoding="utf-8",
    )

    relocate_iceberg_table(str(table_dir), new_root)

    rewritten = json.loads(metadata_path.read_text(encoding="utf-8"))
    assert rewritten["location"] == new_root
    assert rewritten["snapshots"][0]["manifest-list"] == f"{new_root}/metadata/snap.avro"
    assert rewritten["decoy"] == f"{old_root}yz/metadata/other.avro"


@requires_iceberg_v3
def test_relocate_twice(tmp_path):
    """Relocating twice to the same destination is a no-op, not a corrupting double-rewrite.

    Covers both the identical-string rerun and a rerun whose ``new_root``
    merely spells the same destination with a trailing slash -- both must
    leave the table's metadata.json byte-for-byte unchanged.
    """
    pytest.importorskip("fastavro")
    table_dir = tmp_path / "table"
    write_iceberg_table(str(PLACES_PARQUET), str(table_dir))

    new_root = "https://example.test/relocated/table"
    relocate_iceberg_table(str(table_dir), new_root)

    metadata_files = list((table_dir / "metadata").glob("*.metadata.json"))
    assert len(metadata_files) == 1
    after_first = metadata_files[0].read_text(encoding="utf-8")
    assert json.loads(after_first)["location"] == new_root

    relocate_iceberg_table(str(table_dir), new_root)
    assert metadata_files[0].read_text(encoding="utf-8") == after_first

    relocate_iceberg_table(str(table_dir), new_root + "/")  # trailing-slash spelling: still a no-op
    assert metadata_files[0].read_text(encoding="utf-8") == after_first


@requires_iceberg_v3
def test_relocate_retries_cleanly_after_a_mid_relocation_failure(tmp_path, monkeypatch):
    """A crash partway through the Avro loop must not leave a half-relocated table.

    ``metadata.json`` is rewritten LAST, after every Avro file has already
    been atomically replaced -- so when the Avro loop raises partway through,
    ``metadata.json`` still names the old root. An identical retry of
    ``relocate_iceberg_table`` must therefore see ``old_root != new_root``
    and finish the job, rather than short-circuiting into the no-op check
    over a table where one Avro file still carries the old root. Without the
    reorder (metadata.json written first, as an earlier version of this
    function did), the retry would have hit exactly that no-op and silently
    left the table permanently broken.
    """
    fastavro_module = pytest.importorskip("fastavro")
    table_dir = tmp_path / "table"
    moved_dir = tmp_path / "moved"
    write_iceberg_table(str(PLACES_PARQUET), str(table_dir))
    new_root = f"file://{moved_dir.as_posix()}"

    avro_files = sorted((table_dir / "metadata").glob("*.avro"))
    assert len(avro_files) >= 2  # the manifest and the manifest-list

    real_relocate_one = iceberg_module._relocate_avro_file
    calls = {"n": 0}

    def flaky(fastavro, avro_path, rewrite, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("simulated crash mid-relocation")
        return real_relocate_one(fastavro, avro_path, rewrite, **kwargs)

    monkeypatch.setattr(iceberg_module, "_relocate_avro_file", flaky)
    with pytest.raises(RuntimeError, match="simulated crash"):
        relocate_iceberg_table(str(table_dir), new_root)
    monkeypatch.undo()  # restore the real per-file helper for the retry below

    metadata_files = list((table_dir / "metadata").glob("*.metadata.json"))
    assert len(metadata_files) == 1
    # The failed attempt must not have touched metadata.json at all.
    assert json.loads(metadata_files[0].read_text(encoding="utf-8"))["location"] != new_root

    relocate_iceberg_table(str(table_dir), new_root)  # the retry: must complete, not no-op

    metadata = json.loads(metadata_files[0].read_text(encoding="utf-8"))
    assert metadata["location"] == new_root

    # The crash landed between the manifest rewrite and the manifest-list
    # patch, the one window in which a length can go stale: the retry must
    # have re-stat'd the manifests and repatched the list.
    assert _assert_manifest_lengths_match_disk(fastavro_module, table_dir) >= 1

    # Physically publish to where the retried relocation now claims the
    # table lives, then delete the original -- proves the retry finished the
    # whole job (every Avro file too), not just metadata.json.
    shutil.copytree(table_dir, moved_dir)
    shutil.rmtree(table_dir)

    moved_metadata_files = list((moved_dir / "metadata").glob("*.metadata.json"))
    count, geometry_type = _iceberg_scan_summary(moved_metadata_files[0])
    assert count == 766
    assert "GEOMETRY" in geometry_type.upper()


@requires_iceberg_v3
def test_write_iceberg_table_location_relocates_at_write_time(tmp_path):
    """``write_iceberg_table(..., location=...)`` bakes the eventual URL in at write time.

    The relocation mechanics themselves (prefix safety, Avro re-emission,
    retry-safety) are pinned by the ``relocate_iceberg_table`` tests above;
    this is the one core-level proof that the ``location`` keyword actually
    reaches it in a single ``write_iceberg_table`` call, and that the result
    reads back correctly once physically published there -- mirroring
    ``test_relocate_then_read_from_new_path``'s file-move proof, but through
    this keyword rather than a separate ``relocate_iceberg_table`` call. The
    CLI test (``test_convert_iceberg_cli.py::
    test_location_relocates_the_written_table``) only proves ``--location``
    reaches this same keyword, so this also covers
    ``ops.convert_to_iceberg``'s thin pass-through without a separate test.
    """
    output_dir = tmp_path / "written"
    published_dir = tmp_path / "published"
    new_root = f"file://{published_dir.as_posix()}"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir), location=new_root)

    metadata_files = list((output_dir / "metadata").glob("*.metadata.json"))
    assert len(metadata_files) == 1
    assert json.loads(metadata_files[0].read_text(encoding="utf-8"))["location"] == new_root

    # Physically publish: copy the written directory's bytes to where its own
    # metadata now claims to live, then delete the original -- the actual
    # "write locally, then upload" workflow `location`/`--location` exists for.
    shutil.copytree(output_dir, published_dir)
    shutil.rmtree(output_dir)

    published_metadata_files = list((published_dir / "metadata").glob("*.metadata.json"))
    assert len(published_metadata_files) == 1
    count, geometry_type = _iceberg_scan_summary(published_metadata_files[0])
    assert count == 766
    assert "GEOMETRY" in geometry_type.upper()


# ---------------------------------------------------------------------------
# Data-loss refusals: an input the output would destroy, and an output the
# write must not destroy before it has succeeded.
# ---------------------------------------------------------------------------


@requires_iceberg_v3
def test_refuses_an_input_inside_the_output_dir(tmp_path):
    """An input living inside OUTPUT_DIR is refused instead of being deleted with it.

    ``handle_output_overwrite``'s equality check only catches an input that
    *is* the output. An input *inside* it passed, and the whole tree was then
    replaced -- taking the COPY's own source with it, so the write failed
    with a "no files found" IO error and the user was left with neither the
    input nor a table. Re-converting a table's own data file
    (``gpio convert iceberg tbl/data/part.parquet tbl/ --overwrite``) is all
    it took.
    """
    table_dir = tmp_path / "tbl"
    write_iceberg_table(str(PLACES_PARQUET), str(table_dir))
    data_file = next((table_dir / "data").glob("*.parquet"))

    with pytest.raises(GeoParquetError, match=r"(?i)inside the output directory"):
        write_iceberg_table(str(data_file), str(table_dir), overwrite=True)

    assert data_file.exists()
    assert list((table_dir / "metadata").glob("*.metadata.json"))


def test_refuses_a_glob_input_inside_the_output_dir(tmp_path):
    """The same refusal for a glob, checked from the pattern rather than its matches.

    A quoted glob is read as one relation, so its matches are as destroyable
    as a single file -- and the guard must fire even when the pattern matches
    nothing yet, because what makes the run destructive is where the pattern
    points, not what is there now. Needs no real write.
    """
    table_dir = tmp_path / "tbl"
    (table_dir / "data").mkdir(parents=True)

    with pytest.raises(GeoParquetError, match=r"(?i)inside the output directory"):
        write_iceberg_table(f"{table_dir / 'data'}/*.parquet", str(table_dir), overwrite=True)


@requires_iceberg_v3
def test_a_failed_copy_leaves_the_previous_table_in_place(tmp_path, monkeypatch):
    """When the COPY fails, ``overwrite=True`` must restore the table it was replacing.

    Deleting first and writing second made any COPY failure -- a full disk, a
    cancelled run, an unsupported type -- destroy a working table and leave
    nothing behind, the exact contract ``handle_output_overwrite`` documents
    against. The COPY now runs inside ``replacing_output_dir``, which renames
    the previous tree aside and renames it back on failure.
    """
    table_dir = tmp_path / "tbl"
    write_iceberg_table(str(PLACES_PARQUET), str(table_dir))
    before = {
        path.relative_to(table_dir).as_posix(): path.read_bytes()
        for path in sorted(table_dir.rglob("*"))
        if path.is_file()
    }
    assert before

    real_connection = iceberg_module.get_duckdb_connection

    class FailingCopy:
        """A connection whose COPY fails and whose every other call is real."""

        def __init__(self, con):
            self._con = con

        def __getattr__(self, name):
            return getattr(self._con, name)

        def execute(self, sql, *args, **kwargs):
            if sql.lstrip().upper().startswith("COPY"):
                raise RuntimeError("simulated COPY failure")
            return self._con.execute(sql, *args, **kwargs)

    monkeypatch.setattr(
        iceberg_module,
        "get_duckdb_connection",
        lambda *args, **kwargs: FailingCopy(real_connection(*args, **kwargs)),
    )

    with pytest.raises(RuntimeError, match="simulated COPY failure"):
        write_iceberg_table(str(PLACES_PARQUET), str(table_dir), overwrite=True)

    after = {
        path.relative_to(table_dir).as_posix(): path.read_bytes()
        for path in sorted(table_dir.rglob("*"))
        if path.is_file()
    }
    assert after == before
    # No staging directory left beside the restored table either.
    assert not list(tmp_path.glob(".gpio-stage-*"))


def test_relocate_refuses_a_new_root_inside_the_old_one(tmp_path):
    """A ``new_root`` under ``old_root/`` is refused: no rewrite rule is safe for it.

    Rewritten paths would still start with ``old_root/``, so a retry after a
    partial failure prefixes them a second time
    (``.../published/published/data/...``) and then commits that, because
    ``metadata.json``'s ``location`` matches ``new_root`` from then on and
    every later call short-circuits into the no-op. Builds its own
    metadata.json, so it runs on every DuckDB version.
    """
    pytest.importorskip("fastavro")
    old_root = "file:///tmp/table"
    table_dir = tmp_path / "table"
    metadata_dir = table_dir / "metadata"
    metadata_dir.mkdir(parents=True)
    metadata_path = metadata_dir / "v1.metadata.json"
    original = json.dumps({"location": old_root})
    metadata_path.write_text(original, encoding="utf-8")

    with pytest.raises(GeoParquetError, match=r"(?i)inside the table's current one"):
        relocate_iceberg_table(str(table_dir), f"{old_root}/published")

    assert metadata_path.read_text(encoding="utf-8") == original


# ---------------------------------------------------------------------------
# What the data files look like: the write options DuckDB's Iceberg COPY only
# accepts as Iceberg table properties.
# ---------------------------------------------------------------------------


def _data_file_facts(output_dir) -> tuple[list[Path], int, set[str]]:
    """``(data files, total row groups, codecs seen)`` for a written table."""
    data_files = sorted((Path(output_dir) / "data").glob("*.parquet"))
    row_groups = 0
    codecs: set[str] = set()
    for path in data_files:
        metadata = pq.read_metadata(str(path))
        row_groups += metadata.num_row_groups
        for group in range(metadata.num_row_groups):
            row_group = metadata.row_group(group)
            codecs.update(
                row_group.column(column).compression for column in range(row_group.num_columns)
            )
    return data_files, row_groups, codecs


def _table_properties(output_dir) -> dict:
    """The ``properties`` block the write recorded in metadata.json."""
    metadata_files = list((Path(output_dir) / "metadata").glob("*.metadata.json"))
    assert len(metadata_files) == 1
    return json.loads(metadata_files[0].read_text(encoding="utf-8")).get("properties", {})


@requires_iceberg_v3
def test_default_compression_is_gpios_zstd_not_duckdbs_snappy(tmp_path):
    """An unset ``compression`` writes gpio's default codec, not the writer's.

    DuckDB's Iceberg COPY defaults to SNAPPY, so a table came out 1.5-2x the
    size of the zstd GeoParquet it was converted from (measured on real data:
    22.7 MB of parcels -> 33.9 MB). ``resolve_codec`` is the codec owner, so
    this write resolves through it like every other gpio write and lands on
    ZSTD at this command's own level -- and records both in the table's own
    properties, where an Iceberg writer appending later will read them.
    """
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir))

    _, _, codecs = _data_file_facts(output_dir)
    assert codecs == {"ZSTD"}
    properties = _table_properties(output_dir)
    assert properties["write.parquet.compression-codec"] == "zstd"
    # The level is the compression owner's own for this context, not the
    # global 15: this command's wall clock is entirely its write, and 15 cost
    # 3.2x the time for 1.2% fewer bytes on a 552 MB table (measured).
    assert properties["write.parquet.compression-level"] == str(ICEBERG_ZSTD_LEVEL)


@requires_iceberg_v3
@pytest.mark.parametrize(
    ("compression", "expected"),
    [("snappy", "SNAPPY"), ("gzip", "GZIP"), ("lz4", "LZ4"), ("none", "UNCOMPRESSED")],
)
def test_compression_is_honoured(tmp_path, compression, expected):
    """Every spelling gpio accepts reaches the data file as that codec.

    ``none`` is gpio's alias for UNCOMPRESSED, so this also pins that the
    alias is canonicalised before it becomes an Iceberg property value --
    DuckDB rejects a codec name it does not know, so a stale alias would be a
    hard failure rather than a silent one. GZIP covers the levelled codec
    whose level DuckDB's Iceberg writer refuses: gpio resolves one (6) and
    must not pass it on, or this write is a BinderException.
    """
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir), compression=compression)

    _, _, codecs = _data_file_facts(output_dir)
    assert codecs == {expected}


@requires_iceberg_v3
def test_row_group_size_splits_row_groups(tmp_path):
    """``row_group_size_mb`` cuts the one all-encompassing row group into many.

    Without it the default write is a single row group holding every row --
    measured on real data as one 39 MB group -- so a reader's row-group
    statistics select everything or nothing.
    """
    output_dir = tmp_path / "unsplit"
    write_iceberg_table(str(UNSORTED_PARQUET), str(output_dir))
    _, default_groups, _ = _data_file_facts(output_dir)
    assert default_groups == 1

    split_dir = tmp_path / "split"
    write_iceberg_table(str(UNSORTED_PARQUET), str(split_dir), row_group_size_mb=0.01)

    files, groups, _ = _data_file_facts(split_dir)
    assert len(files) == 1  # row groups split; the file does not
    assert groups > 1
    assert _table_properties(split_dir)["write.parquet.row-group-size-bytes"] == "10000"


@requires_iceberg_v3
def test_target_file_size_splits_files_and_keeps_the_input_order(tmp_path):
    """``target_file_size_mb`` makes several data files, each with its own tight bounds.

    This is what makes a spatially sorted input pay off: one data file means
    one manifest bounds entry covering the whole table, which no reader can
    prune. The input here is already ordered along x, so if the COPY keeps
    that order (it is parallel by default), every file's x-range is disjoint
    from every other's -- the file-level pruning the docs' "sort first" tip
    promises. An interleaved write would give each file the full extent.
    """
    pytest.importorskip("fastavro")
    input_path = tmp_path / "ordered.parquet"
    _write_points_ordered_along_x(input_path, count=4000)

    output_dir = tmp_path / "table"
    write_iceberg_table(str(input_path), str(output_dir), target_file_size_mb=0.02)

    files, _, _ = _data_file_facts(output_dir)
    assert len(files) > 1
    assert _table_properties(output_dir)["write.target-file-size-bytes"] == "20000"

    field_id = _geometry_field_ids(output_dir)["geometry"]
    ranges = sorted(_per_file_x_ranges(output_dir, field_id))
    for (_, earlier_max), (later_min, _) in zip(ranges, ranges[1:], strict=False):
        assert earlier_max <= later_min, f"file x-ranges overlap: {ranges}"


def _write_points_ordered_along_x(path, *, count: int) -> None:
    """A GeoParquet file of points whose x ascends with the row number."""
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(f"""
            COPY (
              SELECT i AS id, repeat(md5(i::VARCHAR), 8) AS padding, ST_Point(i, 0) AS geometry
              FROM range({count}) t(i)
              ORDER BY i
            ) TO '{Path(path).as_posix()}' (FORMAT PARQUET)
        """)
    finally:
        con.close()


def _per_file_x_ranges(output_dir, field_id: int) -> list[tuple[float, float]]:
    """``(xmin, xmax)`` from each data file's own manifest entry."""
    fastavro = pytest.importorskip("fastavro")
    metadata_dir = Path(output_dir) / "metadata"
    manifests = [path for path in metadata_dir.glob("*.avro") if not path.name.startswith("snap-")]
    ranges = []
    for manifest in manifests:
        with open(manifest, "rb") as fh:
            records = list(fastavro.reader(fh))
        for record in records:
            data_file = record["data_file"]
            lower = next(e["value"] for e in data_file["lower_bounds"] if e["key"] == field_id)
            upper = next(e["value"] for e in data_file["upper_bounds"] if e["key"] == field_id)
            ranges.append(
                (struct.unpack("<2d", lower[:16])[0], struct.unpack("<2d", upper[:16])[0])
            )
    return ranges


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"compression": "nosuchcodec"}, r"(?i)codec"),
        ({"compression": "zstd", "compression_level": 99}, r"(?i)level"),
        ({"row_group_size_mb": 0}, r"row_group_size_mb.*must be positive"),
        ({"target_file_size_mb": -1}, r"target_file_size_mb.*must be positive"),
    ],
    ids=["bad-codec", "bad-level", "zero-row-group", "negative-file-size"],
)
def test_refuses_bad_write_options_before_touching_the_output(tmp_path, kwargs, match):
    """A bad codec, level or size is refused up front, with the output untouched.

    These resolve with the other refusals rather than beside the COPY, so an
    ``overwrite=True`` run cannot move the previous table aside and only then
    discover the typo. The directory here is shaped like a real prior table,
    so what is asserted is that it survives. Version-independent: none of
    this reaches DuckDB.
    """
    output_dir = tmp_path / "table"
    (output_dir / "metadata").mkdir(parents=True)
    (output_dir / "metadata" / "v1.metadata.json").write_text("{}", encoding="utf-8")

    with pytest.raises(InvalidParameterError, match=match):
        write_iceberg_table(str(PLACES_PARQUET), str(output_dir), overwrite=True, **kwargs)

    assert (output_dir / "metadata" / "v1.metadata.json").exists()
    assert not (output_dir / "data").exists()


@requires_iceberg_v3
def test_an_input_with_no_rows_warns_that_the_table_is_empty(tmp_path, caplog):
    """A zero-row input writes no data file and no snapshot at all.

    The write "succeeds" and the table reads back with zero rows, so nothing
    else would tell the user they published an empty table. (It does *not*
    lose its geometry typing, as this once claimed: duckdb 2.0.1 still
    declares ``geometry(...)`` in the schema. The emptiness is the finding.)
    """
    input_path = tmp_path / "empty.parquet"
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(
            f"COPY (SELECT 1 AS id, ST_Point(1, 1) AS geometry WHERE false) "
            f"TO '{input_path.as_posix()}' (FORMAT PARQUET)"
        )
    finally:
        con.close()

    output_dir = tmp_path / "table"
    with caplog.at_level("WARNING"):
        write_iceberg_table(str(input_path), str(output_dir))

    assert not list((output_dir / "data").glob("*.parquet"))
    assert "the input had no rows" in caplog.text
    assert "? rows" not in caplog.text


_UINT64_MAX = 2**64 - 1


@requires_iceberg_v3
def test_a_uint64_column_is_written_as_an_exact_decimal(tmp_path, caplog):
    """Iceberg has no unsigned type, so a uint64 becomes ``decimal(20, 0)``, value for value.

    DuckDB's Iceberg writer refuses UBIGINT ("Column type UBIGINT is not a
    valid Iceberg Type"), top-level or nested. DECIMAL(20,0) holds every value
    from 0 to 2^64-1, and it is the type Spark reads a Parquet UINT_64 as. A
    struct field named ``UBIGINT`` must stay a name, and a quoted field name
    with an escaped quote must reach DuckDB's CAST unchanged.
    """
    input_path = tmp_path / "uint64.parquet"
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(f"""
            COPY (
              SELECT * FROM (VALUES
                (0::UBIGINT, {{'UBIGINT': 0::UBIGINT, 'a"b': 0::UBIGINT}}, [0::UBIGINT],
                 MAP {{0::UBIGINT: 0::UBIGINT}}, ST_Point(1, 1)),
                ({_UINT64_MAX}::UBIGINT,
                 {{'UBIGINT': {_UINT64_MAX}::UBIGINT, 'a"b': {_UINT64_MAX}::UBIGINT}},
                 [{_UINT64_MAX}::UBIGINT], MAP {{{_UINT64_MAX}::UBIGINT: {_UINT64_MAX}::UBIGINT}},
                 ST_Point(3, 3))
              ) t(h3, nested, ids, by_id, geometry)
            ) TO '{input_path.as_posix()}' (FORMAT PARQUET)
        """)
    finally:
        con.close()

    output_dir = tmp_path / "table"
    with caplog.at_level("INFO"):
        write_iceberg_table(str(input_path), str(output_dir))

    types = {field["name"]: field["type"] for field in _current_schema_fields(output_dir)}
    assert types["h3"] == "decimal(20, 0)"
    assert {f["name"]: f["type"] for f in types["nested"]["fields"]} == {
        "UBIGINT": "decimal(20, 0)",
        'a"b': "decimal(20, 0)",
    }
    assert types["ids"]["element"] == "decimal(20, 0)"
    assert (types["by_id"]["key"], types["by_id"]["value"]) == ("decimal(20, 0)",) * 2

    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute("INSTALL iceberg; LOAD iceberg;")
        rows = con.execute(
            'SELECT h3::VARCHAR, nested.UBIGINT::VARCHAR, nested."a""b"::VARCHAR, '
            "ids[1]::VARCHAR, map_values(by_id)[1]::VARCHAR "
            f"FROM iceberg_scan({sql_literal(str(output_dir))}) ORDER BY h3"
        ).fetchall()
    finally:
        con.close()
    assert rows == [("0",) * 5, (str(_UINT64_MAX),) * 5]
    assert "columns h3, nested, ids, by_id hold uint64" in caplog.text


@requires_iceberg_v3
def test_a_uint64_column_can_be_written_as_an_exact_string(tmp_path, caplog):
    """``uint64_as="string"`` writes each uint64 as its decimal digits, nested ones included.

    A reader that maps a decimal to a float (icebird returns a JS number) rounds
    an id above 2^53. Every reader reads a string exactly.
    """
    input_path = tmp_path / "uint64.parquet"
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(f"""
            COPY (
              SELECT {_UINT64_MAX}::UBIGINT AS a5, {{'id': {_UINT64_MAX}::UBIGINT}} AS nested,
                     ST_Point(1, 1) AS geometry
            ) TO '{input_path.as_posix()}' (FORMAT PARQUET)
        """)
    finally:
        con.close()

    output_dir = tmp_path / "table"
    with caplog.at_level("INFO"):
        write_iceberg_table(str(input_path), str(output_dir), uint64_as="string")

    types = {field["name"]: field["type"] for field in _current_schema_fields(output_dir)}
    assert types["a5"] == "string"
    assert types["nested"]["fields"][0]["type"] == "string"
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute("INSTALL iceberg; LOAD iceberg;")
        row = fetch_one(
            con.execute(f"SELECT a5, nested.id FROM iceberg_scan({sql_literal(str(output_dir))})")
        )
    finally:
        con.close()
    assert row == (str(_UINT64_MAX), str(_UINT64_MAX))
    assert "Wrote uint64 values as string: columns a5, nested hold uint64" in caplog.text


def test_an_unknown_uint64_target_is_refused_before_anything_is_written(tmp_path):
    """Only ``decimal`` and ``string`` are accepted, checked before the version gate."""
    output_dir = tmp_path / "table"
    with pytest.raises(InvalidParameterError, match=r"uint64_as.*'decimal' or 'string'"):
        write_iceberg_table(str(PLACES_PARQUET), str(output_dir), uint64_as="long")
    assert not output_dir.exists()


def _write_interval_input(input_path) -> None:
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(
            "COPY (SELECT 1 AS id, INTERVAL 3 DAY AS wait_time, ST_Point(1, 1) AS geometry) "
            f"TO '{input_path.as_posix()}' (FORMAT PARQUET)"
        )
    finally:
        con.close()


def test_a_type_iceberg_cannot_hold_is_refused_by_column_name(tmp_path):
    """A column type with no Iceberg equivalent is refused with the column named.

    DuckDB's own error names the type only ("Column type INTERVAL is not a
    valid Iceberg Type."), so in a wide table the user cannot tell which
    column to drop. DuckDB 1.5 raises the same error before it writes, so
    this runs on every leg behind the version gate.
    """
    input_path = tmp_path / "interval.parquet"
    _write_interval_input(input_path)

    output_dir = tmp_path / "table"
    with pretend_duckdb_version("2.0.0"), pytest.raises(GeoParquetError) as caught:
        write_iceberg_table(str(input_path), str(output_dir))

    message = str(caught.value)
    assert "column wait_time holds INTERVAL" in message
    assert "--exclude-cols wait_time" in message  # the way out, named
    assert not output_dir.exists()


@requires_iceberg_v3
def test_a_refused_type_keeps_the_previous_table(tmp_path):
    """Under ``overwrite``, the refusal keeps the previous table byte for byte."""
    input_path = tmp_path / "interval.parquet"
    _write_interval_input(input_path)
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir))
    before = {
        p.relative_to(output_dir): p.read_bytes() for p in output_dir.rglob("*") if p.is_file()
    }
    with pytest.raises(GeoParquetError, match="wait_time"):
        write_iceberg_table(str(input_path), str(output_dir), overwrite=True)
    after = {
        p.relative_to(output_dir): p.read_bytes() for p in output_dir.rglob("*") if p.is_file()
    }
    assert after == before


# ---------------------------------------------------------------------------
# The parts that are pure file and string work: covered without a real
# Iceberg write, so they hold on the duckdb 1.5.x CI leg too -- where every
# test above that writes a table is runtime-skipped.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        (
            {},
            {
                "write.parquet.compression-codec": "zstd",
                "write.parquet.compression-level": str(ICEBERG_ZSTD_LEVEL),
            },
        ),
        (
            {"compression": "none"},
            {"write.parquet.compression-codec": "uncompressed"},
        ),
        (
            {"compression": "gzip"},
            {"write.parquet.compression-codec": "gzip"},
        ),
        (
            {"compression": "snappy", "row_group_size_mb": 8, "target_file_size_mb": 128},
            {
                "write.parquet.compression-codec": "snappy",
                "write.parquet.row-group-size-bytes": "8000000",
                "write.target-file-size-bytes": "128000000",
            },
        ),
    ],
    ids=["default", "uncompressed", "gzip-level-dropped", "sizes"],
)
def test_write_properties_map_options_to_iceberg_properties(kwargs, expected):
    """The option-to-property mapping, asserted directly.

    This is the layer where a mistake is invisible: DuckDB applies a property
    it knows and silently records one it does not, so a misspelled key writes
    a table that merely ignores the request. GZIP is here because
    ``resolve_codec`` resolves a level (6) for it that DuckDB's Iceberg
    writer refuses outright -- the level must be dropped for every codec but
    ZSTD.
    """
    defaults = {
        "compression": None,
        "compression_level": None,
        "row_group_size_mb": None,
        "target_file_size_mb": None,
    }
    assert iceberg_module._write_properties(**{**defaults, **kwargs}) == expected


def _write_metadata_json(table_dir, metadata: dict) -> Path:
    """A ``metadata/v1.metadata.json`` holding *metadata*, and its path."""
    metadata_dir = Path(table_dir) / "metadata"
    metadata_dir.mkdir(parents=True, exist_ok=True)
    path = metadata_dir / "v1.metadata.json"
    path.write_text(json.dumps(metadata), encoding="utf-8")
    return path


def test_report_reads_the_facts_from_the_tables_own_metadata(tmp_path, caplog):
    """The success line's numbers come from metadata.json, not from a recount."""
    table_dir = tmp_path / "table"
    _write_metadata_json(
        table_dir,
        {
            "current-schema-id": 1,
            "schemas": [
                {"schema-id": 0, "fields": [{"name": "geometry", "type": "binary"}]},
                {"schema-id": 1, "fields": [{"name": "geometry", "type": "geometry(EPSG:5070)"}]},
            ],
            "snapshots": [
                {"summary": {"total-records": "9", "total-data-files": "1"}},
                {
                    "summary": {
                        "total-records": "1445",
                        "total-data-files": "4",
                        "total-files-size": "97350",
                    }
                },
            ],
        },
    )

    with caplog.at_level("INFO"):
        iceberg_module._report_written_table(str(table_dir), "https://example.test/x")

    assert "1445 rows" in caplog.text
    assert "4 data files" in caplog.text
    assert "97.35 KB" in caplog.text
    # The CURRENT schema, not the first one, and not the superseded snapshot.
    assert "geometry(EPSG:5070)" in caplog.text
    assert "9 rows" not in caplog.text
    assert "paths rewritten to https://example.test/x" in caplog.text


def test_report_names_no_geometry_type_when_the_schema_declares_none(tmp_path, caplog):
    """A field typed plain ``binary`` contributes no geometry fact to the line.

    The facts are whatever the schema actually declares, so a table with a
    snapshot but no ``geometry(...)`` field reports its counts and simply
    says nothing about a CRS -- rather than inventing one or failing.
    """
    table_dir = tmp_path / "table"
    _write_metadata_json(
        table_dir,
        {
            "schemas": [{"schema-id": 0, "fields": [{"name": "geometry", "type": "binary"}]}],
            "snapshots": [{"summary": {"total-records": "12", "total-data-files": "1"}}],
        },
    )

    with caplog.at_level("INFO"):
        iceberg_module._report_written_table(str(table_dir), None)

    assert "12 rows" in caplog.text
    assert "1 data file" in caplog.text
    assert "geometry(" not in caplog.text


def test_report_degrades_instead_of_failing_a_finished_write(tmp_path, caplog):
    """Unreadable metadata must not turn a successful write into an exception."""
    table_dir = tmp_path / "table"
    (table_dir / "metadata").mkdir(parents=True)

    with caplog.at_level("INFO"):
        iceberg_module._report_written_table(str(table_dir), None)

    assert str(table_dir) in caplog.text


def test_an_unloadable_iceberg_extension_is_a_clear_error(monkeypatch):
    """A failed INSTALL/LOAD names the extension rather than leaking DuckDB's text alone."""

    def refuse(con, name):
        raise RuntimeError(f"no network for {name}")

    monkeypatch.setattr(iceberg_module, "_install_and_load_extension", refuse)

    with pytest.raises(GeoParquetError, match=r"(?i)'iceberg' extension"):
        iceberg_module._load_iceberg_extension(object())


def test_an_empty_existing_output_dir_passes_the_replaceable_guard(tmp_path):
    """An empty directory is replaceable, so the refusal that fires is a later one.

    ``mkdir table_dir && gpio convert iceberg ... table_dir --overwrite`` is
    ordinary, and the non-Iceberg-table guard keys on *non-empty* contents.
    Proving that version-independently means letting a cheaper refusal fire
    after it: the input here has no geometry column.
    """
    input_path = tmp_path / "no_geometry.parquet"
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), str(input_path))
    output_dir = tmp_path / "table"
    output_dir.mkdir()

    with pretend_duckdb_version("2.0.0"):
        with pytest.raises(GeometryColumnNotFoundError):
            write_iceberg_table(str(input_path), str(output_dir), overwrite=True)

    assert output_dir.exists()


#: The two Avro record shapes relocation cares about, reduced to the fields it
#: reads: a manifest entry carries ``data_file.file_path``, a manifest-list
#: entry carries ``manifest_path`` + ``manifest_length`` (which is also how
#: ``_is_manifest_list`` tells them apart). The real DuckDB-written schemas
#: have a hundred more fields; the tests above relocate those for real on a
#: DuckDB 2.0 leg, and these keep the same code honest everywhere else.
_MANIFEST_SCHEMA = {
    "type": "record",
    "name": "manifest_entry",
    "fields": [
        {"name": "status", "type": "int"},
        {
            "name": "data_file",
            "type": {
                "type": "record",
                "name": "data_file",
                "fields": [
                    {"name": "file_path", "type": "string"},
                    {"name": "file_size_in_bytes", "type": "long"},
                ],
            },
        },
    ],
}

_MANIFEST_LIST_SCHEMA = {
    "type": "record",
    "name": "manifest_file",
    "fields": [
        {"name": "manifest_path", "type": "string"},
        {"name": "manifest_length", "type": "long"},
    ],
}


def _build_table_without_duckdb(table_dir, old_root: str) -> dict[str, Path]:
    """A minimal Iceberg table directory, written with fastavro alone."""
    fastavro = pytest.importorskip("fastavro")
    metadata_dir = Path(table_dir) / "metadata"
    metadata_dir.mkdir(parents=True)

    manifest_path = metadata_dir / "abc-m0.avro"
    with open(manifest_path, "wb") as fh:
        fastavro.writer(
            fh,
            _MANIFEST_SCHEMA,
            [
                {
                    "status": 1,
                    "data_file": {
                        "file_path": f"{old_root}/data/part-0.parquet",
                        "file_size_in_bytes": 12345,
                    },
                }
            ],
            codec="deflate",
            metadata={"format-version": "2", "schema": '{"fields": []}'},
        )

    list_path = metadata_dir / "snap-1-abc.avro"
    with open(list_path, "wb") as fh:
        fastavro.writer(
            fh,
            _MANIFEST_LIST_SCHEMA,
            [
                {"manifest_path": f"{old_root}/metadata/abc-m0.avro", "manifest_length": 1},
                # A manifest that is not in this directory: nothing to measure.
                {"manifest_path": "file:///elsewhere/other-m0.avro", "manifest_length": 777},
            ],
            codec="deflate",
            metadata={"format-version": "2"},
        )

    metadata_path = _write_metadata_json(
        table_dir,
        {
            "location": old_root,
            "snapshots": [{"manifest-list": f"{old_root}/metadata/snap-1-abc.avro"}],
            "metadata-log": [{"metadata-file": f"{old_root}/metadata/v0.metadata.json"}],
        },
    )
    return {"manifest": manifest_path, "list": list_path, "metadata": metadata_path}


def test_relocation_rewrites_a_hand_built_table_end_to_end(tmp_path):
    """Every path carrier rewritten, every length repatched, every Avro identity kept.

    The same assertions the DuckDB-written tests make, against a table built
    with fastavro alone -- so the Avro re-emission, the manifest-vs-list
    discrimination and the ``manifest_length`` repatch are covered on a
    DuckDB 1.5.x leg too, where a real Iceberg v3 write cannot happen.
    """
    fastavro = pytest.importorskip("fastavro")
    old_root = "file:///old/table"
    new_root = "https://data.source.coop/account/repository/a/much/longer/path/table"
    table_dir = tmp_path / "table"
    paths = _build_table_without_duckdb(table_dir, old_root)

    relocate_iceberg_table(str(table_dir), f"{new_root}/")  # trailing slash is stripped

    metadata = json.loads(paths["metadata"].read_text(encoding="utf-8"))
    assert metadata["location"] == new_root
    assert metadata["snapshots"][0]["manifest-list"] == f"{new_root}/metadata/snap-1-abc.avro"
    assert metadata["metadata-log"][0]["metadata-file"] == f"{new_root}/metadata/v0.metadata.json"

    with open(paths["manifest"], "rb") as fh:
        reader = fastavro.reader(fh)
        assert reader.codec == "deflate"
        assert reader.metadata["format-version"] == "2"
        assert reader.metadata["schema"] == '{"fields": []}'
        assert reader.writer_schema["name"] == "manifest_entry"
        entries = list(reader)
    assert entries[0]["data_file"]["file_path"] == f"{new_root}/data/part-0.parquet"
    # The data file itself was not touched, so its size must not be "fixed".
    assert entries[0]["data_file"]["file_size_in_bytes"] == 12345

    with open(paths["list"], "rb") as fh:
        list_entries = list(fastavro.reader(fh))
    assert list_entries[0]["manifest_path"] == f"{new_root}/metadata/abc-m0.avro"
    assert list_entries[0]["manifest_length"] == paths["manifest"].stat().st_size
    assert list_entries[0]["manifest_length"] != 1  # the stale declared length is gone
    # A manifest outside this directory keeps its declared length untouched.
    assert list_entries[1]["manifest_path"] == "file:///elsewhere/other-m0.avro"
    assert list_entries[1]["manifest_length"] == 777


def test_relocation_refuses_a_table_without_a_single_metadata_json(tmp_path):
    """Zero or several ``*.metadata.json`` is a refusal, not a guess."""
    pytest.importorskip("fastavro")
    table_dir = tmp_path / "table"
    (table_dir / "metadata").mkdir(parents=True)

    with pytest.raises(GeoParquetError, match=r"(?i)exactly one metadata.json"):
        relocate_iceberg_table(str(table_dir), "https://example.test/x")

    _write_metadata_json(table_dir, {"location": "file:///old"})
    (table_dir / "metadata" / "v2.metadata.json").write_text("{}", encoding="utf-8")

    with pytest.raises(GeoParquetError, match=r"(?i)exactly one metadata.json"):
        relocate_iceberg_table(str(table_dir), "https://example.test/x")


def test_relocation_refuses_a_metadata_json_with_no_location(tmp_path):
    """Without a ``location`` there is no old root to rewrite from."""
    pytest.importorskip("fastavro")
    table_dir = tmp_path / "table"
    _write_metadata_json(table_dir, {"format-version": 3})

    with pytest.raises(GeoParquetError, match=r"(?i)no 'location' field"):
        relocate_iceberg_table(str(table_dir), "https://example.test/x")


@requires_iceberg_v3
@pytest.mark.parametrize(
    ("fixture", "refuses"),
    [
        ("crs-srid.parquet", True),
        ("crs-projjson.parquet", True),
        ("fields_pgo_5070_snappy.parquet", False),
        ("places_test.parquet", False),
    ],
    ids=["srid-form", "projjson-reference-form", "inline-projjson", "crs84"],
)
def test_refuses_when_duckdb_could_not_carry_the_input_crs(tmp_path, fixture, refuses):
    """A table declaring OGC:CRS84 over projected data is refused, not warned about.

    DuckDB resolves an inline PROJJSON geometry CRS to its authority code,
    but a Parquet geometry CRS written as ``srid:<n>`` or ``projjson:<key>``
    falls back to Iceberg's ``OGC:CRS84`` default with no error -- so the
    coordinates stay in EPSG:5070 metres while the table claims lon/lat
    WGS84. gpio reads all three forms as EPSG:5070 (``crs_of``), so it can
    see the disagreement; a table that wrong is not something to hand back
    with a warning on stderr, so the write is refused and the half-written
    table removed. The error has to name the workaround, because the input
    is not wrong -- only unreadable to DuckDB's Iceberg writer.

    The last two cases are the control: the same CRS written inline is
    carried through, and an ordinary CRS84 file is written untouched.
    """
    output_dir = tmp_path / "table"

    if not refuses:
        write_iceberg_table(str(TEST_DATA_DIR / fixture), str(output_dir))
        assert (output_dir / "metadata").is_dir()
        return

    with pytest.raises(GeoParquetError) as caught:
        write_iceberg_table(str(TEST_DATA_DIR / fixture), str(output_dir))

    message = str(caught.value)
    assert "geometry(OGC:CRS84)" in message
    assert "EPSG:5070" in message
    assert "gpio convert geoparquet" in message  # the workaround, named
    # The COPY had already succeeded when this was found: the table it wrote
    # declares a CRS the data is not in, so it must not be left on disk.
    assert not output_dir.exists()


@requires_iceberg_v3
def test_crs_refusal_leaves_an_overwritten_table_exactly_as_it_was(tmp_path):
    """The refusal costs an ``--overwrite`` caller nothing.

    The check runs inside ``replacing_output_dir``, so the previous table is
    still staged aside when it fires: raising puts it back. A caller who
    re-ran a publish with a bad-CRS input keeps the table they had.
    """
    output_dir = tmp_path / "table"
    write_iceberg_table(str(PLACES_PARQUET), str(output_dir))
    before = sorted(p.relative_to(output_dir).as_posix() for p in output_dir.rglob("*"))
    metadata_before = (sorted((output_dir / "metadata").glob("*.metadata.json"))[0]).read_text(
        encoding="utf-8"
    )

    with pytest.raises(GeoParquetError, match=r"geometry\(OGC:CRS84\)"):
        write_iceberg_table(
            str(TEST_DATA_DIR / "crs-srid.parquet"), str(output_dir), overwrite=True
        )

    after = sorted(p.relative_to(output_dir).as_posix() for p in output_dir.rglob("*"))
    assert after == before
    assert (
        (sorted((output_dir / "metadata").glob("*.metadata.json"))[0]).read_text(encoding="utf-8")
        == metadata_before
    )


def test_require_iceberg_write_support_checks_the_version_then_the_extension(monkeypatch):
    """The combined gate runs both halves, in that order.

    ``test_refuses_duckdb_1_5`` pins the version half by never reaching the
    second. The extension load is stubbed here rather than really installed,
    so this needs neither DuckDB 2.0 nor the network.
    """
    loaded = []
    monkeypatch.setattr(
        iceberg_module, "_install_and_load_extension", lambda con, name: loaded.append(name)
    )

    with pretend_duckdb_version("2.0.0"):
        require_iceberg_write_support(object())

    assert loaded == ["iceberg"]


def test_report_handles_metadata_with_no_schemas_at_all(tmp_path, caplog):
    """A metadata.json with no ``schemas`` key still reports its counts."""
    table_dir = tmp_path / "table"
    _write_metadata_json(
        table_dir,
        {
            "format-version": 3,
            "snapshots": [{"summary": {"total-records": "5", "total-data-files": "2"}}],
        },
    )

    with caplog.at_level("INFO"):
        iceberg_module._report_written_table(str(table_dir), None)

    assert "5 rows" in caplog.text
    assert "2 data files" in caplog.text
    assert iceberg_module._declared_geometry_types({"format-version": 3}) == []


def test_relocating_a_hand_built_table_twice_is_a_no_op(tmp_path):
    """The rerun short-circuit, without needing a real written table.

    ``metadata.json``'s ``location`` is what the check reads, so once it
    equals the (trailing-slash normalized) new root every later call returns
    untouched -- which is also what makes a partial failure retry-safe.
    """
    pytest.importorskip("fastavro")
    table_dir = tmp_path / "table"
    paths = _build_table_without_duckdb(table_dir, "file:///old/table")
    new_root = "https://example.test/pub/table"

    relocate_iceberg_table(str(table_dir), new_root)
    after_first = paths["metadata"].read_bytes()
    manifest_after_first = paths["manifest"].read_bytes()

    relocate_iceberg_table(str(table_dir), new_root)
    relocate_iceberg_table(str(table_dir), f"{new_root}/")

    assert paths["metadata"].read_bytes() == after_first
    assert paths["manifest"].read_bytes() == manifest_after_first


@pytest.mark.parametrize(
    "record",
    ["not a record", {"manifest_length": 1}, {"manifest_path": 7, "manifest_length": 1}],
    ids=["not-a-dict", "no-manifest-path", "manifest-path-is-not-a-string"],
)
def test_manifest_length_patch_leaves_a_record_it_cannot_key_on(record):
    """A record the patch cannot read is returned unchanged, not guessed at.

    A wrong length is worse than a stale one: a reader ranged-reading a
    manifest by it would truncate the read.
    """
    assert iceberg_module._with_manifest_length(record, {"abc-m0.avro": 42}) == record


# --- Review-wave fixes (findings reproduced against duckdb 2.0.1) ---


def test_refuses_a_partitioned_or_directory_input(tmp_path):
    """A directory input is refused by name, not left to DuckDB's CatalogException.

    ``COPY (SELECT * FROM '<dir>')`` is a Catalog Error DuckDB raises with a
    "Did you mean pg_am?" suggestion, which reached the user as a 40-frame
    traceback: ``cli_error_for`` does not claim ``CatalogException``, so the
    error boundary re-raised it. Every sibling single-file command refuses a
    partition up front through ``require_single_file``; this one now does too,
    before the version gate so the message is the same on DuckDB 1.5.x.
    """
    partition_dir = tmp_path / "country_partition"
    (partition_dir / "country=US").mkdir(parents=True)
    (partition_dir / "country=US" / "part-0.parquet").write_bytes(b"PAR1")

    with pytest.raises(GeoParquetError, match=r"(?i)partitioned input"):
        write_iceberg_table(str(partition_dir), str(tmp_path / "table"))


@pytest.mark.parametrize(
    "location",
    ["table_dir", "", "   ", "./published", "metadata/x"],
    ids=["bare-relative", "empty", "blank", "dot-relative", "nested-relative"],
)
def test_refuses_a_location_that_is_not_an_absolute_url_or_path(tmp_path, location):
    """A relative ``--location`` wrote a table no reader can open, and said "Created".

    The rewritten ``metadata.json`` carried ``"location": "table_dir"`` and a
    relative ``manifest-list``, so ``iceberg_scan`` failed with "Cannot open
    file" while the command had already exited 0 -- echoing the bad value back
    as confirmation. ``--location`` exists to produce paths a *remote* reader
    resolves, so only an absolute URL or an absolute path can be one.
    """
    with pytest.raises(GeoParquetError, match=r"(?i)absolute URL or"):
        relocate_iceberg_table(str(tmp_path / "table"), location)


@requires_iceberg_v3
def test_a_bad_location_is_refused_before_anything_is_written(tmp_path):
    """And it is refused up front, so a bad ``--location`` costs no write at all."""
    output_dir = tmp_path / "table"

    with pytest.raises(GeoParquetError, match=r"(?i)absolute URL or"):
        write_iceberg_table(str(PLACES_PARQUET), str(output_dir), location="table_dir")

    assert not output_dir.exists()


@pytest.mark.parametrize(
    "location",
    [
        "https://host/a/table",
        "s3://bucket/table",
        "file:///tmp/t",
        "/abs/path/table",
        "C:/data/table",
    ],
    ids=["https", "s3", "file-uri", "posix-absolute-path", "windows-absolute-path"],
)
def test_an_absolute_location_passes_the_shape_check(tmp_path, location):
    """The control: the forms a reader can resolve are not refused for their shape.

    They fail later, on the missing metadata.json, which is what proves the
    shape check let them through.
    """
    with pytest.raises(GeoParquetError, match=r"(?i)expected exactly one metadata"):
        relocate_iceberg_table(str(tmp_path / "table"), location)


def test_the_crs_check_reads_the_primary_columns_own_declared_type(tmp_path):
    """The guard asks about the primary geometry column, not "every column".

    It used to return as soon as *any* ``geometry(...)`` field differed from
    ``geometry(OGC:CRS84)``, while the CRS it compares against is the
    primary's. On a multi-geometry input whose primary CRS is in an indirect
    form (so DuckDB writes it as OGC:CRS84) and whose secondary column
    resolves to some other authority code, that disagreement made the whole
    refusal return quietly -- publishing exactly the table it exists to stop.
    """
    table_dir = tmp_path / "table"
    _write_metadata_json(
        table_dir,
        {
            "current-schema-id": 0,
            "schemas": [
                {
                    "schema-id": 0,
                    "fields": [
                        {"name": "geometry", "type": "geometry(OGC:CRS84)"},
                        {"name": "centroid", "type": "geometry(EPSG:4326)"},
                    ],
                }
            ],
        },
    )

    with pytest.raises(GeoParquetError, match=r"EPSG:5070"):
        iceberg_module._require_the_crs_was_carried(
            str(TEST_DATA_DIR / "crs-srid.parquet"), "geometry", str(table_dir)
        )


def test_the_crs_check_passes_when_the_primary_carried_its_crs(tmp_path):
    """And the mirror case: the primary carried EPSG:5070, so there is nothing wrong.

    A secondary column left on the OGC:CRS84 default is not this check's
    business -- the primary is the one whose CRS was compared.
    """
    table_dir = tmp_path / "table"
    _write_metadata_json(
        table_dir,
        {
            "current-schema-id": 0,
            "schemas": [
                {
                    "schema-id": 0,
                    "fields": [
                        {"name": "geometry", "type": "geometry(EPSG:5070)"},
                        {"name": "centroid", "type": "geometry(OGC:CRS84)"},
                    ],
                }
            ],
        },
    )

    iceberg_module._require_the_crs_was_carried(
        str(TEST_DATA_DIR / "crs-srid.parquet"), "geometry", str(table_dir)
    )
    assert table_dir.exists()  # nothing removed


def test_report_says_plainly_that_a_table_has_no_rows(tmp_path, caplog):
    """A zero-row write reported "? rows, ? data files"; it now says what happened.

    DuckDB writes no snapshot at all for an empty input -- ``"snapshots": []``
    and no ``current-snapshot-id`` -- so the summary the facts come from is
    missing, not zero. The old warning here claimed DuckDB types geometry as
    plain ``binary`` in that case; verified against duckdb 2.0.1, it does not
    (the schema still declares ``geometry(...)``), so that guard could never
    fire. The empty table is what is worth saying.
    """
    table_dir = tmp_path / "table"
    _write_metadata_json(
        table_dir,
        {
            "current-schema-id": 0,
            "schemas": [
                {"schema-id": 0, "fields": [{"name": "geometry", "type": "geometry(OGC:CRS84)"}]}
            ],
            "snapshots": [],
        },
    )

    with caplog.at_level("INFO"):
        iceberg_module._report_written_table(str(table_dir), None)

    assert "?" not in caplog.text
    assert "no rows" in caplog.text


@pytest.mark.parametrize(
    "location",
    ["/srv/data/table", "C:/data/table", "C:\\data\\table"],
    ids=["posix-rooted", "windows-drive-slash", "windows-drive-backslash"],
)
def test_an_absolute_location_is_absolute_on_every_platform(location):
    """Both flavours' rules, not the running platform's.

    ``--location`` is not a path gpio opens: it is baked into the table's
    metadata for another machine's reader to resolve, so ``/srv/data/table``
    is a fine location to publish from Windows (where the table may be served
    from Linux) and a drive path is fine from POSIX. ``Path.is_absolute()``
    follows whichever platform is running and called the first of those
    relative -- which failed all three Windows legs when this refusal first
    shipped.
    """
    assert iceberg_module._is_absolute_anywhere(location)


@pytest.mark.parametrize(
    ("duckdb_type", "expected"),
    [
        ("UBIGINT", "DECIMAL(20,0)"),
        ("UBIGINT[][]", "DECIMAL(20,0)[][]"),
        ("STRUCT(UBIGINT UBIGINT)", "STRUCT(UBIGINT DECIMAL(20,0))"),
        ('STRUCT("a UBIGINT)" UBIGINT[])', 'STRUCT("a UBIGINT)" DECIMAL(20,0)[])'),
        ("MAP(UBIGINT, STRUCT(k UBIGINT))", "MAP(DECIMAL(20,0), STRUCT(k DECIMAL(20,0)))"),
        ("STRUCT(my_UBIGINT BIGINT, UBIGINT_x UINTEGER)", None),
    ],
    ids=["top-level", "nested-list", "field-named-ubigint", "quoted-name", "map", "no-ubigint"],
)
def test_uint64_type_rewrite_changes_types_never_names(duckdb_type, expected):
    """Only a UBIGINT in a type position becomes DECIMAL(20,0).

    DuckDB prints an unquoted field named ``UBIGINT`` as ``STRUCT(UBIGINT
    UBIGINT)``, and it accepts the rewritten string back as a CAST target.
    """
    assert iceberg_module._uint64_cast(duckdb_type, "DECIMAL(20,0)") == expected
    string_form = expected.replace("DECIMAL(20,0)", "VARCHAR") if expected else None
    assert iceberg_module._uint64_cast(duckdb_type, "VARCHAR") == string_form


@pytest.mark.parametrize(
    ("uint64_as", "top_level", "nested"),
    [
        ("decimal", "DECIMAL(20,0)", "STRUCT(id DECIMAL(20,0))"),
        ("string", "VARCHAR", "STRUCT(id VARCHAR)"),
    ],
)
def test_the_select_casts_each_uint64_in_place_and_exactly(tmp_path, uint64_as, top_level, nested):
    """The SELECT keeps the column order and changes only the uint64 columns.

    It needs no Iceberg write, so it runs on the duckdb 1.5.x leg too.
    """
    input_path = tmp_path / "uint64.parquet"
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(f"""
            COPY (
              SELECT {_UINT64_MAX}::UBIGINT AS a5, 7 AS n, {{'id': {_UINT64_MAX}::UBIGINT}} AS s,
                     ST_Point(1, 1) AS geometry
            ) TO '{input_path.as_posix()}' (FORMAT PARQUET)
        """)
        target = iceberg_module._uint64_target(uint64_as)
        select_sql, described, cast_columns = iceberg_module._iceberg_select(
            con, str(input_path), target
        )
        result = describe_query(con, select_sql)
        row = fetch_one(con.execute(f"SELECT a5::VARCHAR, s.id::VARCHAR FROM ({select_sql})"))
    finally:
        con.close()

    assert [name for name, _ in described] == ["a5", "n", "s", "geometry"]
    assert cast_columns == ["a5", "s"]
    types = dict(result)
    assert [name for name, _ in result] == ["a5", "n", "s", "geometry"]
    assert (types["a5"], types["s"], types["n"]) == (top_level, nested, "INTEGER")
    assert row == (str(_UINT64_MAX), str(_UINT64_MAX))


@pytest.mark.parametrize("unspellable", ["a,b", " padded"])
def test_a_column_the_exclude_list_cannot_name_gets_no_exclude_command(unspellable):
    """``--exclude-cols`` splits on commas and strips each name, so it cannot drop these."""
    error = RuntimeError("Invalid Input Error: Column type INTERVAL is not a valid Iceberg Type.")
    described = [("span", "INTERVAL"), (unspellable, "INTERVAL")]
    with pytest.raises(GeoParquetError) as caught:
        iceberg_module._refuse_a_type_iceberg_cannot_hold(error, "in.parquet", described)
    message = str(caught.value)
    assert f"columns span, {unspellable} hold INTERVAL" in message
    assert "without.parquet" not in message  # no command that drops the wrong columns
    assert "Rename the column" in message


def test_columns_holding_names_each_column_that_carries_the_type():
    """The refused type is matched in a type position only, never in a field name or an enum value."""
    described = [
        ("id", "INTEGER"),
        ("span", "INTERVAL"),
        ("spans", "STRUCT(a INTERVAL[])"),
        ("keyed", "MAP(INTERVAL, INTEGER)"),
        ("named", 'STRUCT("INTERVAL" INTEGER)'),
        ("labels", "ENUM('INTERVAL', 'b')"),
        ("clock", "STRUCT(t TIME WITH TIME ZONE)"),
        ("ns_named", "STRUCT(TIME_NS BIGINT)"),  # DuckDB prints this field name unquoted
        ("ns", "STRUCT(t TIME_NS)"),
        ("tricky", 'STRUCT("INTERVAL)" INTEGER)'),  # a type position inside a quoted name
    ]
    assert iceberg_module._columns_holding(described, "INTERVAL") == ["span", "spans", "keyed"]
    assert iceberg_module._columns_holding(described, "TIME WITH TIME ZONE") == ["clock"]
    assert iceberg_module._columns_holding(described, "TIME_NS") == ["ns"]
    assert iceberg_module._columns_phrase(["span"]) == "column span holds"

    error = RuntimeError("Invalid Input Error: Column type INTERVAL is not a valid Iceberg Type.")
    described.append(("wait time", "INTERVAL"))
    with pytest.raises(GeoParquetError) as caught:
        iceberg_module._refuse_a_type_iceberg_cannot_hold(error, "in.parquet", described)
    assert "columns span, spans, keyed, wait time hold INTERVAL" in str(caught.value)
    assert (
        "gpio extract in.parquet without.parquet --exclude-cols 'span,spans,keyed,wait time'"
        in str(caught.value)
    )
    assert "one refused type at a time" in str(caught.value)
    with pytest.raises(GeoParquetError, match="a column holds JSON") as caught:
        iceberg_module._refuse_a_type_iceberg_cannot_hold(
            RuntimeError("Invalid type Error: Type JSON is not a valid Iceberg Type"),
            "in.parquet",
            described,
        )
    assert "<" not in str(caught.value)  # no placeholder column name
    assert (
        iceberg_module._refuse_a_type_iceberg_cannot_hold(
            RuntimeError("disk full"), "in.parquet", described
        )
        is None
    )
