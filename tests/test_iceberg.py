"""Catalog-free Apache Iceberg v3 output (DuckDB >= 2.0 gate).
DuckDB 1.5.x ignores ``"format-version"`` and writes a corrupt table, so the gate checks first.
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
    """On DuckDB 1.5.6 the gate names the >= 2.0 floor and writes nothing."""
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
    The directory holds a ``metadata.json``, so the refusal is the version gate's.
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


# Manifest-reading helpers, test-only.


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
    Each bound is two little-endian float64: lower = (xmin, ymin), upper = (xmax, ymax).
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
    """The manifest's geometry bounds must equal the input's bbox, as ``bounds_of`` computes it.
    A wrong byte or axis order would mislead any Iceberg reader that prunes on them.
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
    The fixture's coordinates are in Europe despite that label, so no bounding box is asserted.
    """
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PROJECTED_5070_PARQUET), str(output_dir))

    fields = _current_schema_fields(output_dir)
    types_by_name = {field["name"]: field["type"] for field in fields}
    assert types_by_name.get("geometry") == "geometry(EPSG:5070)"


@requires_iceberg_v3
def test_data_file_passes_check_spec(tmp_path):
    """The written data file must carry the Parquet GEOMETRY logical type and geo stats.
    It has no ``geo`` key, so it is judged against the ``parquet-geo-only`` target.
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


# The refusals below must hold on every DuckDB, so each fakes 2.0.0 to get past the version
# gate. None of them reaches the ``iceberg`` extension or a real COPY.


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
    """Non-planar ``edges`` are refused before a write: Iceberg's ``geometry`` is planar-only."""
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
    The refusal comes before any DuckDB connection, so no version fake is needed.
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
    It is the first check in ``write_iceberg_table``, so it needs no DuckDB version fake.
    """
    with pytest.raises(GeoParquetError, match=r"(?i)local"):
        write_iceberg_table(str(PLACES_PARQUET), "s3://bucket/table", location=location)


def test_refuses_stdin_input(tmp_path):
    """``-`` is refused with the same actionable message every non-streaming writer gives."""
    output_dir = tmp_path / "table"

    with pytest.raises(GeoParquetError, match=r"stdin \('-'\) is not supported"):
        write_iceberg_table("-", str(output_dir))

    assert not output_dir.exists()


def test_refuses_a_non_iceberg_output_dir_even_with_overwrite(tmp_path):
    """``overwrite=True`` must not delete a non-empty directory that is not an Iceberg table.
    A table is recognised by ``metadata/*.metadata.json``.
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
    """An existing FILE at OUTPUT_DIR refuses cleanly, not with a NotADirectoryError."""
    output_path = tmp_path / "table"
    output_path.write_text("I am a file, not a table", encoding="utf-8")

    with pytest.raises(GeoParquetError, match=r"(?i)not a directory"):
        write_iceberg_table(str(PLACES_PARQUET), str(output_path), overwrite=True)

    assert output_path.read_text(encoding="utf-8") == "I am a file, not a table"


def test_location_requires_fastavro_before_any_side_effect(tmp_path, monkeypatch):
    """``location`` needs fastavro, and that is checked BEFORE anything is written or deleted.
    A poisoned ``sys.modules`` entry hides it, because ``require_fastavro`` imports on every call.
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
    """An empty pre-existing directory is harmless: ``overwrite=True`` replaces it."""
    output_dir = tmp_path / "table"
    output_dir.mkdir()

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir), overwrite=True)

    assert list((output_dir / "data").glob("*.parquet"))


@requires_iceberg_v3
def test_overwrite_replaces_existing_table(tmp_path):
    """``overwrite=True`` on a real, already-written table replaces it with a fresh one."""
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
    """Every geometry column of a multi-geometry input must become ``geometry(...)``."""
    input_path = tmp_path / "multi_geom.parquet"
    create_multi_geometry_geoparquet(str(input_path))

    output_dir = tmp_path / "table"
    write_iceberg_table(str(input_path), str(output_dir))

    types_by_name = {field["name"]: field["type"] for field in _current_schema_fields(output_dir)}
    assert types_by_name.get("geometry") == "geometry(EPSG:4326)"
    assert types_by_name.get("boundary") == "geometry(EPSG:4326)"


def _iceberg_scan_summary(metadata_path) -> tuple[int, str]:
    """``(row count, the geometry column's DuckDB type string)`` via a fresh ``iceberg_scan``."""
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
    """A relocated copy reads back from its new root after the original is deleted."""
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
    """Assert every manifest-list entry's ``manifest_length`` equals the manifest's real size.
    A stale length truncates a ranged read. Returns the number of entries checked.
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
    The new root is much longer than the old one, so the size really changes.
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
    Relocating ``file:///tmp/x`` must not touch ``file:///tmp/xyz/...``.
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
    """Relocating twice to the same destination, trailing slash or not, is a no-op."""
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
    ``metadata.json`` is rewritten LAST, so a retry still sees the old root and finishes the job.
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

    # The crash landed between the manifest rewrite and the manifest-list patch, so the retry must
    # re-stat the manifests and repatch the list.
    assert _assert_manifest_lengths_match_disk(fastavro_module, table_dir) >= 1

    # Publish to the relocated path and delete the original, which proves the retry rewrote every
    # Avro file, not just metadata.json.
    shutil.copytree(table_dir, moved_dir)
    shutil.rmtree(table_dir)

    moved_metadata_files = list((moved_dir / "metadata").glob("*.metadata.json"))
    count, geometry_type = _iceberg_scan_summary(moved_metadata_files[0])
    assert count == 766
    assert "GEOMETRY" in geometry_type.upper()


@requires_iceberg_v3
def test_write_iceberg_table_location_relocates_at_write_time(tmp_path):
    """``write_iceberg_table(..., location=...)`` bakes the eventual URL in at write time."""
    output_dir = tmp_path / "written"
    published_dir = tmp_path / "published"
    new_root = f"file://{published_dir.as_posix()}"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir), location=new_root)

    metadata_files = list((output_dir / "metadata").glob("*.metadata.json"))
    assert len(metadata_files) == 1
    assert json.loads(metadata_files[0].read_text(encoding="utf-8"))["location"] == new_root

    # Publish to the location the metadata names, then delete the original.
    shutil.copytree(output_dir, published_dir)
    shutil.rmtree(output_dir)

    published_metadata_files = list((published_dir / "metadata").glob("*.metadata.json"))
    assert len(published_metadata_files) == 1
    count, geometry_type = _iceberg_scan_summary(published_metadata_files[0])
    assert count == 766
    assert "GEOMETRY" in geometry_type.upper()


@requires_iceberg_v3
def test_refuses_an_input_inside_the_output_dir(tmp_path):
    """An input living inside OUTPUT_DIR is refused instead of being deleted with it."""
    table_dir = tmp_path / "tbl"
    write_iceberg_table(str(PLACES_PARQUET), str(table_dir))
    data_file = next((table_dir / "data").glob("*.parquet"))

    with pytest.raises(GeoParquetError, match=r"(?i)inside the output directory"):
        write_iceberg_table(str(data_file), str(table_dir), overwrite=True)

    assert data_file.exists()
    assert list((table_dir / "metadata").glob("*.metadata.json"))


def test_refuses_a_glob_input_inside_the_output_dir(tmp_path):
    """The same refusal for a glob, checked from the pattern rather than its matches."""
    table_dir = tmp_path / "tbl"
    (table_dir / "data").mkdir(parents=True)

    with pytest.raises(GeoParquetError, match=r"(?i)inside the output directory"):
        write_iceberg_table(f"{table_dir / 'data'}/*.parquet", str(table_dir), overwrite=True)


@requires_iceberg_v3
def test_a_failed_copy_leaves_the_previous_table_in_place(tmp_path, monkeypatch):
    """When the COPY fails, ``overwrite=True`` must restore the table it was replacing."""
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
    Rewritten paths would still start with ``old_root/``, so a retry would prefix them twice.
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


# Write options that DuckDB's Iceberg COPY accepts only as Iceberg table properties.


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
    """An unset ``compression`` writes gpio's ZSTD default, not DuckDB's SNAPPY.
    The codec and level are recorded in the table's properties, for later appending writers.
    """
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir))

    _, _, codecs = _data_file_facts(output_dir)
    assert codecs == {"ZSTD"}
    properties = _table_properties(output_dir)
    assert properties["write.parquet.compression-codec"] == "zstd"
    # This command has its own level, not the global 15, which is far slower for ~1% fewer bytes.
    assert properties["write.parquet.compression-level"] == str(ICEBERG_ZSTD_LEVEL)


@requires_iceberg_v3
@pytest.mark.parametrize(
    ("compression", "expected"),
    [("snappy", "SNAPPY"), ("gzip", "GZIP"), ("lz4", "LZ4"), ("none", "UNCOMPRESSED")],
)
def test_compression_is_honoured(tmp_path, compression, expected):
    """Every spelling gpio accepts reaches the data file as that codec.
    DuckDB's Iceberg writer refuses a GZIP level, so the resolved one must not be passed on.
    """
    output_dir = tmp_path / "table"

    write_iceberg_table(str(PLACES_PARQUET), str(output_dir), compression=compression)

    _, _, codecs = _data_file_facts(output_dir)
    assert codecs == {expected}


@requires_iceberg_v3
def test_row_group_size_splits_row_groups(tmp_path):
    """``row_group_size_mb`` cuts the default single row group into many."""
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
    Input ordered along x must give disjoint x-ranges, so the parallel COPY has to keep the order.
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
    """A bad codec, level or size is refused up front, with the previous table untouched."""
    output_dir = tmp_path / "table"
    (output_dir / "metadata").mkdir(parents=True)
    (output_dir / "metadata" / "v1.metadata.json").write_text("{}", encoding="utf-8")

    with pytest.raises(InvalidParameterError, match=match):
        write_iceberg_table(str(PLACES_PARQUET), str(output_dir), overwrite=True, **kwargs)

    assert (output_dir / "metadata" / "v1.metadata.json").exists()
    assert not (output_dir / "data").exists()


@requires_iceberg_v3
def test_an_input_with_no_rows_warns_that_the_table_is_empty(tmp_path, caplog):
    """A zero-row input writes no data file and no snapshot, so gpio warns of an empty table."""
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


# Pure file and string work: no real Iceberg write, so these run on DuckDB 1.5.x too.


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
    """Each write option maps to its Iceberg property; DuckDB silently records an unknown key.
    The level is dropped for every codec but ZSTD, because DuckDB's Iceberg writer refuses it.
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
    """A field typed plain ``binary`` contributes no geometry fact to the report line."""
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
    The input has no geometry column, which makes this independent of the DuckDB version.
    """
    input_path = tmp_path / "no_geometry.parquet"
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), str(input_path))
    output_dir = tmp_path / "table"
    output_dir.mkdir()

    with pretend_duckdb_version("2.0.0"):
        with pytest.raises(GeometryColumnNotFoundError):
            write_iceberg_table(str(input_path), str(output_dir), overwrite=True)

    assert output_dir.exists()


#: The two Avro record shapes relocation reads: a manifest entry has ``data_file.file_path``, a
#: manifest-list entry has ``manifest_path`` + ``manifest_length``.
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
    """Relocation rewrites every path, repatches every length and keeps every Avro identity.
    The table is built with fastavro alone, so this also runs on DuckDB 1.5.x.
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
    DuckDB's Iceberg writer silently falls back to it for ``srid:<n>`` and ``projjson:<key>``.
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
    """A CRS refusal under ``--overwrite`` puts the previous table back."""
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
    """The combined gate checks the version first, then loads the extension."""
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
    """Relocating again is a no-op once ``metadata.json``'s ``location`` equals the new root."""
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
    """A record the patch cannot read is returned unchanged, not guessed at."""
    assert iceberg_module._with_manifest_length(record, {"abc-m0.avro": 42}) == record


# --- Review-wave fixes (findings reproduced against duckdb 2.0.1) ---


def test_refuses_a_partitioned_or_directory_input(tmp_path):
    """A directory input is refused by name, not left to DuckDB's CatalogException.
    The check runs before the version gate, so the message is the same on DuckDB 1.5.x.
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
    """A relative ``--location`` is refused, because no reader could open the resulting table."""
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
    They fail later, on the missing metadata.json.
    """
    with pytest.raises(GeoParquetError, match=r"(?i)expected exactly one metadata"):
        relocate_iceberg_table(str(tmp_path / "table"), location)


def test_the_crs_check_reads_the_primary_columns_own_declared_type(tmp_path):
    """The CRS guard asks about the primary geometry column, not "any column"."""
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
    """The mirror case: the primary carried EPSG:5070, so a secondary's CRS does not matter."""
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
    """A zero-row write says plainly that the table has no rows.
    DuckDB writes no snapshot for an empty input, so the summary is missing, not zero.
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
    """A location that is absolute on any platform is accepted on every platform.
    Another machine's reader resolves it, so ``Path.is_absolute()`` is the wrong test.
    """
    assert iceberg_module._is_absolute_anywhere(location)
