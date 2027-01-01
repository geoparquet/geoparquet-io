"""Regression repros of cross-command defects, each named for its issue.

They drive the real CLI or the public Python API; only the network is mocked.
"""

from __future__ import annotations

import json
import logging
import shutil
import struct
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from tests._defrag_fixtures import (
    SIDECAR_KEYS,
    footer_kv,
    geo_block,
    point_wkb,
    points_table,
    write_with_geo,
)

DATA = Path(__file__).parent / "data"
PLACES = DATA / "places_test.parquet"


def _run(*args: str):
    return CliRunner().invoke(cli, [str(a) for a in args], catch_exceptions=True)


def _explain(result) -> str:
    exc = result.exception
    return f"exit {result.exit_code}; exception {exc!r}; output:\n{result.output[-2000:]}"


def test_913_reproject_assume_crs84_reads_geo_appended_after_writer_open(tmp_path):
    """Reproject reads a ``geo`` key appended after ``ParquetWriter`` opened.

    ``schema_arrow.metadata`` does not carry such a key; only the raw footer does.
    """
    src = tmp_path / "nullcrs.parquet"
    geo = geo_block(crs=None)
    table = pa.table(
        {"id": [1, 2], "geometry": pa.array([point_wkb(10.0, 20.0)] * 2, type=pa.binary())}
    )
    writer = pq.ParquetWriter(str(src), table.schema)
    writer.write_table(table)
    writer.add_key_value_metadata({"geo": json.dumps(geo)})
    writer.close()
    assert b"geo" in footer_kv(src)
    assert b"geo" not in (pq.ParquetFile(str(src)).schema_arrow.metadata or {})

    out = tmp_path / "out.parquet"
    result = _run("convert", "reproject", src, out, "--dst-crs", "EPSG:3857", "--assume-crs84")
    assert result.exit_code == 0, _explain(result)
    assert out.exists()


@pytest.mark.parametrize(
    "malformed",
    [
        pytest.param(["not", "an", "object"], id="geo-is-array"),
        pytest.param(
            {"version": "1.1.0", "primary_column": "geometry", "columns": {"geometry": "WKB"}},
            id="column-entry-is-string",
        ),
    ],
)
def test_982_add_quadkey_survives_a_malformed_geo_block(tmp_path, malformed):
    """The quadkey CRS check treats a malformed ``geo`` block as absent; no crash."""
    src = write_with_geo(tmp_path / "bad_geo.parquet", points_table(), malformed)
    out = tmp_path / "out.parquet"
    result = _run("add", "quadkey", src, out)
    # The block now reaches the CRS check through the sanitizer: it warns and
    # reads as absent instead of crashing in `crs_of`.
    assert "Ignoring malformed 'geo' metadata" in result.output, _explain(result)
    # DuckDB's Parquet reader refuses these blocks, and the CLI turns that into an error line. A raw
    # Python exception is the defect.
    assert result.exception is None or isinstance(result.exception, SystemExit), _explain(result)
    if result.exit_code == 0:
        assert "quadkey" in pq.read_schema(str(out)).names
    else:
        assert result.output.rstrip().splitlines()[-1].startswith("Error:"), _explain(result)


def test_1015_check_bbox_fix_keeps_sidecar_keys(tmp_path):
    """The bbox-removal rewrite of a 2.0 file keeps every sidecar file-level key and ``epoch``."""
    geo = geo_block(version="2.0.0", epoch=2020.5)
    src = write_with_geo(
        tmp_path / "f1015.parquet", points_table(with_bbox=True), geo, extra_kv=SIDECAR_KEYS
    )
    out = tmp_path / "out.parquet"
    result = _run("check", "bbox", src, "--fix", "--fix-output", out)
    assert result.exit_code == 0, _explain(result)
    assert "bbox" not in pq.read_schema(str(out)).names, "the fix did not run"
    kv = footer_kv(out)
    for key, value in SIDECAR_KEYS.items():
        assert kv.get(key) == value, f"{key!r} dropped: {sorted(kv)}"
    column = json.loads(kv[b"geo"])["columns"]["geometry"]
    assert column.get("epoch") == 2020.5, column
    assert "covering" not in column, column


def test_1335_unset_compression_level_is_level_15(tmp_path):
    """An unset compression level writes the documented 15, not DuckDB's 3."""
    outputs = {}
    for label, extra in (
        ("unset", ()),
        ("l3", ("--compression-level", "3")),
        ("l15", ("--compression-level", "15")),
    ):
        out = tmp_path / f"{label}.parquet"
        result = _run("convert", "geoparquet", PLACES, out, *extra)
        assert result.exit_code == 0, _explain(result)
        outputs[label] = out.read_bytes()
    assert outputs["l3"] != outputs["l15"], "levels 3 and 15 should differ on this fixture"
    assert outputs["unset"] == outputs["l15"]
    assert outputs["unset"] != outputs["l3"]


def test_1243_sort_hilbert_accepts_a_regular_file_named_with_a_bracket(tmp_path):
    """Failed on the base with ``Partitioned input detected: .../l[c.parquet``."""
    src = tmp_path / "l[c.parquet"
    shutil.copy(PLACES, src)
    out = tmp_path / "out.parquet"
    result = _run("sort", "hilbert", src, out)
    assert result.exit_code == 0, _explain(result)
    assert pq.read_metadata(str(out)).num_rows == pq.read_metadata(str(PLACES)).num_rows


def test_1332_preview_of_a_remote_glob_describes_its_first_file(remote_parts):
    """Failed on the base: the glob's totals summed both footers (``total_bytes``
    7310 against the first file's 3655)."""
    from geoparquet_io.api.ops import preview_bbox_filter

    whole_world = (-180.0, -90.0, 180.0, 90.0)
    first = preview_bbox_filter("s3://bkt/parts/a.parquet", whole_world)
    glob = preview_bbox_filter("s3://bkt/parts/*.parquet", whole_world)
    assert glob == first


def test_1075_check_fix_refuses_a_remote_glob_before_checking(remote_parts):
    """Failed on the base: the glob was checked, then handed to ``add bbox`` as one
    file, which stopped with ``Partitioned input detected: s3://bkt/parts/*.parquet``."""
    endpoint, requests = remote_parts
    result = _run(
        "--s3-endpoint", endpoint, "--s3-no-ssl",
        "check", "bbox", "s3://bkt/parts/*.parquet", "--fix", "--overwrite", "--no-backup",
    )  # fmt: skip
    assert result.exit_code == 1, _explain(result)
    assert "cannot --fix a remote glob" in result.output, _explain(result)
    assert "Partitioned input detected" not in result.output, _explain(result)
    assert "GeoParquet Metadata" not in result.output, "the glob was checked before the refusal"
    assert all(method in ("GET", "HEAD") for method, _ in requests)


def test_1359_convert_geojson_writes_an_empty_collection_for_zero_rows(tmp_path):
    """A zero-row file converts to an empty collection.

    With no geometry observed DuckDB writes no ``geo`` key, so the column scans back as BLOB.
    """
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_path

    src = tmp_path / "zero.parquet"
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(
            "COPY (SELECT 1 AS id, ST_Point(0, 0) AS geometry WHERE false) "
            f"TO {sql_path(str(src))} (FORMAT parquet)"
        )
    finally:
        con.close()
    assert pq.read_metadata(str(src)).num_rows == 0
    out = tmp_path / "out.geojson"
    result = _run("convert", "geojson", src, out)
    assert result.exit_code == 0, _explain(result)
    collection = json.loads(out.read_text())
    assert collection.get("type") == "FeatureCollection"
    assert collection.get("features") == []


def test_1359_convert_geojson_keeps_rows_whose_geometry_is_all_null(tmp_path):
    """Rows whose geometry is all NULL convert to an empty collection.

    DuckDB writes no ``geo`` key for them, so the column scans back as BLOB and must be decoded.
    """
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_path

    src = tmp_path / "all_null.parquet"
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(
            "COPY (SELECT i AS id, NULL::GEOMETRY AS geometry FROM range(3) t(i)) "
            f"TO {sql_path(str(src))} (FORMAT parquet)"
        )
    finally:
        con.close()
    assert b"geo" not in (pq.read_metadata(str(src)).metadata or {})
    out = tmp_path / "out.geojson"
    result = _run("convert", "geojson", src, out)
    assert result.exit_code == 0, _explain(result)
    assert json.loads(out.read_text()) == {"type": "FeatureCollection", "features": []}


def test_1292_table_bounds_of_a_geoarrow_wkb_column():
    """The bounds owner reads the GeoArrow WKB column."""
    import geoarrow.pyarrow as ga

    import geoparquet_io as gpio

    geometry = pa.ExtensionArray.from_storage(
        ga.wkb(), pa.array([point_wkb(1.0, 2.0)], pa.binary())
    )
    table = gpio.Table(pa.table({"geometry": geometry}), geometry_column="geometry")
    assert table.bounds == (1.0, 2.0, 1.0, 2.0)


def test_906_check_spec_accepts_nad83_points_in_its_area_of_use(tmp_path):
    """Continental US points pass, though EPSG:4269's area of use crosses the antimeridian.

    A wrapping area of use tests latitude only.
    """
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection
    from tests.native_geo_probes import projjson

    con = get_duckdb_connection(load_spatial=True)
    try:
        rows = con.execute(
            "SELECT i, ST_AsWKB(ST_Point(-70.5 + i * 0.01, 42.0))::BLOB "
            "FROM range(10) r(i) ORDER BY i"
        ).fetchall()
    finally:
        con.close()
    table = pa.table(
        {
            "i": pa.array([r[0] for r in rows], pa.int64()),
            "geometry": pa.array([bytes(r[1]) for r in rows], pa.binary()),
        }
    )
    geo = geo_block(crs=json.loads(projjson(4269)))
    src = write_with_geo(tmp_path / "nad83_v1.parquet", table, geo)
    result = _run("check", "spec", src)
    assert "outside valid range" not in result.output, _explain(result)
    assert result.exit_code == 0, _explain(result)


def test_1165_convert_geoparquet_handles_an_infinite_coordinate(tmp_path):
    """An infinite coordinate is either written with honest stats or refused with a clear error."""
    table = pa.table(
        {
            "id": pa.array([0, 1], pa.int64()),
            "geometry": pa.array(
                [struct.pack("<BI2d", 1, 1, float("inf"), 0.0), point_wkb(1.0, 1.0)], pa.binary()
            ),
        }
    )
    src = write_with_geo(tmp_path / "inf.parquet", table, geo_block())
    out = tmp_path / "out.parquet"
    result = _run("convert", "geoparquet", src, out)
    assert "UnsupportedOperationException" not in result.output, _explain(result)
    if result.exit_code != 0:
        lowered = result.output.lower()
        assert "infinite" in lowered or "non-finite" in lowered, _explain(result)
        assert isinstance(result.exception, SystemExit), _explain(result)


def test_236_inspect_reads_a_bbox_of_nulls_without_crashing(tmp_path):
    """Inspect reads ``"bbox": [null, null, null, null]``, which warns and is dropped."""
    geo = geo_block(bbox=[None, None, None, None])
    src = write_with_geo(tmp_path / "nullbbox.parquet", points_table(3), geo)
    for command in (("inspect", "summary"), ("inspect", "meta")):
        result = _run(*command, src)
        assert result.exit_code == 0, _explain(result)
        assert "NoneType" not in result.output, _explain(result)


def _infinite_point_file(tmp_path) -> Path:
    table = pa.table(
        {
            "id": pa.array([0, 1], pa.int64()),
            "geometry": pa.array(
                [struct.pack("<BI2d", 1, 1, float("inf"), 0.0), point_wkb(1.0, 1.0)], pa.binary()
            ),
        }
    )
    return write_with_geo(tmp_path / "inf.parquet", table, geo_block())


def _assert_finite_bbox_or_clean_refusal(result, out: Path) -> None:
    """Either the write is refused naming the value, or its bbox is four finite numbers."""
    if result.exit_code != 0:
        assert "non-finite" in result.output.lower(), _explain(result)
        assert not out.exists(), "a refused write left an output behind"
        return
    raw = footer_kv(out)[b"geo"].decode("utf-8")
    assert "Infinity" not in raw and "NaN" not in raw, raw
    bbox = json.loads(raw)["columns"]["geometry"].get("bbox")
    assert bbox is None or all(isinstance(v, float) and abs(v) < float("inf") for v in bbox), raw


def test_236_no_write_path_declares_a_non_finite_bbox(tmp_path):
    """No write path declares a non-finite bbox: the bounds owner refuses the geometry.

    ``--no-repair-geometry`` reaches the DuckDB stats pass; the Python API uses the Arrow path.
    """
    import geoparquet_io as gpio

    src = _infinite_point_file(tmp_path)
    out = tmp_path / "duckdb.parquet"
    result = _run("convert", "geoparquet", src, out, "--no-repair-geometry", "--skip-hilbert")
    _assert_finite_bbox_or_clean_refusal(result, out)

    out = tmp_path / "arrow.parquet"
    try:
        gpio.read(str(src)).write(str(out))
    except Exception as exc:  # the API's refusal is the exception itself
        assert "non-finite" in str(exc).lower(), repr(exc)
        assert not out.exists()
    else:
        raw = footer_kv(out)[b"geo"].decode("utf-8")
        assert "Infinity" not in raw, raw


def test_1146_every_row_group_holds_a_located_geometry(tmp_path):
    """The trailing NULL rows join the preceding located row group, preserving row order."""
    n = 4096
    geoms = [point_wkb(-10.0 + 20.0 * ((i * 7919) % n) / n, 40.0) for i in range(n)]
    table = pa.table(
        {
            "id": pa.array(range(n + 3), pa.int64()),
            "geometry": pa.array([*geoms, None, None, None], pa.binary()),
        }
    )
    src = write_with_geo(tmp_path / "points.parquet", table, geo_block())
    out = tmp_path / "out.parquet"
    result = _run("convert", "geoparquet", src, out, "--row-group-size", "2048")
    assert result.exit_code == 0, _explain(result)
    md = pq.read_metadata(str(out))
    geom_index = md.schema.names.index("geometry")
    for rg in range(md.num_row_groups):
        group = md.row_group(rg)
        stats = group.column(geom_index).statistics
        assert stats is None or stats.null_count < group.num_rows, (
            f"row group {rg} of {md.num_row_groups} holds {group.num_rows} rows, all NULL"
        )


def test_1014_explicit_4326_block_against_a_5070_logical_type_is_not_silent(tmp_path, caplog):
    """An explicit EPSG:4326 ``geo`` block against an EPSG:5070 logical type is not silent.

    Either the block wins or a warning names both.
    """
    import geoarrow.pyarrow as ga

    from geoparquet_io.core.crs_utils import reset_crs_disagreement_warnings
    from tests.native_geo_probes import (
        conus_wkb,
        geo_block_crs_id,
        logical_crs_id,
        projjson,
        write_native_geo_only,
    )

    rows = conus_wkb("ST_Transform(cell, 'EPSG:4326', 'EPSG:5070', always_xy := true)")
    src = write_native_geo_only(
        tmp_path / "disagree.parquet", rows, {"geometry": (2, ga.wkb().with_crs(projjson(5070)))}
    )
    table = pq.read_table(str(src))
    column = {"encoding": "WKB", "geometry_types": ["Polygon"], "crs": json.loads(projjson(4326))}
    block = {"version": "2.0.0", "primary_column": "geometry", "columns": {"geometry": column}}
    write_with_geo(src, table, block, compression="zstd")
    assert logical_crs_id(src) == {"authority": "EPSG", "code": 5070}

    reset_crs_disagreement_warnings()
    out = tmp_path / "out.parquet"
    with caplog.at_level(logging.WARNING):
        result = _run("convert", "geoparquet", src, out)
    assert result.exit_code == 0, _explain(result)
    reset_crs_disagreement_warnings()

    text = result.output + "\n".join(r.getMessage() for r in caplog.records)
    warned = "5070" in text and ("4326" in text or "CRS84" in text)
    block_won = geo_block_crs_id(out) != {"authority": "EPSG", "code": 5070}
    assert warned or block_won, _explain(result)


SECRET = "SUPERSECRETKEY123"


def test_1034_wfs_error_output_does_not_carry_the_api_key(tmp_path, monkeypatch):
    """The ``Error:`` line does not repeat the API key from the echoed request URL."""
    service = f"https://wfs.example.com/geoserver/wfs?apikey={SECRET}"

    def _refuse(url, version="1.0.0", **_kwargs):
        raise ConnectionError(
            f"Connection refused while fetching {url}&service=WFS&request=GetCapabilities"
        )

    monkeypatch.setattr("owslib.wfs.WebFeatureService", _refuse)
    result = _run("extract", "wfs", service, "test:layer", tmp_path / "out.parquet")
    assert result.exit_code != 0, _explain(result)
    assert "Connection refused" in result.output or "connect" in result.output.lower(), _explain(
        result
    )
    assert SECRET not in result.output, _explain(result)


def test_1362_output_query_schema_survives_a_variant_column():
    """The write path's schema probe survives a VARIANT column.

    DuckDB 1.5 has no Arrow type for VARIANT, so a plain ``LIMIT 0`` Arrow probe raises.
    """
    # T1c moved the probe to its owner: geo_metadata.output_query_schema -> duckdb_utils.query_schema.
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection, query_schema

    con = get_duckdb_connection()
    try:
        schema = query_schema(con, "SELECT 1 AS id, {'a': 1}::VARIANT AS v")
    finally:
        con.close()
    assert "id" in schema.names


#: More rows than one default row group, each in its own H3 cell at r14 and r15,

#: More rows than one default row group, each in its own H3 cell at r14 and r15,
#: so a geometry-free output has as many rows as its input.
ROWS_1030 = 60_000


def _row_group_sizes(path) -> list[int]:
    md = pq.ParquetFile(str(path)).metadata
    return [md.row_group(i).num_rows for i in range(md.num_row_groups)]


def _facade_groups(num_rows: int) -> int:
    from geoparquet_io.core.parquet_writer import DEFAULT_ROW_GROUP_ROWS

    return -(-num_rows // DEFAULT_ROW_GROUP_ROWS)


def test_1030_geometry_free_aggregate_and_overview_get_the_facade_row_groups(tmp_path):
    """Geometry-free aggregate and overview outputs get the write facade's row groups."""
    from tests._defrag_fixtures import grid_points_table

    src = tmp_path / "pts.parquet"
    pq.write_table(
        grid_points_table(ROWS_1030, with_bbox=False).replace_schema_metadata(
            {b"geo": json.dumps(geo_block()).encode()}
        ),
        str(src),
    )
    agg = tmp_path / "cells.parquet"
    result = _run(
        "process", "aggregate", "h3", src, agg, "--resolution", "15", "--out-geometry", "none"
    )
    assert result.exit_code == 0, _explain(result)
    overview_dir = tmp_path / "levels"
    overview_dir.mkdir()
    result = _run("process", "overview", agg, "--levels", "14", "--output-dir", overview_dir)
    assert result.exit_code == 0, _explain(result)
    (level,) = sorted(overview_dir.glob("*.parquet"))

    for out in (agg, level):
        sizes = _row_group_sizes(out)
        assert sum(sizes) == ROWS_1030, f"{out.name}: the fixture lost its one-row-per-cell shape"
        assert len(sizes) == _facade_groups(ROWS_1030), f"{out.name}: {sizes}"


def test_1098_check_spatial_fix_keeps_the_input_row_group_count(tmp_path):
    """``check spatial --fix`` keeps the input's row-group count, here 12 groups of 2,048 rows.

    Fewer than eight groups would leave a file the spatial check cannot judge.
    """
    import random

    from tests._defrag_fixtures import grid_points_table

    table = grid_points_table(24_576, with_bbox=False)
    order = list(range(table.num_rows))
    random.Random(1098).shuffle(order)
    src = tmp_path / "unsorted.parquet"
    pq.write_table(
        table.take(order).replace_schema_metadata({b"geo": json.dumps(geo_block()).encode()}),
        str(src),
        row_group_size=2_048,
    )
    out = tmp_path / "fixed.parquet"
    result = _run("check", "spatial", src, "--fix", "--fix-output", out)
    assert result.exit_code == 0, _explain(result)
    assert pq.read_table(str(out)).num_rows == 24_576
    assert len(_row_group_sizes(out)) >= 12, _row_group_sizes(out)


#: Rows in the MB fixture: about 4 MB at ~350 bytes a row, so a 1 MB target is several groups,
#: and either writer's row-count default is one.
MB_ROWS = 12_000


def _mb_fixture(tmp_path) -> Path:
    """``MB_ROWS`` rows of about 350 bytes each in one row group, as GeoParquet 2.0."""
    from tests._defrag_fixtures import grid_points_table

    table = grid_points_table(MB_ROWS, with_bbox=False)
    table = table.append_column(
        "pad", pa.array([f"{i:08d}" * 40 for i in range(table.num_rows)])
    ).replace_schema_metadata({b"geo": json.dumps(geo_block()).encode()})
    v1 = tmp_path / "v1.parquet"
    pq.write_table(table, str(v1), row_group_size=table.num_rows)
    v2 = tmp_path / "v2.parquet"
    result = _run("convert", "geoparquet", v1, v2, "--geoparquet-version", "2.0")
    assert result.exit_code == 0, _explain(result)
    return v2


def _mb_expected_groups(path, mb: float) -> int:
    from geoparquet_io.core.parquet_writer import resolve_row_group_rows_for_table

    table = pq.read_table(str(path))
    return -(-table.num_rows // resolve_row_group_rows_for_table(table, None, mb))


@pytest.mark.parametrize("path", ["convert", "table_write_streaming"])
def test_1215_row_group_size_mb_is_applied_on_every_path(tmp_path, path):
    """The plain-COPY fast path and the streaming strategy apply an MB row-group target."""
    import geoparquet_io as gpio

    src = _mb_fixture(tmp_path)
    out = tmp_path / "out.parquet"
    if path == "table_write_streaming":
        gpio.read(str(src)).write(str(out), write_strategy="streaming", row_group_size_mb=1)
    else:
        command = {"convert": ("convert", "geoparquet"), "sort_hilbert": ("sort", "hilbert")}
        args = command.get(path, (path,))
        result = _run(*args, src, out, "--row-group-size-mb", "1")
        assert result.exit_code == 0, _explain(result)
    sizes = _row_group_sizes(out)
    assert sum(sizes) == MB_ROWS
    assert len(sizes) == _mb_expected_groups(src, 1) > 1, sizes


def test_957_malformed_geo_warning_names_each_file(tmp_path, caplog):
    """Two files with the same malformed ``geo`` block each get a warning that names the file."""
    from geoparquet_io.core.crs_utils import crs_of
    from geoparquet_io.core.geo_metadata import reset_malformed_geo_warnings

    reset_malformed_geo_warnings()
    block = geo_block()
    block["primary_column"] = 5
    paths = [
        write_with_geo(tmp_path / f"{name}_malformed.parquet", points_table(), block)
        for name in ("a", "b")
    ]
    for path in paths:
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            crs_of(str(path))
        named = [r.getMessage() for r in caplog.records if str(path) in r.getMessage()]
        assert any("'primary_column' is a number" in m for m in named), caplog.text


def test_1080_check_spec_reports_a_string_geometry_types_once(tmp_path):
    """A malformed ``"geometry_types": "Point"`` is one FAILED verdict, not two."""
    block = geo_block()
    block["columns"]["geometry"]["geometry_types"] = "Point"
    src = write_with_geo(tmp_path / "gt_string.parquet", points_table(), block)
    result = _run("check", "spec", src)
    failed = [line for line in result.output.splitlines() if "✗" in line]
    assert len(failed) == 1, _explain(result)
    assert '"geometry_types" list' in failed[0]


def _local_overture(tmp_path, monkeypatch, bbox_name="bbox"):
    """Overture-shaped admin boundaries on disk: AA [0,2]x[0,2] and BB [1,3]x[0,2]
    overlap on x in [1, 2]. Only the network source is replaced."""
    import duckdb

    from geoparquet_io.core import admin_datasets
    from geoparquet_io.core.duckdb_utils import quote_identifier, sql_path

    path = tmp_path / "admin.parquet"
    con = duckdb.connect()
    try:
        con.execute("INSTALL spatial; LOAD spatial")
        con.execute(
            "COPY (SELECT 'country' AS subtype, code AS country, NULL::VARCHAR AS region, "
            "ST_GeomFromText(wkt) AS geometry, struct_pack(xmin := ST_XMin(ST_GeomFromText(wkt)), "
            "xmax := ST_XMax(ST_GeomFromText(wkt)), ymin := ST_YMin(ST_GeomFromText(wkt)), "
            f"ymax := ST_YMax(ST_GeomFromText(wkt))) AS {quote_identifier(bbox_name)} "
            "FROM (VALUES ('AA', 'POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))'), "
            "('BB', 'POLYGON((1 0, 3 0, 3 2, 1 2, 1 0))')) t(code, wkt)) "
            f"TO {sql_path(path)} (FORMAT PARQUET)"
        )
    finally:
        con.close()

    class LocalOverture(admin_datasets.OvertureAdminDataset):
        def get_bbox_column(self):
            return bbox_name

    monkeypatch.setattr(
        admin_datasets.AdminDatasetFactory,
        "create",
        classmethod(
            lambda cls, dataset_name, source_path=None, verbose=False: LocalOverture(
                source_path=str(path), verbose=verbose
            )
        ),
    )


def _three_points(tmp_path):
    """id 1 in AA only, id 2 in the AA/BB overlap, id 3 in BB only."""
    table = pa.table(
        {
            "id": pa.array([1, 2, 3], pa.int64()),
            "geometry": pa.array([point_wkb(x, 1.0) for x in (0.5, 1.5, 2.5)], pa.binary()),
        }
    )
    return write_with_geo(tmp_path / "points.parquet", table, geo_block())


def test_543_a_feature_in_two_admin_polygons_is_counted_once(tmp_path, monkeypatch):
    """A feature in two admin polygons is counted once by the join and by the aggregate."""
    _local_overture(tmp_path, monkeypatch)
    src = _three_points(tmp_path)
    added = tmp_path / "added.parquet"
    result = _run(
        "add", "admin-divisions", src, added, "--dataset", "overture", "--levels", "country"
    )
    assert result.exit_code == 0, _explain(result)
    assert pq.read_table(added).column("overture_country").to_pylist() == ["AA", "AA", "BB"]

    agg = tmp_path / "agg.parquet"
    result = _run(
        "process", "aggregate", "admin", src, agg, "--level", "country", "--out-geometry", "none"
    )
    assert result.exit_code == 0, _explain(result)
    counts = {r["admin_code"]: r["count"] for r in pq.read_table(agg).to_pylist()}
    assert counts == {"AA": 2, "BB": 1}


def test_942_partition_admin_joins_through_the_owner(tmp_path, monkeypatch):
    """``partition admin`` quotes the column ``b "box"`` and keeps one match per row."""
    _local_overture(tmp_path, monkeypatch, bbox_name='b "box"')
    src = _three_points(tmp_path)
    out = tmp_path / "parts"
    result = _run(
        "partition", "admin", src, out, "--dataset", "overture", "--levels", "country", "--hive"
    )
    assert result.exit_code == 0, _explain(result)
    parts = {
        f.parent.name: sorted(pq.read_table(f, columns=["id"]).column("id").to_pylist())
        for f in out.rglob("*.parquet")
    }
    assert parts == {"country=AA": [1, 2], "country=BB": [3]}
