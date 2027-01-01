"""A bbox column measures one geometry, so it must not become another geometry's covering."""

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_path
from geoparquet_io.core.extract import extract_table

FAR = (99, 49, 110, 51)  # holds every `other` point and no `geometry` point


def _run(*args, **kwargs):
    result = CliRunner().invoke(cli, [str(a) for a in args], **kwargs)
    assert result.exit_code == 0, result.output
    return result


def _coverings(metadata) -> dict:
    columns = json.loads(metadata[b"geo"])["columns"]
    return {
        name: entry["covering"]["bbox"]["xmin"][0] if "covering" in entry else None
        for name, entry in columns.items()
    }


def _names(path) -> list[str]:
    return pq.read_schema(path).names


@pytest.fixture(params=["1.1", "2.0"])
def two_geometries(tmp_path, request):
    """``geometry`` (primary, measured by ``bbox``) near 0,0 and ``other`` near 100,50."""
    plain, src = tmp_path / "plain.parquet", tmp_path / "src.parquet"
    get_duckdb_connection(load_spatial=True).execute(
        "COPY (SELECT i AS id, ST_Point(i::DOUBLE, i::DOUBLE) AS geometry, "
        "ST_Point(100.0 + i, 50.0) AS other FROM range(4) t(i)) "
        f"TO {sql_path(str(plain))} (FORMAT PARQUET, GEOPARQUET_VERSION 'V2')"
    )
    _run("add", "bbox", plain, src, "--geoparquet-version", request.param)
    return src


def test_a_later_bbox_read_keeps_its_rows(two_geometries, tmp_path):
    out, read = tmp_path / "out.parquet", tmp_path / "read.parquet"
    result = _run("extract", "geoparquet", two_geometries, out, "--exclude-cols", "geometry")
    assert _names(out) == ["id", "other"]
    assert "Left out 'bbox'" in result.stderr
    _run("extract", "geoparquet", out, read, "--bbox", ",".join(map(str, FAR)))
    assert pq.read_metadata(read).num_rows == 4


def test_the_table_api_leaves_it_out_too(two_geometries):
    table = gpio.read(two_geometries).extract(exclude_columns=["geometry"])
    assert table.column_names == ["id", "other"]
    assert table.extract(bbox=FAR).num_rows == 4


def test_a_stream_leaves_it_out_too(two_geometries, tmp_path):
    out = tmp_path / "out.parquet"
    args = ("extract", "geoparquet", two_geometries, "-", "--exclude-cols", "geometry")
    stream = _run(*args).stdout_bytes
    _run("extract", "geoparquet", "-", out, input=stream)
    assert _names(out) == ["id", "other"]


@pytest.mark.parametrize("strategy", ["duckdb-kv", "in-memory", "streaming", "disk-rewrite"])
@pytest.mark.parametrize("version", ["1.1", "2.0"])
def test_a_listed_column_stays_without_a_covering(two_geometries, tmp_path, version, strategy):
    out = tmp_path / "out.parquet"
    listed = ("--include-cols", "id,other,BBOX", "--exclude-cols", "geometry")
    options = ("--geoparquet-version", version, "--write-strategy", strategy)
    result = _run("extract", "geoparquet", two_geometries, out, *listed, *options)
    assert _names(out) == ["id", "other", "bbox"]
    assert _coverings(pq.read_metadata(out).metadata) == {"other": None}
    assert "a later --bbox read may use it wrongly" in result.stderr


def test_a_listed_column_stays_in_a_stream_without_a_covering(two_geometries):
    listed = ("--include-cols", "id,other,bbox", "--exclude-cols", "geometry")
    stream = _run("extract", "geoparquet", two_geometries, "-", *listed).stdout_bytes
    schema = pa.ipc.open_stream(stream).schema
    assert schema.names == ["id", "other", "bbox"]
    assert _coverings(schema.metadata) == {"other": None}


@pytest.mark.parametrize("primary", ["other", "geometry"])
def test_a_listed_column_does_not_cost_the_kept_geometry_its_own_covering(primary, tmp_path):
    src, out, read = (tmp_path / f"{name}.parquet" for name in ("src", "out", "read"))
    boxes = {"other": "other_bbox", "geometry": "bbox"}
    columns = {
        name: {
            "encoding": "WKB",
            "geometry_types": ["Point"],
            "covering": {"bbox": {k: [box, k] for k in ("xmin", "ymin", "xmax", "ymax")}},
        }
        for name, box in boxes.items()
    }
    geo = json.dumps({"version": "2.0.0", "primary_column": primary, "columns": columns})
    struct = "{{'xmin': {0}, 'ymin': {1}, 'xmax': {0}, 'ymax': {1}}}"
    get_duckdb_connection(load_spatial=True).execute(
        "COPY (SELECT i AS id, 100.0::DOUBLE + i AS x, 50.0::DOUBLE AS y, i::DOUBLE AS z, "
        "ST_Point(x, y) AS other, ST_Point(z, z) AS geometry, "
        f"{struct.format('x', 'y')} AS other_bbox, {struct.format('z', 'z')} AS bbox "
        f"FROM range(4) t(i)) TO {sql_path(str(src))} "
        f"(FORMAT PARQUET, GEOPARQUET_VERSION 'NONE', KV_METADATA {{geo: '{geo}'}})"
    )
    for version in ("1.1", "2.0"):
        listed = ("--include-cols", "id,other,other_bbox,bbox", "--exclude-cols", "geometry")
        options = ("--geoparquet-version", version, "--overwrite")
        _run("extract", "geoparquet", src, out, *listed, *options)
        assert _coverings(pq.read_metadata(out).metadata) == {"other": "other_bbox"}
        _run("extract", "geoparquet", out, read, "--bbox", ",".join(map(str, FAR)), "--overwrite")
        assert pq.read_metadata(read).num_rows == 4


def test_a_listed_column_stays_in_a_table(two_geometries):
    table = gpio.read(two_geometries).extract(
        columns=["id", "other", "bbox"], exclude_columns=["geometry"]
    )
    assert table.column_names == ["id", "other", "bbox"]
    assert _coverings(table.table.schema.metadata) == {"other": None}


def test_a_column_that_measures_a_kept_geometry_stays(two_geometries, tmp_path):
    out = tmp_path / "out.parquet"
    result = _run("extract", "geoparquet", two_geometries, out, "--exclude-cols", "other")
    assert _names(out) == ["id", "geometry", "bbox"]
    assert _coverings(pq.read_metadata(out).metadata) == {"geometry": "bbox"}
    assert "Left out" not in result.stderr
    # A rename leaves the block naming a column that is gone: nothing was excluded here.
    source = pq.read_table(out)
    renamed = source.rename_columns(["id", "geom", "bbox"])
    table = renamed.replace_schema_metadata(source.schema.metadata)
    assert extract_table(table, limit=1).column_names == ["id", "geom", "bbox"]


def test_an_output_with_no_geometry_keeps_it_as_data(two_geometries, tmp_path):
    out = tmp_path / "out.parquet"
    args = ("extract", "geoparquet", two_geometries, out, "--exclude-cols", "geometry,other")
    assert "writing plain Parquet" in _run(*args).stderr
    assert _names(out) == ["id", "bbox"]
