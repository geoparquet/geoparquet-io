"""Table.reproject() recomputes a declared bbox covering column."""

from __future__ import annotations

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import geoparquet_io as gpio
from geoparquet_io.api import ops

DATA = "tests/data/buildings_test.parquet"


def _covering(schema: pa.Schema):
    geo = json.loads(schema.metadata[b"geo"])
    return geo["columns"][geo["primary_column"]].get("covering")


def _bbox_rows(table: pa.Table):
    return [tuple(v.values()) if v is not None else None for v in table.column("bbox").to_pylist()]


def test_table_reproject_recomputes_bbox_in_target_crs(tmp_path):
    src = gpio.read(DATA).add_bbox()
    out = tmp_path / "api.parquet"
    src.reproject(target_crs="EPSG:3035").write(str(out))

    written = pq.read_table(out)
    assert _covering(written.schema) is not None
    first = written.column("bbox")[0].as_py()
    # EPSG:3035 coordinates are metres, far outside the source lon/lat range.
    assert first["xmin"] > 1_000_000
    assert first["ymin"] > 1_000_000

    cli_src = tmp_path / "src.parquet"
    src.write(str(cli_src))
    cli_out = tmp_path / "cli.parquet"
    from click.testing import CliRunner

    from geoparquet_io.cli.main import cli

    res = CliRunner().invoke(
        cli, ["convert", "reproject", str(cli_src), str(cli_out), "--dst-crs", "EPSG:3035"]
    )
    assert res.exit_code == 0, res.output
    api_rows = _bbox_rows(written)
    cli_rows = _bbox_rows(pq.read_table(cli_out))
    assert len(api_rows) == len(cli_rows)
    for api_row, cli_row in zip(api_rows, cli_rows, strict=True):
        assert api_row == pytest.approx(cli_row)


def test_ops_reproject_recomputes_bbox():
    src = gpio.read(DATA).add_bbox()
    result = ops.reproject(src._table, target_crs="EPSG:3035")
    assert result.column("bbox")[0].as_py()["xmin"] > 1_000_000
    assert result.schema.names == src._table.schema.names


def test_reproject_without_bbox_column_is_unchanged():
    src = gpio.read(DATA)
    result = src.reproject(target_crs="EPSG:3035")._table
    assert "bbox" not in result.schema.names
    assert result.num_rows == src._table.num_rows


def test_null_and_empty_geometry_get_null_bbox():
    src = gpio.read(DATA).add_bbox()._table
    geoms = src.column("geometry").to_pylist()
    geoms[0] = None
    geoms[1] = b"\x01\x03\x00\x00\x00\x00\x00\x00\x00"  # empty Polygon WKB
    table = src.set_column(
        src.schema.get_field_index("geometry"),
        "geometry",
        pa.array(geoms, src.schema.field("geometry").type),
    ).replace_schema_metadata(src.schema.metadata)
    from geoparquet_io.core.reproject import reproject_table

    result = reproject_table(table, target_crs="EPSG:3035")
    boxes = result.column("bbox").to_pylist()
    assert boxes[0] is None
    assert boxes[1] is None
    assert boxes[2] is not None and boxes[2]["xmin"] > 1_000_000


def test_bbox_column_in_the_middle_moves_to_the_end_like_cli():
    src = gpio.read(DATA).add_bbox()._table
    names = [n for n in src.schema.names if n != "bbox"]
    reordered = src.select(["bbox", *names]).replace_schema_metadata(src.schema.metadata)
    from geoparquet_io.core.reproject import reproject_table

    result = reproject_table(reordered, target_crs="EPSG:3035")
    assert result.schema.names[-1] == "bbox"
    assert result.column("bbox")[0].as_py()["xmin"] > 1_000_000


def test_table_without_geo_metadata_is_left_alone():
    src = gpio.read(DATA).add_bbox()._table.replace_schema_metadata(None)
    from geoparquet_io.core.reproject import _table_declared_bbox_column, reproject_table

    assert _table_declared_bbox_column(src, "geometry") is None
    result = reproject_table(src, target_crs="EPSG:3035", source_crs="OGC:CRS84")
    assert result.num_rows == src.num_rows


def test_non_struct_bbox_column_is_not_recomputed():
    src = gpio.read(DATA).add_bbox()._table
    idx = src.schema.get_field_index("bbox")
    flat = src.set_column(idx, "bbox", pa.array([1.0] * src.num_rows))
    from geoparquet_io.core.reproject import _table_declared_bbox_column, reproject_table

    assert _table_declared_bbox_column(flat, "geometry") is None
    result = reproject_table(flat, target_crs="EPSG:3035")
    assert result.column("bbox").to_pylist() == [1.0] * src.num_rows
