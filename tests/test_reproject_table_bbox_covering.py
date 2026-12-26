"""Table.reproject() recomputes bbox columns and keeps covering metadata consistent."""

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


def test_ops_reproject_and_bbox_column_ordering():
    src = gpio.read(DATA).add_bbox()._table
    result = ops.reproject(src, target_crs="EPSG:3035")
    assert result.column("bbox")[0].as_py()["xmin"] > 1_000_000
    assert result.schema.names == src.schema.names

    names = [n for n in src.schema.names if n != "bbox"]
    reordered = src.select(["bbox", *names]).replace_schema_metadata(src.schema.metadata)
    from geoparquet_io.core.reproject import reproject_table

    moved = reproject_table(reordered, target_crs="EPSG:3035")
    assert moved.schema.names[-1] == "bbox"
    assert moved.column("bbox")[0].as_py()["xmin"] > 1_000_000


def test_tables_without_valid_bbox_struct_are_unchanged():
    src_plain = gpio.read(DATA)
    result_plain = src_plain.reproject(target_crs="EPSG:3035")._table
    assert "bbox" not in result_plain.schema.names
    assert result_plain.num_rows == src_plain._table.num_rows

    src_bbox = gpio.read(DATA).add_bbox()._table
    idx = src_bbox.schema.get_field_index("bbox")
    flat = src_bbox.set_column(idx, "bbox", pa.array([1.0] * src_bbox.num_rows))
    from geoparquet_io.core.reproject import _table_declared_bbox_column, reproject_table

    assert _table_declared_bbox_column(flat, "geometry") is None
    result_flat = reproject_table(flat, target_crs="EPSG:3035")
    assert result_flat.column("bbox").to_pylist() == [1.0] * src_bbox.num_rows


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


def test_multi_geometry_bbox_coverings():
    src = gpio.read(DATA).add_bbox()._table
    from geoparquet_io.core.reproject import reproject_table

    # Shared covering: untouched geometry2 must lose its invalidated covering declaration.
    geo_shared = json.loads(src.schema.metadata[b"geo"])
    geo_shared["columns"]["geometry2"] = dict(geo_shared["columns"]["geometry"])
    meta_shared = {**src.schema.metadata, b"geo": json.dumps(geo_shared).encode()}
    shared = src.append_column("geometry2", src.column("geometry")).replace_schema_metadata(
        meta_shared
    )
    res_shared = reproject_table(shared, target_crs="EPSG:3035")
    out_shared = json.loads(res_shared.schema.metadata[b"geo"])
    assert out_shared["columns"]["geometry"]["covering"]["bbox"]["xmin"] == ["bbox", "xmin"]
    assert "covering" not in out_shared["columns"]["geometry2"]
    assert res_shared.column("bbox")[0].as_py()["xmin"] > 1_000_000

    # Distinct covering: geometry2's own bbox2 column and covering stay intact.
    geo_distinct = json.loads(src.schema.metadata[b"geo"])
    geo_distinct["columns"]["geometry2"] = {
        **geo_distinct["columns"]["geometry"],
        "covering": {"bbox": {axis: ["bbox2", axis] for axis in ("xmin", "ymin", "xmax", "ymax")}},
    }
    meta_distinct = {**src.schema.metadata, b"geo": json.dumps(geo_distinct).encode()}
    distinct = (
        src.append_column("geometry2", src.column("geometry"))
        .append_column("bbox2", src.column("bbox"))
        .replace_schema_metadata(meta_distinct)
    )
    res_distinct = reproject_table(distinct, target_crs="EPSG:3035")
    out_distinct = json.loads(res_distinct.schema.metadata[b"geo"])
    assert out_distinct["columns"]["geometry2"]["covering"]["bbox"]["xmin"] == ["bbox2", "xmin"]
    assert res_distinct.column("bbox2")[0].as_py()["xmin"] < 1_000


def test_3d_bbox_covering_drops_z_paths_when_rebuilt_as_2d():
    src = gpio.read(DATA).add_bbox()._table
    boxes = src.column("bbox").to_pylist()
    bbox3d = pa.array(
        [{**b, "zmin": 0.0, "zmax": 10.0} for b in boxes],
        type=pa.struct(
            [
                ("xmin", pa.float64()),
                ("ymin", pa.float64()),
                ("zmin", pa.float64()),
                ("xmax", pa.float64()),
                ("ymax", pa.float64()),
                ("zmax", pa.float64()),
            ]
        ),
    )
    geo = json.loads(src.schema.metadata[b"geo"])
    geo["columns"]["geometry"]["covering"]["bbox"] = {
        axis: ["bbox", axis] for axis in ("xmin", "ymin", "zmin", "xmax", "ymax", "zmax")
    }
    meta = {**src.schema.metadata, b"geo": json.dumps(geo).encode()}
    table = src.set_column(
        src.schema.get_field_index("bbox"), "bbox", bbox3d
    ).replace_schema_metadata(meta)
    from geoparquet_io.core.reproject import reproject_table

    result = reproject_table(table, target_crs="EPSG:3035")
    out_bbox_covering = _covering(result.schema)["bbox"]
    assert set(out_bbox_covering.keys()) == {"xmin", "ymin", "xmax", "ymax"}
    assert [f.name for f in result.schema.field("bbox").type] == ["xmin", "ymin", "xmax", "ymax"]
    assert result.column("bbox")[0].as_py()["xmin"] > 1_000_000


def test_undeclared_bbox_struct_handling(tmp_path):
    src = gpio.read(DATA).add_bbox()._table
    from geoparquet_io.core.reproject import _table_declared_bbox_column, reproject_table

    # 1. Geo metadata without covering.bbox: recomputed so Table.write() declares fresh values.
    geo = json.loads(src.schema.metadata[b"geo"])
    geo["columns"]["geometry"].pop("covering", None)
    meta = {**src.schema.metadata, b"geo": json.dumps(geo).encode()}
    out = tmp_path / "undeclared_bbox.parquet"
    gpio.Table(src.replace_schema_metadata(meta)).reproject(target_crs="EPSG:3035").write(str(out))
    written = pq.read_table(out)
    assert _covering(written.schema) is not None
    assert written.column("bbox")[0].as_py()["xmin"] > 1_000_000

    # 2. No geo metadata at all: self-evident bbox struct is still recomputed.
    no_geo = src.replace_schema_metadata(None)
    assert _table_declared_bbox_column(no_geo, "geometry") is None
    res_no_geo = reproject_table(no_geo, target_crs="EPSG:3035", source_crs="OGC:CRS84")
    assert res_no_geo.column("bbox")[0].as_py()["xmin"] > 1_000_000

    # 3. Reprojecting a secondary geometry column does not overwrite the primary's undeclared bbox.
    geo2 = json.loads(src.schema.metadata[b"geo"])
    geo2["columns"]["geometry"].pop("covering", None)
    geo2["columns"]["geometry2"] = {"encoding": "WKB"}
    meta2 = {**src.schema.metadata, b"geo": json.dumps(geo2).encode()}
    two_geom = src.append_column("geometry2", src.column("geometry")).replace_schema_metadata(meta2)
    res_secondary = reproject_table(two_geom, target_crs="EPSG:3035", geometry_column="geometry2")
    assert res_secondary.column("bbox")[0].as_py()["xmin"] < 1_000
