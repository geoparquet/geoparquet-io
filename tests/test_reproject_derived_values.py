"""Reproject and simplify move coordinates, so every value derived from them must follow.

That is the bbox column, its ``covering`` and the ``geo`` block's ``bbox``, on every path.
"""

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely

import geoparquet_io as gpio
from geoparquet_io.api import ops
from geoparquet_io.core.crs_utils import projjson_for_label
from geoparquet_io.core.exceptions import GeometryError
from geoparquet_io.core.parquet_writer import WriteOptions
from geoparquet_io.core.process.simplify import simplify_file
from geoparquet_io.core.reproject import _reproject_streaming, reproject

XY = ("xmin", "ymin", "xmax", "ymax")
XYZ = ("xmin", "ymin", "zmin", "xmax", "ymax", "zmax")


def _boxes(geometries, fields=XY):
    """Each geometry's true box, fields required; Z is a fixed 0..10 where asked for."""
    located = [g is not None and not g.is_empty for g in geometries]
    ranges = {"zmin": [0.0] * len(located), "zmax": [10.0] * len(located)}
    for axis, name in enumerate(XY):
        ranges[name] = [
            g.bounds[axis] if ok else 0.0 for g, ok in zip(geometries, located, strict=True)
        ]
    return pa.StructArray.from_arrays(
        [pa.array(ranges[f], pa.float64()) for f in fields],
        fields=[pa.field(f, pa.float64(), nullable=False) for f in fields],
        mask=pa.array([not ok for ok in located]),
    )


def _table(geometries, crs="OGC:CRS84", *, fields=XY, covering="bbox", bbox="bbox", also=()):
    """A table with a bbox column; every column in ``also`` declares the same covering."""
    column = {
        "encoding": "WKB",
        "geometry_types": [],
        "crs": projjson_for_label(crs),
        "bbox": list(shapely.total_bounds([g for g in geometries if g is not None])),
    }
    if covering:
        column["covering"] = {"bbox": {f: [covering, f] for f in fields}}
    names = ("geometry", *also)
    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": dict.fromkeys(names, column),
    }
    wkb = pa.array([None if g is None else shapely.to_wkb(g) for g in geometries], pa.binary())
    return pa.table(
        {bbox: _boxes(geometries, fields), **dict.fromkeys(names, wkb)},
        metadata={"geo": json.dumps(geo)},
    )


def _geo(table):
    return json.loads(table.schema.metadata[b"geo"])


def _in_memory(table, target, directory):
    return ops.reproject(table, target_crs=target)


def _reproject_in(directory, target):
    paths = str(directory / "in.parquet"), str(directory / "out.parquet")
    reproject(*paths, target_crs=target, overwrite=True)


def _file(table, target, directory):
    pq.write_table(table, directory / "in.parquet")
    _reproject_in(directory, target)
    return pq.read_table(directory / "out.parquet")


def _file_2_0(table, target, directory):
    gpio.Table(table).write(directory / "in.parquet", geoparquet_version="2.0")
    _reproject_in(directory, target)
    return pq.read_table(directory / "out.parquet")


def _stream(table, target, directory):
    pq.write_table(table, directory / "in.parquet")
    _reproject_streaming(
        str(directory / "in.parquet"),
        str(directory / "out.parquet"),
        target,
        None,
        False,
        WriteOptions(),
    )
    return pq.read_table(directory / "out.parquet")


def _shapes(table):
    return [None if v is None else shapely.from_wkb(v) for v in table["geometry"].to_pylist()]


@pytest.mark.parametrize("run", [_in_memory, _file, _file_2_0, _stream])
def test_a_geometry_outside_the_target_crs_is_refused_by_name(tmp_path, run):
    """The input is finite, so the error blames the target CRS, bbox column or not."""
    points = [shapely.Point(10, 52), shapely.Point(-170, -52)]
    declared = _table(points)
    for table in (declared, declared.drop_columns("bbox")):
        with pytest.raises(GeometryError, match="'geometry'.*infinite coordinate in EPSG:3035"):
            run(table, "EPSG:3035", tmp_path)
    if run is _in_memory:
        with pytest.raises(GeometryError, match="EPSG:3035"):
            run(table.replace_schema_metadata(None), "EPSG:3035", tmp_path)
        # In a late batch the error comes through the Arrow stream, as an OSError.
        with pytest.raises(GeometryError, match="EPSG:3035"):
            run(declared.take([0] * 200_000 + [1]), "EPSG:3035", tmp_path)


def _simplify_table(table, directory):
    return ops.simplify(table, 0.1)


def _simplify_file(table, directory):
    pq.write_table(table, directory / "in.parquet")
    simplify_file(str(directory / "in.parquet"), str(directory / "out.parquet"), 0.1)
    return pq.read_table(directory / "out.parquet")


@pytest.mark.parametrize("fields", [XY, XYZ])
@pytest.mark.parametrize("run", [_simplify_table, _simplify_file])
def test_simplify_rebuilds_a_bbox_column_of_any_width(tmp_path, run, fields):
    """Simplifying makes no new height, so a Z range still covers its row: it is carried."""
    pytest.importorskip("coarsen")
    bumped = shapely.Polygon([(0, 0), (10, 0), (10, 4), (10.05, 5), (10, 6), (10, 9), (0, 9)])
    table = _table([bumped, None], fields=fields)
    out = run(table, tmp_path)
    assert _shapes(out)[0].bounds == (0, 0, 10, 9)
    assert out["bbox"].to_pylist() == _boxes(_shapes(out), fields).to_pylist()
