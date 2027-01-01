"""Reproject and simplify move coordinates, so every value derived from them must follow.

That is the bbox column, its ``covering`` and the ``geo`` block's ``bbox``, on every path.
"""

import io
import json
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely
from hypothesis import example, given, settings
from hypothesis import strategies as st
from pyproj import Transformer

import geoparquet_io as gpio
from geoparquet_io.api import ops
from geoparquet_io.core.add.bbox import add_bbox_column
from geoparquet_io.core.crs_utils import crs_of, projjson_for_label
from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_path
from geoparquet_io.core.exceptions import GeometryError
from geoparquet_io.core.extract import extract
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


def _overlaps(box, window):
    return (
        box[0] <= window[2] and box[2] >= window[0] and box[1] <= window[3] and box[3] >= window[1]
    )


@settings(max_examples=15, deadline=None)
@given(
    points=st.lists(
        st.none() | st.tuples(st.floats(6, 12), st.floats(47, 54)), min_size=2, max_size=8
    ).filter(lambda points: any(points)),
    crs_pair=st.sampled_from(
        [("OGC:CRS84", "EPSG:3035"), ("EPSG:3857", "OGC:CRS84"), ("EPSG:3035", "EPSG:32632")]
    ),
    window=st.tuples(st.integers(0, 7), st.integers(0, 7)),
)
@example([(10.0, 52.0), None, (11.0, 50.0)], ("OGC:CRS84", "EPSG:3035"), (0, 0))
def test_a_bbox_filter_finds_what_the_geometry_does(tmp_path_factory, points, crs_pair, window):
    source, target = crs_pair
    to_source = Transformer.from_crs("OGC:CRS84", source, always_xy=True).transform
    table = _table([p and shapely.Point(to_source(*p)) for p in points], source)
    for run in (_in_memory, _file, _stream):
        out = run(table, target, tmp_path_factory.mktemp("reproject"))
        shapes = _shapes(out)
        boxes = [b and [b[f] for f in XY] for b in out["bbox"].to_pylist()]
        assert [b is None for b in boxes] == [s is None for s in shapes], run
        located = [s.bounds for s in shapes if s is not None]
        corners = [located[i % len(located)] for i in window]
        area = shapely.MultiPoint([c[:2] for c in corners]).bounds
        assert [b is not None and _overlaps(b, area) for b in boxes] == [
            s is not None and shapely.intersects(s, shapely.box(*area)) for s in shapes
        ], run
        assert _geo(out)["columns"]["geometry"]["covering"]["bbox"] == {f: ["bbox", f] for f in XY}


SHAPES = [shapely.box(10, 50, 11, 51), None, shapely.Polygon(), shapely.box(12, 52, 13, 53)]


def test_the_table_path_recomputes_the_column_the_file_path_does(tmp_path):
    for covering, bbox, moves in (
        ("tile", "tile", True),
        (None, "bbox", True),
        ("gone", "bbox", True),
        (None, "extent", False),
    ):
        table = _table(SHAPES, covering=covering, bbox=bbox)
        ours, theirs = (run(table, "EPSG:3035", tmp_path) for run in (_in_memory, _file))
        assert ours[bbox].to_pylist() == theirs[bbox].to_pylist()
        assert ours.column_names == theirs.column_names
        rows = ours[bbox].to_pylist()
        assert rows[1:3] == [None, None]
        assert (rows[0]["xmin"] > 1_000_000) is moves, (covering, bbox)
    ours_declared = ops.reproject(_table(SHAPES), target_crs="EPSG:3035")

    # A text column called ``shape`` is not the geometry that an undeclared ``bbox`` bounds.
    table = _table(SHAPES).rename_columns({"geometry": "footprint"}).replace_schema_metadata(None)
    table = table.append_column("shape", pa.array(["box"] * len(SHAPES)))
    out = ops.reproject(table, target_crs="EPSG:3035", geometry_column="footprint")
    assert out["bbox"].to_pylist() == ours_declared["bbox"].to_pylist()

    # Moving a secondary leaves the primary's undeclared column alone.
    table = _table(SHAPES, covering=None, also=["geom2"])
    out = ops.reproject(table, target_crs="EPSG:3035", geometry_column="geom2")
    assert out["bbox"].to_pylist() == table["bbox"].to_pylist()


def test_the_in_memory_block_describes_the_moved_geometry():
    """``ops.reproject`` hands back a table that pyarrow may write as it is."""
    table = _table(SHAPES, also=["geom2"])
    out = ops.reproject(table, target_crs="EPSG:3035")
    before, after = (_geo(t)["columns"] for t in (table, out))
    moved = shapely.total_bounds([s for s in _shapes(out) if s is not None])
    assert after["geometry"]["bbox"] == list(moved)
    assert after["geometry"]["geometry_types"] == ["Polygon"]
    assert after["geom2"]["bbox"] == before["geom2"]["bbox"]

    # A box over the vertices would not hold a great circle, so none is declared.
    geo = _geo(table)
    geo["columns"]["geometry"]["edges"] = "spherical"
    table = table.replace_schema_metadata({"geo": json.dumps(geo)})
    out = ops.reproject(table, target_crs="EPSG:4269")
    assert "bbox" not in _geo(out)["columns"]["geometry"]


@pytest.mark.parametrize("run", [_in_memory, _file, _stream])
def test_a_box_left_in_the_source_crs_is_named(tmp_path, caplog, run):
    """The geometry declares ``tile``, so an undeclared struct called ``bbox`` keeps its values."""
    table = _table(SHAPES, covering="tile", bbox="tile")
    table = table.append_column("bbox", table["tile"])
    run(table, "EPSG:3035", tmp_path)
    assert "Carrying 'bbox' through unchanged" in caplog.text
    assert "Carrying 'tile'" not in caplog.text
    if run is _in_memory:
        # The primary's own box is still right when only ``geom2`` moves.
        caplog.clear()
        table = _table(SHAPES, covering=None, also=["geom2"])
        ops.reproject(table, target_crs="EPSG:3035", geometry_column="geom2")
        assert "Carrying" not in caplog.text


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


@pytest.mark.parametrize("run", [_in_memory, _file, _file_2_0, _stream])
def test_a_covering_names_only_what_the_rebuilt_column_bounds(tmp_path, run):
    """The rebuilt column has four fields and bounds the moved geometry, not ``geom2``."""
    table = _table(SHAPES, fields=XYZ, also=["geom2"])
    out = run(table, "EPSG:3035", tmp_path)
    columns = _geo(out)["columns"]
    assert columns["geometry"]["covering"]["bbox"] == {f: ["bbox", f] for f in XY}
    assert [field.name for field in out.schema.field("bbox").type] == list(XY)
    assert "covering" not in columns["geom2"]


def _simplify_table(table, directory):
    return ops.simplify(table, 0.1)


def _simplify_file(table, directory):
    pq.write_table(table, directory / "in.parquet")
    simplify_file(str(directory / "in.parquet"), str(directory / "out.parquet"), 0.1)
    return pq.read_table(directory / "out.parquet")


@pytest.mark.parametrize("fields", [XY, XYZ])
@pytest.mark.parametrize("run", [_simplify_table, _simplify_file])
def test_simplify_rebuilds_the_covering_of_its_own_column(tmp_path, run, fields):
    """Simplifying makes no new height, so a Z range still covers its row: it is carried."""
    pytest.importorskip("coarsen")
    # Simplifying flattens the bump on the right edge, so the rebuilt box cannot cover ``geom2``.
    bumped = shapely.Polygon([(0, 0), (10, 0), (10, 4), (10.05, 5), (10, 6), (10, 9), (0, 9)])
    table = _table([bumped, None], fields=fields, also=["geom2"])
    out = run(table, tmp_path)
    assert _shapes(out)[0].bounds == (0, 0, 10, 9)
    assert out["bbox"].to_pylist() == _boxes(_shapes(out), fields).to_pylist()
    columns = _geo(out)["columns"]
    assert columns["geometry"]["covering"]["bbox"] == {f: ["bbox", f] for f in fields}
    assert "covering" not in columns["geom2"]


def _reproject_then_add_bbox(table):
    return table.reproject("EPSG:3035").add_bbox()


def _add_bbox_then_reproject(table):
    return table.add_bbox().reproject("EPSG:3035")


def _reproject_with_the_other_bbox(table):
    boxes = _boxes(_shapes(table.table))
    table = gpio.Table(table.table.append_column("bbox", boxes), geometry_column="geom2")
    return table.reproject("EPSG:3035")


@pytest.mark.parametrize(
    "chain", [_reproject_then_add_bbox, _add_bbox_then_reproject, _reproject_with_the_other_bbox]
)
def test_a_named_geometry_keeps_its_rows_under_a_bbox_filter(tmp_path, chain):
    """With no ``geo`` block, only the Table knows that ``geom2`` is its geometry."""
    near, far = (
        pa.array([shapely.to_wkb(shapely.Point(x + i, y)) for i in range(5)])
        for x, y in ((0, 40), (10, 52))
    )
    table = gpio.Table(pa.table({"geometry": near, "geom2": far}), geometry_column="geom2")
    out, found = tmp_path / "out.parquet", tmp_path / "found.parquet"
    chain(table).write(out)
    assert _geo(pq.read_table(out))["primary_column"] == "geom2"
    moved = [shapely.from_wkb(v) for v in pq.read_table(out)["geom2"].to_pylist()]
    window = tuple(shapely.total_bounds(moved))
    extract(str(out), str(found), bbox=",".join(map(str, window)))
    assert pq.read_metadata(found).num_rows == 5
    assert gpio.read(out).extract(bbox=window).num_rows == 5


@pytest.mark.parametrize("target", ["geom2", "unlisted"])
def test_add_bbox_takes_the_column_from_the_geometry_that_declared_it(tmp_path, target):
    """The Table's own geometry gets the one ``bbox``, so ``geometry`` may not prune on it."""
    points = [shapely.Point(i, 40) for i in range(5)]
    other = pa.array([shapely.to_wkb(shapely.Point(10 + i, 52)) for i in range(5)])
    table = _table(points).append_column("unlisted", other)
    if target == "geom2":
        geo = _geo(table)
        geo["columns"]["geom2"] = {"encoding": "WKB", "geometry_types": []}
        table = table.rename_columns(["bbox", "geometry", "geom2"])
        table = table.replace_schema_metadata({"geo": json.dumps(geo)})
    out = tmp_path / "out.parquet"
    gpio.Table(table, geometry_column=target).add_bbox().write(out)
    for name, window in {"geometry": (0, 40, 4, 40), target: (10, 52, 14, 52)}.items():
        found = gpio.Table(pq.read_table(out), geometry_column=name).extract(bbox=window)
        assert found.num_rows == 5, name


@pytest.mark.parametrize("source", ["-", "in.parquet"])
def test_add_bbox_declares_the_new_column_once(tmp_path, monkeypatch, source):
    stream = io.BytesIO()
    table = _table(SHAPES, also=["geom2"])
    with pa.ipc.new_stream(stream, table.schema) as writer:
        writer.write_table(table)
    stream.seek(0)
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(stream))
    pq.write_table(table, tmp_path / "in.parquet")
    source = source if source == "-" else str(tmp_path / source)
    add_bbox_column(source, str(tmp_path / "out.parquet"), force=True)
    columns = _geo(pq.read_table(tmp_path / "out.parquet"))["columns"]
    assert [name for name, entry in columns.items() if "covering" in entry] == ["geometry"]


@pytest.fixture
def undeclared(tmp_path):
    """A native file with no ``geo`` block, whose second geometry column is in EPSG:3857."""
    path = str(tmp_path / "undeclared.parquet")
    crs = json.dumps(projjson_for_label("EPSG:3857")).replace("'", "''")
    with get_duckdb_connection(load_spatial=True, load_httpfs=False) as con:
        con.execute(
            f"COPY (SELECT ST_Point(10, 52) AS geometry, ST_SetCRS(ST_Point(1e6, 7e6), '{crs}') "
            f"AS geom2) TO {sql_path(path)} (FORMAT parquet, GEOPARQUET_VERSION 'NONE')"
        )
    assert b"geo" not in (pq.read_metadata(path).metadata or {})
    return path


def _authority_codes(source):
    return {
        name: crs and crs["id"]["code"]
        for name in ("geometry", "geom2")
        for crs in [crs_of(source, geometry_column=name)]
    }


def test_a_table_without_metadata_says_its_new_crs(undeclared):
    """The result is what the next call reads, so silence there would mean lon/lat."""
    import geoarrow.pyarrow  # noqa: F401 - keeps the native columns' own types

    out = ops.reproject(pq.read_table(undeclared), target_crs="EPSG:3035")
    assert _authority_codes(out) == {"geometry": 3035, "geom2": 3857}

    plain = pa.table({"geometry": [shapely.to_wkb(shapely.Point(10, 52))]})
    out = ops.reproject(plain, target_crs="EPSG:3035")
    assert crs_of(out, geometry_column="geometry")["id"]["code"] == 3035
    assert _geo(out)["columns"]["geometry"]["bbox"] == pytest.approx([4321000, 3210000] * 2)


@pytest.mark.parametrize("moved", ["geometry", "footprint"])
def test_a_composed_block_keeps_the_primary_the_table_had(tmp_path, moved):
    """``footprint`` is tagged in its field metadata only, and ``bbox`` bounds ``geometry``."""
    wkb = pa.array([shapely.to_wkb(shapely.Point(10, 52))])
    tag = {"ARROW:extension:name": "geoarrow.wkb", "ARROW:extension:metadata": "{}"}
    table = pa.table([wkb], schema=pa.schema([pa.field("footprint", pa.binary(), metadata=tag)]))
    table = table.append_column("geometry", wkb)
    table = table.append_column("bbox", _boxes([shapely.Point(10, 52)]))

    out = ops.reproject(table, target_crs="EPSG:3035", geometry_column=moved)
    gpio.Table(out).write(tmp_path / "out.parquet")
    for geo in (_geo(out), _geo(pq.read_table(tmp_path / "out.parquet"))):
        assert geo["primary_column"] == "geometry"
        # DuckDB refuses to open a file whose block lacks the key.
        assert all("geometry_types" in entry for entry in geo["columns"].values())
        assert [c for c, entry in geo["columns"].items() if entry.get("crs")] == [moved]
    assert [c for c, entry in geo["columns"].items() if "covering" in entry] == ["geometry"]


def test_a_composed_block_says_a_native_primary_is_native(tmp_path):
    import geoarrow.pyarrow as ga

    wkb = pa.array([shapely.to_wkb(shapely.Point(10, 52))])
    table = pa.table({"geometry": ga.as_geoarrow(ga.array(wkb)), "geom2": wkb})
    out = ops.reproject(table, target_crs="EPSG:3035", geometry_column="geom2")
    geo = _geo(out)
    assert {c: entry["encoding"] for c, entry in geo["columns"].items()} == {
        "geometry": "point",
        "geom2": "WKB",
    }
    # Only 1.1 has coordinate structs, and the default write follows the block.
    assert geo["version"] == "1.1.0"
    gpio.Table(out).write(tmp_path / "out.parquet")
    assert _geo(pq.read_table(tmp_path / "out.parquet"))["columns"].keys() == geo["columns"].keys()


def test_a_composed_block_keeps_spherical_edges():
    import geoarrow.pyarrow as ga

    edges = ga.wkb().with_edge_type(ga.EdgeType.SPHERICAL)
    wkb = pa.array([shapely.to_wkb(shapely.box(10, 50, 11, 51))])
    table = pa.table(dict.fromkeys(["geometry", "unmoved"], edges.wrap_array(wkb)))
    columns = _geo(ops.reproject(table, target_crs="EPSG:4269"))["columns"]
    assert {name: column["edges"] for name, column in columns.items()} == {
        "geometry": "spherical",
        "unmoved": "spherical",
    }
    assert "bbox" not in columns["geometry"]


def _run(*args, piped=None):
    command = [sys.executable, "-m", "geoparquet_io.cli.main", *args]
    done = subprocess.run(command, input=piped, capture_output=True)
    assert done.returncode == 0, done.stderr.decode()
    return done.stdout


@pytest.mark.slow
@pytest.mark.parametrize("from_stdin", [False, True])
def test_the_command_after_a_pipe_reads_the_new_crs(tmp_path, undeclared, from_stdin):
    out = str(tmp_path / "out.parquet")
    piped = _run("extract", "geoparquet", undeclared, "-") if from_stdin else None
    source = "-" if from_stdin else undeclared
    piped = _run("convert", "reproject", source, "-", "--dst-crs", "EPSG:3035", piped=piped)
    _run("extract", "geoparquet", "-", out, piped=piped)
    assert _authority_codes(out) == {"geometry": 3035, "geom2": 3857}


def test_a_stream_from_a_file_without_metadata_says_its_new_crs(undeclared, capfdbinary):
    reproject(undeclared, "-", target_crs="EPSG:3035")
    out = pa.ipc.open_stream(capfdbinary.readouterr().out).read_all()
    assert _authority_codes(out) == {"geometry": 3035, "geom2": 3857}
