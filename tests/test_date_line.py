"""Shapes at the date line (longitude +/-180), read from a CRS that is continuous there."""

import json
import math
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely
from click.testing import CliRunner
from hypothesis import example, given, settings
from hypothesis import strategies as st
from pyproj import CRS, Transformer
from shapely.affinity import rotate, translate

from geoparquet_io.api import ops
from geoparquet_io.api.table import Table
from geoparquet_io.cli.main import cli
from geoparquet_io.core.add.kdtree import add_kdtree_column
from geoparquet_io.core.add.quadkey import add_quadkey_column
from geoparquet_io.core.admin_datasets import _admin_input_extent, build_admin_join_query
from geoparquet_io.core.date_line import reproject_sql
from geoparquet_io.core.duckdb_utils import _prepared_query, get_duckdb_connection
from geoparquet_io.core.exceptions import GeometryError
from geoparquet_io.core.index_ops import index_point
from geoparquet_io.core.parquet_writer import WriteOptions
from geoparquet_io.core.process.simplify import simplify_file
from geoparquet_io.core.reproject import _reproject_streaming, reproject

XY = ("xmin", "ymin", "xmax", "ymax")


def _projected(shape, crs, lonlat="OGC:CRS84"):
    """``shape``, whose longitudes may run past +180, in ``crs``, vertex by vertex."""
    move = Transformer.from_crs(lonlat, crs, always_xy=True).transform
    return shapely.transform(
        shape,
        lambda c: np.column_stack([*move(c[:, 0], c[:, 1]), *c[:, 2:].T]),
        include_z=shape.has_z,
    )


def _table(shapes, crs, name="geometry", **declared):
    """A GeoParquet 1.1 table of ``shapes`` as they are, with a declared bbox column."""
    column = {
        "encoding": "WKB",
        "geometry_types": [],
        "crs": CRS.from_user_input(crs).to_json_dict(),
        "covering": {"bbox": {f: ["bbox", f] for f in XY}},
        **declared,
    }
    geo = {"version": "1.1.0", "primary_column": name, "columns": {name: column}}
    boxes = [dict(zip(XY, map(float, s.bounds), strict=True)) for s in shapes]
    return pa.table(
        {
            "bbox": pa.array(boxes, pa.struct([(f, pa.float64()) for f in XY])),
            name: pa.array([shapely.to_wkb(s) for s in shapes], pa.binary()),
        },
        metadata={"geo": json.dumps(geo)},
    )


def _shapes(table):
    return [shapely.from_wkb(v) for v in table["geometry"].to_pylist()]


def _in_memory(table, target, directory):
    return ops.reproject(table, target_crs=target)


def _file(table, target, directory):
    source, out = str(directory / "in.parquet"), str(directory / "out.parquet")
    pq.write_table(table, source)
    reproject(source, out, target_crs=target, overwrite=True)
    return pq.read_table(out)


def _stream(table, target, directory):
    source, out = str(directory / "in.parquet"), str(directory / "out.parquet")
    pq.write_table(table, source)
    _reproject_streaming(source, out, target, None, False, WriteOptions())
    return pq.read_table(out)


def _east(shape):
    """``shape`` with its western parts moved past +180, so both sides meet again."""
    parts = [translate(p, 360) if p.bounds[0] < 0 else p for p in shapely.get_parts(shape)]
    return shapely.unary_union(parts)


WEST_TOUCHING = shapely.box(180, -44, 180.5, -43.5)
CROSSING = shapely.box(179, -44, 181, -42) - shapely.box(179.5, -43.5, 180.5, -42.5)
#: The input, and the geometry type it must come back as.
CASES = [
    (WEST_TOUCHING, "Polygon"),
    (shapely.box(179.5, -44, 180, -43.5), "Polygon"),
    (shapely.box(174, -41, 175, -40), "Polygon"),
    (CROSSING, "MultiPolygon"),
    (shapely.LineString([(181, -44), (180, -43)]), "LineString"),
    # It meets itself, so a cut by GEOS would split it at the crossing too.
    (shapely.LineString([(179, -44), (181, -43), (181, -44), (179, -43)]), "MultiLineString"),
    (shapely.Polygon([(179, -44, 1), (181, -44, 2), (181, -42, 3)]), "MultiPolygon Z"),
    (shapely.MultiPolygon([shapely.box(179, -17, 180, -16), WEST_TOUCHING]), "MultiPolygon"),
]


@pytest.mark.parametrize("crs", ["EPSG:2193", "EPSG:3832"])
def test_reproject_keeps_shapes_whole_at_the_date_line(tmp_path, crs):
    table = _table([_projected(s, crs) for s, _ in CASES], crs, orientation="counterclockwise")
    for run in (_in_memory, _file, _stream):
        out = run(table, "EPSG:4326", tmp_path)
        shapes = _shapes(out)
        for (source, kind), shape in zip(CASES, shapes, strict=True):
            where = f"{run.__name__}: {shape}"
            assert shape.geom_type + (" Z" if shape.has_z else "") == kind, where
            assert shape.is_valid, where
            assert shapely.hausdorff_distance(_east(shape), source) < 1e-6, where
        west, east = shapes[0].bounds, shapes[1].bounds
        assert (west[0], east[2]) == (-180, 180), run
        rings = [p.exterior for s in shapes for p in shapely.get_parts(s) if s.area]
        assert all(ring.is_ccw for ring in rings), run
        assert len(shapes[5].geoms) == 3, run
        assert shapes[5].geoms[0].coords[0] == pytest.approx((179, -44)), run  # same direction
        assert shapely.get_coordinates(shapes[6], include_z=True)[:, 2].min() == 1, run

        assert [tuple(b[f] for f in XY) for b in out["bbox"].to_pylist()] == [
            s.bounds for s in shapes
        ], run
        column = json.loads(out.schema.metadata[b"geo"])["columns"]["geometry"]
        assert set(column.get("geometry_types") or {k for _, k in CASES}) == {k for _, k in CASES}
        if "bbox" in column:
            assert column["bbox"][:1] + column["bbox"][-2:-1] in ([-180, 180], [-180, -40]), run
    prj = CRS("EPSG:4326").to_wkt("WKT1_ESRI").replace("0.0174532925199433", "0.0174532925")
    assert shapely.equals_exact(_shapes(_in_memory(table, prj, tmp_path)), shapes, 1e-6).all()


def test_what_the_date_line_rule_leaves_alone(tmp_path):
    """Real world-wide shapes, polygons without an area, lon/lat input, and edges on the sphere."""
    for crs, ends in (
        ("EPSG:2193", ([179.9, -44], [180.1, -44])),
        ("EPSG:3413", ([0, 90], [0, 89])),
    ):
        flat = _projected(shapely.Polygon([*ends, ends[0], ends[0]]), crs)
        [shape] = _shapes(ops.reproject(_table([flat], crs)))
        assert shape.area == 0 and shapely.get_coordinates(shape)[1, 1] == pytest.approx(ends[1][1])
    x = 20037508.342789244
    world = shapely.box(-x, -x, x, x)
    wide = _projected(shapely.box(-170, -80, 170, 80), "EPSG:3857")
    # Rounded outwards, so its west side reads as +179.99999999; one long side is a single edge.
    e, n = 20037508.3428, 1e7
    rounded = shapely.Polygon([(-e, -n), (0, -n), (e, -n), (e, n), (-e, n)])
    # Rounded outwards to the metre; the whole world of a CRS centred elsewhere; and an edge over
    # a gap between the lobes of an interrupted CRS, where nothing can be transformed.
    out = _shapes(ops.reproject(_table([shapely.box(-20037509, -n, 20037509, n)], "EPSG:3857")))
    assert (out[0].geom_type, out[0].bounds[::2]) == ("Polygon", (-180, 180))
    for middle in ([], [(0, 0)]):
        equator = shapely.LineString([(-20037509, 0), *middle, (20037509, 0)])
        out = _shapes(ops.reproject(_table([equator], "EPSG:3857")))
        assert (out[0].geom_type, out[0].bounds[::2]) == ("LineString", (-180, 180))
    centred = shapely.Polygon([(-e, -n), (0, -n), (e, -n), (e, n), (0, n), (-e, n)])
    out = _shapes(ops.reproject(_table([centred], "EPSG:3832")))
    assert out[0].area == pytest.approx(360 * (out[0].bounds[3] - out[0].bounds[1]))
    lobes = shapely.box(-60, -50, 30, -10)
    out = _shapes(ops.reproject(_table([_projected(lobes, "ESRI:54052")], "ESRI:54052")))
    assert shapely.equals_exact(out[0], lobes, tolerance=1e-6)
    # Two lands far apart, wide enough to look at: their collection stays one.
    lands = shapely.GeometryCollection(
        [shapely.box(-100, 30, -90, 40), shapely.box(135, 30, 140, 40)]
    )
    out = _shapes(ops.reproject(_table([_projected(lands, "EPSG:3857")], "EPSG:3857")))
    assert out[0].geom_type == "GeometryCollection"
    # A CRS of the Moon, whose poles no CRS of the Earth can place.
    crater = shapely.box(10, 10, 12, 12)
    moon = _table([_projected(crater, "IAU_2015:30110", "IAU_2015:30100")], "IAU_2015:30110")
    out = _shapes(ops.reproject(moon, target_crs="IAU_2015:30100"))
    assert shapely.equals_exact(out[0], crater, tolerance=1e-6)
    torn = shapely.Polygon([(179.5, -44), (-179.5, -44), (-179.5, -43), (179.5, -43)])
    for run in (_in_memory, _file, _stream):
        out = _shapes(run(_table([world, wide, rounded], "EPSG:3857"), "EPSG:4326", tmp_path))
        assert [s.geom_type for s in out] == ["Polygon"] * 3, run
        assert [s.bounds[0] for s in out] == pytest.approx([-180, -170, -180]), run
        assert [s.bounds[2] for s in out] == pytest.approx([180, 170, 180]), run
        out = _shapes(run(_table([torn], "OGC:CRS84"), "EPSG:4326", tmp_path))
        assert shapely.equals_exact(out[0], torn), run
        sphere = _table([_projected(WEST_TOUCHING, "EPSG:2193")], "EPSG:2193", edges="spherical")
        assert _shapes(run(sphere, "EPSG:4326", tmp_path))[0].bounds[2] == pytest.approx(180), run


#: World CRSs that are not centred on Greenwich, so that countries cross their edges.
ELSEWHERE = ["EPSG:3832", "EPSG:3395", "EPSG:8858", "EPSG:8859"] + [
    f"+proj={name} +lon_0={middle} +type=crs"
    for name, middle in (
        ("robin", 150),
        ("eqearth", 180),
        ("merc", 180),
        ("eqc", -100),
        ("cea", -90),
    )
]


def test_only_a_suspect_row_pays_for_the_repair(tmp_path, monkeypatch):
    """Its plan costs 0.1 to over 1 second, so points and ordinary shapes must never ask for it."""
    repaired, planned = [], []

    @contextmanager
    def watched(sql):
        planned.append(sql)
        with _prepared_query(sql) as (con, name):
            # "EXECUTE name('<hex> <hex>')" has one space for each shape.
            watch = SimpleNamespace(
                execute=lambda q: repaired.append(q.count(" ")) or con.execute(q)
            )
            yield watch, name

    monkeypatch.setattr("geoparquet_io.core.duckdb_utils._prepared_query", watched)
    assert len(reproject_sql("geometry", "EPSG:2193", "EPSG:4326")) < 2_000
    shapes = [shapely.Point(180, -40), shapely.Point(174, -41), shapely.box(174, -41, 175, -40)]
    # Repeated values make the column of the file a dictionary, which DuckDB reads as a whole.
    ordinary = [_projected(s, "EPSG:2193") for s in shapes] * 20
    for run in (_in_memory, _file, _stream):
        run(_table(ordinary, "EPSG:2193"), "EPSG:4326", tmp_path)
        assert repaired == planned == [], run
        run(
            _table([*ordinary, _projected(CROSSING, "EPSG:2193")], "EPSG:2193"),
            "EPSG:4326",
            tmp_path,
        )
        assert repaired == [1], run
        repaired.clear()
        planned.clear()


#: gpio, whose repair query itself tells that it runs: a signal just before it proves nothing.
_TELLING = """
import signal

from geoparquet_io.cli.main import cli
from geoparquet_io.core import duckdb_utils

def tell(shapes: str) -> str:
    print("repairing", flush=True)
    return shapes

def telling(sql):
    con = duckdb_utils.get_duckdb_connection()
    duckdb_utils.register_shared_function(con, "tell", tell, side_effects=True)
    return real(sql.replace("$1::VARCHAR", "tell($1::VARCHAR)"))

real, duckdb_utils._prepared_query = duckdb_utils._prepared_query, telling
signal.signal(signal.SIGINT, signal.default_int_handler)
cli()
"""


@pytest.mark.slow
@pytest.mark.skipif(sys.platform == "win32", reason="SIGINT to a child is POSIX only")
def test_ctrl_c_during_the_repair_ends_gpio(tmp_path):
    """DuckDB 1.5 waited forever at exit for the connection of the interrupted repair."""
    source, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    # Each query takes 2,048 of them, and some 0.2 seconds.
    pq.write_table(_table([_projected(CROSSING, "EPSG:2193")] * 20_000, "EPSG:2193"), source)
    command = [sys.executable, "-c", _TELLING, "convert", "reproject", str(source), str(out)]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as proc:
        try:
            # Not in the first one: DuckDB then imports pandas, which can swallow the signal.
            repairs = (line for line in proc.stdout if line.strip() == b"repairing")
            assert next(repairs, None) and next(repairs, None)
            proc.send_signal(signal.SIGINT)
            output = proc.communicate(timeout=60)[0].decode()
        finally:
            proc.kill()
    assert proc.returncode > 0, output
    assert "nterrupt" in output
    assert not out.exists()


def test_countries_come_back_from_a_crs_centred_elsewhere():
    """Projected vertex by vertex, as ogr2ogr does, a country that crosses the edge of the CRS has
    edges as long as the world there. They say nothing about the country.
    """
    path = Path(__file__).parent / "data" / "date_line_countries.geojson"  # Natural Earth
    features = json.loads(path.read_text(encoding="utf-8"))["features"]
    countries = [shapely.geometry.shape(f["geometry"]) for f in features]
    for crs in ELSEWHERE:
        back = _shapes(ops.reproject(_table([_projected(c, crs) for c in countries], crs)))
        for feature, country, shape in zip(features, countries, back, strict=True):
            where = (crs, feature["properties"]["name"])
            assert shape.is_valid, where
            assert shape.symmetric_difference(country).area < 1e-6 * country.area, where


#: Names the SQL of the rule gives to lambda parameters, also in another case: a file is a table of
#: that name to DuckDB, and there ``c.x`` is its column ``x``.
NAMES = ["c", "C", "o", "n", "d", "t", "q", "io", "pc", "rg", "RG", "g", "h"]


def _hostile(shapes, crs, name, row):
    """A table with the columns the SQL reads as fields, and a struct column ``name`` of them."""
    table = _table(shapes, crs, name="geom")
    columns = {field: [value] * len(shapes) for field, value in row.items()}
    columns.setdefault(name, [row] * len(shapes))
    return pa.table(
        {**{c: table[c] for c in table.column_names}, **columns}, metadata=table.schema.metadata
    )


def test_the_name_of_a_file_or_column_changes_nothing(tmp_path):
    shapes = [_projected(s, "EPSG:2193") for s in (WEST_TOUCHING, CROSSING)]
    expected = _in_memory(_table(shapes, "EPSG:2193", name="geom"), "EPSG:4326", tmp_path)["geom"]
    (tmp_path / "out").mkdir()
    out = str(tmp_path / "out" / "out.parquet")
    row = {"x": 1.0, "y": 2.0, "i": 1, "k": 3, "v": 4.0, "g": 5.0, "lo": 6.0}
    for name in NAMES:
        source = str(tmp_path / f"{name}.parquet")
        pq.write_table(_hostile(shapes, "EPSG:2193", name, row), source)
        reproject(source, out, target_crs="EPSG:4326", overwrite=True)
        assert pq.read_table(out)["geom"].to_pylist() == expected.to_pylist(), name


def test_a_missing_height_at_the_date_line_is_no_error():
    """It is a NaN in WKB, which WKT cannot say."""
    nan = math.nan
    rings = [[(x, -44, nan), (181, -44, nan), (181, -42, 1)] for x in (179, 180)]
    shapes = [shapely.Polygon(ring) for ring in rings] + [shapely.LineString(rings[0])]
    out = _shapes(ops.reproject(_table([_projected(s, "EPSG:2193") for s in shapes], "EPSG:2193")))
    assert [s.geom_type for s in out] == ["MultiPolygon", "Polygon", "MultiLineString"]
    for shape, result in zip(shapes, out, strict=True):
        assert shapely.hausdorff_distance(_east(shapely.force_2d(result)), shape) < 1e-6
    assert shapely.get_coordinates(out[1], include_z=True)[:, 2] == pytest.approx(
        [nan, nan, 1, nan], nan_ok=True
    )


def test_a_hole_beside_a_long_edge_stays_in_its_shell():
    """Projected, such an edge bulges, so the hole can begin west of every vertex of the shell."""
    shell = _projected(shapely.box(179, -47, 181, -34), "EPSG:2193")
    middle = _projected(shapely.LineString([(179, -47), (179, -34)]), "EPSG:2193").centroid
    hole = shapely.box(middle.x + 300, middle.y - 500, middle.x + 50000, middle.y + 500)
    assert shell.contains(hole)
    with_hole, whole = _shapes(ops.reproject(_table([shell - hole, shell], "EPSG:2193")))
    assert with_hole.is_valid
    assert whole.area - with_hole.area == pytest.approx(0.0046, abs=1e-4)


def test_time_grows_with_the_vertices_and_not_their_square():
    """Once this took almost a minute, and now it takes about a second."""
    turns = np.linspace(0, 2 * math.pi, 15_000, endpoint=False)
    circle = np.column_stack([np.cos(turns), np.sin(turns)])
    started = time.monotonic()
    for shell, crs in (
        (
            _projected(
                shapely.Polygon(circle + (180, -44), [circle / 2 + (180, -44)]), "EPSG:2193"
            ),
            "EPSG:2193",
        ),
        (shapely.Polygon(circle * 1e6), "EPSG:3413"),
    ):
        [result] = _shapes(ops.reproject(_table([shell], crs)))
        assert result.is_valid and result.bounds[::2] == (-180, 180)
    assert time.monotonic() - started < 10


@pytest.mark.parametrize("crs", ["EPSG:2193", "EPSG:3413"])
def test_time_does_not_grow_with_vertices_times_holes(crs):
    """As in an ice extent made from a raster. Once each took over 20 seconds, and now 1."""
    size = 60  # holes each way
    turns = np.linspace(0, 2 * math.pi, 4_000 if crs == "EPSG:3413" else 60_000, endpoint=False)
    shell = np.column_stack([np.cos(turns), np.sin(turns)])
    steps = (np.arange(size) + 0.3) / size * 1.2 - 0.6
    squares = [(x, y, x + 0.4 / size, y + 0.4 / size) for x in steps for y in steps]
    holes = [shapely.box(*square).exterior.coords for square in squares]
    shape = shapely.Polygon(shell, holes)
    if crs == "EPSG:3413":
        source = shapely.transform(shape, lambda c: c * 1e6)
    else:
        source = _projected(translate(shape, 180, -44), crs)
    table = _table([source, shapely.Polygon(source.exterior)], crs)
    started = time.monotonic()
    result, whole = _shapes(ops.reproject(table))
    assert time.monotonic() - started < 10
    assert result.is_valid
    assert sum(len(p.interiors) for p in shapely.get_parts(result)) > size**2 - 2 * size
    assert result.area < whole.area
    if crs == "EPSG:2193":
        assert whole.area - result.area == pytest.approx(size**2 * (0.4 / size) ** 2)


POLAR = {"EPSG:3031": -90, "EPSG:3413": 90, "EPSG:3995": 90, "EPSG:32661": 90}


@st.composite
def _at_a_pole(draw):
    """A polygon around the origin, with the pole inside, on a corner, on an edge or in a hole."""
    size = draw(st.floats(1e3, 2e6))
    radii = draw(st.lists(st.floats(0.5, 1), min_size=5, max_size=12))
    turns = [2 * math.pi * i / len(radii) for i in range(len(radii))]
    star = shapely.Polygon(
        [
            (size * r * math.cos(a), size * r * math.sin(a))
            for r, a in zip(radii, turns, strict=True)
        ]
    )
    half = shapely.box(-2 * size, 0, 2 * size, 2 * size)
    quarter = shapely.box(0, 0, 2 * size, 2 * size)
    beside = shapely.box(0.1 * size, 0.1 * size, 0.2 * size, 0.2 * size)
    around = shapely.box(-0.2 * size, -0.1 * size, 0.1 * size, 0.2 * size)
    shape = draw(
        st.sampled_from(
            [
                star,
                star - beside,
                star - around,
                star & half,
                star & quarter,
                star - quarter,
                star - shapely.box(0, 0, 0.3 * size, 0.3 * size),
                star - shapely.box(-0.1 * size, 0, 0.1 * size, 0.2 * size),
            ]
        )
    )
    return rotate(shape, draw(st.floats(0, 360)), origin=(0, 0)).segmentize(size / 60)


@settings(max_examples=40, deadline=None)
@given(crs=st.sampled_from(sorted(POLAR)), shapes=st.lists(_at_a_pole(), min_size=1, max_size=4))
def test_a_polygon_at_a_pole_has_an_edge_along_it(crs, shapes):
    """It covers the points it covered, and no others."""
    move = Transformer.from_crs("OGC:CRS84", crs, always_xy=True).transform
    shapes = [translate(s, *move(0, POLAR[crs])) for s in shapes]
    out = _shapes(ops.reproject(_table(shapes, crs)))
    back = Transformer.from_crs(crs, "OGC:CRS84", always_xy=True).transform
    for shape, result in zip(shapes, out, strict=True):
        assert result.is_valid
        assert -180 <= result.bounds[0] and result.bounds[2] <= 180
        assert all(p.exterior.is_ccw for p in shapely.get_parts(result))
        west, south, east, north = shape.bounds
        x, y = np.meshgrid(np.linspace(west, east, 25), np.linspace(south, north, 25))
        points = shapely.points(x.ravel(), y.ravel())
        clear = shapely.distance(points, shape.boundary) > 0.02 * (east - west)
        # A point at longitude 180 is on the cut, not within a piece.
        inside = shapely.intersects_xy(result, *back(x.ravel(), y.ravel()))
        assert (inside == shapely.contains(shape, points))[clear].all()


def test_a_polar_grid_converts_and_only_an_impossible_ring_is_refused(tmp_path):
    source, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    size = 1e6
    steps = range(-2, 2)
    grid = [
        shapely.box(x * size, y * size, (x + 1) * size, (y + 1) * size)
        for x in steps
        for y in steps
    ]
    pq.write_table(_table(grid, "EPSG:3413"), source)
    command = ["convert", "reproject", str(source), str(out), "--overwrite"]
    assert CliRunner().invoke(cli, command).exit_code == 0
    cells = _shapes(pq.read_table(out))
    assert sum(c.bounds[3] == 90 for c in cells) == 4
    # Together they are the whole cap: nothing is missing, and no two overlap.
    cap = shapely.unary_union(cells)
    assert cap.is_valid and cap.bounds[::2] == (-180, 180)
    assert cap.area == pytest.approx(sum(c.area for c in cells))
    # Heights stay, and the pole has its own.
    corner = shapely.Polygon([(0, 0, 7), (size, 0, 2), (size, size, 3)])
    [corner] = _shapes(ops.reproject(_table([corner], "EPSG:3413")))
    assert {(y, z) for _, y, z in corner.exterior.coords if y == 90} == {(90, 7)}

    # Its ring may be at the pole twice, but not go around it twice.
    east, west = (shapely.Polygon([(0, 0), (x, x), (x, -x)]) for x in (size, -size))
    bow = shapely.Polygon([*east.exterior.coords, *west.exterior.coords[1:]])
    east, west, bow = _shapes(ops.reproject(_table([east, west, bow], "EPSG:3413")))
    assert bow.is_valid and bow.area == pytest.approx(east.area + west.area)
    twice = [(size * (1 + i) * math.cos(i), size * (1 + i) * math.sin(i)) for i in range(13)]
    pq.write_table(_table([shapely.Polygon(twice)], "EPSG:3413"), source)
    out.unlink()
    for command in (
        ["convert", "reproject", str(source), str(out)],
        ["convert", "geojson", str(source), "--no-repair-geometry"],
    ):
        result = CliRunner().invoke(cli, command)
        assert (result.exit_code, type(result.exception)) == (1, SystemExit)
        assert "its ring goes around the world" in result.output
    assert not out.exists()
    # The message says where the polygon is, to find its row.
    with pytest.raises(
        GeometryError, match=r"its ring goes around the world.* ymax\): -92\d{5}\.\d+, -11"
    ):
        ops.reproject(pq.read_table(source))
    # One wider than the world is the world.
    x = 20037508.342789244
    east = [i * x for i in (-1, -0.5, 0, 0.5, 1, 1.5)]
    beyond = shapely.Polygon([*((e, 0) for e in east), *((e, 1e6) for e in reversed(east))])
    [beyond] = _shapes(ops.reproject(_table([beyond], "EPSG:3857")))
    assert (beyond.geom_type, beyond.bounds[::2]) == ("Polygon", (-180, 180))
    # A point has no ring, and stays a point.
    [point] = _shapes(ops.reproject(_table([shapely.Point(0, 0)], "EPSG:3031")))
    assert point.geom_type == "Point" and point.y == -90
    # A polygon smaller than the tolerance at the pole is not lost.
    [tiny] = _shapes(ops.reproject(_table([shapely.box(0, 0, 0.006, 0.006)], "EPSG:3031")))
    assert len(tiny.exterior.coords) == 5
    # Where a pole is a line, a vertex there has a longitude of its own.
    tip = shapely.Polygon([(30, 90), (20, 80), (40, 80)])
    [result] = _shapes(ops.reproject(_table([_projected(tip, "EPSG:4087")], "EPSG:4087")))
    assert shapely.equals_exact(result, tip, tolerance=1e-9)


def test_a_polygon_from_pole_to_pole_comes_back():
    """In a CRS where both poles are points, as in a grid of time zones."""
    world = shapely.box(-180, -90, 180, 90)
    shapes = [shapely.box(0, -90, 6, 90), shapely.box(-180, -90, -174, 90), world]
    shapes += [shapely.box(-100, -90, 130, 90), world - shapely.box(20, -50, 60, 90)]
    shapes.append(shapely.box(-180, 60, 180, 90))
    shapes = [s.segmentize(5) for s in shapes]
    # Its middle meridian is straight, so one edge can run from pole to pole.
    for east in (90, -90):
        shapes.append(shapely.Polygon([(0, 90), (0, -90), *((east, y) for y in range(-85, 90, 5))]))
    back = _shapes(
        ops.reproject(_table([_projected(s, "ESRI:54008") for s in shapes], "ESRI:54008"))
    )
    shapes[-2:] = shapely.box(0, -90, 90, 90), shapely.box(-90, -90, 0, 90)
    for shape, result in zip(shapes, back, strict=True):
        assert result.is_valid and result.symmetric_difference(shape).area < 1e-6


def test_a_pole_that_proj_scatters_is_still_one_point():
    """By 0.2 to 2 metres, in an oblique equal-area CRS. Once, the polygon reached the other pole."""
    for middle, unit in ((-65, "m"), (-65, "km"), (-65, "us-ft"), (65, "m"), (52, "m")):
        crs = CRS(f"+proj=laea +lat_0={middle} +lon_0=80 +units={unit} +type=crs")
        metre = crs.axis_info[0].unit_conversion_factor
        place = Transformer.from_crs(crs.geodetic_crs, crs, always_xy=True).transform
        side = 300_000 / metre
        around = shapely.box(-side / 2, -side / 3, side / 2, side * 2 / 3).segmentize(side / 50)
        beside = shapely.box(200 / metre, -side / 2, side, side / 2).segmentize(side / 50)
        corner = shapely.box(0, 0, side, side).segmentize(side / 50)
        shapes = [translate(shape, *place(0, -90)) for shape in (around, beside)]
        shapes += [translate(corner, *place(lon, -90)) for lon in range(0, 360, 30)]
        wedges = [[(lon, -90), (140, -87), (170, -87)] for lon in range(0, 360, 30)]
        shapes += [shapely.Polygon([place(*at) for at in w]).segmentize(side / 20) for w in wedges]
        around, beside, *corners = _shapes(ops.reproject(_table(shapes, crs.to_wkt())))
        assert shapely.is_valid([around, beside, *corners]).all()
        assert around.bounds[:3] == (-180, -90, 180) and around.bounds[3] < -80
        assert -90 < beside.bounds[1] < beside.bounds[3] < -80
        assert all(c.bounds[1] == -90 and c.bounds[3] < -75 for c in corners)


def test_an_edge_through_a_pole_between_curved_meridians_gets_its_edge_there():
    """Its ends are a little under 180 degrees of longitude apart."""
    x, y = Transformer.from_crs("EPSG:4258", "EPSG:3035", always_xy=True).transform(10, 90)
    shapes = [
        translate(rotate(shapely.box(0, -low, side, side - low), turn, origin=(0, 0)), x, y)
        for side, low, turn in ((307_000, 92_100, 169), (8_000, 6_400, 175))
    ]
    pole = shapely.LineString([(-180, 90), (180, 90)])
    for shape in _shapes(ops.reproject(_table(shapes, "EPSG:3035"))):
        assert shape.intersection(pole).length == pytest.approx(180, abs=1)


def test_a_ring_around_one_pole_may_come_nearer_the_other():
    crs = CRS("+proj=laea +lat_0=50 +lon_0=10 +type=crs")
    circle = shapely.Point(0, 0).buffer(10_500_000, 90)  # a radius of 111 degrees
    [shape] = _shapes(ops.reproject(_table([circle], crs.to_wkt())))
    assert shape.is_valid
    assert shapely.intersects_xy(shape, [10, 0, 0], [50, 89.9, -89.9]).tolist() == [
        True,
        True,
        False,
    ]


def test_geojson_from_a_projected_file_is_whole_at_the_date_line(tmp_path):
    """The path PMTiles input takes too."""
    source, out = tmp_path / "in.parquet", tmp_path / "out.geojson"
    crs = "EPSG:2193"
    # Named like a variable of the mending SQL, which must not hide the column.
    pq.write_table(_table([_projected(s, crs) for s, _ in CASES[:5]], crs, name="fs"), source)
    command = ["convert", "geojson", str(source)]
    streamed = CliRunner().invoke(cli, [*command, "--no-rs"])
    written = CliRunner().invoke(cli, [*command, str(out)])
    assert (streamed.exit_code, written.exit_code) == (0, 0), streamed.output + written.output
    lines = [json.loads(line) for line in streamed.stdout.splitlines() if line.startswith("{")]
    for features in (lines, json.loads(out.read_text())["features"]):
        for (shape, kind), feature in zip(CASES[:5], features, strict=True):
            result = shapely.geometry.shape(feature["geometry"])
            assert result.geom_type == kind
            assert shapely.hausdorff_distance(_east(result), shape) < 1e-6


@pytest.mark.parametrize("crs", ["EPSG:2193", "auto-utm"])
def test_simplify_in_a_projected_crs_keeps_lonlat_whole(tmp_path, crs):
    pytest.importorskip("coarsen")
    split = shapely.MultiPolygon(
        [shapely.box(179, -17, 180, -16), shapely.box(-180, -17, -179, -16)]
    )
    west = translate(WEST_TOUCHING, -360)
    table = _table([split, west], "OGC:CRS84")
    source, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    pq.write_table(table, source)
    simplify_file(str(source), str(out), 5.0, simplify_crs=crs)
    for result in (ops.simplify(table, 5.0, simplify_crs=crs), pq.read_table(out)):
        assert shapely.equals_exact(_shapes(result), [split, west], tolerance=1e-6).all()
        assert result["bbox"][1].as_py()["xmax"] == pytest.approx(-179.5)
    # A coverage starts the rings at other vertices.
    options = {"simplify_crs": "EPSG:3571", "coverage": True}
    [kept] = _shapes(ops.simplify(_table([split], "OGC:CRS84"), 5.0, **options))
    assert kept.is_valid and kept.equals_exact(split, 1e-6, normalize=True)
    # Without the topology GEOS merges the halves, and may start the ring at another vertex.
    for turn in range(4):
        halves = [
            [*c[turn:-1], *c[: turn + 1]] for c in (g.exterior.coords[:] for g in split.geoms)
        ]
        turned = shapely.MultiPolygon([shapely.Polygon(c) for c in halves])
        options = {"simplify_crs": "EPSG:32660", "preserve_topology": False}
        assert ops.simplify(_table([turned], "OGC:CRS84"), 10.0, **options).num_rows == 1
    # In a CRS whose own edge is at 30 degrees west, and that has one place for -180 and +180.
    ring = [(x, -40) for x in (-180, -90, 0, 90, 180)]
    world = shapely.Polygon([*ring, *((x, 40) for x, _ in reversed(ring))])
    wide = [shapely.box(-180, -40, 100, 40), shapely.box(-100, -40, 180, 40), world]
    wide += [split, shapely.LineString([(-180, -20), (-180, -10)]), shapely.Point(-180, -20)]
    wide.append(shapely.MultiPolygon([shapely.box(-180, 50, 100, 60), *split.geoms]))
    # A part whose vertices share their places with the split, a collection, and a near miss.
    wide.append(shapely.MultiPolygon([shapely.box(-100, -17, 180, -16), split.geoms[1]]))
    wide.append(shapely.GeometryCollection([split]))
    wide.append(shapely.box(-179.99999999999997, -17, -179, -16))
    wide.append(shapely.MultiLineString([[(175, 0), (180, 0)], [(-180, 0), (-120, 0), (10, 0)]]))
    wide.append(shapely.Polygon([(179, -44), (-179, -44), (-179, -42), (179, -42)]))
    for edges in ({}, {"edges": "spherical"}):
        kept = ops.simplify(_table(wide, "OGC:CRS84", **edges), 5.0, simplify_crs="EPSG:3832")
        assert shapely.equals_exact(_shapes(kept), wide, tolerance=1e-6).all()
    # A ring around the pole whose first vertex is dropped starts at its last one, at -180.
    for gap, top, step, tolerance in ((0.01, 60.5, 45, 300), (0.5, 60.1, 90, 30_000)):
        xs = range(-180 + step, 180, step)
        south, north = ([(x, y) for x in xs] for y in (60, top))
        ring = [
            (gap - 180, 60),
            *south,
            (180, 60),
            (180, top),
            *north[::-1],
            (-180, top),
            (-180, 60),
        ]
        rows = _table([shapely.Polygon(ring), split], "OGC:CRS84")
        band, other = _shapes(ops.simplify(rows, tolerance, simplify_crs="EPSG:3413"))
        # With 30 km the corner at +180 goes too. Then the band tears, and its neighbor does not.
        assert band.is_valid or tolerance == 30_000
        assert [g.bounds[::2] for g in other.geoms] == [(179, 180), (-180, -179)]
    # Longitudes past +/-180 come back wrapped, and the vertices on it with them.
    past = _table([shapely.box(x, -45, x + 10, -40) for x in (-190, 180)], "OGC:CRS84")
    west, east = _shapes(ops.simplify(past, 5.0, simplify_crs="EPSG:3832"))
    assert west.bounds == pytest.approx((170, -45, 180, -40))
    assert east.bounds == pytest.approx((-180, -45, -170, -40))
    # One that crosses 180 tears, as it always did, but it is no error beside another shape there.
    across = shapely.Polygon([(170, -45), (180, -50), (190, -45), (180, -40)])
    rows = _table([across, split], "OGC:CRS84")
    assert _shapes(ops.simplify(rows, 5.0, simplify_crs="EPSG:3832"))[1].bounds[::2] == (-180, 180)
    # In metres, 180 is a place like any other.
    metres = [shapely.box(150, 0, 180, 30), shapely.box(500_000, 0, 500_030, 30)]
    kept = ops.simplify(_table(metres, "EPSG:3857"), 1.0, simplify_crs="EPSG:32631")
    assert shapely.equals_exact(_shapes(kept), metres, tolerance=1e-6).all()


@st.composite
def _near_the_date_line(draw):
    """A star-shaped polygon around a point near +/-180, perhaps with a hole."""
    x, y = draw(st.tuples(st.floats(174, 186), st.floats(-72, -40)))
    radii = draw(st.lists(st.floats(0.5, 8), min_size=3, max_size=12))
    turns = [2 * math.pi * i / len(radii) for i in range(len(radii))]
    shell, hole = (
        [
            (x + s * r * math.cos(a), y + s * r * math.sin(a))
            for r, a in zip(radii, turns, strict=True)
        ]
        for s in (1, 0.3)
    )
    return shapely.Polygon(shell, [hole] if draw(st.booleans()) else [])


def test_rounding_to_the_centimetre_far_north_leaves_no_sliver():
    """There a centimetre is many times more longitude than at the equator."""
    lats = np.linspace(80, 89, 60)
    shapes = [shapely.Polygon([(180, y), (181, y), (180, y + 0.1)]) for y in lats]
    sources = [shapely.transform(_projected(s, "EPSG:3572"), lambda c: c.round(2)) for s in shapes]
    out = _shapes(ops.reproject(_table(sources, "EPSG:3572")))
    assert {s.geom_type for s in out} == {"Polygon"}
    assert max(s.bounds[2] for s in out) < -178


@settings(max_examples=20, deadline=None)
@given(
    crs=st.sampled_from(["EPSG:2193", "EPSG:3832", "EPSG:3994", "EPSG:3031"]),
    shapes=st.lists(_near_the_date_line(), min_size=1, max_size=8),
    centimetres=st.booleans(),
)
@example("EPSG:2193", [CROSSING, WEST_TOUCHING], True)
def test_a_shape_near_the_date_line_comes_back_the_same(crs, shapes, centimetres):
    sources = [_projected(shape, crs) for shape in shapes]
    if centimetres:  # as many files are rounded
        sources = [shapely.transform(s, lambda c: c.round(2)) for s in sources]
    out = _shapes(ops.reproject(_table(sources, crs), target_crs="EPSG:4326"))
    for shape, result in zip(shapes, out, strict=True):
        lons = shapely.get_coordinates(result)[:, 0]
        assert -180 <= lons.min() and lons.max() <= 180
        for part in shapely.get_parts(result):
            for ring in (part.exterior, *part.interiors):
                assert np.abs(np.diff(np.array(ring.coords)[:, 0])).max() < 180
        # Straight lon/lat edges between the same vertices: the same region, cut or not.
        same = _east(result) if result.bounds[2] > 0 else translate(result, 360)
        assert same.symmetric_difference(shape).area < 1e-4


#: 3 degrees wide, middle at -179.5, as a file cut at +/-180 holds it.
SPLIT = shapely.MultiPolygon([shapely.box(179, -17, 180, -16), shapely.box(-180, -17, -178, -16)])
#: The same shape, and one that touches, in a CRS that is continuous there; then each middle.
KEYED = [
    (SPLIT, "OGC:CRS84", (-179.5, -16.5)),
    (_projected(shapely.box(179, -17, 182, -16), "EPSG:3832"), "EPSG:3832", (-179.5, -16.5)),
    (_projected(WEST_TOUCHING, "EPSG:2193"), "EPSG:2193", (-179.75, -43.75)),
    (_projected(SPLIT, "EPSG:3857"), "EPSG:3857", (-179.5, -16.5)),
    # NAD83: a shift of the datum moves its vertices off +/-180.
    (translate(SPLIT, 0, 68), "EPSG:4269", (-179.5, 51.5)),
    # Two places that are nearer each other over the Pacific, but not one cut there.
    (shapely.MultiPoint([(-74, 40), (140, 36)]), "OGC:CRS84", (33, 38)),
]


@pytest.mark.parametrize(
    ("index", "size"),
    [("h3", "resolution"), ("s2", "level"), ("a5", "resolution"), ("quadkey", "resolution")],
)
def test_a_cell_key_is_where_the_shape_is(index, size):
    add = getattr(ops, f"add_{index}")
    shapes = [_table([shape], crs) for shape, crs, _ in KEYED]
    points = [_table([shapely.Point(p)], "OGC:CRS84") for _, _, p in KEYED]
    kept = ("bbox", "geometry")
    keys, expected = (
        [add(t, **{size: 6}).drop_columns(kept).to_pylist() for t in side]
        for side in (shapes, points)
    )
    assert keys == expected


def test_the_name_of_a_file_does_not_change_its_keys(tmp_path):
    (tmp_path / "out").mkdir()
    out = str(tmp_path / "out" / "out.parquet")
    for edges in ("planar", "spherical"):
        keys = set()
        for name in ("plain", *NAMES):
            source = str(tmp_path / f"{name}.parquet")
            pq.write_table(_table([SPLIT], "OGC:CRS84", name="geom", edges=edges), source)
            add_quadkey_column(source, out, resolution=6, use_centroid=True, overwrite=True)
            keys |= set(pq.read_table(out)["quadkey"].to_pylist())
        assert len(keys) == 1, edges


def test_other_keys_and_centroids_are_where_the_shape_is(tmp_path):
    """The kd-tree, the admin join, and a polygon that is refused elsewhere."""
    west = [shapely.Point(-105 + i, -16.5) for i in range(6)]
    east = [shapely.Point(-65 + i, -16.5) for i in range(6)]
    source, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    pq.write_table(_table([SPLIT, *west, *east], "OGC:CRS84"), source)
    add_kdtree_column(str(source), str(out), iterations=1, sample_size=None)
    sides = pq.read_table(out)["kdtree_cell"].to_pylist()
    assert sides[0] == sides[1] != sides[-1]
    add_quadkey_column(str(source), str(out), resolution=6, overwrite=True)  # from the bbox
    keys = pq.read_table(out)["quadkey"].to_pylist()
    assert keys[0] == "200020"
    # GeoArrow coordinates are no GEOMETRY to DuckDB, but the bbox still keys them.
    native = tmp_path / "native.parquet"
    Table(_table(west, "OGC:CRS84")).write(native, geoparquet_version="1.1-geoarrow")
    add_quadkey_column(str(native), str(out), resolution=6, overwrite=True)
    assert pq.read_table(out)["quadkey"].to_pylist() == keys[1:7]

    con = get_duckdb_connection(load_spatial=True)
    try:
        con.register("rows", _table([KEYED[2][0]], "EPSG:2193"))
        con.execute(
            "CREATE TEMP TABLE input AS SELECT ST_GeomFromWKB(geometry) AS geometry FROM rows"
        )
        con.execute(
            "CREATE TEMP TABLE admin AS SELECT * FROM (VALUES "
            "('there', ST_MakeEnvelope(-180, -44, -179.6, -43)), "
            "('far', ST_MakeEnvelope(0, -44, 1, -43))) t(code, geometry)"
        )
        query = build_admin_join_query(
            input_relation="input",
            admin_table_ref="admin",
            admin_select_clause="b.code",
            input_geom_col="geometry",
            admin_geom_col="geometry",
            input_bbox_col=None,
            admin_bbox_col=None,
            boundary_columns=["code"],
            source_crs="EPSG:2193",
        )
        assert [row[-1] for row in con.execute(query).fetchall()] == ["there"]
        # The join reads only boundaries that meet this extent.
        extent = _admin_input_extent(con, "input", None, "geometry", "EPSG:2193")
        assert extent[0] == -180

        # Not even one that cannot be drawn in lon/lat is without a key.
        cap = shapely.Polygon([(0, 0), (1, 1), (1, -1), (0, 0), (-1, -1), (-1, 1)]).wkt
        point = index_point(f"ST_GeomFromText('{cap}')", "EPSG:3031")
        assert con.execute(f"SELECT ST_Y({point})").fetchall()[0][0] < -85
        # One without an area is not cut, and its middle is not that of the torn one.
        # DuckDB has no centroid if its area is 0, which for the first ring depends on the CPU.
        west, east = (179.8, -44), (180.1, -44)
        for ring in ([west, east, east], [west, west, east]):
            flat = _projected(shapely.Polygon(ring), "EPSG:2193")
            point = index_point(f"ST_GeomFromText('{flat.wkt}')", "EPSG:2193")
            assert abs(con.execute(f"SELECT ST_X({point})").fetchall()[0][0] or 0) > 179
    finally:
        con.close()


@settings(max_examples=20, deadline=None)
@given(
    crs=st.sampled_from(["EPSG:2193", "EPSG:3832", "EPSG:3994"]),
    shapes=st.lists(_near_the_date_line(), min_size=1, max_size=8),
)
def test_a_key_point_is_the_centroid_before_the_cut(crs, shapes):
    projected = _table([_projected(shape, crs) for shape in shapes], crs)
    lonlat = ops.reproject(projected)
    con = get_duckdb_connection(load_spatial=True)
    try:
        for table, source_crs in ((projected, crs), (lonlat, None)):
            con.register("rows", table.select(["geometry"]))
            point = index_point("ST_GeomFromWKB(geometry)", source_crs)
            found = con.execute(
                f"SELECT ST_X(p), ST_Y(p) FROM (SELECT {point} AS p FROM rows)"
            ).fetchall()
            for shape, (x, y) in zip(shapes, found, strict=True):
                assert -180 <= x <= 180
                assert (x % 360, y) == pytest.approx(shape.centroid.coords[0], abs=1e-6)
    finally:
        con.close()
