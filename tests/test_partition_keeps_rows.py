"""Every partition method writes every input row, whatever its geometry or key."""

from __future__ import annotations

import tempfile
from collections import Counter
from importlib import import_module
from pathlib import Path

import geoarrow.pyarrow as ga
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pyproj import CRS
from shapely import to_wkb
from shapely.geometry import LineString, Point, Polygon

import geoparquet_io as gpio
from geoparquet_io.core.crs_utils import crs_equal
from geoparquet_io.core.validate import validate_geoparquet
from tests.conftest import _GRID_EXTENSIONS, _community_extension_available

NULL_STEM = "HIVE_DEFAULT_PARTITION__"
METHODS = {
    "string": {"column": "cat"},
    "kdtree": {"iterations": 1},
    "quadkey": {"resolution": 6, "partition_resolution": 3},
    "h3": {"resolution": 1},
    "a5": {"resolution": 2},
    "s2": {"level": 2},
}

geometries = st.one_of(
    st.none(),
    st.sampled_from([Point(), LineString(), Polygon()]),
    st.builds(Point, st.integers(-170, 170), st.integers(-80, 80)),
)
# No two of these share a sanitized file name: that is refused, not written.
keys = st.sampled_from([None, "", "NULL", "__HIVE_DEFAULT_PARTITION__", "a b", "c"])


def _table(rows):
    return gpio.Table(
        pa.table(
            {
                "n": range(len(rows)),
                "cat": pa.array([cat for cat, _ in rows], pa.string()),
                "geometry": pa.array(
                    [None if g is None else to_wkb(g) for _, g in rows], pa.binary()
                ),
            }
        ),
        geometry_column="geometry",
    )


def _partition(table, method, out, **options):
    """Run the core driver, which takes the output version; the API goes through it too."""
    driver = getattr(
        import_module(f"geoparquet_io.core.partition.by_{method}"), f"partition_by_{method}"
    )
    source = f"{out}.parquet"
    table.write(source, geoparquet_version=options["geoparquet_version"])
    driver(source, str(out), **METHODS[method], skip_analysis=True, **options)


def _identity(table):
    return Counter(
        zip(*(table[name].to_pylist() for name in ("n", "cat", "geometry")), strict=True)
    )


@given(
    rows=st.lists(st.tuples(keys, geometries), min_size=1, max_size=6),
    hive=st.booleans(),
    version=st.sampled_from(["1.1", "2.0"]),
)
@settings(max_examples=12, deadline=None)
def test_rows_in_equals_rows_out(rows, hive, version):
    table = _table(rows)
    for method in METHODS:
        extension = _GRID_EXTENSIONS.get(method)
        if extension and not _community_extension_available(extension):
            continue
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "out"
            _partition(table, method, out, hive=hive, geoparquet_version=version)
            files = list(out.rglob("*.parquet"))
            written = sum((_identity(pq.ParquetFile(f).read()) for f in files), Counter())
            assert written == _identity(table.table), (method, rows)
            read = gpio.read_partition(out).table
            assert sorted(read["n"].to_pylist()) == list(range(len(rows))), method


@pytest.mark.parametrize("version", ["1.1", "2.0"])
def test_null_cells_are_one_valid_partition_read_back_as_null(tmp_path, version):
    """A file with no located row is valid, and gpio reads its key as NULL by directory or glob."""
    table = _table([("a", None), ("b", Point()), ("c", Point(1, 1))])
    out = tmp_path / "some"
    _partition(table, "quadkey", out, hive=True, geoparquet_version=version)
    for source in (out, f"{out}/**/*.parquet"):
        read = gpio.read_partition(source).table
        cells = dict(zip(read["n"].to_pylist(), read["quadkey"].to_pylist(), strict=True))
        assert (cells[0], cells[1]) == (None, None) and cells[2] is not None, source

    only = tmp_path / "only"
    _partition(
        _table([("a", None), ("b", None)]),
        "quadkey",
        only,
        keep_quadkey_column=True,
        geoparquet_version=version,
    )
    assert [f.name for f in only.iterdir()] == [f"{NULL_STEM}.parquet"]
    assert validate_geoparquet(str(only / f"{NULL_STEM}.parquet")).is_valid
    assert gpio.read_partition(only).table["quadkey"].to_pylist() == [None, None]


@pytest.mark.parametrize("version", ["1.1", "2.0"])
def test_a_partition_of_null_geometries_keeps_crs_and_edges(tmp_path, version):
    """The file with no geometry states the same CRS and edges, so the files read back as one."""
    kind = ga.wkb().with_crs(CRS("EPSG:4269").to_json_dict()).with_edge_type(ga.EdgeType.SPHERICAL)
    table = _table([(None, None), ("a", Point(1, 1))]).table
    typed = kind.wrap_array(table["geometry"].combine_chunks())
    out = tmp_path / "out"
    _partition(
        gpio.Table(table.set_column(2, "geometry", typed), geometry_column="geometry"),
        "string",
        out,
        geoparquet_version=version,
    )
    read = gpio.read_partition(out)
    assert read.table.num_rows == 2
    assert crs_equal(read.crs, "EPSG:4269")
    assert read.table.schema.field("geometry").type.edge_type == ga.EdgeType.SPHERICAL
