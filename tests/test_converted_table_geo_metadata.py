"""A Table from ``gpio.convert()`` carries the same ``geo`` block as one from ``gpio.read()``.

Table methods pass core the Arrow table, not the wrapper, so the CRS must be on the table.
"""

from __future__ import annotations

import json
import os

import pyarrow as pa
import pytest

import geoparquet_io as gpio
from geoparquet_io.core.add.kdtree import add_kdtree_table
from geoparquet_io.core.geo_metadata import read_raw_geo
from tests.conftest import skip_if_geography_unavailable

DATA = os.path.join(os.path.dirname(__file__), "data")


def _points_geojson(path) -> str:
    feats = [
        {
            "type": "Feature",
            "properties": {"id": i},
            "geometry": {
                "type": "Point",
                "coordinates": [-70 + (i % 20) * 0.01, -30 + (i // 20) * 0.01],
            },
        }
        for i in range(400)
    ]
    path.write_text(json.dumps({"type": "FeatureCollection", "features": feats}))
    return str(path)


@pytest.fixture(scope="module")
def converted(tmp_path_factory):
    """400 points in a 20x20 grid, converted through the Python API."""
    return gpio.convert(_points_geojson(tmp_path_factory.mktemp("conv") / "p400.geojson"))


@pytest.fixture(scope="module")
def projected_pair(tmp_path_factory):
    """A projected (EPSG:6933) source, converted, and the same rows read back from GeoParquet."""
    converted = gpio.convert(os.path.join(DATA, "buildings_test_6933.gpkg"))
    out = tmp_path_factory.mktemp("proj") / "b6933.parquet"
    converted.write(str(out))
    return converted, gpio.read(str(out))


class TestConvertedTableCarriesGeo:
    def test_geo_block_names_the_geometry_column(self, converted):
        geo = read_raw_geo(converted.table.schema.metadata).value

        assert geo is not None
        assert geo["primary_column"] == converted.geometry_column
        column = geo["columns"][converted.geometry_column]
        assert column["encoding"] == "WKB"
        # GeoJSON is CRS84 by RFC 7946, which the spec spells by omitting `crs`.
        assert "crs" not in column

    def test_projected_crs_lands_in_the_geo_block(self, projected_pair):
        converted, _ = projected_pair
        geo = read_raw_geo(converted.table.schema.metadata).value

        crs = geo["columns"][converted.geometry_column]["crs"]
        assert crs["id"] == {"authority": "EPSG", "code": 6933}
        assert converted.crs == crs

    def test_written_file_is_unchanged_in_shape(self, projected_pair):
        """The carried block is only a description: write() still owns the output's."""
        _, read_back = projected_pair
        geo = read_raw_geo(read_back.table.schema.metadata).value

        assert geo["version"] == "1.1.0"
        assert geo["columns"]["geometry"]["crs"]["id"]["code"] == 6933
        assert geo["columns"]["geometry"]["geometry_types"]
        assert len(geo["columns"]["geometry"]["bbox"]) == 4


_ADD_METHODS = [
    pytest.param("add_bbox", {}, id="add_bbox"),
    pytest.param("add_quadkey", {"resolution": 8}, id="add_quadkey"),
    pytest.param("add_h3", {"resolution": 6}, id="add_h3"),
    pytest.param("add_a5", {"resolution": 8}, id="add_a5"),
    pytest.param("add_s2", {"level": 8}, id="add_s2"),
    pytest.param("add_kdtree", {"iterations": 2}, id="add_kdtree-iterations"),
    pytest.param("add_kdtree", {"auto": True}, id="add_kdtree-auto"),
    pytest.param("add_geometry_metrics", {}, id="add_geometry_metrics"),
]


@pytest.mark.parametrize(("method", "kwargs"), _ADD_METHODS)
def test_every_add_method_runs_on_a_converted_table(converted, method, kwargs):
    if method == "add_s2":
        skip_if_geography_unavailable()

    result = getattr(converted, method)(**kwargs)

    assert result.num_rows == converted.num_rows
    assert len(result.column_names) > len(converted.column_names)


def test_add_bbox_metadata_runs_on_a_converted_table(converted):
    result = converted.add_bbox().add_bbox_metadata()

    geo = read_raw_geo(result.table.schema.metadata).value
    assert "covering" in geo["columns"][result.geometry_column]


def test_kdtree_cells_split_the_converted_table(converted):
    """400 points in a 20x20 grid split into 4 even kdtree cells."""
    cells = converted.add_kdtree(iterations=2).table.column("kdtree_cell").to_pylist()

    assert len(set(cells)) == 4


@pytest.mark.parametrize(
    ("method", "kwargs", "column"),
    [
        pytest.param("add_h3", {"resolution": 5}, "h3_cell", id="h3"),
        pytest.param("add_quadkey", {"resolution": 10}, "quadkey", id="quadkey"),
        pytest.param("add_a5", {"resolution": 8}, "a5_cell", id="a5"),
        pytest.param("add_s2", {"level": 8}, "s2_cell", id="s2"),
        pytest.param("add_kdtree", {"iterations": 3}, "kdtree_cell", id="kdtree"),
    ],
)
def test_cells_from_a_converted_projected_table_match_a_read_one(
    projected_pair, method, kwargs, column
):
    """Converting and reading the same projected rows give the same cells."""
    if method == "add_s2":
        skip_if_geography_unavailable()
    converted, read_back = projected_pair

    from_convert = getattr(converted, method)(**kwargs).table.column(column).to_pylist()
    from_read = getattr(read_back, method)(**kwargs).table.column(column).to_pylist()

    assert from_convert == from_read


def test_kdtree_table_reads_bare_wkb_without_geo_metadata(converted):
    """Core is robust on its own: a WKB column with no `geo` key still works."""
    bare = pa.table(
        {
            "id": converted.table.column("id"),
            "geometry": converted.table.column("geometry").cast(pa.large_binary()),
        }
    )
    assert bare.schema.metadata is None

    result = add_kdtree_table(bare, iterations=2, geometry_column="geometry")

    assert len(set(result.column("kdtree_cell").to_pylist())) == 4
