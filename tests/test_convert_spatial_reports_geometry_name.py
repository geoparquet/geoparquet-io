"""The spatial read reports the geometry column it emitted, not the one requested."""

import json
import struct

import duckdb
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from geoparquet_io.core.convert import read_spatial_to_arrow
from geoparquet_io.core.duckdb_utils import fetch_one

# Two self-intersecting "bowtie" polygons (invalid) and one valid square --
# the fixture shape tests/test_geometry_repair_integration.py uses.
_INVALID_GEOJSON = {
    "type": "FeatureCollection",
    "features": [
        {
            "type": "Feature",
            "properties": {"id": 1},
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[0, 0], [1, 1], [1, 0], [0, 1], [0, 0]]],
            },
        },
        {
            "type": "Feature",
            "properties": {"id": 2},
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[0, 0], [2, 2], [2, 0], [0, 2], [0, 0]]],
            },
        },
        {
            "type": "Feature",
            "properties": {"id": 3},
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[0, 0], [0, 1], [1, 1], [1, 0], [0, 0]]],
            },
        },
    ],
}


@pytest.fixture
def invalid_geojson(tmp_path):
    path = tmp_path / "invalid.geojson"
    path.write_text(json.dumps(_INVALID_GEOJSON))
    return str(path)


@pytest.fixture
def gpkg(test_data_dir):
    return str(test_data_dir / "multilayer_test.gpkg")


def _invalid_count(table, geometry_column):
    """Rows of an in-memory WKB column that ST_IsValid rejects."""
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    try:
        con.register("_src", table)
        return fetch_one(
            con.execute(
                f'SELECT COUNT(*) FROM _src WHERE NOT ST_IsValid(ST_GeomFromWKB("{geometry_column}"))'
            )
        )[0]
    finally:
        con.close()


class TestSpatialReadReportsTheNameItEmitted:
    def test_gpkg_reports_geometry_not_the_requested_name(self, gpkg):
        table, _crs, geometry_column = read_spatial_to_arrow(gpkg, geometry_column="geom")
        assert geometry_column == "geometry"
        assert geometry_column in table.column_names, (
            f"reported {geometry_column!r}, table has {table.column_names}"
        )

    def test_repair_still_runs_under_a_requested_name(self, invalid_geojson):
        """The repair pass keys off the reported name, so it must be the real one."""
        table, _crs, geometry_column = read_spatial_to_arrow(
            invalid_geojson, geometry_column="geom", repair_geometry=True
        )
        assert _invalid_count(table, geometry_column) == 0, (
            "invalid geometries survived: the repair pass bound to the wrong column"
        )


class TestConvertApiHandsBackAWritableTable:
    def test_geojson_properties_survive_direct_and_parquet_conversion(self, tmp_path, caplog):
        source = tmp_path / "point.geojson"
        properties = {"geom": "keep", "geometry": "label", "GEOMETRY_1": "taken"}
        feature = {
            "type": "Feature",
            "properties": properties,
            "geometry": {"type": "Point", "coordinates": [20, 10]},
        }
        source.write_text(json.dumps({"type": "FeatureCollection", "features": [feature]}))
        point = struct.pack("<BIdd", 1, 1, 20, 10)

        def check_api(path):
            caplog.clear()
            converted = gpio.convert(path)
            assert converted.geometry_column == "geometry"
            assert 'Renamed property "geometry" to "geometry_2"' in caplog.text
            table = converted.to_arrow()
            assert json.loads(table.schema.metadata[b"geo"])["primary_column"] == "geometry"
            assert len({name.lower() for name in table.column_names}) == table.num_columns
            assert table.select(["geom", "GEOMETRY_1", "geometry_2", "geometry"]).to_pylist() == [
                {"geom": "keep", "GEOMETRY_1": "taken", "geometry_2": "label", "geometry": point}
            ]

        check_api(source)
        output = tmp_path / "point.parquet"
        result = CliRunner().invoke(cli, ["convert", "geoparquet", str(source), str(output)])
        assert result.exit_code == 0, result.output
        written = pq.read_table(output)
        primary = json.loads(written.schema.metadata[b"geo"])["primary_column"]
        assert written.select(list(properties)).to_pylist() == [properties]
        assert written[primary].to_pylist() == [point]
        check_api(output)

    def test_write_succeeds_and_declares_the_real_column(self, gpkg, tmp_path):
        output = tmp_path / "out.parquet"
        gpio.convert(gpkg, geometry_column="geom").write(str(output))

        geo = json.loads(pq.read_schema(str(output)).metadata[b"geo"].decode("utf-8"))
        assert geo["primary_column"] == "geometry"
