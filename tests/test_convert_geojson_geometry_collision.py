"""GeoJSON may carry a text property with the same name as a geometry column."""

import json
import struct

import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli


def _points(tmp_path, properties):
    source = tmp_path / "points.geojson"
    feature = {
        "type": "Feature",
        "properties": {"id": 1, **properties},
        "geometry": {"type": "Point", "coordinates": [20, 10]},
    }
    source.write_text(json.dumps({"type": "FeatureCollection", "features": [feature]}))
    return source


@pytest.mark.parametrize(
    ("properties", "expected"),
    [
        ({"shape": "ok"}, {"shape": "ok"}),
        ({"geom": "label"}, {"geom": "label"}),
        ({"geometry": "label"}, {"geometry_1": "label"}),
        (
            {"GeOmEtRy": "label", "geometry_1": "taken", "geom": "keep"},
            {"GeOmEtRy_2": "label", "geometry_1": "taken", "geom": "keep"},
        ),
    ],
)
def test_convert_keeps_properties_beside_wkb(tmp_path, properties, expected, caplog):
    source = _points(tmp_path, properties)
    table = gpio.convert(source).to_arrow()

    if "geometry" in properties:
        assert 'Renamed property "geometry" to "geometry_1"' in caplog.text
    assert len(set(table.column_names)) == len(table.column_names)
    assert table.select([*expected, "geometry"]).to_pylist() == [
        {**expected, "geometry": struct.pack("<BIdd", 1, 1, 20, 10)}
    ]


@pytest.mark.parametrize("name", ["geom", "geometry"])
def test_cli_declares_the_point_as_primary(tmp_path, name):
    source = _points(tmp_path, {name: "label"})
    output = tmp_path / "points.parquet"
    result = CliRunner().invoke(cli, ["convert", "geoparquet", str(source), str(output)])
    assert result.exit_code == 0, result.output

    table = pq.read_table(output)
    primary = json.loads(table.schema.metadata[b"geo"])["primary_column"]
    assert table[name].to_pylist() == ["label"]
    assert table[primary].to_pylist() == [struct.pack("<BIdd", 1, 1, 20, 10)]
