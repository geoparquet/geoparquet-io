"""A source with a non-geometry column named like the geometry converts.

The computed geometry takes a free name, used everywhere, so it does not collide.
"""

import json
import shutil
import sqlite3
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

import geoparquet_io as gpio
from geoparquet_io.core.convert import convert_to_geoparquet
from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_path


def _geo_block(path):
    metadata = pq.read_table(path).schema.metadata
    assert metadata and b"geo" in metadata, "output carries no 'geo' key"
    return json.loads(metadata[b"geo"])


def _assert_wkb_geometry(path):
    """The declared primary column exists and really holds WKB."""
    table = pq.read_table(path)
    geo = _geo_block(path)
    primary = geo["primary_column"]
    assert primary in table.column_names, (
        f"geo.primary_column '{primary}' is not a column of the output: {table.column_names}"
    )
    field_type = table.schema.field(primary).type
    assert pa.types.is_binary(field_type) or pa.types.is_large_binary(field_type), (
        f"primary column '{primary}' is {field_type}, not WKB"
    )
    return table, primary


class TestCsvGeometryColumnCollision:
    """A CSV whose own ``geometry`` column is not the geometry."""

    def test_wkt_column_beside_a_label_column_named_geometry(self, tmp_path):
        source = tmp_path / "labels.csv"
        source.write_text(
            "name,geometry,wkt\n"
            "a,label-a,POINT (1 2)\n"
            "b,label-b,POINT (3 4)\n"
            "c,label-c,POINT (5 6)\n"
        )
        output = tmp_path / "out.parquet"

        convert_to_geoparquet(str(source), str(output), wkt_column="wkt")

        table, primary = _assert_wkb_geometry(output)
        assert table.num_rows == 3
        # The user's own column keeps its name and its values.
        assert table.column("geometry").to_pylist() == ["label-a", "label-b", "label-c"]
        assert primary != "geometry"

    def test_latlon_columns_beside_a_label_column_named_geometry(self, tmp_path):
        source = tmp_path / "points.csv"
        source.write_text("geometry,lat,lon\nfirst,1.0,2.0\nsecond,3.0,4.0\n")
        output = tmp_path / "out.parquet"

        convert_to_geoparquet(str(source), str(output), lat_column="lat", lon_column="lon")

        table, _ = _assert_wkb_geometry(output)
        assert table.num_rows == 2
        assert table.column("geometry").to_pylist() == ["first", "second"]

    def test_wkt_column_named_geometry_still_becomes_the_geometry(self, tmp_path):
        """No collision: the WKT column is consumed, so ``geometry`` is free."""
        source = tmp_path / "wkt.csv"
        source.write_text("name,geometry\na,POINT (1 2)\nb,POINT (3 4)\n")
        output = tmp_path / "out.parquet"

        convert_to_geoparquet(str(source), str(output), wkt_column="geometry")

        table, primary = _assert_wkb_geometry(output)
        assert primary == "geometry"
        assert table.num_rows == 2

    def test_collision_is_announced(self, tmp_path, caplog):
        import logging

        source = tmp_path / "labels.csv"
        source.write_text("geometry,wkt\nlabel-a,POINT (1 2)\n")
        output = tmp_path / "out.parquet"

        with caplog.at_level(logging.WARNING):
            convert_to_geoparquet(str(source), str(output), wkt_column="wkt")

        assert "column named 'geometry'" in caplog.text
        assert "geometry_1" in caplog.text

    def test_output_is_valid_geoparquet(self, tmp_path):
        from geoparquet_io.core.validate import validate_geoparquet

        source = tmp_path / "labels.csv"
        source.write_text("geometry,wkt\nlabel-a,POINT (1 2)\nlabel-b,POINT (3 4)\n")
        output = tmp_path / "out.parquet"

        convert_to_geoparquet(str(source), str(output), wkt_column="wkt")

        result = validate_geoparquet(str(output))
        failed = [check.message for check in result.checks if check.status.value == "failed"]
        assert result.is_valid, f"output failed spec validation: {failed}"

    def test_skip_invalid_with_a_label_column_named_geometry(self, tmp_path):
        source = tmp_path / "labels.csv"
        source.write_text("geometry,wkt\nlabel-a,POINT (1 2)\nlabel-b,NOT WKT\n")
        output = tmp_path / "out.parquet"

        convert_to_geoparquet(str(source), str(output), wkt_column="wkt", skip_invalid=True)

        table, _ = _assert_wkb_geometry(output)
        assert table.num_rows == 1
        assert table.column("geometry").to_pylist() == ["label-a"]


@pytest.mark.parametrize("taken", ["geometry", "GEOMETRY"])
def test_case_variant_collision(tmp_path, taken):
    """Parquet names are case-sensitive; DuckDB binds identifiers case-insensitively."""
    source = tmp_path / "labels.csv"
    source.write_text(f"{taken},wkt\nlabel-a,POINT (1 2)\n")
    output = tmp_path / "out.parquet"

    convert_to_geoparquet(str(source), str(output), wkt_column="wkt")

    table, primary = _assert_wkb_geometry(output)
    assert table.column(taken).to_pylist() == ["label-a"]
    assert primary.lower() != taken.lower()


class TestArrowReadGeometryColumnCollision:
    """``gpio.convert()`` builds the same geometry through Arrow, not SQL COPY."""

    def test_no_duplicate_column_names(self, tmp_path):
        from geoparquet_io.api.table import convert

        source = tmp_path / "labels.csv"
        source.write_text("geometry,wkt\nlabel-a,POINT (1 2)\nlabel-b,POINT (3 4)\n")

        result = convert(str(source), wkt_column="wkt")

        names = result.table.column_names
        assert len(names) == len(set(names)), f"duplicate column names in the table: {names}"
        assert result.geometry_column != "geometry"
        geom_type = result.table.schema.field(result.geometry_column).type
        assert pa.types.is_binary(geom_type) or pa.types.is_large_binary(geom_type)
        assert result.table.column("geometry").to_pylist() == ["label-a", "label-b"]

    def test_the_written_file_declares_the_column_it_wrote(self, tmp_path):
        from geoparquet_io.api.table import convert

        source = tmp_path / "labels.csv"
        source.write_text("geometry,lat,lon\nfirst,1.0,2.0\n")
        output = tmp_path / "out.parquet"

        convert(str(source), lat_column="lat", lon_column="lon").write(str(output))

        table, primary = _assert_wkb_geometry(output)
        assert table.column("geometry").to_pylist() == ["first"]
        assert primary != "geometry"


def _api_and_cli(source, output):
    """``(table, geometry column)`` of the source from the Python API, then from the CLI's path."""
    table = gpio.convert(source)
    yield table.to_arrow(), table.geometry_column
    convert_to_geoparquet(str(source), str(output))
    yield pq.read_table(output), _geo_block(output)["primary_column"]


#: What ST_Read, GDAL or gpio itself calls a geometry, bbox or id column.
_LOADED_NAMES = ["geom", "geometry", "GEOMETRY", "wkb_geometry", "geometry_1", "bbox", "id", "Id"]


@settings(max_examples=25, deadline=None)
@given(
    names=st.lists(
        st.sampled_from(_LOADED_NAMES)
        | st.text(st.characters(min_codepoint=32, max_codepoint=126), min_size=1, max_size=4),
        max_size=5,
        unique=True,
    )
)
@example(names=["geom"])
@example(names=["geometry"])
@example(names=["wkb_geometry"])
@example(names=["geometry", "GEOMETRY", "geometry_1", "wkb_geometry"])
def test_any_geojson_property_names_survive(names):
    """No property is lost or read as the geometry, and one that is unique keeps its name."""
    properties = {name: f"value {index}" for index, name in enumerate(names)}
    feature = {
        "type": "Feature",
        "properties": properties,
        "geometry": {"type": "Point", "coordinates": [20, 10]},
    }
    with tempfile.TemporaryDirectory() as folder:
        source = Path(folder) / "in.geojson"
        source.write_text(json.dumps({"type": "FeatureCollection", "features": [feature]}))
        for table, primary in _api_and_cli(source, Path(folder) / "out.parquet"):
            row = table.to_pylist()[0]
            assert isinstance(row[primary], bytes)
            assert sorted(v for v in row.values() if isinstance(v, str)) == list(
                properties.values()
            )
            folded = [name.lower() for name in names]
            for name, value in properties.items():
                if folded.count(name.lower()) == 1:
                    assert row[name] == value


@pytest.mark.parametrize("kind", ["gpkg", "fgb", "geoparquet", "native", "curved"])
def test_a_text_column_named_like_the_geometry_is_kept(kind, tmp_path, test_data_dir):
    """Every reader takes the typed geometry, not the text column with the likelier name."""
    source = tmp_path / f"in.{'parquet' if kind in ('geoparquet', 'native') else kind}"
    if kind == "curved":
        source = tmp_path / "in.gpkg"
        shutil.copyfile(test_data_dir / "curved_geometry_test.gpkg", source)
        with sqlite3.connect(source) as db:
            [(layer,)] = db.execute("SELECT table_name FROM gpkg_geometry_columns").fetchall()
            db.execute(f"ALTER TABLE \"{layer}\" ADD COLUMN geometry TEXT DEFAULT 'label'")
        db.close()
    else:
        target = {
            "gpkg": "(FORMAT gdal, DRIVER 'GPKG', SRS 'EPSG:4326')",
            "fgb": "(FORMAT gdal, DRIVER 'FlatGeobuf', SRS 'EPSG:4326')",
            "geoparquet": "(FORMAT parquet)",
            "native": "(FORMAT parquet, GEOPARQUET_VERSION 'NONE')",
        }[kind]
        # FlatGeobuf has no geometry column name, so ST_Read calls a wkb_geometry field `geom` too.
        extra = ", 'label' AS wkb_geometry" if kind == "fgb" else ""
        with get_duckdb_connection(load_spatial=True) as con:
            con.execute(
                f"COPY (SELECT 'label' AS geometry{extra}, ST_Point(1, 2) AS geom) "
                f"TO {sql_path(str(source))} {target}"
            )

    (api, api_primary), (cli, cli_primary) = _api_and_cli(source, tmp_path / "out.parquet")

    assert (api_primary, cli_primary) == ("geometry_1", "geom")
    for table, primary in ((api, api_primary), (cli, cli_primary)):
        assert set(table["geometry"].to_pylist()) == {"label"}
        assert isinstance(table[primary][0].as_py(), bytes)
        if kind == "fgb":
            assert table["wkb_geometry"].to_pylist() == ["label"]
