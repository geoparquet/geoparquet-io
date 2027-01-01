"""``convert`` should find a GeoPackage's geometry column in its ``gpkg_geometry_columns`` table.

The xfail is called only on the known refusal, so any other failure stays loud.
"""

import json
import sqlite3
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core.duckdb_utils import fetch_one, sql_path

LAYER = "CablewayLink"
GEOM_COLUMN = "CENTRELINE_GEOMETRY"
LAYER_ROWS = 20

OTHER_LAYER = "RoadLink"
OTHER_GEOM_COLUMN = "geom"
OTHER_LAYER_ROWS = 5

REFUSAL = "No geometry column detected"


def _write_layer(path: Path, layer: str, geom_column: str, rows: int) -> None:
    """Write a single-layer GeoPackage whose geometry column is *geom_column*."""
    con = duckdb.connect()
    try:
        con.execute("INSTALL spatial; LOAD spatial;")
        con.execute("SET geometry_always_xy = true")
        # An explicit SRS: DuckDB 2.0 writes none for a CRS-less geometry.
        con.execute(
            f"COPY (SELECT i AS id, ST_Point(i * 0.1, i * 0.1) AS geom FROM range({rows}) t(i)) "
            f"TO {sql_path(path)} (FORMAT GDAL, DRIVER 'GPKG', SRS 'EPSG:4326', LAYER_NAME '{layer}', "
            f"LAYER_CREATION_OPTIONS 'GEOMETRY_NAME={geom_column}')"
        )
    finally:
        con.close()


def _write_two_layer_gpkg(path: Path) -> None:
    """A GeoPackage with a conventionally named layer and an INSPIRE one.

    The second layer is grafted on over SQLite, because DuckDB's GDAL copy rewrites the whole file.
    """
    donor = path.with_name(f"donor-{path.name}")
    _write_layer(path, OTHER_LAYER, OTHER_GEOM_COLUMN, OTHER_LAYER_ROWS)
    _write_layer(donor, LAYER, GEOM_COLUMN, LAYER_ROWS)

    con = sqlite3.connect(str(path))
    try:
        con.execute("ATTACH DATABASE ? AS donor", (str(donor),))
        (ddl,) = fetch_one(
            con.execute(
                "SELECT sql FROM donor.sqlite_master WHERE type = 'table' AND name = ?",
                (LAYER,),
            )
        )
        con.execute(ddl)
        con.execute(f'INSERT INTO "{LAYER}" SELECT * FROM donor."{LAYER}"')
        con.execute("INSERT INTO gpkg_contents SELECT * FROM donor.gpkg_contents")
        con.execute("INSERT INTO gpkg_geometry_columns SELECT * FROM donor.gpkg_geometry_columns")
        con.commit()
    finally:
        con.close()
    donor.unlink()


def test_the_fixture_declares_the_columns_it_claims_to(tmp_path):
    """Guard the premise: the answer really is in gpkg_geometry_columns, per layer."""
    gpkg = tmp_path / "link.gpkg"
    _write_two_layer_gpkg(gpkg)

    con = sqlite3.connect(str(gpkg))
    try:
        rows = con.execute(
            "SELECT table_name, column_name FROM gpkg_geometry_columns ORDER BY table_name"
        ).fetchall()
    finally:
        con.close()
    assert rows == [(LAYER, GEOM_COLUMN), (OTHER_LAYER, OTHER_GEOM_COLUMN)]


def test_convert_reads_the_geometry_column_the_geopackage_declares(tmp_path):
    gpkg = tmp_path / "link.gpkg"
    output = tmp_path / "link.parquet"
    _write_two_layer_gpkg(gpkg)

    result = CliRunner().invoke(
        cli, ["convert", "geoparquet", str(gpkg), str(output), "--layer", LAYER]
    )
    if result.exit_code != 0:
        # Only the unrecognised-name refusal is expected to fail here. Anything
        # else is a different bug and must not hide behind the xfail.
        assert REFUSAL in result.output, result.output
        pytest.xfail(
            "gpio gap: convert geoparquet matches GeoPackage geometry columns against "
            "STANDARD_GEOMETRY_NAMES instead of reading gpkg_geometry_columns.column_name"
        )
    assert output.exists()

    parquet = pq.ParquetFile(str(output))
    geo = json.loads(parquet.metadata.metadata[b"geo"])
    # The declared column, not merely any column: not the other layer's `geom`, and not a rename.
    assert geo["primary_column"] == GEOM_COLUMN
    assert GEOM_COLUMN in parquet.schema_arrow.names

    table = pq.read_table(str(output))
    assert table.num_rows == LAYER_ROWS
    assert table.column(GEOM_COLUMN).null_count == 0
