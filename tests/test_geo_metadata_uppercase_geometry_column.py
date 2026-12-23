"""``geo.columns`` uses the column's own spelling, such as ``GEOMETRY``, on every write path.

It must never name a column the file does not contain.
"""

import json

import duckdb
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core.duckdb_utils import sql_path


def _geo_metadata(path) -> dict:
    return json.loads(pq.ParquetFile(str(path)).metadata.metadata[b"geo"])


def _write_uppercase_geometry_parquet(path) -> None:
    """A minimal GeoParquet whose sole geometry column is named ``GEOMETRY``."""
    con = duckdb.connect()
    try:
        con.execute("INSTALL spatial; LOAD spatial;")
        con.execute(
            'COPY (SELECT i AS id, ST_Point(i * 0.1, i * 0.1) AS "GEOMETRY" '
            f"FROM range(50) t(i)) TO {sql_path(path)} (FORMAT PARQUET)"
        )
    finally:
        con.close()

    # The input must declare the uppercase column as its primary; otherwise the tests below would
    # pass for an unrelated reason.
    geo = _geo_metadata(path)
    assert geo["primary_column"] == "GEOMETRY", (
        "fixture premise: the input must declare the uppercase column as primary"
    )


def _run(*args) -> None:
    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == 0, result.output


def _sorted_with_bbox(tmp_path):
    """Run ``sort str --add-bbox`` over the uppercase-column file, return output path."""
    source = tmp_path / "upper.parquet"
    output = tmp_path / "upper.sorted.parquet"
    _write_uppercase_geometry_parquet(source)

    _run("sort", "str", source, output, "--add-bbox", "--overwrite")
    assert output.exists()
    return output


def _hilbert_sorted(tmp_path):
    """Run ``sort hilbert`` (no ``--add-bbox``) over the same file, return output path."""
    source = tmp_path / "upper.parquet"
    output = tmp_path / "upper.hilbert.parquet"
    _write_uppercase_geometry_parquet(source)

    _run("sort", "hilbert", source, output, "--overwrite")
    assert output.exists()
    return output


def test_add_bbox_writes_the_physical_bbox_column(tmp_path):
    """The bbox column itself: the values, not just the column names."""
    output = _sorted_with_bbox(tmp_path)
    table = pq.read_table(str(output))
    assert "bbox" in table.column_names
    assert "GEOMETRY" in table.column_names

    # Keyed by id, so the sort order is not pinned. Reading the values catches a bbox computed off
    # the wrong column, which a names-only check passes.
    boxes = table.column("bbox").combine_chunks().to_pylist()
    assert len(boxes) == 50
    ids = table.column("id").combine_chunks().to_pylist()
    by_id = dict(zip(ids, boxes, strict=True))
    for i in (0, 1, 49):
        expected = round(i * 0.1, 10)
        assert by_id[i] == pytest.approx(
            {"xmin": expected, "ymin": expected, "xmax": expected, "ymax": expected}
        )


def test_covering_is_declared_on_the_real_geometry_column(tmp_path):
    """The covering belongs to the column the bbox was computed from."""
    geo = _geo_metadata(_sorted_with_bbox(tmp_path))
    assert geo["primary_column"] == "GEOMETRY"
    covering = geo["columns"]["GEOMETRY"].get("covering")
    assert covering is not None, "the column gpio computed the bbox from carries no covering"
    assert covering["bbox"]["xmin"] == ["bbox", "xmin"]


def test_geo_metadata_names_no_column_absent_from_the_schema(tmp_path):
    """The spec point: every `geo.columns` key is a column the file has."""
    output = _sorted_with_bbox(tmp_path)
    schema_names = set(pq.ParquetFile(str(output)).schema_arrow.names)
    declared = set(_geo_metadata(output)["columns"])
    assert declared <= schema_names, f"geo declares absent column(s): {declared - schema_names}"


def test_geo_metadata_names_no_absent_column_without_add_bbox(tmp_path):
    """The blast radius: the same must hold with no ``--add-bbox`` anywhere."""
    output = _hilbert_sorted(tmp_path)
    schema_names = set(pq.ParquetFile(str(output)).schema_arrow.names)
    declared = set(_geo_metadata(output)["columns"])
    assert declared <= schema_names, f"geo declares absent column(s): {declared - schema_names}"
