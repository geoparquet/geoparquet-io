"""Convert claims a validation pass only when one ran and passed, and fails when it did not."""

import json

import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core import convert as convert_mod
from geoparquet_io.core.convert import convert_to_geoparquet
from geoparquet_io.core.duckdb_utils import get_duckdb_connection
from geoparquet_io.core.exceptions import GeoParquetError, ValidationError


@pytest.fixture
def valid_output(tmp_path):
    src = tmp_path / "src.parquet"
    con = get_duckdb_connection(load_spatial=True)
    con.execute(f"""
        COPY (
          SELECT * FROM (VALUES
            (1, ST_GeomFromText('POINT (1 2)'))
          ) t(id, geometry)
        ) TO '{src.as_posix()}' (FORMAT PARQUET, GEOPARQUET_VERSION 'V1')
    """)
    con.close()
    out = tmp_path / "out.parquet"
    convert_to_geoparquet(str(src), str(out), skip_hilbert=True, geoparquet_version="1.1")
    return out


@pytest.fixture
def captured_messages(monkeypatch):
    calls = {"success": [], "warn": [], "progress": []}
    monkeypatch.setattr(convert_mod, "success", lambda m: calls["success"].append(m))
    monkeypatch.setattr(convert_mod, "warn", lambda m: calls["warn"].append(m))
    monkeypatch.setattr(convert_mod, "progress", lambda m: calls["progress"].append(m))
    return calls


def test_valid_output_gets_validation_success(valid_output, tmp_path, captured_messages):
    convert_to_geoparquet(str(valid_output), str(tmp_path / "again.parquet"))
    assert any("passes GeoParquet validation" in m for m in captured_messages["success"]), (
        captured_messages
    )
    assert not any("check spec" in m for m in captured_messages["warn"])


def test_the_input_is_never_its_own_output(valid_output):
    before = valid_output.read_bytes()
    for same in (str(valid_output), f"{valid_output.parent}/./{valid_output.name}"):
        with pytest.raises(GeoParquetError, match="Cannot overwrite input file"):
            convert_to_geoparquet(str(valid_output), same)
    assert valid_output.read_bytes() == before


def test_invalid_output_fails_and_replaces_nothing(valid_output, tmp_path):
    """Exit 1 and ValidationError name the failed check; the output is kept if the path was free."""
    # Convert carries an orientation over from the input, also one GeoParquet does not have.
    table = pq.read_table(valid_output)
    geo = json.loads(table.schema.metadata[b"geo"])
    geo["columns"]["geometry"]["orientation"] = "clockwise"
    pq.write_table(table.replace_schema_metadata({"geo": json.dumps(geo)}), valid_output)

    source, written = str(valid_output), tmp_path / "written.parquet"
    with pytest.raises(ValidationError, match="orientation must be") as failure:
        convert_to_geoparquet(source, str(written))
    assert pq.read_table(written)["id"].to_pylist() == [1]
    assert f"kept at {written}" in str(failure.value)

    written.write_text("an older file")
    args = ["convert", "geoparquet", source]
    result = CliRunner().invoke(cli, [*args, str(written), "--overwrite"])
    assert result.exit_code == 1, result.output
    assert "orientation must be" in result.output
    assert "Traceback" not in result.output
    assert "left as it was" in result.output
    assert written.read_text() == "an older file"
    assert not list(tmp_path.glob(".gpio-stage-*"))

    streamed = CliRunner().invoke(cli, [*args, "-"])
    assert streamed.exit_code == 1
    assert streamed.stdout_bytes == b""
    assert "orientation must be" in streamed.stderr
    assert "kept at" not in streamed.stderr

    # The way through that the message names.
    way_out = CliRunner().invoke(
        cli, [*args, str(written), "--overwrite", "--geoparquet-version", "parquet-geo-only"]
    )
    assert way_out.exit_code == 0, way_out.output
