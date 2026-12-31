"""Tests for --overwrite behavior in add commands."""

import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.reproject import reproject_impl

# Sample test files
TEST_PARQUET = Path(__file__).parent / "data" / "fields_pgo_crs84_zstd.parquet"


class TestAddCommandsOverwrite:
    """Add commands refuse an existing output, and accept --overwrite."""

    def test_add_admin_divisions_fails_without_overwrite(self, tmp_path):
        """Test that add admin-divisions fails by default if output exists."""
        output_file = tmp_path / "output.parquet"
        output_file.write_text("existing content")

        runner = CliRunner()
        result = runner.invoke(cli, ["add", "admin-divisions", str(TEST_PARQUET), str(output_file)])

        assert result.exit_code != 0
        assert "already exists" in result.output or "Use --overwrite" in result.output

    @pytest.mark.slow
    @pytest.mark.network
    def test_add_admin_divisions_with_overwrite(self, tmp_path):
        """Test that add admin-divisions works with --overwrite."""
        output_file = tmp_path / "output.parquet"
        output_file.write_text("existing content")

        runner = CliRunner()
        result = runner.invoke(
            cli, ["add", "admin-divisions", str(TEST_PARQUET), str(output_file), "--overwrite"]
        )

        # Should succeed with --overwrite
        assert result.exit_code == 0, f"Expected success with --overwrite, got: {result.output}"
        import pyarrow.parquet as pq

        assert (
            pq.ParquetFile(output_file).metadata.num_rows
            == pq.ParquetFile(TEST_PARQUET).metadata.num_rows
        )

    def test_add_bbox_fails_without_overwrite(self, tmp_path):
        """Test that add bbox fails by default if output exists."""
        output_file = tmp_path / "output.parquet"
        output_file.write_text("existing content")

        runner = CliRunner()
        result = runner.invoke(cli, ["add", "bbox", str(TEST_PARQUET), str(output_file)])

        assert result.exit_code != 0
        assert "already exists" in result.output or "Use --overwrite" in result.output

    @pytest.mark.slow
    def test_add_bbox_with_overwrite(self, tmp_path):
        """Test that add bbox works with --overwrite."""
        output_file = tmp_path / "output.parquet"
        output_file.write_text("existing content")

        runner = CliRunner()
        result = runner.invoke(
            cli, ["add", "bbox", str(TEST_PARQUET), str(output_file), "--overwrite"]
        )

        # Should succeed with --overwrite
        assert result.exit_code == 0, f"Expected success with --overwrite, got: {result.output}"
        import pyarrow.parquet as pq

        assert (
            pq.ParquetFile(output_file).metadata.num_rows
            == pq.ParquetFile(TEST_PARQUET).metadata.num_rows
        )

    def test_add_h3_fails_without_overwrite(self, tmp_path):
        """Test that add h3 fails by default if output exists."""
        output_file = tmp_path / "output.parquet"
        output_file.write_text("existing content")

        runner = CliRunner()
        result = runner.invoke(cli, ["add", "h3", str(TEST_PARQUET), str(output_file)])

        assert result.exit_code != 0
        assert "already exists" in result.output or "Use --overwrite" in result.output

    @pytest.mark.slow
    def test_add_h3_with_overwrite(self, tmp_path):
        """Test that add h3 works with --overwrite."""
        output_file = tmp_path / "output.parquet"
        output_file.write_text("existing content")

        runner = CliRunner()
        result = runner.invoke(
            cli, ["add", "h3", str(TEST_PARQUET), str(output_file), "--overwrite"]
        )

        # Should succeed with --overwrite
        assert result.exit_code == 0, f"Expected success with --overwrite, got: {result.output}"
        import pyarrow.parquet as pq

        assert (
            pq.ParquetFile(output_file).metadata.num_rows
            == pq.ParquetFile(TEST_PARQUET).metadata.num_rows
        )

    def test_add_kdtree_fails_without_overwrite(self, tmp_path):
        """Test that add kdtree fails by default if output exists."""
        output_file = tmp_path / "output.parquet"
        output_file.write_text("existing content")

        runner = CliRunner()
        result = runner.invoke(cli, ["add", "kdtree", str(TEST_PARQUET), str(output_file)])

        assert result.exit_code != 0
        assert "already exists" in result.output or "Use --overwrite" in result.output

    @pytest.mark.slow
    def test_add_kdtree_with_overwrite(self, tmp_path):
        """Test that add kdtree works with --overwrite."""
        output_file = tmp_path / "output.parquet"
        output_file.write_text("existing content")

        runner = CliRunner()
        result = runner.invoke(
            cli, ["add", "kdtree", str(TEST_PARQUET), str(output_file), "--overwrite"]
        )

        # Should succeed with --overwrite
        assert result.exit_code == 0, f"Expected success with --overwrite, got: {result.output}"
        import pyarrow.parquet as pq

        assert (
            pq.ParquetFile(output_file).metadata.num_rows
            == pq.ParquetFile(TEST_PARQUET).metadata.num_rows
        )

    def test_add_quadkey_fails_without_overwrite(self, tmp_path):
        """Test that add quadkey fails by default if output exists."""
        output_file = tmp_path / "output.parquet"
        output_file.write_text("existing content")

        runner = CliRunner()
        result = runner.invoke(cli, ["add", "quadkey", str(TEST_PARQUET), str(output_file)])

        assert result.exit_code != 0
        assert "already exists" in result.output or "Use --overwrite" in result.output

    @pytest.mark.slow
    def test_add_quadkey_with_overwrite(self, tmp_path):
        """Test that add quadkey works with --overwrite."""
        output_file = tmp_path / "output.parquet"
        output_file.write_text("existing content")

        runner = CliRunner()
        result = runner.invoke(
            cli, ["add", "quadkey", str(TEST_PARQUET), str(output_file), "--overwrite"]
        )

        # Should succeed with --overwrite
        assert result.exit_code == 0, f"Expected success with --overwrite, got: {result.output}"
        import pyarrow.parquet as pq

        assert (
            pq.ParquetFile(output_file).metadata.num_rows
            == pq.ParquetFile(TEST_PARQUET).metadata.num_rows
        )


def test_reproject_does_not_replace_an_existing_file(buildings_test_file, tmp_path):
    """With an output path, with the derived name, and with the input as the output."""
    source = tmp_path / "in.parquet"
    shutil.copy2(buildings_test_file, source)
    named, derived = tmp_path / "out.parquet", tmp_path / "in_epsg_3857.parquet"
    named.write_text("existing content")
    derived.write_text("existing content")

    # Without an output, --overwrite replaces the input, so the advice must not be that flag alone.
    named_too = "Use this file as the output, with --overwrite"
    for argument, output, advice in (
        (str(named), named, "Use --overwrite"),
        (None, derived, named_too),
        (str(source), source, "Use --overwrite"),
    ):
        before = output.read_bytes()
        with pytest.raises(GeoParquetError, match=advice):
            reproject_impl(str(source), argument, "EPSG:3857")
        assert output.read_bytes() == before

    command = ["convert", "reproject", source, named, "-d", "EPSG:3857", "--overwrite"]
    result = CliRunner().invoke(cli, [str(arg) for arg in command])
    assert result.exit_code == 0, result.output
    assert pq.read_metadata(named).num_rows == 42


@pytest.mark.parametrize(
    "command",
    [
        ["add", "bbox"],
        ["add", "geometry-metrics"],
        ["add", "kdtree", "--partitions", "4"],
        ["add", "quadkey"],
        ["convert", "reproject", "--dst-crs", "EPSG:3857"],
        ["extract", "geoparquet"],
    ],
    ids=lambda command: command[1],
)
def test_piped_input_does_not_replace_an_existing_file(command, buildings_test_file, tmp_path):
    """Input from stdin takes another path, which must refuse the output too."""
    sink = pa.BufferOutputStream()
    table = pq.read_table(buildings_test_file)
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    piped = sink.getvalue().to_pybytes()
    output = tmp_path / "output.parquet"
    output.write_text("existing content")
    args = [*command, "-", str(output)]

    refused = CliRunner().invoke(cli, args, input=piped)

    assert refused.exit_code != 0
    assert "--overwrite" in refused.output
    assert output.read_text() == "existing content"

    replaced = CliRunner().invoke(cli, [*args, "--overwrite"], input=piped)

    assert replaced.exit_code == 0, replaced.output
    assert pq.read_metadata(output).num_rows == table.num_rows
