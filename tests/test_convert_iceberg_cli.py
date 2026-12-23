"""``gpio convert iceberg``: the thin CLI wrapper around ``write_iceberg_table``."""

from __future__ import annotations

import json

from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from tests.test_duckdb_capabilities import pretend_duckdb_version
from tests.test_iceberg import requires_iceberg_v3


@requires_iceberg_v3
def test_writes_a_table(places_test_file, tmp_path):
    """The happy path: a places fixture becomes a static Iceberg v3 table."""
    output_dir = tmp_path / "table"

    result = CliRunner().invoke(cli, ["convert", "iceberg", places_test_file, str(output_dir)])

    assert result.exit_code == 0, result.output
    assert (output_dir / "metadata" / "version-hint.text").exists()
    assert list((output_dir / "data").glob("*.parquet"))


@requires_iceberg_v3
def test_location_relocates_the_written_table(places_test_file, tmp_path):
    """``--location`` reaches ``write_iceberg_table`` and relocates the fresh table."""
    output_dir = tmp_path / "table"
    new_root = "https://data.source.coop/acct/repo/table"

    result = CliRunner().invoke(
        cli,
        ["convert", "iceberg", places_test_file, str(output_dir), "--location", new_root],
    )

    assert result.exit_code == 0, result.output
    metadata_files = list((output_dir / "metadata").glob("*.metadata.json"))
    assert len(metadata_files) == 1
    metadata = json.loads(metadata_files[0].read_text(encoding="utf-8"))
    assert metadata["location"] == new_root


@requires_iceberg_v3
def test_overwrite_replaces_an_existing_table(places_test_file, tmp_path):
    output_dir = tmp_path / "table"
    CliRunner().invoke(cli, ["convert", "iceberg", places_test_file, str(output_dir)])

    result = CliRunner().invoke(
        cli, ["convert", "iceberg", places_test_file, str(output_dir), "--overwrite"]
    )

    assert result.exit_code == 0, result.output
    assert list((output_dir / "data").glob("*.parquet"))


def test_help_mentions_the_duckdb_2_0_requirement():
    result = CliRunner().invoke(cli, ["convert", "iceberg", "--help"])

    assert result.exit_code == 0, result.output
    assert "DuckDB" in result.output
    assert "2.0" in result.output


def test_refuses_an_existing_output_without_overwrite(places_test_file, tmp_path):
    """An existing output without ``--overwrite`` is refused with a clean ``ClickException``."""
    output_dir = tmp_path / "table"
    output_dir.mkdir()
    sentinel = output_dir / "sentinel.txt"
    sentinel.write_text("keep me")

    result = CliRunner().invoke(cli, ["convert", "iceberg", places_test_file, str(output_dir)])

    assert result.exit_code != 0
    assert "Traceback" not in result.output
    assert "--overwrite" in result.output, result.output
    assert sentinel.exists()
    assert sentinel.read_text() == "keep me"


def test_refuses_a_remote_output_dir_with_a_clean_message(places_test_file):
    """A remote OUTPUT_DIR is refused with a message that names the supported route."""
    result = CliRunner().invoke(cli, ["convert", "iceberg", places_test_file, "s3://bucket/table"])

    assert result.exit_code != 0
    assert "Traceback" not in result.output
    assert "--location" in result.output, result.output
    assert "upload" in result.output, result.output


def test_refuses_stdin_input_with_a_clean_message(tmp_path):
    """``gpio convert iceberg -`` says what to do instead of leaking a DuckDB catalog error."""
    output_dir = tmp_path / "table"

    result = CliRunner().invoke(cli, ["convert", "iceberg", "-", str(output_dir)])

    assert result.exit_code != 0
    assert "Traceback" not in result.output
    assert "stdin ('-') is not supported" in result.output, result.output
    assert "gpio extract - tmp.parquet" in result.output
    assert not output_dir.exists()


def test_refuses_duckdb_1_5_with_a_clean_message(places_test_file, tmp_path):
    """On an older DuckDB the version gate fires before anything is written."""
    output_dir = tmp_path / "table"

    with pretend_duckdb_version("1.5.6"):
        result = CliRunner().invoke(cli, ["convert", "iceberg", places_test_file, str(output_dir)])

    assert result.exit_code != 0
    assert "Traceback" not in result.output
    assert "2.0" in result.output
    assert not output_dir.exists()


@requires_iceberg_v3
def test_write_options_reach_the_written_files(places_test_file, tmp_path):
    """--compression, --row-group-size-mb and --target-file-size-mb all land in the output.
    Size strings are parsed: ``'512'`` is MB, ``'4KB'`` is bytes.
    """
    output_dir = tmp_path / "table"

    result = CliRunner().invoke(
        cli,
        [
            "convert",
            "iceberg",
            places_test_file,
            str(output_dir),
            "--compression",
            "snappy",
            "--row-group-size-mb",
            "0.01",
            "--target-file-size-mb",
            "0.02",
        ],
    )

    assert result.exit_code == 0, result.output
    properties = json.loads(
        next((output_dir / "metadata").glob("*.metadata.json")).read_text(encoding="utf-8")
    )["properties"]
    assert properties["write.parquet.compression-codec"] == "snappy"
    assert "write.parquet.compression-level" not in properties
    assert properties["write.parquet.row-group-size-bytes"] == "10000"
    assert properties["write.target-file-size-bytes"] == "20000"


def test_refuses_an_unparsable_size(places_test_file, tmp_path):
    """A size that is not a size is a usage error, not a traceback or a silent default."""
    result = CliRunner().invoke(
        cli,
        [
            "convert",
            "iceberg",
            places_test_file,
            str(tmp_path / "table"),
            "--row-group-size-mb",
            "notasize",
        ],
    )

    assert result.exit_code != 0
    assert "Invalid row group size" in result.output


@requires_iceberg_v3
def test_success_line_names_the_table_and_what_is_in_it(places_test_file, tmp_path):
    """A successful run says what it wrote, so a mistyped --location can be noticed."""
    output_dir = tmp_path / "table"
    new_root = "https://data.source.coop/acct/repo/table"

    result = CliRunner().invoke(
        cli, ["convert", "iceberg", places_test_file, str(output_dir), "--location", new_root]
    )

    assert result.exit_code == 0, result.output
    assert "Created Iceberg v3 table" in result.output
    assert "766 rows" in result.output
    assert "1 data file" in result.output
    assert "geometry(OGC:CRS84)" in result.output
    assert new_root in result.output


def test_help_keeps_every_example_block_verbatim():
    """Each example paragraph in the help keeps its line breaks.
    Click's no-rewrap marker covers only the next paragraph, so every paragraph needs its own.
    """
    result = CliRunner().invoke(cli, ["convert", "iceberg", "--help"])

    assert result.exit_code == 0
    lines = [line.strip() for line in result.output.splitlines()]
    for comment in (
        "# Write a fresh Iceberg table",
        "# Replace an existing table directory",
        "# Rewrite the table's paths to its eventual published URL",
    ):
        assert comment in lines, f"{comment!r} was rewrapped into another line"
