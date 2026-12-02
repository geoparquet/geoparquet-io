"""``gpio convert iceberg``: the thin CLI wrapper around ``write_iceberg_table``.

The writer itself (version gate, refusals, manifest bounds) is pinned by
``tests/test_iceberg.py``; this module only exercises the CLI door: argument
wiring, the ``--help`` text naming the DuckDB >= 2.0 floor, and that a refusal
reaches the terminal as a clean ``ClickException`` message rather than a raw
traceback.
"""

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
    """``--location`` reaches ``write_iceberg_table`` and relocates the fresh table.

    The relocation mechanics themselves (prefix safety, Avro re-emission,
    no-op rerun) are pinned in ``tests/test_iceberg.py`` against
    ``relocate_iceberg_table`` directly; this only proves the CLI option is
    wired through to it.
    """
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
    """A clean ``ClickException`` message, not a raw traceback.

    ``handle_output_overwrite`` runs first inside ``write_iceberg_table``, so
    this refusal fires on every DuckDB version -- no ``requires_iceberg_v3``
    skip needed, matching ``test_refuses_existing_table_without_overwrite``
    in ``tests/test_iceberg.py``.
    """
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
    """A remote OUTPUT_DIR names the supported route instead of half-trying.

    The core refusal is pinned by ``tests/test_iceberg.py::
    test_refuses_a_remote_output_dir``; this is the message a user actually
    reads, and that it reaches them as a ``ClickException`` rather than a
    traceback or a confusing httpfs error from deep inside DuckDB's COPY.
    """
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
    """On an older DuckDB the version gate fires before anything is written.

    ``pretend_duckdb_version`` fakes the capability cache ``write_iceberg_table``
    itself reads, regardless of what DuckDB is actually installed -- the same
    fake ``tests/test_iceberg.py::test_refuses_duckdb_1_5`` uses for the core
    function, pinned here for the CLI door's error presentation.
    """
    output_dir = tmp_path / "table"

    with pretend_duckdb_version("1.5.6"):
        result = CliRunner().invoke(cli, ["convert", "iceberg", places_test_file, str(output_dir)])

    assert result.exit_code != 0
    assert "Traceback" not in result.output
    assert "2.0" in result.output
    assert not output_dir.exists()
