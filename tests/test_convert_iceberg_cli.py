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


@requires_iceberg_v3
def test_write_options_reach_the_written_files(places_test_file, tmp_path):
    """--compression, --row-group-size-mb and --target-file-size-mb all land in the output.

    The resolution itself is pinned in ``tests/test_iceberg.py``; this is the
    CLI door, including that the size strings are parsed (``'512'`` is MB,
    ``'4KB'`` is bytes) rather than passed through as text.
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
    """A successful run says what it wrote, so a mistyped --location can be noticed.

    Before this the command printed nothing on success (and nothing but the
    memory limit under -v), so there was no way to see that ``--location``
    had baked in the wrong URL until a reader failed on the published table.
    """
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
    """Each example paragraph needs its own ``\\b``, or click reflows it into run-on lines.

    Click treats ``\\b`` as "the NEXT paragraph is preformatted", and a blank
    line starts a new paragraph -- so one ``\\b`` above a multi-paragraph
    Examples block left every example after the first rewrapped, running its
    comment and its command together on one line.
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


def test_uint64_as_reaches_the_writer(places_test_file, tmp_path, monkeypatch):
    """``--uint64-as`` is passed through, and an unknown value is refused by Click."""
    from geoparquet_io.cli.commands import convert as convert_module

    seen = {}
    monkeypatch.setattr(
        convert_module, "write_iceberg_table", lambda *args, **kwargs: seen.update(kwargs)
    )
    output_dir = str(tmp_path / "table")

    result = CliRunner().invoke(
        cli, ["convert", "iceberg", places_test_file, output_dir, "--uint64-as", "string"]
    )
    assert result.exit_code == 0, result.output
    assert seen["uint64_as"] == "string"

    seen.clear()
    assert (
        CliRunner().invoke(cli, ["convert", "iceberg", places_test_file, output_dir]).exit_code == 0
    )
    assert seen["uint64_as"] == "decimal"

    result = CliRunner().invoke(
        cli, ["convert", "iceberg", places_test_file, output_dir, "--uint64-as", "long"]
    )
    assert result.exit_code == 2
    assert "'long' is not one of 'decimal', 'string'" in result.output
