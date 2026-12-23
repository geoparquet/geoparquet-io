"""Early exits and validation errors in front of the ``gpio check`` implementations.

Each is pinned on message text and on whether any per-file work started.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path
from unittest import mock

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

# Patch attributes on the module object. A dotted mock.patch target fails, because
# `geoparquet_io.cli` is the Click Group and ``.commands`` resolves to its dict.
from geoparquet_io.cli.commands import check as cli_check
from geoparquet_io.cli.main import cli
from geoparquet_io.core import pmtiles as core_pmtiles
from tests.fix_output_oracle import (
    CRS84,
    assert_fix_output_is_sound,
    assert_places_output_is_sound,
)
from tests.native_geo_probes import geo_block

# (subcommand, extra args) for every command that repeats the empty-input guard.
EMPTY_INPUT_SUBCOMMANDS = [
    ("all", []),
    ("spatial", []),
    ("compression", []),
    ("bbox", []),
    ("row-group", []),
    ("optimization", []),
]


@pytest.fixture
def empty_partition_dir(tmp_path):
    """A directory that looks like a partition but holds no parquet files."""
    empty = tmp_path / "empty_partition"
    empty.mkdir()
    return str(empty)


@pytest.fixture
def poorly_ordered_file(tmp_path, places_test_file):
    """A writable copy of places, shuffled and split into 16 tiny row groups.

    Both ``check spatial --fix`` and ``check row-group --fix`` have work to do on it.
    """
    table = pq.read_table(places_test_file)
    shuffled = table.take(pa.array(np.random.RandomState(0).permutation(table.num_rows)))
    target = tmp_path / "poorly_ordered.parquet"
    pq.write_table(shuffled, target, row_group_size=50)
    return str(target)


@pytest.fixture
def non_geo_parquet(tmp_path):
    """A plain parquet file with no ``geo`` metadata and no geometry column."""
    path = tmp_path / "plain.parquet"
    pq.write_table(pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]}), path)
    return str(path)


class TestEmptyInputGuard:
    """Every check subcommand fails an input that matches nothing, with or without ``--fix``."""

    @pytest.mark.parametrize("subcommand,extra", EMPTY_INPUT_SUBCOMMANDS)
    def test_no_parquet_files_found(self, subcommand, extra, empty_partition_dir):
        runner = CliRunner()
        with mock.patch.object(cli_check, "MultiFileCheckRunner") as fake_runner:
            result = runner.invoke(cli, ["check", subcommand, empty_partition_dir, *extra])

        assert result.exit_code == 1, result.output
        assert "No parquet files found" in result.stderr
        # The guard fails *before* any per-file work is set up.
        fake_runner.assert_not_called()

    def test_the_error_names_the_input(self, empty_partition_dir):
        """The message says which input matched nothing, and nothing goes to stdout."""
        runner = CliRunner()
        result = runner.invoke(cli, ["check", "all", empty_partition_dir])

        assert result.exit_code == 1, result.output
        assert f"No parquet files found in {empty_partition_dir}" in result.stderr
        assert result.stdout == ""


class TestPmtilesGuards:
    """``--pmtiles`` needs ``--fix``; the default tiler is bundled."""

    def test_pmtiles_without_fix_is_a_usage_error(self, places_test_file):
        runner = CliRunner()
        with mock.patch.object(cli_check, "check_structure_impl") as impl:
            result = runner.invoke(cli, ["check", "all", places_test_file, "--pmtiles"])

        assert result.exit_code == 2, result.output
        assert "--pmtiles requires --fix to generate PMTiles from fixed files" in result.output
        impl.assert_not_called()

    def test_pmtiles_without_tippecanoe_starts_checks(self, places_test_file):
        runner = CliRunner()
        with (
            mock.patch.object(core_pmtiles, "_check_tippecanoe", return_value=False) as probe,
            mock.patch.object(
                cli_check, "check_structure_impl", side_effect=RuntimeError("checked")
            ) as impl,
        ):
            result = runner.invoke(cli, ["check", "all", places_test_file, "--pmtiles", "--fix"])

        assert "requires tippecanoe" not in result.output
        probe.assert_not_called()
        impl.assert_called_once()


class TestMultiFileFixOutputValidation:
    """``--fix-output`` must name a directory when several files are fixed."""

    def test_file_path_is_rejected_for_multiple_files(self, country_partition_dir, tmp_path):
        not_a_dir = tmp_path / "fixed.parquet"
        not_a_dir.write_bytes(b"")

        runner = CliRunner()
        with mock.patch.object(cli_check, "MultiFileCheckRunner") as fake_runner:
            result = runner.invoke(
                cli,
                [
                    "check",
                    "all",
                    country_partition_dir,
                    "--all-files",
                    "--fix",
                    "--fix-output",
                    str(not_a_dir),
                ],
            )

        # A usage error (exit 2), because the invocation cannot be carried out as written; exit 1 is
        # for a run that started and failed.
        assert result.exit_code == 2, result.output
        assert "--fix-output must be an existing directory, not a file path" in result.output
        assert "When fixing multiple files (4 files)" in result.output
        # Nothing was checked, and nothing was written to the bogus output path.
        fake_runner.assert_not_called()
        assert not_a_dir.read_bytes() == b""

    def test_directory_fix_output_passes_validation(self, country_partition_dir, tmp_path):
        """The same invocation with a real directory gets past the guard."""
        out_dir = tmp_path / "out"
        out_dir.mkdir()

        runner = CliRunner()
        with mock.patch.object(cli_check, "MultiFileCheckRunner") as fake_runner:
            fake_runner.return_value.verbose = False
            fake_runner.return_value.is_multi_file = True
            result = runner.invoke(
                cli,
                [
                    "check",
                    "all",
                    country_partition_dir,
                    "--all-files",
                    "--fix",
                    "--fix-output",
                    str(out_dir),
                    "--random-sample-size",
                    "50",
                ],
            )

        # Validation did not fire: the command proceeded to build the runner.
        assert result.exit_code == 0, result.output
        assert "--fix-output must be a directory" not in result.output
        fake_runner.assert_called_once()
        assert fake_runner.call_args.args[0] == sorted(
            str(p) for p in Path(country_partition_dir).glob("*.parquet")
        )


class TestNonGeoParquetSkip:
    """``check all --pmtiles`` fails files that carry no geo metadata, and skips them."""

    def test_non_geoparquet_file_is_skipped(self, non_geo_parquet):
        runner = CliRunner()
        with (
            mock.patch.object(core_pmtiles, "_check_tippecanoe", return_value=True),
            mock.patch.object(cli_check, "check_structure_impl") as impl,
            mock.patch.object(core_pmtiles, "create_pmtiles_from_geoparquet") as create,
        ):
            result = runner.invoke(cli, ["check", "all", non_geo_parquet, "--pmtiles", "--fix"])

        # Not GeoParquet is a failure, not a skip that exits 0.
        assert result.exit_code == 1, result.output
        assert "Not a GeoParquet file" in result.output
        # It is judged before the structure check, so neither the checks nor
        # the PMTiles generation ran on a file that would crash them.
        impl.assert_not_called()
        create.assert_not_called()

    def test_a_file_that_cannot_be_read_is_left_to_the_check(self, tmp_path):
        """The not-GeoParquet test does not answer for a file it cannot read."""
        broken = tmp_path / "broken.parquet"
        broken.write_bytes(b"not parquet at all")

        result = CliRunner().invoke(cli, ["check", "compression", str(broken)])

        assert result.exit_code != 0
        assert "Not a GeoParquet file" not in result.output


class TestVerboseMultiFileBanner:
    """``--verbose`` over a partition prints a per-file banner."""

    def test_banner_names_each_file_with_its_position(self, country_partition_dir):
        runner = CliRunner()
        result = runner.invoke(
            cli, ["check", "compression", country_partition_dir, "--all-files", "--verbose"]
        )

        assert result.exit_code == 0, result.output
        assert "File 1/4: " in result.output
        assert "File 4/4: " in result.output
        assert "El_Salvador.parquet" in result.output
        assert "Nicaragua.parquet" in result.output
        # The banner replaces the overwriting progress line in verbose mode.
        assert "Checking files... " not in result.output


class TestSpecValidationSummary:
    """``check all`` prints either the spec summary or the full spec report."""

    def test_spec_details_prints_the_full_report(self, places_test_file):
        runner = CliRunner()
        summary = runner.invoke(cli, ["check", "all", places_test_file])
        detailed = runner.invoke(cli, ["check", "all", places_test_file, "--spec-details"])

        assert detailed.exit_code == 0, detailed.output
        assert "Spec Validation:" in detailed.output
        # The summary form is a single count line; --spec-details replaces it
        # with the per-check terminal report, so it is strictly longer.
        assert len(detailed.output) > len(summary.output)
        assert "GeoParquet Validation Report" in detailed.output


class TestPmtilesGeneration:
    """After a successful ``--fix``, PMTiles are built from the fixed file."""

    def test_pmtiles_are_generated_from_the_fixed_output(self, places_test_file, tmp_path):
        fixed = tmp_path / "fixed.parquet"

        runner = CliRunner()
        with (
            mock.patch.object(core_pmtiles, "_check_tippecanoe", return_value=True),
            mock.patch.object(core_pmtiles, "create_pmtiles_from_geoparquet") as create,
        ):
            result = runner.invoke(
                cli,
                [
                    "check",
                    "all",
                    places_test_file,
                    "--fix",
                    "--fix-output",
                    str(fixed),
                    "--pmtiles",
                    "--random-sample-size",
                    "50",
                ],
            )

        assert result.exit_code == 0, result.output
        expected_pmtiles = str(tmp_path / "fixed.pmtiles")
        assert f"Generated {expected_pmtiles}" in result.output
        # PMTiles are built from the *fixed* file, not the original input.
        create.assert_called_once()
        assert create.call_args.kwargs["input_path"] == str(fixed)
        assert create.call_args.kwargs["output_path"] == expected_pmtiles
        # The file PMTiles were built from is itself a file gpio accepts.
        assert_places_output_is_sound(fixed, version="1.0", covering=False)

    def test_an_existing_archive_needs_overwrite(self, places_test_file, tmp_path):
        archive = tmp_path / "fixed.pmtiles"
        archive.write_bytes(b"stale")
        command = ["check", "all", places_test_file, "--fix", "--pmtiles", "--fix-output"]
        command.append(str(tmp_path / "fixed.parquet"))

        refused = CliRunner().invoke(cli, command)
        assert refused.exit_code == 1, refused.output
        assert "--overwrite" in refused.output and "--force" not in refused.output
        assert archive.read_bytes() == b"stale"

        replaced = CliRunner().invoke(cli, [*command, "--overwrite"])
        assert replaced.exit_code == 0, replaced.output
        assert archive.read_bytes().startswith(b"PMTiles")

    @pytest.mark.parametrize("interrupt", [RuntimeError("Query interrupted"), KeyboardInterrupt()])
    def test_an_interrupt_while_tiling_stops_the_run(self, places_test_file, tmp_path, interrupt):
        fixed = str(tmp_path / "fixed.parquet")
        with mock.patch.object(
            core_pmtiles, "create_pmtiles_from_geoparquet", side_effect=interrupt
        ):
            result = CliRunner().invoke(
                cli, ["check", "all", places_test_file, "--fix", "--fix-output", fixed, "--pmtiles"]
            )
        assert "Aborted!" in result.output and "PMTiles failed" not in result.output
        assert "Fixed 1 file:" in result.output

    def test_pmtiles_failure_is_reported_without_aborting(self, places_test_file, tmp_path):
        fixed = tmp_path / "fixed.parquet"

        runner = CliRunner()
        with (
            mock.patch.object(core_pmtiles, "_check_tippecanoe", return_value=True),
            mock.patch.object(
                core_pmtiles,
                "create_pmtiles_from_geoparquet",
                side_effect=RuntimeError("tippecanoe blew up"),
            ),
        ):
            result = runner.invoke(
                cli,
                [
                    "check",
                    "all",
                    places_test_file,
                    "--fix",
                    "--fix-output",
                    str(fixed),
                    "--pmtiles",
                    "--random-sample-size",
                    "50",
                ],
            )

        # The other files still run, and the exit code says an archive is missing.
        assert result.exit_code == 1, result.output
        assert f"PMTiles failed for {places_test_file}: tippecanoe blew up" in result.output
        # The PMTiles step failed; the fixed parquet it was handed is still good.
        assert_places_output_is_sound(fixed, version="1.0", covering=False)


class TestMultiFileFixSummary:
    """A multi-file ``--fix`` says which files it rewrote."""

    @pytest.fixture
    def poorly_ordered_partition(self, tmp_path, places_test_file):
        """Three shuffled copies of places in one directory."""
        table = pq.read_table(places_test_file)
        partition = tmp_path / "partition"
        partition.mkdir()
        for index, seed in enumerate((0, 1, 2)):
            shuffled = table.take(pa.array(np.random.RandomState(seed).permutation(table.num_rows)))
            pq.write_table(shuffled, partition / f"p{index}.parquet", row_group_size=50)
        return partition

    def test_summary_names_the_rewritten_files(self, poorly_ordered_partition):
        """``--all-files --fix`` rewrites every file in place, and the summary names them."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "check",
                "spatial",
                str(poorly_ordered_partition),
                "--all-files",
                "--fix",
                "--random-sample-size",
                "50",
            ],
        )

        assert result.exit_code == 0, result.output
        assert "Fixed 3 files" in result.output
        for index in range(3):
            target = poorly_ordered_partition / f"p{index}.parquet"
            assert str(target) in result.output
            assert Path(f"{target}.bak").exists()
            assert_places_output_is_sound(target, version="1.1", covering=True)

    def test_summary_counts_missing_archives(self, poorly_ordered_partition):
        """Exit 1 after a summary of warnings alone would not say what failed."""
        (poorly_ordered_partition / "p1.pmtiles").write_bytes(b"in the way")
        command = ["check", "all", str(poorly_ordered_partition), "--all-files", "--fix"]
        result = CliRunner().invoke(cli, [*command, "--pmtiles"])
        assert result.exit_code == 1, result.output
        assert "1 PMTiles failed (3 files checked)" in result.output

    def test_a_long_fix_list_is_not_truncated(self, capsys):
        """Unlike the issue list, the fix list names every file.

        It is the only record of which files were overwritten.
        """
        runner = cli_check.MultiFileCheckRunner([f"f{i}.parquet" for i in range(5)])
        for index in range(5):
            runner.record_fix(f"f{index}.parquet", f"f{index}.parquet.bak" if index else None)
        runner.print_summary()

        output = capsys.readouterr().out
        assert "Fixed 5 files:" in output
        assert "  - f0.parquet\n" in output  # no backup: no suffix
        for index in range(1, 5):
            assert f"  - f{index}.parquet (backup: f{index}.parquet.bak)" in output
        assert "more" not in output

    def test_a_single_fix_is_not_pluralised(self, capsys):
        runner = cli_check.MultiFileCheckRunner(["a.parquet", "b.parquet"])
        runner.record_fix("a.parquet", None)
        runner.print_summary()

        assert "Fixed 1 file:" in capsys.readouterr().out

    def test_nothing_is_reported_when_no_fix_was_applied(self, poorly_ordered_partition):
        """A check-only run says nothing about fixes."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            ["check", "spatial", str(poorly_ordered_partition), "--all-files"],
        )

        assert result.exit_code == 0, result.output
        assert "Fixed" not in result.output


class TestSpatialFixReporting:
    """``check spatial --fix`` reports the file it rewrote."""

    def test_fix_reports_the_optimized_output(self, poorly_ordered_file, tmp_path):
        fixed = tmp_path / "sorted.parquet"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "check",
                "spatial",
                poorly_ordered_file,
                "--fix",
                "--fix-output",
                str(fixed),
                "--random-sample-size",
                "50",
            ],
        )

        assert result.exit_code == 0, result.output
        assert "Data may not be optimally spatially ordered" in result.output
        assert "Applying Hilbert spatial ordering..." in result.output
        assert "Spatial ordering applied successfully!" in result.output
        assert f"Optimized file: {fixed}" in result.output
        assert fixed.exists()
        assert_places_output_is_sound(fixed, version="1.1", covering=True)

    def test_in_place_fix_reports_output_and_backup(self, poorly_ordered_file):
        """``--fix`` with no ``--fix-output`` rewrites the input in place and leaves a backup."""
        before = pq.read_table(poorly_ordered_file).column("fsq_place_id").to_pylist()

        runner = CliRunner()
        result = runner.invoke(
            cli,
            ["check", "spatial", poorly_ordered_file, "--fix", "--random-sample-size", "50"],
        )

        assert result.exit_code == 0, result.output
        assert "Cannot overwrite input file" not in result.output
        assert "Spatial ordering applied successfully!" in result.output
        assert f"Optimized file: {poorly_ordered_file}" in result.output
        assert f"Backup: {poorly_ordered_file}.bak" in result.output
        assert Path(f"{poorly_ordered_file}.bak").exists()

        # The input really was rewritten, and the backup holds the original.
        after = pq.read_table(poorly_ordered_file).column("fsq_place_id").to_pylist()
        assert sorted(after) == sorted(before)
        assert after != before
        assert (
            pq.read_table(f"{poorly_ordered_file}.bak").column("fsq_place_id").to_pylist() == before
        )
        assert_places_output_is_sound(poorly_ordered_file, version="1.1", covering=True)
        # The backup is the untouched input: still 1.0, still uncovered.
        assert_places_output_is_sound(f"{poorly_ordered_file}.bak", version="1.0", covering=False)

    def test_an_aliased_fix_output_is_treated_as_an_in_place_fix(self, poorly_ordered_file):
        """``--fix-output ./same.parquet`` is in place, backup and all.

        ``handle_fix_common`` and ``handle_output_overwrite`` must agree on aliased paths.
        """
        target = Path(poorly_ordered_file)
        # Built as a string: pathlib normalises a "." component straight back out.
        alias = f"{target.parent}{os.sep}.{os.sep}{target.name}"
        assert alias != poorly_ordered_file
        before = pq.read_table(poorly_ordered_file).column("fsq_place_id").to_pylist()

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "check",
                "spatial",
                alias,
                "--fix",
                "--fix-output",
                poorly_ordered_file,
                "--random-sample-size",
                "50",
            ],
        )

        assert result.exit_code == 0, result.output
        assert "Cannot overwrite input file" not in result.output
        backup = Path(f"{alias}.bak")
        assert backup.exists(), result.output
        assert pq.read_table(backup).column("fsq_place_id").to_pylist() == before
        after = pq.read_table(poorly_ordered_file).column("fsq_place_id").to_pylist()
        assert sorted(after) == sorted(before)
        assert after != before
        assert_places_output_is_sound(poorly_ordered_file, version="1.1", covering=True)

    def test_overwrite_option_exists_for_parity_with_the_other_fixes(self):
        """``check spatial`` accepts ``--overwrite``, like its fix-capable siblings."""
        spatial = cli.commands["check"].commands["spatial"]
        assert any("--overwrite" in param.opts for param in spatial.params)


class TestRowGroupFixReporting:
    """``check row-group --fix`` reports the rewritten file and its backup."""

    def test_in_place_fix_reports_output_and_backup(self, poorly_ordered_file):
        runner = CliRunner()
        result = runner.invoke(cli, ["check", "row-group", poorly_ordered_file, "--fix"])

        assert result.exit_code == 0, result.output
        assert "Optimizing row groups..." in result.output
        assert "Row groups optimized successfully!" in result.output
        assert f"Optimized file: {poorly_ordered_file}" in result.output
        assert f"Backup: {poorly_ordered_file}.bak" in result.output
        # The 16 tiny row groups are consolidated into one.
        assert pq.ParquetFile(poorly_ordered_file).num_row_groups == 1
        assert_places_output_is_sound(poorly_ordered_file, version="1.1", covering=True)


class TestBboxFixReporting:
    """``check bbox --fix`` is version-aware: it adds for 1.x, removes for geo-native."""

    def test_no_fix_needed_when_bbox_is_already_optimal(self, places_with_covering_file, tmp_path):
        target = tmp_path / "optimal.parquet"
        shutil.copy(places_with_covering_file, target)

        runner = CliRunner()
        result = runner.invoke(cli, ["check", "bbox", str(target), "--fix"])

        assert result.exit_code == 0, result.output
        assert "No fix needed - bbox is optimal!" in result.output
        # Nothing was rewritten, so no backup exists.
        assert not (tmp_path / "optimal.parquet.bak").exists()
        assert_places_output_is_sound(target, version="1.1", covering=True)

    def test_v1_file_gains_a_bbox_column(self, buildings_test_file, tmp_path):
        target = tmp_path / "buildings.parquet"
        shutil.copy(buildings_test_file, target)

        runner = CliRunner()
        result = runner.invoke(cli, ["check", "bbox", str(target), "--fix"])

        assert result.exit_code == 0, result.output
        assert "Bbox optimized successfully!" in result.output
        assert f"Optimized file: {target}" in result.output
        assert f"Backup: {target}.bak" in result.output
        assert "bbox" in pq.ParquetFile(target).schema_arrow.names
        assert_fix_output_is_sound(
            target,
            expected_rows=42,
            expected_crs=CRS84,
            expects_covering=True,
            expected_version_prefix="1.1",
        )

    def test_geo_native_file_loses_its_bbox_column(self, fields_geom_type_only_file, tmp_path):
        target = tmp_path / "pgo.parquet"
        shutil.copy(fields_geom_type_only_file, target)
        assert "bbox" in pq.ParquetFile(target).schema_arrow.names

        runner = CliRunner()
        result = runner.invoke(cli, ["check", "bbox", str(target), "--fix"])

        assert result.exit_code == 0, result.output
        assert "Bbox column removed successfully!" in result.output
        assert f"Optimized file: {target}" in result.output
        assert f"Backup: {target}.bak" in result.output
        assert "bbox" not in pq.ParquetFile(target).schema_arrow.names
        # A native-geo-only input stays native-geo-only: no `geo` key invented,
        # and the CRS still read straight off the Parquet logical type.
        assert geo_block(target) is None
        assert_fix_output_is_sound(
            target, expected_rows=100, expected_crs=CRS84, expects_covering=False
        )
