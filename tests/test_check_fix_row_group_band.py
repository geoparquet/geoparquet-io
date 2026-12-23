"""``gpio check --fix`` must not write a file its own checks then fail.
It targets the stricter spatial band, through ``DEFAULT_ROW_GROUP_ROWS`` as ``gpio sort`` does.
"""

from __future__ import annotations

import re
from pathlib import Path
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from geoparquet_io.core import check_fixes, write_funnels
from geoparquet_io.core.check_optimization import _check_row_group_size
from geoparquet_io.core.check_parquet_structure import SPATIAL_ROW_COUNT_RANGE
from geoparquet_io.core.parquet_writer import (
    DEFAULT_ROW_GROUP_ROWS,
    WRITER_VECTOR_ROWS,
    align_to_writer_vector,
)
from tests.fix_output_oracle import CRS84, assert_fix_output_is_sound

#: The synthetic fixtures below: 110,000 places rows, CRS84, no bbox column.
BAND_FIXTURE_ROWS = 110_000


def assert_band_output_is_sound(path, *, version):
    """A file inside the band still has to be a file gpio accepts."""
    assert_fix_output_is_sound(
        path,
        expected_rows=BAND_FIXTURE_ROWS,
        expected_crs=CRS84,
        expects_covering=False,
        expected_version_prefix=version,
    )


CHECK_FIXES_SOURCE = Path(check_fixes.__file__).read_text(encoding="utf-8")


def _row_group_kwarg(recorded: list[dict]) -> int:
    """The ``row_group_rows`` a fix asked its writer for."""
    assert len(recorded) == 1, f"expected exactly one write, got {len(recorded)}"
    return recorded[0]["row_group_rows"]


def _spy(monkeypatch, name: str, module=check_fixes) -> list[dict]:
    """Replace a write entry point (``check_fixes``' by default) with a recording no-op."""
    recorded: list[dict] = []

    def record(*args, **kwargs):
        recorded.append(kwargs)
        return {"success": True}

    monkeypatch.setattr(module, name, record)
    return recorded


class TestEveryFixAsksForTheSortDefault:
    """All five write sites, so a new hardcode in any one of them fails. The three
    COPY rewrites reach the funnel through ``write_funnels.rewrite_file_through_funnel``."""

    def test_fix_compression(self, monkeypatch, places_test_file, tmp_path):
        recorded = _spy(monkeypatch, "write_parquet_with_metadata", write_funnels)

        check_fixes.fix_compression(places_test_file, str(tmp_path / "out.parquet"))

        assert _row_group_kwarg(recorded) == DEFAULT_ROW_GROUP_ROWS

    def test_fix_row_groups(self, monkeypatch, places_test_file, tmp_path):
        recorded = _spy(monkeypatch, "write_parquet_with_metadata", write_funnels)

        check_fixes.fix_row_groups(places_test_file, str(tmp_path / "out.parquet"))

        assert _row_group_kwarg(recorded) == DEFAULT_ROW_GROUP_ROWS

    def test_fix_bbox_removal(self, monkeypatch, places_test_file, tmp_path):
        recorded = _spy(monkeypatch, "write_parquet_with_metadata", write_funnels)

        check_fixes.fix_bbox_removal(places_test_file, str(tmp_path / "out.parquet"), "bbox")

        assert _row_group_kwarg(recorded) == DEFAULT_ROW_GROUP_ROWS

    def test_fix_bbox_column(self, monkeypatch, places_test_file, tmp_path):
        recorded = _spy(monkeypatch, "add_bbox_column")

        check_fixes.fix_bbox_column(places_test_file, str(tmp_path / "out.parquet"))

        assert _row_group_kwarg(recorded) == DEFAULT_ROW_GROUP_ROWS

    def test_fix_spatial_ordering_inherits_the_sort_default(
        self, monkeypatch, places_test_file, tmp_path
    ):
        """The Hilbert repair and ``gpio sort hilbert`` write the same row-group size."""
        recorded = _spy(monkeypatch, "hilbert_order")

        check_fixes.fix_spatial_ordering(places_test_file, str(tmp_path / "out.parquet"))

        assert _row_group_kwarg(recorded) == DEFAULT_ROW_GROUP_ROWS


class TestTheFixDefaultIsDerivedRatherThanTyped:
    """The number must stay tied to the band and to the writer's vector."""

    def test_it_sits_inside_the_band_check_optimization_scores(self):
        spatial_low, spatial_high = SPATIAL_ROW_COUNT_RANGE

        assert spatial_low <= DEFAULT_ROW_GROUP_ROWS <= spatial_high

    def test_it_is_a_whole_writer_vector_so_the_writer_passes_it_through(self):
        assert DEFAULT_ROW_GROUP_ROWS % WRITER_VECTOR_ROWS == 0
        assert align_to_writer_vector(DEFAULT_ROW_GROUP_ROWS) == DEFAULT_ROW_GROUP_ROWS

    def test_no_write_site_names_a_literal_row_count(self):
        """No fix write site names a literal row count, which could drift out of the band."""
        requested = set(re.findall(r"row_group_rows=([^,\n)]+)", CHECK_FIXES_SOURCE))

        # `row_group_rows` comes from resolve_row_group_rows_for_rewrite, keeping the input's group
        # count and otherwise returns DEFAULT_ROW_GROUP_ROWS.
        assert requested == {"DEFAULT_ROW_GROUP_ROWS", "row_group_rows"}, (
            "core/check_fixes.py asks a writer for a row-group size that is not "
            "the derived sort default. Use DEFAULT_ROW_GROUP_ROWS so the "
            f"value stays inside SPATIAL_ROW_COUNT_RANGE (#972). Found: {sorted(requested)}"
        )

    def test_the_summary_line_reports_the_size_actually_written(self, monkeypatch, tmp_path):
        """The summary line reports the row-group size the fix actually wrote."""
        _spy(monkeypatch, "fix_compression")

        summary = check_fixes._apply_compression_fix(
            {"row_groups": {"fix_available": True}},
            str(tmp_path / "in.parquet"),
            str(tmp_path / "out.parquet"),
            None,
            False,
            None,
        )

        assert summary == [f"Optimized row groups ({DEFAULT_ROW_GROUP_ROWS:,} rows/group)"]


@pytest.fixture
def oversized_row_group_file(places_test_file, tmp_path) -> str:
    """A file with enough rows that a 100,352-row layout has two groups.
    A file under 64 MB with a single row group is exempt from the row-group factor.
    """
    source = pq.read_table(places_test_file).select(["fsq_place_id", "geometry"])
    schema_metadata = pq.ParquetFile(places_test_file).schema_arrow.metadata
    copies = -(-110_000 // source.num_rows)
    table = (
        pa.concat_tables([source] * copies)
        .slice(0, 110_000)
        .combine_chunks()
        .replace_schema_metadata(schema_metadata)
    )
    path = tmp_path / "oversized.parquet"
    pq.write_table(table, path, compression="ZSTD")
    return str(path)


class TestAFixedFilePassesTheRowGroupFactor:
    """The issue's own reproduction, end to end through the real writer."""

    def test_fix_row_groups_leaves_the_file_inside_the_spatial_band(
        self, oversized_row_group_file, tmp_path
    ):
        fixed = str(tmp_path / "fixed.parquet")

        check_fixes.fix_row_groups(oversized_row_group_file, fixed)

        verdict = _check_row_group_size(fixed)
        assert verdict["passed"], verdict["detail"]
        assert_band_output_is_sound(fixed, version="1.1")

    def test_the_old_constant_is_what_failed_it(self, oversized_row_group_file, tmp_path):
        """Control: the same file written the old way still fails, so the test
        above is measuring the fix and not the fixture."""
        fixed = str(tmp_path / "legacy.parquet")
        real_writer = write_funnels.write_parquet_with_metadata

        def write_at_100k(*args, **kwargs):
            kwargs["row_group_rows"] = 100_000
            return real_writer(*args, **kwargs)

        with mock.patch.object(write_funnels, "write_parquet_with_metadata", write_at_100k):
            check_fixes.fix_row_groups(oversized_row_group_file, fixed)

        verdict = _check_row_group_size(fixed)
        assert not verdict["passed"]
        assert "100,352" not in verdict["detail"]  # it reports the average, not the group size
        assert "55,000 rows per group" in verdict["detail"]
        # The control differs from the test above in the band and nothing else:
        # the legacy layout is still a file gpio's own validator accepts.
        assert_band_output_is_sound(fixed, version="1.1")


@pytest.fixture
def spatially_oversized_file(places_test_file, tmp_path) -> str:
    """110,000 rows in two 55,000-row groups: inside the general band, outside the spatial one.
    Two groups, because a sub-64 MB file with one is exempt from the assessment.
    """
    source = pq.read_table(places_test_file).select(["fsq_place_id", "geometry"])
    schema_metadata = pq.ParquetFile(places_test_file).schema_arrow.metadata
    copies = -(-110_000 // source.num_rows)
    table = (
        pa.concat_tables([source] * copies)
        .slice(0, 110_000)
        .combine_chunks()
        .replace_schema_metadata(schema_metadata)
    )
    path = tmp_path / "spatially_oversized.parquet"
    pq.write_table(table, path, compression="ZSTD", row_group_size=55_000)
    return str(path)


def _row_group_factor(output: str) -> str:
    """The ``check optimization`` checklist line for the row-group factor."""
    lines = [line for line in output.splitlines() if "Row Group Size" in line]
    assert lines, f"no row-group line in:\n{output}"
    return lines[0]


class TestTheIssuesOwnReproductionThroughTheCli:
    """``--fix`` then ``check optimization`` through the CLI, which decides if a fix runs."""

    def test_check_row_group_fix_leaves_a_file_that_passes_check_optimization(
        self, spatially_oversized_file
    ):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        runner = CliRunner()
        fix = runner.invoke(
            cli,
            ["check", "row-group", spatially_oversized_file, "--fix", "--no-backup"],
            input="y\n",
        )
        assert fix.exit_code == 0, fix.output
        assert "No fix needed" not in fix.output, fix.output

        after = runner.invoke(cli, ["check", "optimization", spatially_oversized_file])
        assert "✓ Row Group Size" in _row_group_factor(after.output), after.output
        assert_band_output_is_sound(spatially_oversized_file, version="1.1")

    def test_check_all_fix_leaves_a_file_that_passes_check_optimization(
        self, spatially_oversized_file
    ):
        """The issue's literal transcript: ``check all --fix``, then ``check optimization``."""
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        runner = CliRunner()
        fix = runner.invoke(
            cli,
            ["check", "all", spatially_oversized_file, "--fix", "--no-backup"],
            input="y\n",
        )
        assert fix.exit_code == 0, fix.output

        after = runner.invoke(cli, ["check", "optimization", spatially_oversized_file])
        assert "✓ Row Group Size" in _row_group_factor(after.output), after.output
        # `check all` names the version from its own checks, so a 1.0 input is
        # repaired as 1.0 rather than upgraded behind the user.
        assert_band_output_is_sound(spatially_oversized_file, version="1.0")

    def test_a_file_already_in_the_spatial_band_is_left_alone(
        self, spatially_oversized_file, tmp_path
    ):
        """The other half: ``--fix`` must still decline when there is nothing to do."""
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        runner = CliRunner()
        runner.invoke(
            cli,
            ["check", "row-group", spatially_oversized_file, "--fix", "--no-backup"],
            input="y\n",
        )
        before = Path(spatially_oversized_file).read_bytes()

        again = runner.invoke(
            cli,
            ["check", "row-group", spatially_oversized_file, "--fix", "--no-backup"],
            input="y\n",
        )

        assert "No fix needed" in again.output, again.output
        assert Path(spatially_oversized_file).read_bytes() == before
        assert_band_output_is_sound(spatially_oversized_file, version="1.1")


class TestTheTriggerFollowsTheSpatialBand:
    """``fix_available`` derives from the band ``--fix`` actually writes into."""

    def test_a_general_band_file_still_reads_as_optimal_but_offers_a_fix(
        self, spatially_oversized_file
    ):
        """A general-band file keeps its optimal verdict, but ``--fix`` offers to regroup it."""
        from geoparquet_io.core.check_parquet_structure import check_row_groups

        results = check_row_groups(spatially_oversized_file, return_results=True, quiet=True)

        assert results["row_status"] == "optimal"
        assert results["passed"] is True
        assert results["fix_available"] is True

    def test_a_spatial_band_file_offers_nothing(self, spatially_oversized_file, tmp_path):
        from geoparquet_io.core.check_parquet_structure import check_row_groups

        table = pq.read_table(spatially_oversized_file)
        inside = tmp_path / "inside.parquet"
        pq.write_table(table, inside, compression="ZSTD", row_group_size=DEFAULT_ROW_GROUP_ROWS)

        results = check_row_groups(str(inside), return_results=True, quiet=True)

        assert results["row_status"] == "optimal"
        assert results["fix_available"] is False

    def test_a_small_single_group_file_is_still_exempt(self, places_test_file):
        """The leniency has to survive: 766 rows is below both bands, but
        rewriting a one-group file into 49,152-row groups changes nothing."""
        from geoparquet_io.core.check_parquet_structure import check_row_groups

        results = check_row_groups(places_test_file, return_results=True, quiet=True)

        assert results["fix_available"] is False

    def test_the_report_does_not_call_a_file_optimal_and_offer_a_fix_in_silence(
        self, spatially_oversized_file, caplog
    ):
        """The user sees *why* a green line is about to be acted on."""
        import logging

        from geoparquet_io.core.check_parquet_structure import check_row_groups

        with caplog.at_level(logging.INFO, logger="geoparquet_io"):
            results = check_row_groups(spatially_oversized_file, return_results=True)
        printed = caplog.text

        assert results["fix_available"] is True
        assert "--fix rewrites at 49,152 rows per group" in printed
        assert any("10,000-50,000" in rec for rec in results["recommendations"]), results[
            "recommendations"
        ]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
