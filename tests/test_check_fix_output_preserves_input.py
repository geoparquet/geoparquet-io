"""``gpio check ... --fix --fix-output OTHER`` must leave the input byte-identical.
Only an in-place fix may touch the input, and it takes the backup first.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core import check_fixes, file_utils
from geoparquet_io.core.check_fixes import _place_result, fix_bbox_all
from geoparquet_io.core.exceptions import GeoParquetError
from tests.native_geo_probes import spec_problems

# Inputs: one per defect a `--fix` repairs, each built so the fix really runs.


def build_bbox_covering_missing(places_v11_file: str | Path, tmp_path: Path) -> Path:
    """1.1, a ``bbox`` column, no ``covering``: the ``fix_bbox_all`` branch with no rewrite."""
    target = tmp_path / "input.parquet"
    shutil.copy2(places_v11_file, target)
    return target


def build_bbox_column_missing(places_test_file: str | Path, tmp_path: Path) -> Path:
    """No bbox column at all: ``check bbox --fix`` adds one."""
    target = tmp_path / "input.parquet"
    with pq.ParquetFile(str(places_test_file)) as reader:
        table = reader.read().drop(["bbox"])
    pq.write_table(table, str(target))
    return target


def build_bbox_undeclared(fields_geom_type_only_file: str | Path, tmp_path: Path) -> Path:
    """Native-geo-only carrying a bbox column: ``check bbox --fix`` removes it."""
    target = tmp_path / "input.parquet"
    shutil.copy2(fields_geom_type_only_file, target)
    return target


def build_snappy(places_test_file: str | Path, tmp_path: Path) -> Path:
    """SNAPPY: ``check compression --fix`` re-compresses it."""
    target = tmp_path / "input.parquet"
    with pq.ParquetFile(str(places_test_file)) as reader:
        table = reader.read()
    pq.write_table(table, str(target), compression="snappy")
    return target


def build_tiny_row_groups(places_test_file: str | Path, tmp_path: Path) -> Path:
    """Five-row row groups: ``check row-group --fix`` merges them."""
    target = tmp_path / "input.parquet"
    with pq.ParquetFile(str(places_test_file)) as reader:
        table = reader.read()
    pq.write_table(table, str(target), row_group_size=5, compression="zstd")
    return target


def build_unsorted(unsorted_test_file: str | Path, tmp_path: Path) -> Path:
    """Rows in id order across 15 row groups: ``check spatial --fix`` sorts them."""
    target = tmp_path / "input.parquet"
    shutil.copy2(unsorted_test_file, target)
    return target


#: ``(subcommand, builder, fixture the builder needs)``, with one entry per *branch* of
#: ``check bbox``, because the branches differ in whether they rewrite.
CASES = [
    pytest.param("bbox", build_bbox_covering_missing, "places_v11_file", id="bbox-covering-only"),
    pytest.param("bbox", build_bbox_column_missing, "places_test_file", id="bbox-add-column"),
    pytest.param(
        "bbox", build_bbox_undeclared, "fields_geom_type_only_file", id="bbox-remove-column"
    ),
    pytest.param("compression", build_snappy, "places_test_file", id="compression"),
    pytest.param("row-group", build_tiny_row_groups, "places_test_file", id="row-group"),
    pytest.param("spatial", build_unsorted, "unsorted_test_file", id="spatial"),
    pytest.param("all", build_bbox_covering_missing, "places_v11_file", id="all-covering-only"),
    pytest.param("all", build_tiny_row_groups, "places_test_file", id="all-tiny-row-groups"),
]


#: Spec failures a fix is known to *introduce*, by case id. ``check spatial --fix`` upgrades the
#: 1.0 fixture to 1.1 with a covering whose struct order the spec does not accept.
KNOWN_INTRODUCED_SPEC_FAILURES = {
    "spatial": {"covering_bbox_structure_geometry"},
}


def _spec_failure_names(path: Path) -> set[str]:
    return {problem.split(":", 1)[0] for problem in spec_problems(path)}


def _dot_alias(path: Path) -> str:
    """``dir/./name``: a second spelling of one path.
    Built as a string, because ``pathlib`` collapses a ``.`` segment.
    """
    return f"{path.parent}{os.sep}.{os.sep}{path.name}"


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _rows(path: Path) -> int:
    with pq.ParquetFile(str(path)) as reader:
        return reader.metadata.num_rows


def _run(*args: str, input: str | None = None):
    return CliRunner().invoke(cli, ["check", *args], input=input)


def _assert_nothing_left_behind(tmp_path: Path) -> None:
    assert list(tmp_path.glob(".gpio-stage-*")) == [], "a staging file was left behind"
    assert list(tmp_path.glob("*.tmp")) == [], "a staging file was left behind"


@pytest.mark.parametrize(("subcommand", "builder", "fixture_name"), CASES)
def test_a_fix_to_another_path_leaves_the_input_byte_identical(
    subcommand, builder, fixture_name, request, tmp_path
):
    """Repair *elsewhere*, touch nothing here: no rewrite, no ``.bak``, no scratch."""
    source = builder(request.getfixturevalue(fixture_name), tmp_path)
    before = _digest(source)
    rows_in = _rows(source)
    problems_in = _spec_failure_names(source)
    output = tmp_path / "output.parquet"

    result = _run(subcommand, str(source), "--fix", "--fix-output", str(output))
    assert result.exit_code == 0, result.output

    # Non-vacuity: a fix that declined to run cannot destroy anything.
    assert "No fix needed" not in result.output, result.output
    assert "No fixes needed" not in result.output, result.output

    assert source.exists(), (
        f"`check {subcommand} --fix --fix-output` wrote elsewhere and destroyed the input"
    )
    assert _digest(source) == before, (
        f"`check {subcommand} --fix --fix-output` rewrote the input it was told not to touch"
    )
    assert output.exists(), f"`check {subcommand} --fix --fix-output` produced no output"
    assert _rows(output) == rows_in
    allowed = KNOWN_INTRODUCED_SPEC_FAILURES.get(request.node.callspec.id, set())
    assert _spec_failure_names(output) - problems_in <= allowed, (
        f"the fix introduced spec failures: {sorted(_spec_failure_names(output) - problems_in)}"
    )

    # Nothing was at risk, so nothing was backed up; nothing was left behind.
    assert not source.with_name(source.name + ".bak").exists()
    _assert_nothing_left_behind(tmp_path)


# A second spelling of the input's own path is an in-place fix and takes the backup first.
# `is_same_file_path` decides that, not string equality.


@pytest.mark.parametrize("subcommand", ["bbox", "all"])
def test_an_aliased_fix_output_is_an_in_place_fix_with_a_backup(
    subcommand, places_v11_file, tmp_path
):
    source = build_bbox_covering_missing(places_v11_file, tmp_path)
    before = _digest(source)
    problems_in = _spec_failure_names(source)
    alias = _dot_alias(source)

    result = _run(subcommand, str(source), "--fix", "--fix-output", str(alias))
    assert result.exit_code == 0, result.output

    backup = source.with_name(source.name + ".bak")
    assert backup.exists(), "an aliased --fix-output was treated as another file: no backup"
    assert _digest(backup) == before
    assert _digest(source) != before, "the in-place fix left the file untouched"
    assert _spec_failure_names(source) <= problems_in
    _assert_nothing_left_behind(tmp_path)


def test_check_all_with_an_aliased_fix_output_and_no_backup_still_asks(places_v11_file, tmp_path):
    """``--no-backup`` on an in-place fix prompts; an alias must not skip the prompt."""
    source = build_bbox_covering_missing(places_v11_file, tmp_path)
    before = _digest(source)
    alias = _dot_alias(source)

    result = _run(
        "all", str(source), "--fix", "--fix-output", str(alias), "--no-backup", input="n\n"
    )

    assert result.exit_code != 0
    assert "without backup" in result.output
    assert _digest(source) == before


def test_a_fix_output_differing_only_in_case_is_an_in_place_fix(places_v11_file, tmp_path):
    """``--fix-output IN.parquet`` for ``in.parquet`` is in place on a case-insensitive filesystem.
    ``Path.resolve()`` does not fold case on macOS.
    """
    source = build_bbox_covering_missing(places_v11_file, tmp_path)
    alias = tmp_path / "INPUT.parquet"
    if not alias.exists():
        pytest.skip("case-sensitive filesystem")
    before = _digest(source)
    problems_in = _spec_failure_names(source)

    result = _run("bbox", str(source), "--fix", "--fix-output", str(alias))
    assert result.exit_code == 0, result.output

    backup = source.with_name(source.name + ".bak")
    assert backup.exists(), "a case-only alias was treated as another file: no backup"
    assert _digest(backup) == before
    assert _digest(source) != before
    assert _spec_failure_names(source) <= problems_in


# `apply_all_fixes` takes its check results from the caller, so `_place_result` must be safe
# with the user's own file even if `check all --fix` never hands it one.


class TestPlaceResult:
    """The one place a finished fix is put at the output path."""

    def test_a_scratch_file_is_copied_and_left_to_its_owner(self, tmp_path):
        """A scratch copy is removed by ``file_utils.scratch_file``, not consumed here."""
        scratch = tmp_path / "scratch.parquet"
        scratch.write_bytes(b"a rewrite")
        output = tmp_path / "output.parquet"
        output.write_bytes(b"a stale output to be replaced")

        _place_result(str(scratch), str(output))

        assert scratch.read_bytes() == b"a rewrite"
        assert output.read_bytes() == b"a rewrite"
        _assert_nothing_left_behind(tmp_path)

    def test_an_aliased_output_is_left_alone(self, tmp_path, monkeypatch):
        """``--fix-output ./out.parquet`` for ``out.parquet`` is not a second file.
        Copying it onto itself would raise ``SameFileError``.
        """
        output = tmp_path / "output.parquet"
        output.write_bytes(b"already in place")
        alias = _dot_alias(output)

        def never(*args, **kwargs):
            raise AssertionError(f"a file was placed on top of itself: {args}")

        monkeypatch.setattr(check_fixes.shutil, "copy2", never)
        monkeypatch.setattr(os, "replace", never)

        _place_result(str(output), str(alias))

        assert output.read_bytes() == b"already in place"

    def test_a_failed_placement_leaves_an_existing_output_intact(self, tmp_path, monkeypatch):
        """The swap is ``file_utils.atomic_write``'s: a move that dies mid-way touches nothing."""
        scratch = tmp_path / "scratch.parquet"
        scratch.write_bytes(b"a rewrite")
        output = tmp_path / "output.parquet"
        output.write_bytes(b"the previous output")

        def die_half_way(src, dst, *args, **kwargs):
            Path(dst).write_bytes(b"half")
            raise OSError("disk went away")

        monkeypatch.setattr(check_fixes.shutil, "copy2", die_half_way)

        with pytest.raises(OSError, match="disk went away"):
            _place_result(str(scratch), str(output))

        assert output.read_bytes() == b"the previous output"
        _assert_nothing_left_behind(tmp_path)

    def test_the_users_input_is_copied_even_over_an_existing_output(self, tmp_path):
        """The copy goes through the same staging, so the swap stays atomic."""
        source = tmp_path / "input.parquet"
        source.write_bytes(b"the original bytes")
        output = tmp_path / "output.parquet"
        output.write_bytes(b"a stale output to be replaced")

        _place_result(str(source), str(output))

        assert source.read_bytes() == b"the original bytes"
        assert output.read_bytes() == b"the original bytes"
        _assert_nothing_left_behind(tmp_path)


class TestFixBboxAllStaging:
    """``fix_bbox_all``'s in-place rewrite, which is the only branch that stages."""

    def test_an_in_place_column_fix_leaves_no_staging_file(self, places_test_file, tmp_path):
        target = build_bbox_column_missing(places_test_file, tmp_path)
        before = _digest(target)

        fix_bbox_all(str(target), str(target), needs_column=True, needs_metadata=False)

        assert _digest(target) != before, "the in-place fix left the file untouched"
        assert "bbox" in pq.read_schema(str(target)).names
        _assert_nothing_left_behind(tmp_path)

    def test_a_failed_in_place_column_fix_keeps_the_original(
        self, places_test_file, tmp_path, monkeypatch
    ):
        """A failed rewrite removes its scratch file and leaves the original untouched."""
        target = build_bbox_column_missing(places_test_file, tmp_path)
        before = _digest(target)

        def explode(input_parquet, output_parquet, **kwargs):
            Path(output_parquet).write_bytes(b"half a parquet file")
            raise RuntimeError("disk went away")

        monkeypatch.setattr(check_fixes, "add_bbox_column", explode)

        with pytest.raises(RuntimeError, match="disk went away"):
            check_fixes.fix_bbox_all(
                str(target), str(target), needs_column=True, needs_metadata=False
            )

        assert _digest(target) == before
        _assert_nothing_left_behind(tmp_path)

    def test_nothing_to_do_writes_nothing(self, places_test_file, tmp_path):
        """With both flags false, ``fix_bbox_all`` neither moves the input nor reports a fix."""
        source = tmp_path / "input.parquet"
        shutil.copy2(places_test_file, source)
        before = _digest(source)
        output = tmp_path / "output.parquet"

        result = fix_bbox_all(str(source), str(output), needs_column=False, needs_metadata=False)

        assert result == {"fix_applied": None, "success": True}
        assert _digest(source) == before
        assert not output.exists()


class TestCheckAllScratchFiles:
    @pytest.fixture
    def scratch(self, tmp_path, monkeypatch) -> Path:
        """Point ``tempfile`` at a directory this test can inspect."""
        scratch = tmp_path / "scratch"
        scratch.mkdir()
        monkeypatch.setattr(tempfile, "tempdir", str(scratch))
        return scratch

    def test_a_verbose_run_names_each_step_and_leaves_no_scratch(
        self, unsorted_test_file, tmp_path, scratch
    ):
        source = tmp_path / "input.parquet"
        with pq.ParquetFile(str(unsorted_test_file)) as reader:
            table = reader.read()
        pq.write_table(table, str(source), compression="snappy", row_group_size=10)
        output = tmp_path / "output.parquet"

        result = _run(
            "all",
            str(source),
            "--fix",
            "--fix-output",
            str(output),
            "--verbose",
            "--random-sample-size",
            "20",
        )
        assert result.exit_code == 0, result.output

        assert "[3/4] Applying Hilbert spatial ordering" in result.output
        assert "[4/4] Optimizing compression and row groups" in result.output
        assert output.exists()
        assert list(scratch.iterdir()) == [], "a scratch file was left behind"

    def test_a_failing_step_removes_the_scratch_and_keeps_the_input(
        self, places_test_file, tmp_path, scratch, monkeypatch
    ):
        source = tmp_path / "input.parquet"
        shutil.copy2(places_test_file, source)
        before = _digest(source)
        output = tmp_path / "output.parquet"

        def sort_into(src, dst, *args, **kwargs):
            shutil.copy2(src, dst)

        def explode(*args, **kwargs):
            raise RuntimeError("disk went away")

        monkeypatch.setattr(check_fixes, "fix_spatial_ordering", sort_into)
        monkeypatch.setattr(check_fixes, "fix_compression", explode)
        results = {"spatial": {"fix_available": True}, "compression": {"fix_available": True}}

        with pytest.raises(GeoParquetError, match="disk went away"):
            check_fixes.apply_all_fixes(str(source), str(output), results)

        assert _digest(source) == before
        assert not output.exists()
        assert list(scratch.iterdir()) == [], "the failed chain left its scratch behind"

    def test_a_scratch_that_will_not_delete_does_not_fail_the_fix(self, scratch, monkeypatch):
        """The scratch owner gives up quietly on a file Windows will not release."""
        monkeypatch.setattr(file_utils, "_UNLINK_WAITS", (0,))

        def refuse(self, **_kwargs):
            raise OSError("busy")

        with file_utils.scratch_file() as path:  # no raise on the way out
            Path(path).write_bytes(b"x")
            monkeypatch.setattr(Path, "unlink", refuse)
