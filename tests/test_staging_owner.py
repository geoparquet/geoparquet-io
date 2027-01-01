"""Every command that writes over a destination stages through ``file_utils.atomic_write``.
A failed publish leaves the destination intact and no temp file; file modes are kept.
"""

from __future__ import annotations

import gc
import os
import shutil
import stat
import tempfile
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner
from hypothesis import example, given, settings
from hypothesis import strategies as st

from geoparquet_io.cli.main import cli
from geoparquet_io.core.duckdb_utils import get_duckdb_connection
from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.file_utils import atomic_write

DATA = Path(__file__).parent / "data"
BUILDINGS = DATA / "buildings_test.parquet"


def _cells(work: Path) -> Path:
    """An H3 r9 aggregate of the buildings fixture: an overview ladder's base."""
    from geoparquet_io.api.table import read

    path = work / "cells.parquet"
    read(str(BUILDINGS)).aggregate_h3(9).write(str(path))
    return path


def _command(name: str, work: Path, sibs: Path) -> tuple[list[str], Path]:
    """The CLI arguments for *name* and the existing file it writes over."""
    src = work / "in.parquet"
    out = work / "out.parquet"
    if name == "process_overview":
        cells = _cells(sibs)
        out.write_bytes(b"precious")
        args = ["process", "overview", str(cells), "--levels", "8", "--overview-out", str(out)]
        return [*args, "--output-dir", str(sibs), "--force"], out
    shutil.copy(BUILDINGS, src)
    if name == "process_simplify":
        out.write_bytes(b"precious")
        return ["process", "simplify", str(src), str(out), "--tolerance", "0.00001"], out
    if name == "convert_reproject":
        return ["convert", "reproject", str(src), str(src), "--overwrite", "-d", "EPSG:3857"], src
    if name == "check_bbox_fix":
        return ["check", "bbox", str(src), "--fix"], src
    assert name == "add_geometry_metrics"
    out.write_bytes(b"precious")
    return ["add", "geometry-metrics", str(src), str(out), "--overwrite"], out


COMMANDS = (
    "process_overview",
    "process_simplify",
    "convert_reproject",
    "check_bbox_fix",
    "add_geometry_metrics",
)

#: (test, case) -> reason, for a cell that fails before the staging owner. Empty
#: since the owner landed: every command stages through file_utils.atomic_write.
XFAIL: dict[tuple[str, str], str] = {}


def _cases(test: str, *values) -> list:
    """*values* as params, each strictly xfailed where ``XFAIL`` names it."""
    params = []
    for value in values:
        ident = (
            "-".join(v if isinstance(v, str) else v[0] for v in value)
            if isinstance(value, tuple)
            else value
        )
        reason = XFAIL.get((test, ident))
        marks = [pytest.mark.xfail(strict=True, reason=reason)] if reason else []
        params.append(
            pytest.param(*(value if isinstance(value, tuple) else (value,)), marks=marks, id=ident)
        )
    return params


_FAILURES = (("oserror", OSError), ("ctrl_c", KeyboardInterrupt))


@pytest.mark.parametrize(
    ("name", "failure"),
    _cases(
        "publish",
        *((name, (label, failure)) for name in COMMANDS for label, failure in _FAILURES),
    ),
)
def test_a_failed_publish_leaves_the_destination_and_no_temp(name, failure, tmp_path, monkeypatch):
    """The publish step fails; the destination is untouched and nothing is left over."""
    work = tmp_path / "work"
    sibs = tmp_path / "sibs"
    scratch = tmp_path / "scratch"
    for d in (work, sibs, scratch):
        d.mkdir()
    args, destination = _command(name, work, sibs)
    listing = sorted(p.name for p in work.iterdir())
    before = destination.read_bytes()

    failure = failure[1]

    def refuse(*_args, **_kwargs):
        raise failure("injected publish failure")

    # The process database keeps a spill directory; open it outside the watched one.
    get_duckdb_connection().close()
    monkeypatch.setattr(tempfile, "tempdir", str(scratch))
    for module, attr in ((os, "replace"), (os, "rename"), (shutil, "move")):
        monkeypatch.setattr(module, attr, refuse)
    result = CliRunner().invoke(cli, args)
    monkeypatch.undo()

    assert result.exit_code != 0, result.output
    # The captured exception retains closed connection frames. End that
    # lifetime before checking connection-owned spill marker cleanup.
    del result
    gc.collect()
    assert destination.read_bytes() == before, "the destination was written although the run failed"
    assert sorted(p.name for p in work.iterdir()) == listing
    assert not list(scratch.rglob("*")), "a temp file outlived the failed run"


def _umask_mode() -> int:
    mask = os.umask(0)
    os.umask(mask)
    return 0o666 & ~mask


@pytest.mark.parametrize("name", _cases("mode", *COMMANDS))
@pytest.mark.skipif(
    os.name == "nt", reason="Windows chmod does not implement POSIX permission bits"
)
def test_a_rewrite_keeps_the_destinations_mode(name, tmp_path):
    work = tmp_path / "work"
    sibs = tmp_path / "sibs"
    work.mkdir()
    sibs.mkdir()
    args, destination = _command(name, work, sibs)
    os.chmod(destination, 0o640)
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert stat.S_IMODE(destination.stat().st_mode) == 0o640


NEW_OUTPUTS = {
    "process_overview": lambda src, out, sibs: [
        "process",
        "overview",
        str(_cells(sibs)),
        "--levels",
        "8",
        "--overview-out",
        str(out),
        "--output-dir",
        str(sibs),
    ],
    "process_simplify": lambda src, out, _sibs: [
        "process",
        "simplify",
        str(src),
        str(out),
        "--tolerance",
        "0.00001",
    ],
    "convert_reproject": lambda src, out, _sibs: ["convert", "reproject", str(src), str(out)],
    "add_geometry_metrics": lambda src, out, _sibs: ["add", "geometry-metrics", str(src), str(out)],
    "check_bbox_fix_output": lambda src, out, _sibs: [
        "check",
        "bbox",
        str(src),
        "--fix",
        "--fix-output",
        str(out),
    ],
}


@pytest.mark.parametrize("name", _cases("new", *sorted(NEW_OUTPUTS)))
def test_a_new_output_gets_the_umask_mode(name, tmp_path):
    sibs = tmp_path / "sibs"
    sibs.mkdir()
    src = tmp_path / "in.parquet"
    shutil.copy(BUILDINGS, src)
    src.chmod(0o777)
    out = tmp_path / "out.parquet"
    result = CliRunner().invoke(cli, NEW_OUTPUTS[name](src, out, sibs))
    assert result.exit_code == 0, result.output
    assert stat.S_IMODE(out.stat().st_mode) == _umask_mode()


@pytest.mark.parametrize("command", _cases("symlink", "bbox", "compression"))
def test_an_in_place_fix_of_a_symlink_rewrites_its_target(command, tmp_path):
    """The link stays a link, and the file it names is the one fixed."""
    real = tmp_path / "real.parquet"
    pq.write_table(pq.read_table(BUILDINGS), real, compression="snappy")
    link = tmp_path / "link.parquet"
    link.symlink_to(real)
    before = real.read_bytes()

    result = CliRunner().invoke(cli, ["check", command, str(link), "--fix"])

    assert result.exit_code == 0, result.output
    assert link.is_symlink(), "the in-place fix replaced the link with a regular file"
    assert real.read_bytes() != before, "the link's target was not fixed"


def test_a_second_in_place_fix_keeps_the_first_backup(tmp_path):
    """The ``.bak`` holding the original is never written over."""
    target = tmp_path / "f.parquet"
    pq.write_table(pq.read_table(BUILDINGS), target, compression="snappy")
    original = target.read_bytes()

    first = CliRunner().invoke(cli, ["check", "compression", str(target), "--fix"])
    assert first.exit_code == 0, first.output
    fixed_once = target.read_bytes()
    second = CliRunner().invoke(cli, ["check", "bbox", str(target), "--fix"])
    assert second.exit_code == 0, second.output

    assert Path(f"{target}.bak").read_bytes() == original
    backups = sorted(p.name for p in tmp_path.iterdir() if p.name != target.name)
    assert backups == ["f.parquet.bak", "f.parquet.bak.1"], backups
    assert Path(f"{target}.bak.1").read_bytes() == fixed_once
    assert f"Created backup: {target}.bak.1" in second.output


def test_scratch_dir_retries_a_released_leftover(monkeypatch):
    from geoparquet_io.core.file_utils import scratch_dir

    real_unlink = Path.unlink
    failures = []

    def unlink(path, *args, **kwargs):
        if os.path.basename(path) == "response.gfs" and not failures:
            failures.append(path)
            raise PermissionError("handle still closing")
        return real_unlink(path, *args, **kwargs)

    with scratch_dir() as directory:
        leftover = Path(directory) / "response.gfs"
        leftover.write_text("schema")
        monkeypatch.setattr(Path, "unlink", unlink)
    assert failures
    assert not leftover.exists()
    assert not Path(directory).exists()


#: What runs once a funnel starts writing. Each call can fail on its way in and on its way out.
_FUNNEL_STEPS = (
    "_plain_copy_to",
    "_write_strategy_output",
    "write_arrow_table",
    "written_geo_block",
    "ensure_located_row_groups",
    "apply_nonplanar_edges",
    "patch_or_rewrite",
    "_auto_fix_vecorel_if_needed",
)
_STRATEGIES = ("auto", "duckdb-kv", "in-memory", "streaming", "disk-rewrite")


def _run_funnel(funnel: str, strategy: str, version: str, out: str) -> None:
    from geoparquet_io.core import write_funnels
    from geoparquet_io.core.duckdb_utils import sql_path

    options = {"geoparquet_version": version}
    # The file's own 1.0 block sends every version to a rewrite; without it 2.0 is a plain COPY.
    carried = None if version == "2.0" else pq.read_schema(BUILDINGS).metadata
    if funnel == "query":
        with get_duckdb_connection() as con:
            write_funnels.write_parquet_with_metadata(
                con,
                f"SELECT * FROM {sql_path(str(BUILDINGS))}",
                out,
                original_metadata=carried,
                write_strategy=strategy,
                **options,
            )
        return
    table = pq.read_table(BUILDINGS)
    if funnel == "plain":
        write_funnels.write_plain_parquet_table(table.select(["id"]), out)
    else:
        write_funnels.write_geoparquet_table(table, out, write_strategy=strategy, **options)


@settings(max_examples=60, deadline=None)
@given(
    funnel=st.sampled_from(("query", "table", "plain")),
    strategy=st.sampled_from(_STRATEGIES),
    version=st.sampled_from(("1.0", "1.1", "2.0", "parquet-geo-only")),
    fail_at=st.integers(min_value=1, max_value=12),
    failure=st.sampled_from((RuntimeError, KeyboardInterrupt)),
)
@example("query", "auto", "1.1", 2, RuntimeError)
@example("query", "auto", "2.0", 2, RuntimeError)
@example("table", "auto", "1.1", 2, RuntimeError)
@example("table", "duckdb-kv", "1.1", 1, RuntimeError)
@example("plain", "auto", "1.1", 2, KeyboardInterrupt)
def test_a_funnel_write_completes_or_leaves_the_old_file(
    funnel, strategy, version, fail_at, failure
):
    """Whatever step fails, the old bytes stay and nothing is left beside them."""
    from geoparquet_io.core import write_funnels

    calls = 0
    reached = []
    injected = failure("injected")

    def reach_failure_point():
        nonlocal calls
        calls += 1
        if calls == fail_at:
            raise injected

    def failing(name, step):
        def run(*args, **kwargs):
            reached.append(name)
            reach_failure_point()
            result = step(*args, **kwargs)
            reach_failure_point()
            return result

        return run

    with tempfile.TemporaryDirectory() as work, pytest.MonkeyPatch.context() as mp:
        out = Path(work) / "out.parquet"
        out.write_bytes(b"precious")
        for name in _FUNNEL_STEPS:
            mp.setattr(write_funnels, name, failing(name, getattr(write_funnels, name)))
        try:
            _run_funnel(funnel, strategy, version, str(out))
        except failure as raised:
            assert raised is injected
            assert out.read_bytes() == b"precious"
        else:
            assert calls < fail_at
            assert pq.read_metadata(out).num_rows == pq.read_metadata(BUILDINGS).num_rows
        assert os.listdir(work) == ["out.parquet"]
        assert ("_plain_copy_to" in reached) == (funnel == "query" and version == "2.0")


def test_a_failed_streamed_simplify_leaves_the_old_file(tmp_path, monkeypatch):
    from geoparquet_io.core.process import simplify

    out = tmp_path / "out.parquet"
    out.write_bytes(b"precious")

    def fail(*args, **kwargs):
        raise RuntimeError("injected")

    monkeypatch.setattr(simplify, "ensure_located_row_groups", fail)
    with pytest.raises(RuntimeError, match="injected"):
        simplify.simplify_file(str(BUILDINGS), str(out), 0.00001)
    assert out.read_bytes() == b"precious"


@pytest.mark.parametrize("funnel", ["query", "table"])
def test_a_funnel_write_judges_the_path_the_caller_gave(funnel):
    """The staged path is absolute, so only the caller's own path can show a ``..``."""
    with pytest.raises(ValueError, match="traversal"):
        _run_funnel(funnel, "duckdb-kv", "1.1", "../out.parquet")


def test_a_missing_output_directory_is_a_plain_error(tmp_path):
    out = tmp_path / "missing" / "out.parquet"
    result = CliRunner().invoke(cli, ["extract", "geoparquet", str(BUILDINGS), str(out)])
    assert result.exit_code == 1
    assert "missing - output directory" in result.output


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX groups")
def test_a_replaced_file_keeps_its_group(tmp_path):
    out = tmp_path / "out.parquet"
    out.write_bytes(b"old")
    other = next((g for g in os.getgroups() if g != out.stat().st_gid), None)
    if other is None:
        pytest.skip("the user has one group")
    os.chown(out, -1, other)
    out.chmod(0o640)
    _run_funnel("plain", "auto", "1.1", str(out))
    assert (out.stat().st_gid, stat.S_IMODE(out.stat().st_mode)) == (other, 0o640)


@pytest.mark.skipif(os.name == "nt", reason="Windows folds the path itself")
@pytest.mark.parametrize("through_link", [False, True])
def test_a_path_through_a_missing_directory_names_no_file(tmp_path, through_link):
    out = tmp_path / "out.parquet"
    out.write_bytes(b"precious")
    target = f"{tmp_path}/missing/../out.parquet"
    if through_link:
        os.symlink(target, tmp_path / "link.parquet")
        target = str(tmp_path / "link.parquet")
    with pytest.raises(GeoParquetError, match="missing"), atomic_write(target) as staged:
        Path(staged).write_bytes(b"new")
    assert out.read_bytes() == b"precious"


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX pipes")
def test_a_named_pipe_is_not_replaced_by_a_file(tmp_path):
    pipe = tmp_path / "out.parquet"
    os.mkfifo(pipe)
    with pytest.raises(GeoParquetError, match="not a regular file"):
        _run_funnel("query", "auto", "1.1", str(pipe))
    assert stat.S_ISFIFO(pipe.stat().st_mode)


@pytest.mark.skipif(os.name == "nt", reason="needs POSIX modes and symlinks")
def test_a_funnel_write_through_a_symlink_keeps_the_link_and_the_mode(tmp_path):
    real = tmp_path / "real.parquet"
    real.write_bytes(b"old")
    real.chmod(0o640)
    link = tmp_path / "link.parquet"
    link.symlink_to(real)
    _run_funnel("query", "auto", "1.1", str(link))
    assert link.is_symlink()
    assert pq.read_metadata(real).num_rows == pq.read_metadata(BUILDINGS).num_rows
    assert stat.S_IMODE(real.stat().st_mode) == 0o640


@pytest.mark.parametrize("pattern", ["*.parquet", "**/*.parquet", ""])
def test_what_a_killed_write_leaves_is_never_read_as_data(tmp_path, monkeypatch, pattern):
    """A killed process cleans nothing up, and its staged copy can already be a whole file."""
    from geoparquet_io.core import file_utils
    from geoparquet_io.core.duckdb_utils import sql_path
    from geoparquet_io.core.partition.staging import create_staging_dir, run_partitioned_copy

    data = tmp_path / "data"
    data.mkdir()
    shutil.copy(BUILDINGS, data / "a.parquet")
    with monkeypatch.context() as killed:
        killed.setattr(file_utils.shutil, "rmtree", lambda *args, **kwargs: None)
        killed.setattr(file_utils, "unlink_released_file", lambda path: None)
        with pytest.raises(KeyboardInterrupt), atomic_write(str(data / "a.parquet")) as staged:
            shutil.copy(BUILDINGS, staged)
            raise KeyboardInterrupt
        with file_utils.scratch_file(directory=str(data)) as scratch:
            shutil.copy(BUILDINGS, scratch)
        with get_duckdb_connection() as con:
            select = f"SELECT *, 1 AS part FROM {sql_path(str(BUILDINGS))}"
            run_partitioned_copy(con, select, ["part"], create_staging_dir(data / "out"), False)
    assert len(list(data.glob(".gpio*"))) == 3

    out = tmp_path / "out.parquet"
    source = f"{data}/{pattern}" if pattern else str(data)
    result = CliRunner().invoke(cli, ["extract", "geoparquet", source, str(out)])

    assert result.exit_code == 0, result.output
    assert pq.read_metadata(out).num_rows == pq.read_metadata(BUILDINGS).num_rows


def test_an_output_name_as_long_as_the_disk_allows_is_written(tmp_path):
    """A sort stages, and so do the funnel and the footer patch inside it."""
    out = tmp_path / ("n" * 247 + ".parquet")

    result = CliRunner().invoke(cli, ["sort", "hilbert", str(BUILDINGS), str(out)])

    assert result.exit_code == 0, result.output
    assert out.exists()
