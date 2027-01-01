"""Ctrl-C stops ``gpio check`` instead of becoming a "could not run" verdict.
DuckDB 1.5.6 raises a real SIGINT as ``RuntimeError("Query interrupted")``.
"""

from __future__ import annotations

import json
import os
import random
import shutil
import signal
import struct
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import Mock, call

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core import validate
from geoparquet_io.core.check_spatial_order import check_spatial_order
from geoparquet_io.core.duckdb_utils import is_interrupt

QUERY_INTERRUPTED = "Query interrupted"

_GEO = {
    "version": "1.1.0",
    "primary_column": "geometry",
    "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
}


def _wkb_point(x: float, y: float) -> bytes:
    return struct.pack("<BIdd", 1, 1, x, y)


def _write(path: Path) -> str:
    """A small GeoParquet 1.1 file with no bbox column, so ``--fix`` has work to do."""
    table = pa.table(
        {
            "id": pa.array(range(20)),
            "geometry": pa.array([_wkb_point(i, -i) for i in range(20)], pa.binary()),
        }
    ).replace_schema_metadata({b"geo": json.dumps(_GEO).encode()})
    pq.write_table(table, path)
    return str(path)


def _write_unordered(path: Path) -> str:
    """Like :func:`_write`, but shuffled, so ``check spatial --fix`` has work to do."""
    order = list(range(200))
    random.Random(7).shuffle(order)
    table = pa.table(
        {
            "id": pa.array(order),
            "geometry": pa.array([_wkb_point(i, -i) for i in order], pa.binary()),
        }
    ).replace_schema_metadata({b"geo": json.dumps(_GEO).encode()})
    pq.write_table(table, path)
    return str(path)


@pytest.fixture
def fixable_file(tmp_path) -> str:
    return _write(tmp_path / "in.parquet")


def _interrupted(*_args, **_kwargs):
    raise RuntimeError(QUERY_INTERRUPTED)


@pytest.mark.parametrize(
    "exc",
    [
        KeyboardInterrupt(),
        duckdb.InterruptException("INTERRUPT Error: Interrupted!"),
        RuntimeError(QUERY_INTERRUPTED),
        duckdb.Error(QUERY_INTERRUPTED),
    ],
    ids=["keyboard", "duckdb-interrupt", "runtime", "duckdb-error"],
)
def test_is_interrupt_recognises_every_shape(exc):
    assert is_interrupt(exc)


@pytest.mark.parametrize(
    "exc",
    [
        RuntimeError("something else"),
        duckdb.InvalidInputException("Invalid Input Error: Query interrupted by bad WKB"),
        ValueError(QUERY_INTERRUPTED),
    ],
    ids=["other-runtime", "other-duckdb", "other-type"],
)
def test_is_interrupt_ignores_other_errors(exc):
    assert not is_interrupt(exc)


def _wrapped(inner: BaseException) -> Exception:
    """``inner`` re-raised the way ``apply_all_fixes`` wraps it."""
    try:
        try:
            raise inner
        except BaseException as e:
            raise ValueError(f"Failed to apply fixes: {e}") from e
    except ValueError as outer:
        return outer


@pytest.mark.parametrize(
    "inner",
    [RuntimeError(QUERY_INTERRUPTED), duckdb.InterruptException("INTERRUPT Error: Interrupted!")],
    ids=["runtime", "duckdb-interrupt"],
)
def test_is_interrupt_sees_a_wrapped_interrupt(inner):
    assert is_interrupt(_wrapped(inner))


def test_is_interrupt_sees_an_interrupt_in_the_context_chain():
    try:
        try:
            raise RuntimeError(QUERY_INTERRUPTED)
        except RuntimeError:
            raise ValueError("cleanup failed")  # noqa: B904, the implicit context is the point
    except ValueError as outer:
        assert is_interrupt(outer)


def test_is_interrupt_ignores_a_wrapped_ordinary_error():
    assert not is_interrupt(_wrapped(RuntimeError("disk full")))


def test_is_interrupt_survives_a_cause_cycle():
    first, second = RuntimeError("a"), RuntimeError("b")
    first.__cause__ = second
    second.__cause__ = first
    assert not is_interrupt(first)


def test_check_all_fix_writes_output_when_not_interrupted(fixable_file, tmp_path):
    """Control for the test below. Without an interrupt, --fix does write."""
    out = tmp_path / "out.parquet"
    result = CliRunner().invoke(
        cli, ["check", "all", fixable_file, "--fix", "--fix-output", str(out)]
    )
    assert out.exists(), result.output


@pytest.mark.parametrize("stage", ["check_spatial_impl", "check_structure_impl"])
def test_check_all_stops_on_query_interrupted(fixable_file, tmp_path, monkeypatch, stage):
    from geoparquet_io.cli.commands import check as cli_check

    monkeypatch.setattr(cli_check, stage, _interrupted)
    out = tmp_path / "out.parquet"
    result = CliRunner().invoke(
        cli, ["check", "all", fixable_file, "--fix", "--fix-output", str(out)]
    )
    assert result.exit_code == 1, result.output
    assert "Aborted!" in result.output
    assert "could not run" not in result.output
    assert "Spec Validation:" not in result.output
    assert not out.exists()


def test_check_all_stops_on_keyboard_interrupt(fixable_file, tmp_path, monkeypatch):
    """Ctrl-C outside a query arrives as KeyboardInterrupt, through both guards."""
    from geoparquet_io.cli.commands import check as cli_check

    def ctrl_c(*_args, **_kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(cli_check, "check_spatial_impl", ctrl_c)
    out = tmp_path / "out.parquet"
    result = CliRunner().invoke(
        cli, ["check", "all", fixable_file, "--fix", "--fix-output", str(out)]
    )
    assert result.exit_code == 1, result.output
    assert "Aborted!" in result.output
    assert "Spec Validation:" not in result.output
    assert not out.exists()


def test_fix_summary_is_printed_once_on_interrupt(tmp_path, monkeypatch):
    """The stage guard and the file guard both see the interrupt, one summary."""
    from geoparquet_io.cli.commands import check as cli_check

    files = [_write(tmp_path / name) for name in ("a.parquet", "b.parquet")]

    def second_file_interrupted(file_path, *args, **kwargs):
        if Path(file_path).name == "b.parquet":
            raise RuntimeError(QUERY_INTERRUPTED)
        return real_spatial(file_path, *args, **kwargs)

    real_spatial = cli_check.check_spatial_impl
    monkeypatch.setattr(cli_check, "check_spatial_impl", second_file_interrupted)
    result = CliRunner().invoke(
        cli, ["check", "all", str(tmp_path / "*.parquet"), "--all-files", "--fix"]
    )
    assert result.exit_code == 1, result.output
    assert result.output.count("Fixed 1 file:") == 1, result.output
    assert files[0] in result.output


@pytest.mark.parametrize(
    "interrupt",
    [lambda: RuntimeError(QUERY_INTERRUPTED), KeyboardInterrupt],
    ids=["query-interrupted", "keyboard"],
)
@pytest.mark.parametrize(
    ("command", "patched"),
    [("all", "_fix_bbox_and_spatial_ordering"), ("spatial", "fix_spatial_ordering")],
)
def test_multi_file_fix_stops_on_an_interrupted_fix_write(
    tmp_path, monkeypatch, interrupt, command, patched
):
    """A Ctrl-C during one file's fix write stops the run, even when wrapped in ``GeoParquetError``.
    The interrupted file is put back and left with no ``.bak``.
    """
    from geoparquet_io.core import check_fixes

    first = _write_unordered(tmp_path / "a.parquet")
    second = _write_unordered(tmp_path / "b.parquet")
    before = {path: Path(path).read_bytes() for path in (first, second)}
    fixed = []

    def interrupted_write(current_file, *args, **kwargs):
        fixed.append(current_file)
        raise interrupt()

    monkeypatch.setattr(check_fixes, patched, interrupted_write)
    # The shuffled files have no row-group statistics, so gpio would withhold the verdict and not
    # sort them. This test needs the sort to run.
    monkeypatch.setattr(check_fixes, "_batch_sort_wanted", lambda _result: True)
    result = CliRunner().invoke(
        cli, ["check", command, str(tmp_path / "*.parquet"), "--all-files", "--fix"]
    )
    assert result.exit_code == 1, result.output
    assert "Aborted!" in result.output
    assert "Fix failed" not in result.output
    assert len(fixed) == 1, fixed
    assert {path: Path(path).read_bytes() for path in (first, second)} == before
    assert sorted(p.name for p in tmp_path.iterdir()) == ["a.parquet", "b.parquet"]


def test_check_all_stops_when_spec_validation_is_interrupted(fixable_file, tmp_path, monkeypatch):
    monkeypatch.setattr(validate, "validate_geoparquet", _interrupted)
    out = tmp_path / "out.parquet"
    result = CliRunner().invoke(
        cli, ["check", "all", fixable_file, "--fix", "--fix-output", str(out)]
    )
    assert result.exit_code == 1, result.output
    assert "Aborted!" in result.output
    assert "could not run" not in result.output
    assert not out.exists()


def test_multi_file_check_spatial_stops_on_query_interrupted(tmp_path, monkeypatch):
    from geoparquet_io.cli.commands import check as cli_check

    _write(tmp_path / "a.parquet")
    _write(tmp_path / "b.parquet")
    calls = []

    def interrupted(*args, **kwargs):
        calls.append(args)
        raise RuntimeError(QUERY_INTERRUPTED)

    monkeypatch.setattr(cli_check, "check_spatial_impl", interrupted)
    result = CliRunner().invoke(
        cli, ["check", "spatial", str(tmp_path / "*.parquet"), "--all-files"]
    )
    assert result.exit_code == 1, result.output
    assert "Aborted!" in result.output
    # The second file is never started.
    assert len(calls) == 1


def test_structure_stage_failure_fails_the_file_and_fixes_nothing(
    fixable_file, tmp_path, monkeypatch
):
    """The structure check is the gate. A file it cannot read is not checked further."""
    from geoparquet_io.cli.commands import check as cli_check

    def boom(*_args, **_kwargs):
        raise RuntimeError("structure exploded")

    monkeypatch.setattr(cli_check, "check_structure_impl", boom)
    out = tmp_path / "out.parquet"
    result = CliRunner().invoke(
        cli, ["check", "all", fixable_file, "--fix", "--fix-output", str(out)]
    )
    # Reported as a check that could not run, not a traceback.
    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert "Check could not run, structure exploded" in result.output
    assert "Spec Validation:" not in result.output
    assert not out.exists()


def test_broad_handlers_let_query_interrupted_through(fixable_file, monkeypatch):
    exc = RuntimeError(QUERY_INTERRUPTED)

    from geoparquet_io.core import (
        bbox_structure,
        check_optimization,
        crs_utils,
        derive_geo_from_file,
        duckdb_metadata,
        duckdb_utils,
        geo_metadata,
        geometry_detection,
        geometry_repair,
        parquet_writer,
        sort_common,
        write_funnels,
    )
    from geoparquet_io.core import check_spatial_order as spatial_mod

    def interrupted(*_args, **_kwargs):
        raise exc

    broken = Mock(execute=interrupted, sql=interrupted)
    query = "SELECT 1 AS geometry"
    native_stats = "get_native_geo_stats_by_row_group"
    # Each of these carries on after an ordinary failure, with a default or a "could not check".
    for module, name, read in (
        (
            duckdb_metadata,
            "get_native_geo_stats_by_row_group",
            lambda: check_spatial_order(fixable_file, 10, 1000, False, return_results=True),
        ),
        (
            geometry_detection,
            "primary_geometry_column",
            lambda: duckdb_metadata.get_per_row_group_native_geo_stats(fixable_file),
        ),
        (
            spatial_mod,
            "get_row_group_sizes",
            lambda: spatial_mod._row_group_weights(fixable_file, [{"row_group_id": 0}]),
        ),
        (crs_utils, "crs_of", lambda: crs_utils.column_is_geographic(fixable_file)),
        (bbox_structure, "bounds_of", lambda: bbox_structure.dataset_bounds(fixable_file)),
        (
            check_optimization,
            "check_spatial_order",
            lambda: check_optimization._check_spatial_sorting(fixable_file),
        ),
        (
            duckdb_metadata,
            native_stats,
            lambda: duckdb_metadata.get_aggregated_native_geo_stats(fixable_file, "geometry"),
        ),
        (
            duckdb_metadata,
            native_stats,
            lambda: validate._check_native_geo_statistics(fixable_file, "geometry"),
        ),
        (
            duckdb_metadata,
            native_stats,
            lambda: validate._check_geometry_types_match_stats(fixable_file, "geometry", ["Point"]),
        ),
        (
            duckdb_metadata,
            native_stats,
            lambda: validate._check_native_geo_types_match(fixable_file, "geometry", 0, broken),
        ),
        (
            duckdb_metadata,
            native_stats,
            lambda: validate._check_native_geo_stats_contains_data(
                fixable_file, "geometry", broken, 0
            ),
        ),
        (
            duckdb_metadata,
            native_stats,
            lambda: validate._check_geography_stats_bbox(
                fixable_file,
                "geometry",
                [{"name": "geometry", "logical_type": "GeographyType(crs=, algorithm=spherical)"}],
            ),
        ),
        (
            duckdb_utils,
            "_install_and_load_extension",
            lambda: duckdb_utils._create_s3_secret(broken, {}, required=False),
        ),
        (
            geometry_repair,
            "resolve_geometry_column",
            lambda: geometry_repair.warn_planar_math_for_file("sort", fixable_file),
        ),
        (
            geometry_repair,
            "resolve_geometry_read",
            lambda: geometry_repair.repair_query_geometry(broken, query, "geometry"),
        ),
        (
            geometry_repair,
            "resolve_geometry_read",
            lambda: duckdb_utils._get_query_column_type(broken, query, "geometry"),
        ),
        (
            duckdb_utils,
            "describe_query",
            lambda: duckdb_utils._wrap_query_with_blob_conversion(query, "geometry", broken),
        ),
        (
            duckdb_utils,
            "describe_query",
            lambda: duckdb_utils._install_and_load_extension(
                Mock(execute=Mock(side_effect=[exc, None])), "spatial"
            ),
        ),
        (
            parquet_writer,
            "detect_geoparquet_file_type",
            lambda: parquet_writer._version_of_file(fixable_file),
        ),
        (
            parquet_writer,
            "sanitized_carried_geo_of_file",
            lambda: parquet_writer._declares_geoarrow_encoding(fixable_file),
        ),
        (
            parquet_writer,
            "crs_of",
            lambda: parquet_writer.resolve_input_crs(
                None, input_file=fixable_file, geometry_column="geometry"
            ),
        ),
        (
            parquet_writer,
            "crs_of",
            lambda: parquet_writer.resolve_row_group_rows_for_query(broken, query, None, 1.0),
        ),
        (
            write_funnels,
            "get_schema_info",
            lambda: write_funnels._file_nonplanar_edges(fixable_file),
        ),
        (
            write_funnels,
            "_get_query_columns",
            lambda: write_funnels._probe_output_columns(broken, query, False, "test"),
        ),
        (
            write_funnels,
            "get_kv_metadata",
            lambda: write_funnels.read_preserved_kv_metadata(fixable_file),
        ),
        (
            derive_geo_from_file,
            "get_schema_info",
            lambda: derive_geo_from_file.derive_secondary_geometry_info(fixable_file, "geometry"),
        ),
        (
            derive_geo_from_file,
            "sanitized_carried_geo_of_file",
            lambda: derive_geo_from_file._secondary_geometry_names(fixable_file),
        ),
        (
            sort_common,
            "get_parquet_metadata",
            lambda: sort_common.advised_output_version(fixable_file, None, False),
        ),
    ):
        with monkeypatch.context() as patch:
            patch.setattr(module, name, interrupted)
            with pytest.raises(type(exc), match=QUERY_INTERRUPTED):
                read()

    class BrokenView:
        schema = property(interrupted)

    with pytest.raises(RuntimeError, match=QUERY_INTERRUPTED):
        geo_metadata._name_geoarrow_geometry_types({"encoding": "point"}, BrokenView(), "geometry")

    # A fetch runs outside the validation connection's own guard, so each data check needs one.
    monkeypatch.setattr(validate, "_geography_stats_gate", lambda *_args: ([], None))
    monkeypatch.setattr(validate, "_geography_geod", interrupted)
    geography = [{"name": "geometry", "logical_type": "GeographyType(crs=, algorithm=spherical)"}]
    for check, *args in (
        (validate._check_encoding_matches_data, "WKB", broken, 0),
        (validate._check_encoding_matches_data, "point", broken, 0),
        (validate._check_geometry_types_match_data, ["Point"], broken, 0),
        (validate._check_orientation_matches_data, "counterclockwise", broken, 0),
        (validate._check_bbox_contains_data, [0, 0, 1, 1], broken, 0),
        (validate._check_geography_coordinate_bounds, geography, broken, 0),
        (validate._check_geography_stats_cover_edges, geography, broken, 0),
        (validate._check_coordinates_valid_for_crs, None, broken, 0),
    ):
        with pytest.raises(RuntimeError, match=QUERY_INTERRUPTED):
            check(fixable_file, "geometry", *args)

    con = Mock()
    monkeypatch.setattr(spatial_mod, "get_duckdb_connection", lambda **kwargs: con)
    monkeypatch.setattr(spatial_mod, "_sample_distances", interrupted)
    with pytest.raises(type(exc), match=QUERY_INTERRUPTED):
        check_spatial_order(fixable_file, 10, 1000, False, return_results=True)
    # A Python signal exception leaves DuckDB workers running until cancelled.
    assert con.method_calls[-2:] == [call.interrupt(), call.close()]


def test_a_stopped_or_failed_spatial_fix_changes_nothing(tmp_path, monkeypatch):
    from geoparquet_io.core import bbox_structure

    source = tmp_path / "in.parquet"
    _write_unordered(source)
    before = source.read_bytes()
    for failure in (RuntimeError(QUERY_INTERRUPTED), duckdb.IOException("disk read failed")):
        monkeypatch.setattr(bbox_structure, "bounds_of", Mock(side_effect=failure))
        for args in (
            ["check", "spatial", str(source), "--fix"],
            ["sort", "hilbert", str(source), str(tmp_path / "out.parquet")],
        ):
            result = CliRunner().invoke(cli, args)
            assert result.exit_code != 0, result.output
            assert "applied successfully" not in result.output
            assert [p.name for p in tmp_path.iterdir()] == ["in.parquet"]
            assert source.read_bytes() == before

    def stop_half_way(_source, target, **_kwargs):
        Path(target).write_bytes(before[:100])
        raise KeyboardInterrupt

    monkeypatch.setattr(shutil, "copy2", stop_half_way)
    assert CliRunner().invoke(cli, ["check", "spatial", str(source), "--fix"]).exit_code != 0
    assert [p.name for p in tmp_path.iterdir()] == ["in.parquet"], "a truncated backup was left"


class _InterruptingConnection:
    """Forwards to a real connection, but a WKB scan is "interrupted"."""

    def __init__(self, inner):
        self._inner = inner

    def execute(self, query, *args):
        if "octet_length" in query:
            raise RuntimeError(QUERY_INTERRUPTED)
        return self._inner.execute(query, *args)

    def close(self):
        self._inner.close()


def test_validation_stops_when_a_check_is_interrupted(fixable_file, monkeypatch):
    """A check's own ``except Exception`` must not turn Ctrl-C into a verdict."""
    real_open = validate._open_validation_connection
    monkeypatch.setattr(
        validate,
        "_open_validation_connection",
        lambda parquet_file: _InterruptingConnection(real_open(parquet_file)),
    )
    with pytest.raises(KeyboardInterrupt):
        validate.validate_geoparquet(fixable_file, validate_data=True, sample_size=0)


def _write_large(path: Path, rows: int) -> None:
    con = duckdb.connect()
    con.execute("LOAD spatial")
    con.execute(
        f"""
        COPY (
            SELECT i AS id,
                   ST_Point(random() * 360 - 180, random() * 180 - 90) AS geometry
            FROM range({rows}) t(i)
        ) TO '{path}' (FORMAT PARQUET)
        """
    )
    con.close()


@pytest.mark.slow
@pytest.mark.skipif(sys.platform == "win32", reason="SIGINT to a child is POSIX only")
def test_real_sigint_during_check_all_writes_no_fix(tmp_path):
    """SIGINT inside the spatial order query stops ``check all --fix`` before it writes.
    The sample size, not the file size, makes the query long enough for the signal to land in it.
    """
    source = tmp_path / "big.parquet"
    _write_large(source, 1_000_000)
    out = tmp_path / "out.parquet"
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "geoparquet_io.cli.main",
            "check",
            "all",
            str(source),
            "--random-sample-size",
            "30000",
            "--fix",
            "--fix-output",
            str(out),
            "--verbose",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    assert proc.stdout is not None
    assert any("random pairs..." in line for line in proc.stdout), "the sampling query never began"
    # CPU time spent after that line is the query's own; DuckDB can lose a signal while it binds one.
    child = psutil.Process(proc.pid)
    started = child.cpu_times().user
    while proc.poll() is None and child.cpu_times().user < started + 0.5:
        time.sleep(0.01)
    proc.send_signal(signal.SIGINT)
    try:
        output, _ = proc.communicate(timeout=120)
    finally:
        proc.kill()
    assert proc.returncode != 0, output
    assert "Aborted!" in output
    assert "Traceback" not in output
    assert "Spec Validation:" not in output
    assert not out.exists()
