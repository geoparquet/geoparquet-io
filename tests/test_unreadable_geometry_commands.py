"""Commands on a file whose geometry or ``geo`` bbox DuckDB cannot decode by itself."""

import copy
import shutil

import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core.common import add_bbox
from geoparquet_io.core.exceptions import unreadable_wkb_hint
from tests.test_check_unreadable_geometry import _GEO_V11, _wkb_point, _write_wkb_file

_POINTS = [_wkb_point(2.0, 1.0), _wkb_point(0.0, 1.0), _wkb_point(1.0, 1.0)]


def _run(*args):
    return CliRunner().invoke(cli, [str(arg) for arg in args])


@pytest.mark.parametrize("bad", [b"", b"not WKB", _wkb_point(0, 0)[:1] + b"\x63" + bytes(19)])
def test_a_damaged_geometry_is_shown_by_inspect_and_explained_by_a_rewrite(tmp_path, bad):
    source = _write_wkb_file(tmp_path / "in.parquet", [*_POINTS, bad, None], _GEO_V11)
    for command in ("head", "tail"):
        shown = _run("inspect", command, source, "--json")
        assert shown.exit_code == 0, shown.output
        assert "POINT (2 1)" in shown.output and shown.output.count("unreadable WKB") == 1

    output = tmp_path / "out.parquet"
    for command in (("sort", "hilbert"), ("add", "h3"), ("convert", "geoparquet")):
        refused = _run(*command, source, output)
        assert refused.exit_code == 1
        # convert takes an unknown geometry type for a curve, and says how to linearize one.
        advice = ("'gpio check spec' counts such values", "CONVERT_TO_LINEAR")
        assert any(text in refused.output for text in advice), refused.output
        assert "Traceback" not in refused.output and not output.exists()


def test_a_nan_geo_bbox_does_not_stop_a_command(tmp_path):
    geo = copy.deepcopy(_GEO_V11)
    geo["columns"]["geometry"]["bbox"] = [float("nan")] * 4
    source = _write_wkb_file(tmp_path / "in.parquet", _POINTS, geo)
    damaged = _write_wkb_file(tmp_path / "damaged.parquet", [*_POINTS, b""], geo)
    shown = _run("inspect", "head", source, "--json")
    assert shown.exit_code == 0, shown.output
    assert "POINT (2 1)" in shown.output

    output = tmp_path / "out.parquet"
    for command, column in (
        (("add", "h3"), "h3_cell"),
        (("add", "quadkey"), "quadkey"),
        (("add", "geometry-metrics"), "metrics:perimeter"),
        (("convert", "reproject", "--dst-crs", "EPSG:3857"), "geometry"),
    ):
        refused = _run(*command, damaged, output, "--overwrite")
        assert "'gpio check spec' counts such values" in refused.output and refused.exit_code == 1
        done = _run(*command, source, output, "--overwrite")
        assert done.exit_code == 0, done.output
        assert pq.read_table(output)[column].null_count == 0
    for options in (("--bbox", "0,0,1,2"), ("--geometry", "POLYGON((0 0, 1 0, 1 2, 0 2, 0 0))")):
        # A name DuckDB does not take for Parquet by itself.
        other_name = shutil.copy(source, tmp_path / "in.geoparquet")
        done = _run("extract", "geoparquet", other_name, output, *options, "--overwrite")
        assert done.exit_code == 0, done.output
        assert pq.read_metadata(output).num_rows == 2
        done = _run("convert", "csv", other_name, tmp_path / "out.csv", *options, "--overwrite")
        assert done.exit_code == 0, done.output
        assert (tmp_path / "out.csv").read_text().count("POINT") == 2
        piped = _run("extract", "geoparquet", source, "-", *options)
        assert piped.exit_code == 0, piped.output
    done = _run("sort", "hilbert", source, output, "--overwrite")
    assert done.exit_code == 0, done.output
    assert _run("check", "spec", output).exit_code == 0


def test_a_bbox_column_is_added_in_place_despite_a_nan_geo_bbox(tmp_path):
    geo = copy.deepcopy(_GEO_V11)
    geo["columns"]["geometry"]["bbox"] = [float("nan")] * 4
    path = _write_wkb_file(tmp_path / "in.parquet", _POINTS, geo)
    add_bbox(path)
    assert [b["xmin"] for b in pq.read_table(path)["bbox"].to_pylist()] == [2.0, 0.0, 1.0]


def test_the_advice_follows_duckdb_2_wording():
    for text in (
        "Geometry has inconsistent Z/M dimensions, starting at position 23",
        "Unexpected geometry type 3 in a collection of type 4 at position 9",
        "Unexpected trailing data at position 21",
        "Unsupported geometry flag 8 in WKB",
    ):
        assert "'gpio check spec' counts" in (unreadable_wkb_hint(ValueError(text)) or ""), text
