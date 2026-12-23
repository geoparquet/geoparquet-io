"""Default tiler contracts, checked against real archives and decoded MVT properties."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely
from click.testing import CliRunner
from pmtiles.reader import MemorySource, Reader
from pyproj import Transformer

from geoparquet_io.api import ops
from geoparquet_io.cli.main import cli
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.pmtiles import create_pmtiles_from_geoparquet

pytestmark = pytest.mark.slow


@pytest.fixture
def points(tmp_path):
    path = tmp_path / "points.parquet"
    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
    }
    table = pa.table(
        {
            "name": ["alpha", "beta"],
            "kind": ["a", "b"],
            "extra": [1, 2],
            "geometry": [
                shapely.to_wkb(shapely.Point(-100, 40)),
                shapely.to_wkb(shapely.Point(100, -40)),
            ],
        }
    )
    pq.write_table(table.replace_schema_metadata({b"geo": json.dumps(geo).encode()}), path)
    return path


def decoded(archive, tmp_path, zoom):
    output = tmp_path / "decoded.parquet"
    subprocess.run(
        [
            sys.executable,
            "-m",
            "tylertoo",
            "decode",
            str(archive),
            str(output),
            "--zoom",
            str(zoom),
            "--force",
        ],
        check=True,
        capture_output=True,
    )
    return pq.read_table(output).to_pydict()


def test_default_archive_without_tippecanoe(points, tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", "")
    output = tmp_path / "map.pmtiles"
    ops.create_pmtiles(points, output)
    reader = Reader(MemorySource(output.read_bytes()))
    assert reader.header()["max_zoom"] == 14
    assert reader.metadata()["vector_layers"][0]["id"] == "map"
    assert "geoparquet.io" in reader.metadata()["attribution"]
    assert set(decoded(output, tmp_path, 14)["name"]) == {"alpha", "beta"}


def test_gpio_filter_projection_and_layers(points, tmp_path):
    output = tmp_path / "selected.pmtiles"
    result = CliRunner().invoke(
        cli,
        [
            "pmtiles",
            "create",
            str(points),
            str(output),
            "--where",
            "regexp_matches(name, '^a')",
            "--include-cols",
            "name",
            "--layer-by-column",
            "kind",
            "--min-zoom",
            "2",
            "--max-zoom",
            "2",
            "--",
            "--verbatim",
        ],
    )
    assert result.exit_code == 0, result.output
    reader = Reader(MemorySource(output.read_bytes()))
    assert reader.header()["min_zoom"] == reader.header()["max_zoom"] == 2
    assert [layer["id"] for layer in reader.metadata()["vector_layers"]] == ["a"]
    rows = decoded(output, tmp_path, 2)
    assert set(rows["name"]) == {"alpha"}
    assert "extra" not in rows


@pytest.mark.parametrize(
    "filename", ["fields_pgo_5070_snappy.parquet", "fields_geom_type_only_5070_30.parquet"]
)
def test_uncoded_projected_input(filename, tmp_path):
    output = tmp_path / "fields.pmtiles"
    ops.create_pmtiles(
        Path(__file__).parent / "data" / filename, output, max_zoom=10, tylertoo_args=["--verbatim"]
    )
    header = Reader(MemorySource(output.read_bytes())).header()
    assert header["addressed_tiles_count"] > 0
    source = pq.read_table(Path(__file__).parent / "data" / filename, columns=["geometry"])
    geometries = shapely.from_wkb(source["geometry"].to_pylist())
    projected_bounds = shapely.total_bounds(geometries)
    expected = Transformer.from_crs(5070, 4326, always_xy=True).transform_bounds(*projected_bounds)
    actual = [header[key] / 1e7 for key in ("min_lon_e7", "min_lat_e7", "max_lon_e7", "max_lat_e7")]
    assert actual == pytest.approx(expected, abs=0.02)


@pytest.mark.parametrize(
    "options",
    [
        {"precision": 6},
        {"repair_geometry": False},
        {"simplify_only_low_zooms": True},
        {"simplify_only_low_zooms": False},
        {"drop_densest_as_needed": True},
        {"drop_densest_as_needed": False},
        {"chunks": "2x2"},
    ],
)
def test_unsupported_options(points, tmp_path, options):
    with pytest.raises(InvalidParameterError, match="--backend tippecanoe"):
        create_pmtiles_from_geoparquet(str(points), str(tmp_path / "out.pmtiles"), **options)


@pytest.mark.parametrize("args", [["unexpected.pmtiles"], ["--max-zoom", "1"], ["--not-a-flag"]])
def test_native_failure_preserves_output(points, tmp_path, args):
    output = tmp_path / "old.pmtiles"
    output.write_bytes(b"previous archive")
    with pytest.raises(RuntimeError, match="tylertoo.*failed"):
        ops.create_pmtiles(points, output, max_zoom=0, force=True, tylertoo_args=args)
    assert output.read_bytes() == b"previous archive"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["old.pmtiles", "points.parquet"]


def test_backend_validation(points, tmp_path):
    for options in (
        {"backend": "other"},
        {"backend": "tippecanoe", "tylertoo_args": ["--verbatim"]},
    ):
        with pytest.raises(InvalidParameterError):
            ops.create_pmtiles(points, tmp_path / "out.pmtiles", **options)


def test_child_environment_and_diagnostic_redaction(points, tmp_path, monkeypatch):
    from geoparquet_io.core import pmtiles

    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.setenv(key, "ambient-secret")
    real_popen = subprocess.Popen

    def fail_with_diagnostic(command, **kwargs):
        env = kwargs["env"]
        assert env["AWS_PROFILE"] == "chosen"
        assert env["TMPDIR"] == str(tmp_path)
        assert command[command.index("--spill-dir") + 1] == str(tmp_path)
        assert not any(
            key in env
            for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
        )
        return real_popen(
            [
                sys.executable,
                "-c",
                "import sys; sys.stderr.write('failed https://host/input.parquet?sig=secret&token=private'); sys.exit(1)",
            ],
            **kwargs,
        )

    monkeypatch.setattr(pmtiles.subprocess, "Popen", fail_with_diagnostic)
    with pytest.raises(RuntimeError) as error:
        ops.create_pmtiles(
            points, tmp_path / "error.pmtiles", profile="chosen", temporary_directory=tmp_path
        )
    assert "https://host/input.parquet" in str(error.value)
    assert "secret" not in str(error.value)
    assert "private" not in str(error.value)
    assert all(
        os.environ[key] == "ambient-secret"
        for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
    )
    assert sorted(p.name for p in tmp_path.iterdir()) == ["points.parquet"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX SIGINT semantics")
def test_interrupt_reaps_child_before_staging_cleanup(points, tmp_path, monkeypatch):
    import signal
    import threading

    from geoparquet_io.core import pmtiles

    output = tmp_path / "old.pmtiles"
    output.write_bytes(b"previous archive")
    real_popen = subprocess.Popen
    children = []
    timers = []

    def slow_tiler(command, **kwargs):
        child = real_popen(
            [
                sys.executable,
                "-c",
                "import pathlib,sys,time; pathlib.Path(sys.argv[1]).write_bytes(b'partial'); time.sleep(60)",
                command[5],
            ],
            **kwargs,
        )
        children.append(child)
        timer = threading.Timer(0.3, lambda: os.kill(os.getpid(), signal.SIGINT))
        timers.append(timer)
        timer.start()
        return child

    monkeypatch.setattr(pmtiles.subprocess, "Popen", slow_tiler)
    try:
        with pytest.raises(KeyboardInterrupt):
            ops.create_pmtiles(points, output, force=True, temporary_directory=tmp_path)
    finally:
        for timer in timers:
            timer.cancel()
    assert children and all(child.poll() is not None for child in children)
    assert output.read_bytes() == b"previous archive"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["old.pmtiles", "points.parquet"]


def test_levelled_and_empty_inputs(points, tmp_path):
    table = pq.read_table(points)
    levelled = tmp_path / "levelled.parquet"
    pq.write_table(
        table.replace_schema_metadata({**table.schema.metadata, b"geo:overviews": b"{}"}), levelled
    )
    with pytest.raises(InvalidParameterError, match="tylertoo export-pmtiles"):
        ops.create_pmtiles(levelled, tmp_path / "out.pmtiles")
    empty = tmp_path / "empty.parquet"
    pq.write_table(table.slice(0, 0), empty)
    with pytest.raises(RuntimeError, match="tylertoo.*failed"):
        ops.create_pmtiles(empty, tmp_path / "out.pmtiles")
    assert not (tmp_path / "out.pmtiles").exists()


def test_signed_http_input_keeps_query(points, tmp_path):
    from tests._fake_s3 import fake_s3

    with fake_s3({"bucket/points.parquet": points.read_bytes()}) as (endpoint, seen):
        url = f"http://{endpoint}/bucket/points.parquet?signature=secret&token=kept"
        output = tmp_path / "remote.pmtiles"
        ops.create_pmtiles(url, output, min_zoom=2, max_zoom=2)
        assert set(decoded(output, tmp_path, 2)["name"]) == {"alpha", "beta"}
        assert seen and all(path.endswith("?signature=secret&token=kept") for _, path in seen)


def test_tippecanoe_failure_preserves_output(points, tmp_path, monkeypatch):
    from geoparquet_io.core import pmtiles

    output = tmp_path / "old.pmtiles"
    output.write_bytes(b"previous archive")
    monkeypatch.setattr(pmtiles, "_check_tippecanoe", lambda: True)

    def fail_after_write(commands, tiler, *args):
        Path(tiler[tiler.index("-o") + 1]).write_bytes(b"incomplete archive")
        raise RuntimeError("failed tiler")

    monkeypatch.setattr(pmtiles, "_run_pipeline", fail_after_write)
    with pytest.raises(RuntimeError, match="failed tiler"):
        ops.create_pmtiles(points, output, backend="tippecanoe", force=True)
    assert output.read_bytes() == b"previous archive"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["old.pmtiles", "points.parquet"]


def test_tippecanoe_refuses_levelled_input(points, tmp_path, monkeypatch):
    from geoparquet_io.core import pmtiles

    monkeypatch.setattr(pmtiles, "_check_tippecanoe", lambda: True)
    source = tmp_path / "levelled.parquet"
    table = pq.read_table(points)
    pq.write_table(
        table.replace_schema_metadata({**table.schema.metadata, b"geo:overviews": b"{}"}), source
    )
    with pytest.raises(InvalidParameterError, match="tylertoo export-pmtiles"):
        ops.create_pmtiles(source, tmp_path / "out.pmtiles", backend="tippecanoe")


def test_layer_injection_interrupt_reaps_tiler(monkeypatch):
    import io
    from unittest.mock import Mock

    from geoparquet_io.core import pmtiles

    upstream = Mock(stdout=io.BytesIO(b""))
    child = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"], stdin=subprocess.PIPE, text=True
    )
    monkeypatch.setattr(pmtiles, "_pump_features", Mock(side_effect=KeyboardInterrupt))
    try:
        with pytest.raises(KeyboardInterrupt):
            pmtiles._run_with_layer_injection([upstream], lambda **kwargs: child, "kind")
        assert child.poll() is not None
    finally:
        if child.poll() is None:
            child.terminate()
        child.wait()
        if child.stdin:
            child.stdin.close()
