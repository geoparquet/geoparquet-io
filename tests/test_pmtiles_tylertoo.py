"""Default tiler contracts, checked against real archives and decoded MVT properties."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from functools import partial
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely
from click.testing import CliRunner
from pmtiles.reader import MemorySource, Reader
from pyproj import CRS, Transformer

from geoparquet_io.api import ops
from geoparquet_io.cli.main import cli
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.pmtiles import create_pmtiles_from_geoparquet

DATA = Path(__file__).parent / "data"
needs_tippecanoe = pytest.mark.skipif(
    not (shutil.which("tippecanoe") and shutil.which("tile-join")),
    reason="needs tippecanoe and tile-join",
)
FIELDS_5070 = DATA / "fields_pgo_5070_snappy.parquet"


def write_geo(path, geometries, columns, **column_metadata):
    """A GeoParquet 1.1 file; ``column_metadata`` adds to the geometry column's block."""
    column = {"encoding": "WKB", "geometry_types": [], **column_metadata}
    geo = {"version": "1.1.0", "primary_column": "geometry", "columns": {"geometry": column}}
    table = pa.table({**columns, "geometry": list(shapely.to_wkb(geometries))})
    pq.write_table(table.replace_schema_metadata({b"geo": json.dumps(geo).encode()}), path)
    return path


@pytest.fixture
def points(tmp_path):
    return write_geo(
        tmp_path / "points.parquet",
        shapely.points([[-100, 40], [100, -40]]),
        {"name": ["alpha", "beta"], "kind": ["a", "b"], "extra": [1, 2]},
    )


@pytest.fixture
def fake_tippecanoe(tmp_path_factory, monkeypatch):
    """A tippecanoe that records its argv and copies stdin to -o; the gpio children are real."""
    if sys.platform == "win32":
        pytest.skip("needs an executable script on PATH")
    from geoparquet_io.core import pmtiles

    directory = tmp_path_factory.mktemp("bin")
    script = directory / "tippecanoe"
    script.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, sys\n"
        "pathlib.Path(__file__ + '.json').write_text(json.dumps(sys.argv[1:]))\n"
        "out = pathlib.Path(sys.argv[sys.argv.index('-o') + 1])\n"
        "out.write_bytes(sys.stdin.buffer.read())\n"
    )
    script.chmod(0o755)
    monkeypatch.setenv("PATH", f"{directory}{os.pathsep}{os.environ['PATH']}")
    # The copy is not an archive, so it has no header to count tiles in.
    monkeypatch.setattr(pmtiles, "_addressed_tiles", lambda archive: None)
    return lambda: json.loads(Path(f"{script}.json").read_text())


def create(*args):
    return CliRunner().invoke(cli, ["pmtiles", "create", *(str(arg) for arg in args)])


def metadata(archive):
    return Reader(MemorySource(Path(archive).read_bytes())).metadata()


def feature_count(archive, tmp_path, zoom):
    return len(decoded(archive, tmp_path, zoom)["geometry"])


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
    assert reader.metadata()["name"] == "map"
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
    "options",
    [
        {},
        pytest.param({"backend": "tippecanoe"}, marks=needs_tippecanoe),
        pytest.param(
            {"backend": "tippecanoe", "chunks": "2x1", "include_cols": "NAME,KIND"},
            marks=needs_tippecanoe,
        ),
    ],
    ids=["tylertoo", "tippecanoe", "chunks"],
)
def test_layer_column_is_matched_like_any_other_column(points, tmp_path, options):
    output = tmp_path / "layers.pmtiles"
    ops.create_pmtiles(points, output, layer_by_column="Kind", max_zoom=1, **options)
    layers = metadata(output)["vector_layers"]
    assert sorted(layer["id"] for layer in layers) == ["a", "b"]
    with pytest.raises(InvalidParameterError, match="layer_by_column.*nope"):
        ops.create_pmtiles(points, output, layer_by_column="nope", force=True, **options)
    table = pq.read_table(points)
    if "chunks" not in options:  # --chunks takes one file
        for name in ("x", "y"):
            part = tmp_path / "hive" / f"region={name}" / "part.parquet"
            part.parent.mkdir(parents=True)
            pq.write_table(table, part)
        hive = tmp_path / "hive.pmtiles"
        ops.create_pmtiles(part.parents[1], hive, layer_by_column="REGION", max_zoom=1, **options)
        assert sorted(layer["id"] for layer in metadata(hive)["vector_layers"]) == ["x", "y"]
        # A plain directory is read one level deep, so a deeper file has no say.
        older = tmp_path / "nested" / "a" / "older.parquet"
        older.parent.mkdir(parents=True)
        pq.write_table(table.drop_columns(["kind"]), older)
        pq.write_table(table, older.parents[1] / "z.parquet")
        read = {"layer_by_column": "Kind", "where": "true", "force": True, **options}
        ops.create_pmtiles(older.parents[1], output, max_zoom=1, **read)
        assert sorted(layer["id"] for layer in metadata(output)["vector_layers"]) == ["a", "b"]
        if "backend" in options:  # and without a filter tippecanoe gets every depth
            with pytest.raises(InvalidParameterError, match="layer_by_column.*Kind"):
                ops.create_pmtiles(older.parents[1], output, max_zoom=1, **read | {"where": None})
    pq.write_table(table.append_column("KIND", table["name"]), points)
    with pytest.raises(InvalidParameterError, match="KIND matches KIND, kind"):
        ops.create_pmtiles(points, output, layer_by_column="KIND", force=True, **options)


@pytest.mark.parametrize(
    "filename", ["fields_pgo_5070_snappy.parquet", "fields_geom_type_only_5070_30.parquet"]
)
def test_uncoded_projected_input(filename, tmp_path):
    output = tmp_path / "fields.pmtiles"
    ops.create_pmtiles(DATA / filename, output, max_zoom=10, tylertoo_args=["--verbatim"])
    header = Reader(MemorySource(output.read_bytes())).header()
    assert header["addressed_tiles_count"] > 0
    source = pq.read_table(DATA / filename, columns=["geometry"])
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
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:9")
    real_popen = subprocess.Popen

    def fail_with_diagnostic(command, **kwargs):
        env = kwargs["env"]
        assert env["AWS_PROFILE"] == "chosen"
        assert "AWS_ENDPOINT_URL_S3" not in env
        assert Path(env["TMPDIR"]).parent == tmp_path
        assert f"--spill-dir={env['TMPDIR']}" in command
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
@pytest.mark.parametrize(
    ("pipeline", "started", "moment"),
    [
        ("tylertoo", 1, "starting"),
        ("tylertoo", 1, "waiting"),
        ("tippecanoe", 1, "starting"),
        ("tippecanoe", 2, "starting"),
        ("by column", 2, "starting"),
        ("tile-join", 1, "starting"),
    ],
)
def test_interrupt_reaps_child_before_staging_cleanup(
    points, tmp_path, tmp_path_factory, monkeypatch, fake_tippecanoe, pipeline, started, moment
):
    """The interrupt hits the main thread while child ``started`` runs: before gpio
    has the process object, or once gpio waits for it."""
    import signal
    import time

    from geoparquet_io.core import tile_join

    output = tmp_path / "old.pmtiles"
    output.write_bytes(b"previous archive")
    running = tmp_path_factory.mktemp("running")
    children = []

    class SlowChild(subprocess.Popen):
        def __init__(self, args, env=None, executable=None, **kwargs):
            files = [running / str(len(children))]
            if pipeline == "tylertoo":
                staged = args[args.index(str(points)) + 1]
                files = [staged, Path(env["TMPDIR"], "spill"), *files]
            script = (
                "import pathlib, sys, time\n"
                "for name in sys.argv[1:]: pathlib.Path(name).write_bytes(b'partial')\n"
                "time.sleep(60)"
            )
            super().__init__([sys.executable, "-c", script, *map(str, files)], env=env, **kwargs)
            children.append(self)
            while not files[-1].exists() and self.poll() is None:
                time.sleep(0.02)
            self.interrupt_at("starting")

        def wait(self, timeout=None):
            self.interrupt_at("waiting")
            return super().wait(timeout)

        def interrupt_at(self, now):
            if now == moment and len(children) == started and not signalled:
                signalled.append(now)
                signal.raise_signal(signal.SIGINT)

    signalled = []
    monkeypatch.setattr(subprocess, "Popen", SlowChild)
    options = {
        "tylertoo": {},
        "tippecanoe": {"backend": "tippecanoe"},
        "by column": {"backend": "tippecanoe", "layer_by_column": "kind"},
    }
    with pytest.raises(KeyboardInterrupt):
        if pipeline == "tile-join":
            tile_join._run_tile_join(["tile-join", "-o", str(output)], verbose=False)
        else:
            ops.create_pmtiles(
                points, output, force=True, temporary_directory=tmp_path, **options[pipeline]
            )
    assert len(children) == started and all(child.poll() is not None for child in children)
    assert output.read_bytes() == b"previous archive"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["old.pmtiles", "points.parquet"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX SIGINT semantics")
def test_held_interrupt_reaches_an_asyncio_handler_once(monkeypatch):
    import asyncio
    import signal

    from geoparquet_io.core.tile_join import start_child

    monkeypatch.setattr(subprocess, "Popen", lambda: signal.raise_signal(signal.SIGINT))
    calls = []

    async def serve():
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGINT, calls.append, "interrupt")
        start_child([])
        await asyncio.sleep(0.1)
        loop.remove_signal_handler(signal.SIGINT)

    asyncio.run(serve())
    assert calls == ["interrupt"]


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
    # Staged by the filter, yet the message names the file the user passed.
    with pytest.raises(RuntimeError, match=rf"tylertoo tiles {re.escape(str(empty))} failed"):
        ops.create_pmtiles(empty, tmp_path / "out.pmtiles", where="true")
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


def test_tippecanoe_still_tiles_levelled_input(points, tmp_path, fake_tippecanoe):
    source = tmp_path / "levelled.parquet"
    table = pq.read_table(points)
    pq.write_table(
        table.replace_schema_metadata({**table.schema.metadata, b"geo:overviews": b"{}"}), source
    )
    output = tmp_path / "out.pmtiles"
    ops.create_pmtiles(source, output, backend="tippecanoe", where="extra = 2")
    assert b"beta" in output.read_bytes() and b"alpha" not in output.read_bytes()


def test_layer_injection_interrupt_reaps_tiler(monkeypatch):
    import io
    from unittest.mock import Mock

    from geoparquet_io.core import pmtiles

    upstream = Mock(stdout=io.BytesIO(b""))
    child = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"], stdin=subprocess.PIPE, text=True
    )
    monkeypatch.setattr(pmtiles, "_pump_features", Mock(side_effect=KeyboardInterrupt))
    monkeypatch.setattr(subprocess, "Popen", lambda **kwargs: child)
    try:
        with pytest.raises(KeyboardInterrupt):
            pmtiles._run_with_layer_injection([upstream], {}, "kind")
        assert child.poll() is not None
    finally:
        if child.poll() is None:
            child.terminate()
        child.wait()
        if child.stdin:
            child.stdin.close()


def test_text_options_may_start_with_a_dash(points, tmp_path):
    output = tmp_path / "map.pmtiles"
    options = ["--max-zoom=0", "--layer=-roads", "--attribution=-me", "--repair-geometry"]
    result = create(points, output, *options, "--", "--name", "Mine")
    assert result.exit_code == 0, result.output
    archive = metadata(output)
    assert [layer["id"] for layer in archive["vector_layers"]] == ["-roads"]
    assert (archive["attribution"], archive["name"]) == ("-me", "Mine")


def test_size_caps(tmp_path):
    """Dropped features are reported without --verbose, and each cap option is honored."""
    count = 40_000
    grid = [[-5 + (i % 200) / 400, 42 + (i // 200) / 400] for i in range(count)]
    names = [hashlib.sha256(str(i).encode()).hexdigest() for i in range(count)]
    source = write_geo(tmp_path / "dense.parquet", shapely.points(grid), {"name": names})

    def kept(name, *options):
        output = tmp_path / f"{name}.pmtiles"
        result = create(source, output, "--min-zoom=6", "--max-zoom=6", *options)
        assert result.exit_code == 0, result.output
        return feature_count(output, tmp_path, 6), result.output

    default, output = kept("default")
    assert default < count
    assert "dropped by the size valve" in output and " INFO " not in output
    small, _ = kept("small", "--maximum-tile-bytes=50000")
    # The raw cap still binds until --no-tile-size-limit lifts it.
    raw_capped, _ = kept("raw", "--maximum-tile-bytes=50000000")
    assert small < default < raw_capped < count
    assert kept("both", "--maximum-tile-bytes=50000000", "--no-tile-size-limit")[0] == count
    assert kept("none", "--no-tile-size-limit")[0] == count


def test_shared_node_option_is_the_native_flag(tmp_path):
    source, zooms = DATA / "fields_geom_type_only_5070_30.parquet", {"min_zoom": 8, "max_zoom": 11}
    archives = []
    for name, options in {
        "default": {},
        "option": {"no_simplification_of_shared_nodes": True},
        "native": {"tylertoo_args": ["--no-simplification-of-shared-nodes"]},
    }.items():
        directory = tmp_path / name
        directory.mkdir()
        ops.create_pmtiles(source, directory / "a.pmtiles", **zooms, **options)
        archives.append((directory / "a.pmtiles").read_bytes())
    default, option, native = archives
    assert option == native != default


@pytest.mark.parametrize(
    ("options", "log"),
    [
        (["-v"], True),
        (["--", "-v"], True),
        (["--", "--quiet"], False),
        (["-v", "--", "-q"], False),
    ],
)
def test_verbosity_reaches_the_tiler_once(points, tmp_path, options, log):
    result = create(points, tmp_path / "out.pmtiles", "--max-zoom=0", *options)
    assert result.exit_code == 0, result.output
    assert (" INFO " in result.output) is log


def test_verbose_relays_the_tiler_as_it_runs(points, tmp_path, monkeypatch):
    from geoparquet_io.core import pmtiles

    seen = tmp_path / "seen"
    script = (
        "import pathlib,sys,time\n"
        "print('first https://host/x?sig=secret', file=sys.stderr, flush=True)\n"
        f"while not pathlib.Path({str(seen)!r}).exists(): time.sleep(0.02)\n"
        "print('last', file=sys.stderr); sys.exit(1)"
    )
    real_popen = subprocess.Popen
    monkeypatch.setattr(
        pmtiles.subprocess,
        "Popen",
        lambda _, **kw: real_popen([sys.executable, "-c", script], **kw),
    )
    lines = []

    def relay(line):
        lines.append(line)
        seen.touch()  # the child waits for this, so a relay after exit times out

    monkeypatch.setattr(pmtiles, "info", relay)
    with pytest.raises(RuntimeError, match="(?s)exit code 1.*first .*last") as error:
        ops.create_pmtiles(points, tmp_path / "out.pmtiles", verbose=True)
    assert [line.split()[0] for line in lines] == ["first", "last"]
    assert "secret" not in f"{lines}{error.value}"


def test_sort_hint_names_a_signed_url_input(tmp_path):
    from tests._fake_s3 import fake_s3

    scattered = shapely.points([[i * 7919 % 100, i * 104729 % 80] for i in range(1000)])
    source = write_geo(tmp_path / "points.parquet", scattered, {"id": list(range(1000))})
    with fake_s3({"bucket/a/b/points.parquet": source.read_bytes()}) as (endpoint, _seen):
        url = f"http://{endpoint}/bucket/a/b/points.parquet"
        result = create(f"{url}?sig=secret", tmp_path / "o.pmtiles", "--max-zoom=0", "--where=true")
    assert result.exit_code == 0, result.output
    hint = f"gpio sort hilbert '{url}' '{url.removesuffix('.parquet')}-hilbert.parquet'"
    assert hint in result.output and "secret" not in result.output


def test_filters_use_the_declared_crs(tmp_path):
    """--bbox and --where see the file's own metres, as they did before tylertoo."""
    table = pq.read_table(FIELDS_5070, columns=["id", "geometry"])
    first = shapely.from_wkb(table["geometry"][0].as_py())
    inside = first.representative_point()
    bbox = f"{inside.x},{inside.y},{inside.x + 0.01},{inside.y + 0.01}"
    output = tmp_path / "one.pmtiles"
    options = {"min_zoom": 12, "max_zoom": 12, "tylertoo_args": ["--verbatim"]}
    ops.create_pmtiles(FIELDS_5070, output, bbox=bbox, **options)
    assert set(decoded(output, tmp_path, 12)["id"]) == {table["id"][0].as_py()}
    areas = shapely.area(shapely.from_wkb(table["geometry"].to_pylist()))
    middle = sorted(areas)[len(areas) // 2]
    ops.create_pmtiles(
        FIELDS_5070, output, where=f"ST_Area(geometry) > {middle}", force=True, **options
    )
    large = {i for i, area in zip(table["id"].to_pylist(), areas, strict=True) if area > middle}
    assert set(decoded(output, tmp_path, 12)["id"]) == large
    with pytest.raises(RuntimeError, match="no output rows"):
        ops.create_pmtiles(
            FIELDS_5070, output, where="ST_Area(geometry) < 1", force=True, **options
        )


def test_explicit_source_crs_beats_the_declared_one_and_filters_in_lonlat(tmp_path):
    to_mercator = Transformer.from_crs(4326, 3857, always_xy=True).transform
    source = write_geo(
        tmp_path / "mislabelled.parquet",
        shapely.points([to_mercator(10, 50), to_mercator(-60, -20)]),
        {"name": ["north", "south"]},
        crs=CRS.from_epsg(5070).to_json_dict(),
    )
    output = tmp_path / "out.pmtiles"
    ops.create_pmtiles(source, output, src_crs="EPSG:3857", bbox="9,49,11,51", max_zoom=2)
    header = Reader(MemorySource(output.read_bytes())).header()
    assert header["min_lon_e7"] / 1e7 == pytest.approx(10, abs=0.01)
    assert header["min_lat_e7"] / 1e7 == pytest.approx(50, abs=0.01)
    assert set(decoded(output, tmp_path, 2)["name"]) == {"north"}


def test_out_of_range_coordinates_are_refused_not_dropped(tmp_path):
    source = write_geo(
        tmp_path / "mixed.parquet",
        shapely.points([[1, 2], [5000, 4000]]),
        {"name": ["good", "far"]},
        crs=None,
    )
    output = tmp_path / "out.pmtiles"
    refused = create(source, output)
    assert refused.exit_code == 1
    assert f"extent of {source}" in refused.output.replace("\n", "")
    assert "--src-crs" in refused.output and "GeoJSON" not in refused.output
    assert not output.exists()
    for keep_good in (["--where", "name = 'good'"], ["--bbox", "0,0,9,9", "--force"]):
        kept = create(source, output, "--max-zoom=0", *keep_good)
        assert kept.exit_code == 0, kept.output
        assert set(decoded(output, tmp_path, 0)["name"]) == {"good"}


def test_hive_keys_become_properties(points, tmp_path):
    leaf = tmp_path / "data" / "region=west" / "part.parquet"
    leaf.parent.mkdir(parents=True)
    leaf.write_bytes(points.read_bytes())
    for source in (tmp_path / "data", tmp_path / "data" / "*" / "*.parquet", leaf):
        output = tmp_path / "out.pmtiles"
        ops.create_pmtiles(source, output, max_zoom=0, force=True)
        assert set(decoded(output, tmp_path, 0)["region"]) == {"west"}

    leaf.write_bytes(FIELDS_5070.read_bytes())
    for src_crs in (None, "EPSG:5070"):
        # A native value that merely equals the input path is not an output.
        native = ["--name", str(tmp_path / "data")]
        ops.create_pmtiles(
            tmp_path / "data", output, src_crs=src_crs, max_zoom=8, force=True, tylertoo_args=native
        )
        assert set(decoded(output, tmp_path, 8)["region"]) == {"west"}


def test_modules_in_the_working_directory_are_not_run(points, tmp_path, monkeypatch):
    from geoparquet_io.core import pmtiles

    planted = tmp_path / "planted"
    planted.mkdir()
    (planted / "tylertoo.py").write_text("raise SystemExit(0)")
    monkeypatch.setattr(pmtiles.subprocess, "Popen", partial(subprocess.Popen, cwd=planted))
    output = tmp_path / "out.pmtiles"
    ops.create_pmtiles(points, output, max_zoom=0)
    assert metadata(output)["name"] == "out"


def test_a_run_that_writes_nothing_is_an_error(points, tmp_path):
    output = tmp_path / "old.pmtiles"
    output.write_bytes(b"previous archive")
    result = create(points, output, "--force", "--", "--help")
    assert result.exit_code == 1
    assert "without writing" in result.output and "Created" not in result.output
    assert "belong to `python -m tylertoo tiles`" in result.output
    assert output.read_bytes() == b"previous archive"


@pytest.mark.parametrize("backend", ["tylertoo", "tippecanoe"])
@pytest.mark.parametrize("directory", [False, True])
def test_output_that_is_an_input_is_refused(points, backend, directory):
    before = points.read_bytes()
    source = points.parent if directory else points
    result = create(source, points, "--force", "--backend", backend)
    assert result.exit_code == 1 and "Cannot overwrite input" in result.output
    assert points.read_bytes() == before


@pytest.mark.parametrize("args", [["--keep-overview", "{}"], ["--save-plan={}", "--name=x"]])
def test_native_output_that_is_the_input_is_refused(points, tmp_path, args):
    before = points.read_bytes()
    native = [arg.format(points) for arg in args]
    # Filtered, so tylertoo itself only ever sees the staged copy.
    result = create(points, tmp_path / "out.pmtiles", "--where", "true", "--", *native)
    assert result.exit_code == 1 and "Cannot overwrite input" in result.output
    assert points.read_bytes() == before


def test_native_output_that_is_the_archive_is_refused(points, tmp_path):
    """tylertoo would write it over the old archive early, then gpio would replace it."""
    output, alias = tmp_path / "out.pmtiles", tmp_path / "alias.pmtiles"
    alias.symlink_to(output)

    def refused(*native):
        result = create(points, output, "--force", "--max-zoom=0", "--", *native)
        assert result.exit_code == 1 and "also the PMTiles output" in result.output

    refused("--report", output)
    refused("--keep-overview", alias)
    assert not output.exists()
    output.write_bytes(b"previous archive")
    refused(f"--save-plan={alias}")
    assert output.read_bytes() == b"previous archive"


def test_abandoned_stage_beside_the_output_is_collected(points, tmp_path):
    stale, recent = (tmp_path / f".gpio-stage-4194303-{name}" for name in ("abcdefgh", "ijklmnop"))
    for stage in (stale, recent):
        stage.mkdir()
    os.utime(stale, (0, 0))
    ops.create_pmtiles(points, tmp_path / "out.pmtiles", max_zoom=0)
    assert not stale.exists() and recent.exists()


def test_tippecanoe_defaults_are_the_historical_ones(points, tmp_path, fake_tippecanoe):
    result = create(points, tmp_path / "map.pmtiles", "--backend", "tippecanoe", "-t", tmp_path)
    assert result.exit_code == 0, result.output
    # fmt: off
    assert fake_tippecanoe() == [
        "-P", "-o", str(Path("out/map.pmtiles")), "--name=map", "-l", "map",
        '--attribution=<a href="https://geoparquet.io/" target="_blank">geoparquet-io</a>',
        "-zg", "--simplify-only-low-zooms", "--no-simplification-of-shared-nodes",
        "--no-tile-size-limit", "--drop-densest-as-needed", "-t", "tmp",
    ]
    # fmt: on


def test_tippecanoe_names_follow_a_symlinked_output(points, tmp_path, fake_tippecanoe, monkeypatch):
    from geoparquet_io.core import pmtiles

    link = tmp_path / "latest.pmtiles"
    link.symlink_to(tmp_path / "v1.pmtiles")
    ops.create_pmtiles(points, link, backend="tippecanoe")
    argv = fake_tippecanoe()
    assert "--name=latest" in argv and argv[argv.index("-l") + 1] == "latest"
    assert link.is_symlink() and (tmp_path / "v1.pmtiles").exists()

    monkeypatch.setattr(pmtiles, "_addressed_tiles", lambda archive: 0)
    with pytest.raises(RuntimeError, match=re.escape(f"wrote {link} with no tiles")):
        ops.create_pmtiles(points, link, backend="tippecanoe", force=True)


@pytest.mark.parametrize("backend", ["tylertoo", "tippecanoe"])
def test_aws_profile_reaches_the_gpio_children(points, tmp_path, backend, fake_tippecanoe):
    output = tmp_path / "out.pmtiles"
    filtered = ["--where", "extra = 1", "--aws-profile", "some-profile"]
    result = create(points, output, "--backend", backend, *filtered)
    assert result.exit_code == 0, result.output
    assert output.exists()


@pytest.mark.parametrize(
    ("backend", "by_flag"), [("tylertoo", False), ("tylertoo", True), ("tippecanoe", True)]
)
def test_s3_endpoint_reaches_every_process(
    points, tmp_path, backend, by_flag, fake_tippecanoe, monkeypatch
):
    from tests._fake_s3 import fake_s3

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    # A request that misses the local endpoint dies here instead of reaching AWS.
    for name in ("HTTPS_PROXY", "https_proxy"):
        monkeypatch.setenv(name, "http://127.0.0.1:9")
    with fake_s3({"bucket/points.parquet": points.read_bytes()}) as (endpoint, _seen):
        monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
        flags = ["--s3-endpoint", endpoint, "--s3-no-ssl"] if by_flag else []
        if not by_flag:
            monkeypatch.setenv("AWS_ENDPOINT_URL", f"http://{endpoint}")
        # gpio does not read this one, so it must not send tylertoo elsewhere.
        monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:9")
        output = tmp_path / "out.pmtiles"
        source = "s3://bucket/points.parquet"
        command = [*flags, "pmtiles", "create", source, str(output), "--backend", backend]
        result = CliRunner().invoke(cli, [*command, "--max-zoom=0"])
        assert result.exit_code == 0, result.output
        assert output.exists()
        if not by_flag:
            ops.create_pmtiles(source, output, max_zoom=0, force=True)


def test_an_infinite_coordinate_is_left_out_of_the_tiles(tmp_path):
    source = write_geo(
        tmp_path / "in.parquet", shapely.points([[1, 2], [float("inf"), 3]]), {"id": [1, 2]}
    )
    output = tmp_path / "out.pmtiles"
    ops.create_pmtiles(source, output, max_zoom=0)
    assert decoded(output, tmp_path, 0)["id"] == [1]


def test_a_file_with_no_geometry_is_named(tmp_path):
    source = tmp_path / "plain.parquet"
    pq.write_table(pa.table({"id": [1]}), source)
    result = create(source, tmp_path / "out.pmtiles")
    assert result.exit_code == 1
    assert "No geometry column found" in result.output


def test_cut_sql_snippet_hides_a_signed_url_tail():
    from geoparquet_io.core.exceptions import redact_credentials

    snippet = "LINE 1: ...=SIGSECRET&token=TOK&sv=2020&sig=SASSECRET') WHERE (nosuch>1)"
    assert redact_credentials(snippet) == "LINE 1: ...[redacted]') WHERE (nosuch>1)"
    for cut in ("o''brien", "'brien"):
        snippet = f"LINE 1: ...{cut}.parquet?sig=SASSECRET') WHERE (nosuch>1)"
        assert redact_credentials(snippet) == "LINE 1: ...[redacted]') WHERE (nosuch>1)"


def test_extra_positional_with_tippecanoe_is_named(points, tmp_path):
    result = create(points, tmp_path / "out.pmtiles", "stray", "--backend", "tippecanoe")
    assert result.exit_code == 2
    assert "unexpected extra argument (stray)" in result.output
