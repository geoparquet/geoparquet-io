"""`gpio pmtiles pyramid` with its default tiler, read back from real archives."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

import pyarrow.parquet as pq
import pytest
import shapely
from click.testing import CliRunner
from pmtiles.reader import MemorySource, Reader, all_tiles
from pyproj import CRS, Transformer

from geoparquet_io.api import ops
from geoparquet_io.cli.main import cli
from geoparquet_io.core import pmtiles
from geoparquet_io.core import pmtiles_pyramid as pyramid
from geoparquet_io.core.exceptions import GeoParquetError, InvalidParameterError
from geoparquet_io.core.process.overview import create_overviews
from geoparquet_io.core.process.overview.detect import AggregateInfo
from geoparquet_io.core.process.overview.levels import Band
from tests.test_pmtiles_pyramid import fake_country_cache  # noqa: F401 - pytest fixture
from tests.test_pmtiles_tylertoo import decoded, metadata, write_geo

pytestmark = pytest.mark.usefixtures("fake_country_cache")

REGIONS = {"US-CA": (-120.0, 37.0), "US-NV": (-116.0, 39.0), "FR-IDF": (2.3, 48.8)}
COUNTRIES = {"US", "FR"}
# Two country cells fit the 500 KB budget at z0, three region cells do not; at z1
# the fullest tile holds the two US regions, which fit.
AUTO = {"bytes_per_cell": 200000.0}
tippecanoe_param = pytest.param(
    "tippecanoe",
    marks=pytest.mark.skipif(
        not (shutil.which("tippecanoe") and shutil.which("tile-join")),
        reason="needs tippecanoe and tile-join",
    ),
)
STATED = {"bands": "country:0,region:1", "max_zoom": 2}


def write_regions(path, transform=None, radius=0.5, crs="default", regions=REGIONS):
    points = [transform(*xy) if transform else xy for xy in regions.values()]
    codes = list(regions)
    columns = {
        "admin_code": codes,
        "admin_name": codes,
        "count": list(range(2, len(codes) + 2)),
        "sum_area": [float(i) for i in range(len(codes))],
    }
    extra = {} if crs == "default" else {"crs": crs}
    return write_geo(path, shapely.buffer(shapely.points(points), radius), columns, **extra)


@pytest.fixture
def regions(tmp_path):
    return write_regions(tmp_path / "by_region.parquet")


@pytest.fixture
def features(tmp_path):
    return write_geo(
        tmp_path / "features.parquet",
        shapely.points([[-120, 37], [2.3, 48.8]]),
        {"name": ["west", "paris"]},
    )


def cells(archive, tmp_path, zoom):
    return set(decoded(archive, tmp_path, zoom)["admin_code"])


def bands(archive):
    return [
        (band["level"], band["layer"], band["minzoom"], band["maxzoom"])
        for band in metadata(archive)["gpio:pyramid"]["bands"]
    ]


@pytest.mark.slow
@pytest.mark.parametrize("backend", ["tylertoo", tippecanoe_param])
def test_no_archive_names_a_local_path(regions, features, tmp_path, backend):
    """Every way gpio makes an archive, with absolute and relative output paths."""
    private = tmp_path / "SECRET o'dir"
    scratch = private / "scratch"
    scratch.mkdir(parents=True)
    options = {"backend": backend, "temporary_directory": str(scratch), "max_zoom": 3}
    create = {
        "plain": {},
        "filtered": {"where": "count > 1"},
        "layers": {"layer_by_column": "admin_code"},
    }
    if backend == "tippecanoe":
        create |= {"chunks": {"chunks": "2x1"}, "one_chunk": {"chunks": "1x1"}}
    pyramids = {
        "bands": {"bands": "country:0,region:1"},
        "one_band": {"bands": "region:0"},
        "features": {"include_features": True, "features_source": str(features)}
        | {"bands": "country:0,region:1"},
    }
    # Windows may have no relative path to it: another drive.
    relative = [] if sys.platform == "win32" else [os.path.relpath(private)]

    def check(stem):
        archive = private / f"{stem}.pmtiles"
        found = metadata(archive)
        archive.unlink()
        text = json.dumps(found)
        for part in ("SECRET", "scratch", str(tmp_path), tempfile.gettempdir(), "gpio-stage"):
            assert part not in text, (stem, part)
        assert found["name"] == stem
        if backend == "tippecanoe":
            assert found["description"] == stem
            assert "--simplify-only-low-zooms" in found["generator_options"]

    for directory in (private, *relative):
        for stem, extra in create.items():
            if directory != private and "chunks" in extra:
                continue  # its parts directory cannot have ".." in its path
            out = f"{directory}/{stem}.pmtiles"
            ops.create_pmtiles(str(regions), out, force=True, **options, **extra)
            check(stem)
        for stem, extra in pyramids.items():
            out = f"{directory}/{stem}.pmtiles"
            ops.create_pmtiles_pyramid(str(regions), out, force=True, **options, **extra)
            check(stem)


@pytest.mark.parametrize(
    ("mode", "country", "region", "raw"),
    [
        ("single", "map", "map", "map"),
        ("grouped", "aggregate", "aggregate", "features"),
        ("per-level", "country", "region", "features"),
    ],
)
def test_bands_layers_and_cells_without_tippecanoe(
    regions, features, tmp_path, monkeypatch, mode, country, region, raw
):
    monkeypatch.setenv("PATH", "")
    output = tmp_path / "map.pmtiles"
    ops.create_pmtiles_pyramid(
        regions,
        output,
        layer_mode=mode,
        include_features=True,
        features_source=features,
        max_zoom=3,
        **AUTO,
    )
    archive = metadata(output)
    assert archive["gpio:pyramid"]["scheme"] == "admin"
    expected = [("country", country, 0, 0), ("region", region, 1, 3), ("features", raw, 4, 14)]
    assert bands(output) == expected
    zooms = {}
    for _level, layer, low, high in expected:
        first, last = zooms.get(layer, (low, high))
        zooms[layer] = (min(first, low), max(last, high))
    layers = {
        layer["id"]: (layer["minzoom"], layer["maxzoom"]) for layer in archive["vector_layers"]
    }
    assert layers == zooms
    assert archive["name"] == "map" and "geoparquet.io" in archive["attribution"]
    header = Reader(MemorySource(output.read_bytes())).header()
    assert (header["min_zoom"], header["max_zoom"]) == (0, 14)

    assert cells(output, tmp_path, 0) == COUNTRIES
    rows = decoded(output, tmp_path, 0)
    assert dict(zip(rows["admin_code"], rows["count"], strict=True)) == {"US": 5, "FR": 4}
    for zoom in (1, 2, 3):
        rows = decoded(output, tmp_path, zoom)
        assert set(rows["admin_code"]) == set(REGIONS)
        assert set(rows["layer"]) == {region}
        assert set(zip(rows["count"], rows["sum_area"], strict=True)) == {
            (2, 0.0),
            (3, 1.0),
            (4, 2.0),
        }
    for zoom in (4, 14):
        rows = decoded(output, tmp_path, zoom)
        assert set(rows["name"]) == {"west", "paris"} and set(rows["layer"]) == {raw}


@pytest.mark.parametrize(("start", "end"), [(1, 10), (12, 12)])
def test_top_zoom_without_max_zoom(tmp_path, start, end):
    source = write_regions(tmp_path / "small.parquet", radius=0.001)
    output = tmp_path / "out.pmtiles"
    ops.create_pmtiles_pyramid(source, output, bands=f"country:0,region:{start}")
    assert bands(output)[-1] == ("region", "aggregate", start, end)
    assert Reader(MemorySource(output.read_bytes())).header()["max_zoom"] == end
    assert cells(output, tmp_path, end) == set(REGIONS)


@pytest.mark.parametrize(
    ("scheme", "level", "start", "end"),
    [("h3", 4, 0, 8), ("h3", 2, 9, 9), ("a5", 4, 0, 4), ("a5", 16, 1, 16)],
)
def test_top_zoom_follows_the_last_cell_level(
    tmp_path, monkeypatch, caplog, scheme, level, start, end
):
    source = write_regions(tmp_path / "cells.parquet", radius=0.01)
    # The rule reads the plan alone, so a grid extension is not needed. The input is
    # one level finer than the last band, as with --bands.
    info = AggregateInfo(scheme, "admin_code", level + 1, (), "polygon")
    monkeypatch.setattr(
        pyramid, "_detect_and_plan", lambda *_, **__: (info, [Band(level, start, None)])
    )
    monkeypatch.setattr(pyramid, "_resolve_band_sources", lambda *_: {level: str(source)})
    output = tmp_path / "out.pmtiles"
    ops.create_pmtiles_pyramid(source, output)
    assert bands(output) == [(level, "aggregate", start, end)]
    assert Reader(MemorySource(output.read_bytes())).header()["max_zoom"] == end


def test_a_level_that_does_not_fit_the_grid_is_named(tmp_path, monkeypatch):
    source = write_regions(tmp_path / "cells.parquet")
    info = AggregateInfo("h3", "admin_code", 6, (), "polygon")
    monkeypatch.setattr(pyramid, "_detect_and_plan", lambda *_, **__: (info, [Band("r5", 0, None)]))
    monkeypatch.setattr(
        "geoparquet_io.core.process.overview.run.detect_aggregate_info", lambda *_: info
    )
    with pytest.raises(InvalidParameterError, match="invalid h3 level 'r5'"):
        ops.create_pmtiles_pyramid(source, tmp_path / "out.pmtiles")


def test_features_starting_above_the_default_top_zoom(regions, features, tmp_path):
    output = tmp_path / "out.pmtiles"
    ops.create_pmtiles_pyramid(
        regions,
        output,
        include_features=True,
        features_source=features,
        features_min_zoom=15,
        **STATED,
    )
    assert bands(output)[-1] == ("features", "features", 15, 15)
    assert set(decoded(output, tmp_path, 15)["name"]) == {"west", "paris"}


def test_cells_are_uncapped_and_features_are_capped(tmp_path):
    count = 9000
    grid = [[-5 + (i % 100) / 10, 42 + (i // 100) / 10] for i in range(count)]
    names = [hashlib.sha512(str(i).encode()).hexdigest() for i in range(count)]
    source = write_regions(
        tmp_path / "dense.parquet",
        radius=0.1,
        regions={f"FR-{name}": xy for name, xy in zip(names, grid, strict=True)},
    )
    # All in one z15 tile. The top zoom is not thinned, so only the cap can drop them.
    near = shapely.points([[2.005 + lon / 4000, 47.9893 + lat / 4000] for lon, lat in grid])
    text = {
        f"name{i}": [hashlib.sha512(f"{name}{i}".encode()).hexdigest() for name in names]
        for i in range(3)
    }
    points = write_geo(tmp_path / "points.parquet", near, text)
    output = tmp_path / "out.pmtiles"
    result = CliRunner().invoke(
        cli,
        ["pmtiles", "pyramid", str(source), str(output), "--bands", "region:0", "--max-zoom=5"]
        + ["--include-features", "--features-source", str(points), "--features-min-zoom=15"]
        + ["--attribution", "me"],
    )
    assert result.exit_code == 0, result.output
    assert metadata(output)["attribution"] == "me"
    assert "dropped by the size valve" in result.output
    # tylertoo repeats this one, and its sort advice is about caps a band does not have.
    assert result.output.count("no band covers z6-14") == 1
    assert "not sorted by location" not in result.output
    for zoom in (0, 5):
        assert len(cells(output, tmp_path, zoom)) == count
    assert len(set(decoded(output, tmp_path, 15)["name0"])) < count
    tiles = all_tiles(MemorySource(output.read_bytes()))
    fullest = max(len(tile) for (zoom, _, _), tile in tiles if zoom == 15)
    assert 400 * 1024 < fullest <= 500 * 1024


@pytest.mark.parametrize(
    "kind", ["points", "multipoints", "polygons", "mixed", "geoarrow", "geoarrow multipoints"]
)
def test_only_point_features_are_kept_from_the_first_zoom(regions, tmp_path, kind):
    count = 2000
    near = shapely.points([[2 + (i % 50) / 500, 48 + (i // 50) / 500] for i in range(count)])
    shapes = {
        "points": shapely.force_3d(near, 5.0),
        "geoarrow": near,
        "geoarrow multipoints": [shapely.multipoints([point]) for point in near],
        "multipoints": [
            shapely.multipoints([point]) if i else point for i, point in enumerate(near)
        ],
        "polygons": shapely.buffer(near, 0.02),
        "mixed": [shapely.buffer(point, 0.02) if i else point for i, point in enumerate(near)],
    }[kind]
    source = write_geo(tmp_path / "f.parquet", shapes, {"id": list(range(count))})
    if kind == "points":  # a directory of parts is one source
        source = tmp_path / "parts"
        source.mkdir()
        (tmp_path / "f.parquet").rename(source / "part.parquet")
    if kind.startswith("geoarrow"):  # its coordinate columns hold no WKB to read types from
        native = tmp_path / "native.parquet"
        command = ["convert", "geoparquet", str(source), str(native)]
        result = CliRunner().invoke(cli, [*command, "--geoparquet-version", "1.1-geoarrow"])
        assert result.exit_code == 0, result.output
        source = native
    output, alone = tmp_path / "out.pmtiles", tmp_path / "alone.pmtiles"
    ops.create_pmtiles_pyramid(
        regions, output, include_features=True, features_source=source, **STATED
    )
    ops.create_pmtiles(source, alone, min_zoom=3, max_zoom=14)
    for zoom in (3, 8):
        kept, default = (decoded(path, tmp_path, zoom)["id"] for path in (output, alone))
        if kind not in ("polygons", "mixed"):
            assert set(kept) == set(range(count)) and len(set(default)) < count
        else:
            assert sorted(kept) == sorted(default)


def test_features_absent_from_low_zooms_are_accepted(regions, tmp_path):
    specks = shapely.buffer(shapely.points([[2 + i / 10000, 48] for i in range(20)]), 0.00001)
    source = write_geo(tmp_path / "specks.parquet", specks, {"i": list(range(20))})
    output = tmp_path / "out.pmtiles"
    ops.create_pmtiles_pyramid(
        regions, output, include_features=True, features_source=source, **STATED
    )
    assert set(decoded(output, tmp_path, 14)["i"]) == set(range(20))
    assert Reader(MemorySource(output.read_bytes())).get(5, 16, 11) is None


@pytest.mark.parametrize("step", ["metadata", "tiler"])
def test_a_failed_step_keeps_the_previous_archive(regions, tmp_path, monkeypatch, step):
    output = tmp_path / "old.pmtiles"
    output.write_bytes(b"previous archive")
    before = sorted(p.name for p in tmp_path.iterdir())
    options = dict(STATED)
    if step == "metadata":

        def fail(path, pyramid):
            assert Reader(MemorySource(open(path, "rb").read())).header()["max_zoom"] == 2
            raise OSError("No space left on device")

        monkeypatch.setattr(pyramid, "_merge_pyramid_metadata", fail)
    else:
        options["max_zoom"] = 0
    failed = f"No space left|^tylertoo pyramid {re.escape(str(output))} failed"
    with pytest.raises((OSError, RuntimeError), match=failed):
        ops.create_pmtiles_pyramid(
            regions, output, force=True, temporary_directory=tmp_path, **options
        )
    assert output.read_bytes() == b"previous archive"
    assert sorted(p.name for p in tmp_path.iterdir()) == before


def test_name_and_layer_follow_a_symlinked_output(regions, tmp_path):
    link = tmp_path / "latest.pmtiles"
    link.symlink_to(tmp_path / "v1.pmtiles")
    stale = tmp_path / ".gpio-stage-4194303-abcdefgh"
    stale.mkdir()
    os.utime(stale, (0, 0))
    ops.create_pmtiles_pyramid(regions, link, layer_mode="single", attribution="-me", **STATED)
    archive = metadata(tmp_path / "v1.pmtiles")
    assert link.is_symlink() and not stale.exists()
    assert (archive["name"], archive["attribution"]) == ("latest", "-me")
    assert [layer["id"] for layer in archive["vector_layers"]] == ["latest"]


def test_projected_aggregate_is_planned_and_tiled_in_lonlat(tmp_path):
    to_mercator = Transformer.from_crs(4326, 3857, always_xy=True).transform
    # Three cells in one z1 tile and two z2 tiles. Read as degrees they never part.
    places = {"US-CA": (-120.0, 37.0), "US-NV": (-116.0, 39.0), "US-NY": (-75.0, 43.0)}
    mercator = CRS.from_epsg(3857).to_json_dict()
    source = write_regions(tmp_path / "p.parquet", to_mercator, 50_000, mercator, places)
    output = tmp_path / "out.pmtiles"
    ops.create_pmtiles_pyramid(source, output, max_zoom=3, **AUTO)
    assert bands(output) == [("country", "aggregate", 0, 1), ("region", "aggregate", 2, 3)]
    rows = decoded(output, tmp_path, 3)
    found = {
        code: shapely.from_wkb(geometry).centroid
        for code, geometry in zip(rows["admin_code"], rows["geometry"], strict=True)
    }
    assert set(found) == set(places)
    for code, (lon, lat) in places.items():
        assert (found[code].x, found[code].y) == pytest.approx((lon, lat), abs=0.5)
    # The country level is rolled up from the projected file.
    country = decoded(output, tmp_path, 0)
    reference = tmp_path / "reference.pmtiles"
    lonlat = write_regions(tmp_path / "lonlat.parquet", regions=places)
    ops.create_pmtiles_pyramid(lonlat, reference, **STATED)
    assert set(country["geometry"]) == set(decoded(reference, tmp_path, 0)["geometry"])


@pytest.mark.parametrize("crs", [None, "default"])
@pytest.mark.parametrize("which", ["aggregate", "features"])
def test_coordinates_outside_lonlat_are_refused(regions, features, tmp_path, crs, which):
    # A key=value directory is staged, and the message must still name the user's file.
    folder = tmp_path / "key=value"
    folder.mkdir()
    bad = write_regions(folder / "bad.parquet", lambda x, y: (x * 1000, y * 1000), 9, crs)
    output = tmp_path / "out.pmtiles"
    source, raw = (bad, features) if which == "aggregate" else (regions, bad)
    with pytest.raises(GeoParquetError, match=rf"extent of .*{re.escape(str(bad))}.*--src-crs"):
        ops.create_pmtiles_pyramid(
            source, output, include_features=True, features_source=raw, **STATED
        )
    assert not output.exists()


@pytest.mark.parametrize("backend", ["tylertoo", "tippecanoe"])
@pytest.mark.parametrize("target", ["aggregate", "features", "overview"])
def test_output_that_is_an_input_is_refused(
    regions, features, tmp_path, monkeypatch, backend, target
):
    for check in ("_check_tippecanoe", "_check_tile_join"):
        monkeypatch.setattr(pyramid, check, lambda: True)
    ((_, overview),) = create_overviews(str(regions), levels="country")
    output = {"aggregate": regions, "features": features, "overview": overview}[target]
    before = open(output, "rb").read()
    # The input is protected even when its own level is not in the pyramid.
    options = {**STATED, "bands": "country:0"} if target == "aggregate" else STATED
    with pytest.raises(GeoParquetError, match="Cannot overwrite input"):
        ops.create_pmtiles_pyramid(
            regions,
            output,
            backend=backend,
            force=True,
            include_features=True,
            features_source=features,
            **options,
        )
    assert open(output, "rb").read() == before


def test_equals_signs_in_paths(regions, tmp_path, caplog):
    """tylertoo splits a band at "=", and reads "h3=..." as a cell system."""
    folder = tmp_path / "region=west" / "sub"
    folder.mkdir(parents=True)
    source = folder / "h3=a.parquet"
    source.write_bytes(regions.read_bytes())
    ((_, overview),) = create_overviews(str(source), levels="country")
    options = ["--bands", STATED["bands"], "--max-zoom", "2", "--force", "-t", str(folder)]
    # A relative path needs a working directory of its own.
    run = "from geoparquet_io.cli.main import cli; cli()"
    command = [sys.executable, "-c", run, "pmtiles", "pyramid", source.name, "k=v.pmtiles"]
    env = {**os.environ, "PYTHONPATH": os.getcwd()}
    subprocess.run([*command, *options], cwd=folder, env=env, check=True, capture_output=True)
    assert metadata(folder / "k=v.pmtiles")["name"] == "k=v"
    assert cells(folder / "k=v.pmtiles", tmp_path, 0) == COUNTRIES

    # An absolute path shows the hive key, for the base and an existing overview alike.
    output = tmp_path / "out.pmtiles"
    ops.create_pmtiles_pyramid(source, output, verbose=True, **STATED)
    for zoom, expected in ((0, COUNTRIES), (2, set(REGIONS))):
        rows = decoded(output, tmp_path, zoom)
        assert set(rows["region"]) == {"west"} and set(rows["admin_code"]) == expected
    # tylertoo reads staged copies, but its messages name the files the user has.
    for path in (source, overview):
        assert f"tiling {path} " in caplog.text
    assert "Extracted 3 rows" in caplog.text and "Extracted 2 rows" in caplog.text


@pytest.mark.parametrize(
    "stem",
    [
        "a=b",
        "a:b",
        " a",
        pytest.param(
            "a\\b",
            marks=pytest.mark.skipif(sys.platform == "win32", reason="a separator on Windows"),
        ),
    ],
)
def test_a_layer_tylertoo_cannot_name_is_refused(regions, tmp_path, stem):
    with pytest.raises(InvalidParameterError, match="--backend tippecanoe"):
        ops.create_pmtiles_pyramid(
            regions, f"{tmp_path}/{stem}.pmtiles", layer_mode="single", **STATED
        )
    pyramid._check_names("tippecanoe", "single", "in.parquet", None, f"{stem}.pmtiles")


def test_only_tylertoo_takes_a_url_with_shell_characters():
    url, local = "https://host/a.parquet?x=1&y=2", "a&b.parquet"
    pyramid._check_names("tylertoo", "group", url, url, "out.pmtiles")
    for names in (
        ("tippecanoe", "group", url, None, "out.pmtiles"),
        ("tippecanoe", "group", "in.parquet", url, "out.pmtiles"),
        ("tylertoo", "group", local, None, "out.pmtiles"),
        ("tylertoo", "group", url, local, "out.pmtiles"),
        ("tylertoo", "group", url, None, "a&b.pmtiles"),
    ):
        with pytest.raises(ValueError, match="dangerous character"):
            pyramid._check_names(*names)


def test_backend_and_levelled_input_are_checked(regions, tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", "")
    output = tmp_path / "out.pmtiles"
    with pytest.raises(InvalidParameterError, match="tylertoo or tippecanoe"):
        ops.create_pmtiles_pyramid("missing.parquet", output, backend="other")
    command = ["pmtiles", "pyramid", str(regions), str(output), "--backend", "tippecanoe"]
    assert "tippecanoe not found" in CliRunner().invoke(cli, command).output
    table = pq.read_table(regions)
    pq.write_table(
        table.replace_schema_metadata({**table.schema.metadata, b"geo:overviews": b"{}"}), regions
    )
    with pytest.raises(InvalidParameterError, match="tylertoo export-pmtiles"):
        ops.create_pmtiles_pyramid(regions, output, **STATED)


def test_every_child_uses_the_scratch_directory(regions, features, tmp_path, monkeypatch):
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    real_popen = subprocess.Popen
    commands = []

    def spy(command, **kwargs):
        assert scratch in pmtiles.Path(kwargs["env"]["TMPDIR"]).parents
        commands.append(command)
        return real_popen(command, **kwargs)

    monkeypatch.setattr(pmtiles.subprocess, "Popen", spy)
    ops.create_pmtiles_pyramid(
        regions,
        tmp_path / "out.pmtiles",
        include_features=True,
        features_source=features,
        temporary_directory=scratch,
        **STATED,
    )
    assert [command[4] for command in commands] == ["tiles", "pyramid"]
    assert any(arg.startswith(f"--work-dir={scratch}") for arg in commands[-1])
    assert list(scratch.iterdir()) == []


@pytest.mark.parametrize("verbose", [True, False])
def test_verbosity_reaches_the_tiler(regions, features, tmp_path, caplog, verbose):
    command = ["pmtiles", "pyramid", str(regions), str(tmp_path / "out.pmtiles")]
    command += ["--bands", "country:0,region:1", "--max-zoom", "1", *(["-v"] if verbose else [])]
    command += ["--include-features", "--features-source", str(features)]
    result = CliRunner().invoke(cli, command)
    assert result.exit_code == 0, result.output
    # Progress is logged as progress, not as a warning.
    levels = {record.levelname for record in caplog.records if " INFO " in record.message}
    assert levels == ({"INFO"} if verbose else set())
    assert (" z14 done" in caplog.text) is verbose  # only the features band goes that far


def test_sort_advice_is_hidden_but_other_warnings_are_not(monkeypatch):
    shown = []
    monkeypatch.setattr(pyramid, "warn", shown.append)
    advice = "WARN the input is not sorted by location: `gpio sort hilbert '/tmp/x.parquet'`"
    pyramid._warn_about_bands(advice)
    gap = "WARN  tylertoo] no band covers z3-4"
    pyramid._warn_about_bands(f"{advice}\n[00:01Z {gap}\n[00:02Z {gap}\n[00:02Z WARN  t] other")
    pyramid._warn_about_bands("no prefix\nanother")
    assert shown == [f"[00:01Z {gap}\n[00:02Z WARN  t] other", "no prefix\nanother"]


@pytest.mark.parametrize("how", ["flag", "env", "api", "query"])
def test_remote_inputs(regions, features, tmp_path, monkeypatch, how):
    from tests._fake_s3 import fake_s3

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    # A request that misses the local endpoint dies here instead of reaching AWS.
    for name in ("HTTPS_PROXY", "https_proxy"):
        monkeypatch.setenv(name, "http://127.0.0.1:9")
    output = tmp_path / "out.pmtiles"
    objects = {f"bucket/{path.name}": path.read_bytes() for path in (regions, features)}
    with fake_s3(objects) as (endpoint, seen):
        if how in ("env", "api"):
            monkeypatch.setenv("AWS_ENDPOINT_URL", f"http://{endpoint}")
        base, query = "s3://bucket", ""
        if how == "query":
            base, query = f"http://{endpoint}/bucket", "?token=kept&sig=SECRET"
        aggregate, raw = (f"{base}/{path.name}{query}" for path in (regions, features))
        if how == "api":
            ops.create_pmtiles_pyramid(
                aggregate, output, include_features=True, features_source=raw, **STATED
            )
        else:
            root = ["--s3-endpoint", endpoint, "--s3-no-ssl"] if how == "flag" else []
            command = [*root, "pmtiles", "pyramid", aggregate, str(output), "--max-zoom=2"]
            command += ["--bands", STATED["bands"], "--include-features", "--features-source", raw]
            result = CliRunner().invoke(cli, command)
            assert result.exit_code == 0, result.output
            assert "SECRET" not in result.output
        assert seen and all(path.endswith(query) for _, path in seen)
    assert cells(output, tmp_path, 0) == COUNTRIES
    assert cells(output, tmp_path, 2) == set(REGIONS)
    assert [layer["id"] for layer in metadata(output)["vector_layers"]] == ["aggregate", "features"]
    assert set(decoded(output, tmp_path, 3)["name"]) == {"west", "paris"}
