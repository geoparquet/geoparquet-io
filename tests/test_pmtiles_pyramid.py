"""Tests for `gpio pmtiles pyramid` (banded multi-level PMTiles archives)."""

import logging
import os
import random
import shutil
import sys
from pathlib import Path as _Path

import pytest
from click.testing import CliRunner

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from geoparquet_io.core.exceptions import GeoParquetError, InvalidParameterError
from geoparquet_io.core.pmtiles_pyramid import (
    TileJoinNotFoundError,
    _band_zoom_args,
    _build_tile_join_command,
    _feature_layer_name,
    _layer_name,
    _resolve_feature_zooms,
)
from geoparquet_io.core.process.aggregate.options import AggregateOptions
from geoparquet_io.core.process.overview.levels import Band


def has_tippecanoe():
    return shutil.which("tippecanoe") is not None


def has_tile_join():
    return shutil.which("tile-join") is not None


def has_gpio():
    return shutil.which("gpio") is not None


# Skip integration tests on Windows (tippecanoe has no native Windows build)
skip_windows = pytest.mark.skipif(
    sys.platform == "win32",
    reason="tippecanoe not available on Windows",
)


class TestTileJoinNotFoundError:
    def test_error_message_content(self):
        error = TileJoinNotFoundError()
        message = str(error)
        assert "tile-join not found" in message
        assert "tippecanoe" in message
        assert "brew install tippecanoe" in message

    def test_check_tile_join_returns_bool(self):
        from geoparquet_io.core.pmtiles_pyramid import _check_tile_join

        assert isinstance(_check_tile_join(), bool)


class TestLayerNaming:
    def test_single_mode_uses_output_stem(self):
        assert _layer_name("single", "a5", 6, "buildings") == "buildings"
        assert _feature_layer_name("single", "buildings") == "buildings"

    def test_grouped_mode(self):
        assert _layer_name("grouped", "a5", 6, "buildings") == "aggregate"
        assert _layer_name("grouped", "h3", 4, "buildings") == "aggregate"
        assert _feature_layer_name("grouped", "buildings") == "features"

    def test_per_level_mode_grid(self):
        assert _layer_name("per-level", "a5", 6, "buildings") == "r6"
        assert _layer_name("per-level", "h3", 10, "x") == "r10"

    def test_per_level_mode_admin(self):
        assert _layer_name("per-level", "admin", "country", "x") == "country"
        assert _layer_name("per-level", "admin", "region", "x") == "region"

    def test_per_level_features(self):
        assert _feature_layer_name("per-level", "x") == "features"


class TestBandZoomArgs:
    def test_bounded_band_passes_through(self):
        assert _band_zoom_args(Band(5, 2, 4), base_max=10) == (2, 4)

    def test_final_band_uses_base_max(self):
        assert _band_zoom_args(Band(9, 5, None), base_max=10) == (5, 10)

    def test_final_band_without_base_max(self):
        assert _band_zoom_args(Band(9, 5, None), base_max=None) == (5, None)


class TestFeatureZoomResolution:
    def test_features_min_defaults_to_base_max_plus_one(self):
        base_max, feat_min = _resolve_feature_zooms(
            max_zoom=8, features_min_zoom=None, include_features=True
        )
        assert (base_max, feat_min) == (8, 9)

    def test_base_max_derived_from_features_min(self):
        base_max, feat_min = _resolve_feature_zooms(
            max_zoom=None, features_min_zoom=9, include_features=True
        )
        assert (base_max, feat_min) == (8, 9)

    def test_no_features_passes_max_zoom_through(self):
        assert _resolve_feature_zooms(None, None, False) == (None, None)
        assert _resolve_feature_zooms(7, None, False) == (7, None)

    def test_both_anchors_given_pass_through(self):
        assert _resolve_feature_zooms(6, 8, True) == (6, 8)

    def test_features_without_any_zoom_errors(self):
        with pytest.raises(InvalidParameterError, match="features"):
            _resolve_feature_zooms(max_zoom=None, features_min_zoom=None, include_features=True)

    def test_features_min_zoom_zero_errors(self):
        # Deriving base_max = -1 would hand tippecanoe `-z -1`.
        with pytest.raises(InvalidParameterError, match="features_min_zoom"):
            _resolve_feature_zooms(max_zoom=None, features_min_zoom=0, include_features=True)

    def test_features_min_zoom_not_above_max_zoom_errors(self):
        # Overlapping bands would double-render zooms into both bands.
        with pytest.raises(InvalidParameterError, match="features_min_zoom"):
            _resolve_feature_zooms(max_zoom=8, features_min_zoom=8, include_features=True)
        with pytest.raises(InvalidParameterError, match="features_min_zoom"):
            _resolve_feature_zooms(max_zoom=8, features_min_zoom=5, include_features=True)


class TestTileJoinCommand:
    def test_basic_command(self):
        cmd = _build_tile_join_command("out.pmtiles", ["a.pmtiles", "b.pmtiles"], name="out")
        assert cmd[0] == "tile-join"
        assert cmd[1:3] == ["-o", "out.pmtiles"]
        assert "-pk" in cmd
        assert "--name=out" in cmd
        assert cmd[-2:] == ["a.pmtiles", "b.pmtiles"]
        assert "--force" not in cmd

    def test_no_scratch_flag_because_tile_join_rejects_one(self):
        """tile-join exits 101 on ``-t``/``--temporary-directory``."""
        cmd = _build_tile_join_command("out.pmtiles", ["a.pmtiles"], name="out")
        assert "-t" not in cmd
        assert not any(c.startswith("--temporary-directory") for c in cmd)
        assert cmd[-1:] == ["a.pmtiles"]

    def test_force_and_attribution(self):
        cmd = _build_tile_join_command(
            "out.pmtiles",
            ["a.pmtiles"],
            name="out",
            attribution="<a>me</a>",
            force=True,
        )
        assert "--force" in cmd
        assert "--attribution=<a>me</a>" in cmd


class TestParamValidation:
    def test_include_features_requires_source(self):
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        with pytest.raises(InvalidParameterError, match="features.source|features_source"):
            create_pmtiles_pyramid("in.parquet", "out.pmtiles", include_features=True, max_zoom=8)

    def test_invalid_layer_mode(self):
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        with pytest.raises(InvalidParameterError, match="layer_mode"):
            create_pmtiles_pyramid("in.parquet", "out.pmtiles", layer_mode="bogus")

    def test_dangerous_paths_rejected(self):
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        with pytest.raises(ValueError, match="dangerous character"):
            create_pmtiles_pyramid("in.parquet", "out.pmtiles | cat")


def _write_admin_region_aggregate(path):
    """Region-level admin aggregate: two US regions + one FR region."""
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial; SET geometry_always_xy = true")
    con.execute(
        f"""
        COPY (
            SELECT admin_code, admin_code AS admin_name, count, sum_area,
                   ST_Buffer(ST_Point(lon, lat), 0.5) AS geometry
            FROM (VALUES
                ('US-CA', 2, 10.0, -120.0, 37.0),
                ('US-NV', 3, 30.0, -116.0, 39.0),
                ('FR-IDF', 4, 8.0, 2.3, 48.8)
            ) AS t(admin_code, count, sum_area, lon, lat)
        ) TO '{path}' (FORMAT PARQUET)
        """
    )
    con.close()


def _write_country_cache(path):
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial; SET geometry_always_xy = true")
    con.execute(
        f"""
        COPY (
            SELECT country, ST_Buffer(ST_Point(lon, lat), 2.0) AS geometry
            FROM (VALUES ('US', -118.0, 38.0), ('FR', 2.3, 48.8)) AS t(country, lon, lat)
        ) TO '{path}' (FORMAT PARQUET)
        """
    )
    con.close()


@pytest.fixture
def fake_country_cache(tmp_path, monkeypatch):
    from geoparquet_io.core.admin_datasets import OvertureAdminDataset

    cache = tmp_path / "country_cache.parquet"
    _write_country_cache(cache)
    monkeypatch.setattr(
        OvertureAdminDataset,
        "get_source_for_level",
        lambda self, level, no_cache=False: str(cache),
    )
    return cache


@pytest.fixture
def fake_tools(monkeypatch):
    """Fake out every external tool so orchestration runs without tippecanoe."""
    import geoparquet_io.core.pmtiles_pyramid as pp

    calls = {"tiles": [], "tile_join": [], "metadata": []}
    monkeypatch.setattr(pp, "_check_tippecanoe", lambda: True)
    monkeypatch.setattr(pp, "_check_tile_join", lambda: True)

    def fake_tiles(input_path, output_path, **kwargs):
        assert kwargs["backend"] == "tippecanoe"  # these tests pin the tippecanoe path
        calls["tiles"].append({"input": input_path, "output": output_path, **kwargs})
        _Path(output_path).write_bytes(b"fake pmtiles")

    monkeypatch.setattr(pp, "create_pmtiles_from_geoparquet", fake_tiles)
    monkeypatch.setattr(pp, "_run_tile_join", lambda cmd, verbose: calls["tile_join"].append(cmd))
    monkeypatch.setattr(
        pp,
        "_merge_pyramid_metadata",
        lambda path, pyramid: calls["metadata"].append((path, pyramid)),
    )
    return calls


# With the 500 KB budget, 2 country cells fit at z0 (400 KB) but 3 region cells do not (600 KB);
# at z1 the worst region tile holds 2 (400 KB). So country is [0,0] and region [1, None].
_BAND_FORCING = {"backend": "tippecanoe", "bytes_per_cell": 200000.0, "max_zoom": 6}


@pytest.mark.usefixtures("fake_country_cache")
class TestOrchestration:
    def test_failed_tippecanoe_join_keeps_the_existing_archive(
        self, tmp_path, fake_tools, monkeypatch
    ):
        import geoparquet_io.core.pmtiles_pyramid as pp

        src = tmp_path / "by_region.parquet"
        out = tmp_path / "pyramid.pmtiles"
        _write_admin_region_aggregate(src)
        out.write_bytes(b"previous archive")

        def half_join(cmd, *_):
            _Path(cmd[cmd.index("-o") + 1]).write_bytes(b"stub")
            raise RuntimeError("tile-join failed with exit code 101")

        monkeypatch.setattr(pp, "_run_tile_join", half_join)
        with pytest.raises(RuntimeError, match="tile-join failed"):
            pp.create_pmtiles_pyramid(str(src), str(out), force=True, **_BAND_FORCING)
        assert out.read_bytes() == b"previous archive"
        assert not list(tmp_path.glob(".gpio-stage-*"))

    def test_admin_pyramid_bands_layers_and_metadata(self, tmp_path, fake_tools):
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        src = tmp_path / "by_region.parquet"
        out = tmp_path / "pyramid.pmtiles"
        _write_admin_region_aggregate(src)

        create_pmtiles_pyramid(str(src), str(out), layer_mode="per-level", **_BAND_FORCING)

        tiles = fake_tools["tiles"]
        assert [t["layer"] for t in tiles] == ["country", "region"]
        assert (tiles[0]["min_zoom"], tiles[0]["max_zoom"]) == (0, 0)
        assert (tiles[1]["min_zoom"], tiles[1]["max_zoom"]) == (1, 6)
        # The country band was built on the fly (no sibling existed).
        assert tiles[0]["input"].endswith("by_region_country.parquet")
        assert tiles[0]["input"] != str(tmp_path / "by_region_country.parquet")
        # The base band tiles the input itself.
        assert tiles[1]["input"] == str(src)
        # Aggregate bands are exempt from the size cap (bands were chosen to fit).
        assert all(t["no_tile_size_limit"] is True for t in tiles)

        (cmd,) = fake_tools["tile_join"]
        assert cmd[0] == "tile-join"
        assert cmd[1] == "-o"
        joined = _Path(cmd[2])
        assert joined.name == out.name and joined != out  # staged, then moved into place
        assert "--name=pyramid" in cmd
        assert len([arg for arg in cmd if arg.endswith(".pmtiles") and arg != cmd[2]]) == 2

        ((meta_path, pyramid),) = fake_tools["metadata"]
        assert meta_path == cmd[2]
        assert pyramid["scheme"] == "admin"
        assert [band["level"] for band in pyramid["bands"]] == ["country", "region"]
        assert pyramid["bands"][0] == {
            "level": "country",
            "layer": "country",
            "minzoom": 0,
            "maxzoom": 0,
        }
        assert pyramid["bands"][1]["maxzoom"] == 6

    def test_temporary_directory_parents_bands_and_reaches_every_tiling_run(
        self, tmp_path, fake_tools
    ):
        """The resolved scratch holds the band archives and reaches each tippecanoe run."""
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        src = tmp_path / "by_region.parquet"
        out = tmp_path / "pyramid.pmtiles"
        scratch = tmp_path / "scratch"
        scratch.mkdir()
        _write_admin_region_aggregate(src)

        create_pmtiles_pyramid(
            str(src), str(out), temporary_directory=str(scratch), **_BAND_FORCING
        )

        tiles = fake_tools["tiles"]
        assert len(tiles) == 2
        assert all(t["temporary_directory"] == str(scratch) for t in tiles)
        assert all(t["output"].startswith(str(scratch)) for t in tiles)

    def test_missing_temporary_directory_fails_before_the_tool_checks(self, tmp_path, monkeypatch):
        import geoparquet_io.core.pmtiles_pyramid as pp
        from geoparquet_io.core.exceptions import InvalidParameterError

        probed = []
        monkeypatch.setattr(pp, "_check_tippecanoe", lambda: probed.append(1) or True)
        src = tmp_path / "by_region.parquet"
        _write_admin_region_aggregate(src)

        with pytest.raises(InvalidParameterError, match="not a directory"):
            pp.create_pmtiles_pyramid(
                str(src),
                str(tmp_path / "out.pmtiles"),
                backend="tippecanoe",
                temporary_directory=str(tmp_path / "nope"),
            )
        assert probed == []

    def test_explicit_bands_override_the_budget(self, tmp_path, fake_tools):
        # The probe would turn these numbers into country [0,0] + region [1,...]; an explicit
        # --bands plan must beat that, so that two pyramids can hand over at the same zooms.
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        src = tmp_path / "by_region.parquet"
        out = tmp_path / "pyramid.pmtiles"
        _write_admin_region_aggregate(src)

        create_pmtiles_pyramid(
            str(src),
            str(out),
            layer_mode="per-level",
            bands="country:0,region:3",
            **_BAND_FORCING,
        )

        tiles = fake_tools["tiles"]
        assert [t["layer"] for t in tiles] == ["country", "region"]
        assert (tiles[0]["min_zoom"], tiles[0]["max_zoom"]) == (0, 2)
        assert (tiles[1]["min_zoom"], tiles[1]["max_zoom"]) == (3, 6)

        ((_, pyramid),) = fake_tools["metadata"]
        assert [(b["level"], b["minzoom"], b["maxzoom"]) for b in pyramid["bands"]] == [
            ("country", 0, 2),
            ("region", 3, 6),
        ]

    def test_explicit_bands_reject_an_unusable_plan(self, tmp_path, fake_tools):
        from geoparquet_io.core.exceptions import InvalidParameterError
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        src = tmp_path / "by_region.parquet"
        _write_admin_region_aggregate(src)
        with pytest.raises(InvalidParameterError, match="must start at z0"):
            create_pmtiles_pyramid(
                str(src),
                str(tmp_path / "out.pmtiles"),
                layer_mode="per-level",
                bands="country:1,region:3",
                **_BAND_FORCING,
            )

    def test_explicit_bands_reject_levels_rather_than_drop_it(self, tmp_path, fake_tools):
        # Both name the plan, so honouring --bands means dropping --levels.
        # Saying so beats obeying the option the caller did not mean.
        from geoparquet_io.core.exceptions import InvalidParameterError
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        src = tmp_path / "by_region.parquet"
        _write_admin_region_aggregate(src)
        with pytest.raises(InvalidParameterError, match="cannot be combined with --levels"):
            create_pmtiles_pyramid(
                str(src),
                str(tmp_path / "out.pmtiles"),
                bands="country:0,region:3",
                levels="country",
                max_zoom=6,
            )

    def test_explicit_bands_say_bytes_per_cell_went_unused(self, tmp_path, fake_tools, caplog):
        # The probe it tunes never runs. Ignoring it is right; ignoring it
        # silently would leave the caller believing it did something.
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        src = tmp_path / "by_region.parquet"
        _write_admin_region_aggregate(src)
        with caplog.at_level(logging.WARNING):
            create_pmtiles_pyramid(
                str(src),
                str(tmp_path / "out.pmtiles"),
                layer_mode="per-level",
                bands="country:0,region:3",
                **_BAND_FORCING,
            )
        assert "Ignoring --bytes-per-cell" in caplog.text

    @pytest.mark.parametrize(
        "options",
        [
            {"bands": "country:0,region:9", "max_zoom": 7},
            {"bands": "country:0,region:9", "features_min_zoom": 8},
            {"bytes_per_cell": 200000.0, "max_zoom": 0},
        ],
    )
    def test_band_above_the_top_zoom_is_refused(self, tmp_path, fake_tools, options):
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        src = tmp_path / "by_region.parquet"
        _write_admin_region_aggregate(src)
        features = {"include_features": True, "features_source": str(src)}
        options |= {"backend": "tippecanoe", **(features if "features_min_zoom" in options else {})}
        with pytest.raises(InvalidParameterError, match="level region starts at zoom .* end at zo"):
            create_pmtiles_pyramid(str(src), str(tmp_path / "out.pmtiles"), **options)
        assert not fake_tools["tiles"]

    @pytest.mark.parametrize("boxed", [None, "bounds"])
    def test_existing_overview_sibling_is_reused(self, tmp_path, fake_tools, caplog, boxed):
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid
        from geoparquet_io.core.process.overview import create_overviews

        src = tmp_path / "by_region.parquet"
        out = tmp_path / "pyramid.pmtiles"
        _write_admin_region_aggregate(src)
        if boxed:
            gpio.read(str(src)).add_bbox(column_name=boxed).write(str(src))
        # A file replaced twice in a second is dated ahead of the clock (atomic_write).
        ahead = src.stat().st_mtime + 2
        os.utime(src, (ahead, ahead))
        # Pre-build the sibling like `gpio process overview` would.
        (sibling,) = [path for _, path in create_overviews(str(src), levels="country")]
        assert sibling == str(tmp_path / "by_region_country.parquet")

        create_pmtiles_pyramid(str(src), str(out), **_BAND_FORCING)

        assert fake_tools["tiles"][0]["input"] == sibling
        assert "cannot be rolled up" not in caplog.text

    def test_stale_overview_sibling_is_rebuilt(self, tmp_path, fake_tools):
        """A sibling older than the input aggregate would bake stale data into
        the coarse bands; it must be ignored and the level rebuilt."""
        import os as _os

        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid
        from geoparquet_io.core.process.overview import create_overviews

        src = tmp_path / "by_region.parquet"
        out = tmp_path / "pyramid.pmtiles"
        _write_admin_region_aggregate(src)
        (sibling,) = [path for _, path in create_overviews(str(src), levels="country")]
        stale = src.stat().st_mtime - 100
        _os.utime(sibling, (stale, stale))

        create_pmtiles_pyramid(str(src), str(out), **_BAND_FORCING)

        rebuilt = fake_tools["tiles"][0]["input"]
        assert rebuilt != sibling
        assert rebuilt.endswith("by_region_country.parquet")

    def test_schema_mismatched_sibling_is_rebuilt(self, tmp_path, fake_tools):
        import pyarrow as pa
        import pyarrow.parquet as pq

        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        src = tmp_path / "by_region.parquet"
        out = tmp_path / "pyramid.pmtiles"
        _write_admin_region_aggregate(src)
        # A sibling from an older aggregate run with different attributes.
        sibling = tmp_path / "by_region_country.parquet"
        pq.write_table(pa.table({"admin_code": ["US"], "count": [1]}), sibling)

        create_pmtiles_pyramid(str(src), str(out), **_BAND_FORCING)

        assert fake_tools["tiles"][0]["input"] != str(sibling)

    def test_band_planning_capped_by_derived_base_max(self, tmp_path, fake_tools):
        """--features-min-zoom N without --max-zoom plans bands against the derived base max (N-1).

        Otherwise the base band can invert (minzoom > maxzoom) and overlap the features band.
        """
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        src = tmp_path / "by_region.parquet"
        features = tmp_path / "features.parquet"
        out = tmp_path / "pyramid.pmtiles"
        _write_admin_region_aggregate(src)
        features.write_bytes(b"")  # never read: tiling is faked

        create_pmtiles_pyramid(
            str(src),
            str(out),
            backend="tippecanoe",
            bytes_per_cell=1e9,  # nothing fits: coarse band stretches to the cap
            include_features=True,
            features_source=str(features),
            features_min_zoom=3,
        )

        tiles = fake_tools["tiles"]
        assert [t["layer"] for t in tiles] == ["aggregate", "aggregate", "features"]
        # Derived base max is 2: the country band ends at 1, the base region
        # band gets exactly zoom 2, and the features band starts at 3.
        assert (tiles[0]["min_zoom"], tiles[0]["max_zoom"]) == (0, 1)
        assert (tiles[1]["min_zoom"], tiles[1]["max_zoom"]) == (2, 2)
        assert tiles[2]["min_zoom"] == 3
        for tile in tiles[:2]:
            assert tile["min_zoom"] <= tile["max_zoom"]

    def test_grouped_mode_with_features(self, tmp_path, fake_tools):
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        src = tmp_path / "by_region.parquet"
        features = tmp_path / "features.parquet"
        out = tmp_path / "pyramid.pmtiles"
        _write_admin_region_aggregate(src)
        features.write_bytes(b"")  # never read: tiling is faked

        create_pmtiles_pyramid(
            str(src),
            str(out),
            include_features=True,
            features_source=str(features),
            **_BAND_FORCING,
        )

        tiles = fake_tools["tiles"]
        assert [t["layer"] for t in tiles] == ["aggregate", "aggregate", "features"]
        feat = tiles[-1]
        assert feat["input"] == str(features)
        assert feat["min_zoom"] == 7  # base max (6) + 1
        assert feat["max_zoom"] is None
        # The features band keeps tippecanoe's cap so drop-densest applies.
        assert feat["no_tile_size_limit"] is False
        assert feat["drop_densest_as_needed"] is True

        ((_, pyramid),) = fake_tools["metadata"]
        assert pyramid["bands"][-1] == {
            "level": "features",
            "layer": "features",
            "minzoom": 7,
            "maxzoom": None,
        }
        assert len(fake_tools["tile_join"][0]) >= 3


class TestPreflightAndErrors:
    def test_existing_output_errors_without_force(self, tmp_path):
        """Fail fast on an existing output instead of tiling every band first
        and only then having tile-join reject it."""
        from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid

        out = tmp_path / "pyramid.pmtiles"
        out.write_bytes(b"existing archive")
        with pytest.raises(GeoParquetError, match="already exists.*\n.*--force"):
            create_pmtiles_pyramid("in.parquet", str(out))
        assert out.read_bytes() == b"existing archive"

    def test_missing_tippecanoe(self, monkeypatch):
        import geoparquet_io.core.pmtiles_pyramid as pp

        monkeypatch.setattr(pp, "_check_tippecanoe", lambda: False)
        from geoparquet_io.core.pmtiles import TippecanoeNotFoundError

        with pytest.raises(TippecanoeNotFoundError):
            pp.create_pmtiles_pyramid("in.parquet", "out.pmtiles", backend="tippecanoe")

    def test_missing_tile_join(self, monkeypatch):
        import geoparquet_io.core.pmtiles_pyramid as pp

        monkeypatch.setattr(pp, "_check_tippecanoe", lambda: True)
        monkeypatch.setattr(pp, "_check_tile_join", lambda: False)
        with pytest.raises(TileJoinNotFoundError):
            pp.create_pmtiles_pyramid("in.parquet", "out.pmtiles", backend="tippecanoe")

    @pytest.mark.parametrize("backend", ["tylertoo", "tippecanoe"])
    def test_aggregate_without_geometry_errors(self, tmp_path, monkeypatch, backend):
        import duckdb

        import geoparquet_io.core.pmtiles_pyramid as pp

        monkeypatch.setattr(pp, "_check_tippecanoe", lambda: True)
        monkeypatch.setattr(pp, "_check_tile_join", lambda: True)
        src = tmp_path / "by_region.parquet"
        con = duckdb.connect()
        con.execute(f"COPY (SELECT 'US-CA' AS admin_code, 1 AS count) TO '{src}' (FORMAT PARQUET)")
        con.close()
        with pytest.raises(InvalidParameterError, match="with --out-geometry"):
            pp.create_pmtiles_pyramid(str(src), str(tmp_path / "o.pmtiles"), backend=backend)


class TestRunTileJoin:
    class _FakeProc:
        def __init__(self, returncode, stderr=""):
            self.returncode = returncode
            self.stderr = stderr

        def communicate(self):
            return "", self.stderr

        def poll(self):
            return self.returncode

        def wait(self, timeout=None):
            return self.returncode

    def test_failure_raises_with_stderr(self, monkeypatch):
        import geoparquet_io.core.tile_join as tj

        monkeypatch.setattr(tj.subprocess, "Popen", lambda *a, **k: self._FakeProc(1, "boom\n"))
        with pytest.raises(RuntimeError, match="(?s)tile-join failed.*boom") as exc:
            tj._run_tile_join(["tile-join", "-o", "x"], verbose=False)
        assert "exit code 1" in str(exc.value)

    def test_success_logs_stderr_when_verbose(self, monkeypatch):
        import geoparquet_io.core.tile_join as tj

        messages = []
        monkeypatch.setattr(tj, "debug", messages.append)
        monkeypatch.setattr(
            tj.subprocess, "Popen", lambda *a, **k: self._FakeProc(0, "joined 2 tilesets\n")
        )
        tj._run_tile_join(["tile-join", "-o", "x"], verbose=True)
        assert "joined 2 tilesets" in messages


class TestMergePyramidMetadata:
    @pytest.mark.parametrize("extra_tiles", [0, 20_000])
    def test_roundtrip_preserves_tiles_and_merges_key(self, tmp_path, extra_tiles):
        from pmtiles.reader import MemorySource, Reader, all_tiles
        from pmtiles.tile import Compression, TileType, zxy_to_tileid
        from pmtiles.writer import Writer

        from geoparquet_io.core.pmtiles_pyramid import _merge_pyramid_metadata

        archive = tmp_path / "t.pmtiles"
        header = {
            "tile_type": TileType.MVT,
            "tile_compression": Compression.GZIP,
            "min_zoom": 0,
            "max_zoom": 1,
        }
        with open(archive, "wb") as f:
            writer = Writer(f)
            writer.write_tile(zxy_to_tileid(0, 0, 0), b"tile-z0")
            writer.write_tile(zxy_to_tileid(1, 0, 0), b"tile-z1")
            sizes = random.Random(0)
            for i in range(extra_tiles):  # enough uneven ones need leaf directories
                writer.write_tile(zxy_to_tileid(10, 0, 0) + 2 * i, b"x" * sizes.randrange(1, 250))
            writer.finalize(header, {"name": "orig", "vector_layers": []})
        before = archive.read_bytes()

        pyramid = {"scheme": "a5", "bands": [{"level": 5, "minzoom": 0, "maxzoom": 3}]}
        _merge_pyramid_metadata(str(archive), pyramid)

        # MemorySource (not MmapSource): an mmap would keep the file locked
        # on Windows until GC, breaking tmp_path cleanup.
        reader = Reader(MemorySource(archive.read_bytes()))
        metadata = reader.metadata()
        assert metadata["gpio:pyramid"] == pyramid
        assert metadata["name"] == "orig"  # existing metadata preserved
        assert reader.get(0, 0, 0) == b"tile-z0"
        assert reader.get(1, 0, 0) == b"tile-z1"
        old, new = Reader(MemorySource(before)).header(), reader.header()
        assert (new["leaf_directory_length"] > 0) == (extra_tiles > 0)
        moved = {"metadata_length", "leaf_directory_offset", "tile_data_offset"}
        assert {k for k in old if old[k] != new[k]} == moved
        assert dict(all_tiles(MemorySource(before))) == dict(all_tiles(reader.get_bytes))
        # No temp file strays behind.
        assert [p.name for p in tmp_path.iterdir()] == ["t.pmtiles"]

    def _write_minimal_archive(self, path):
        from pmtiles.tile import Compression, TileType, zxy_to_tileid
        from pmtiles.writer import Writer

        header = {
            "tile_type": TileType.MVT,
            "tile_compression": Compression.GZIP,
            "min_zoom": 0,
            "max_zoom": 0,
        }
        with open(path, "wb") as f:
            writer = Writer(f)
            writer.write_tile(zxy_to_tileid(0, 0, 0), b"tile-z0")
            writer.finalize(header, {"name": "orig"})

    def test_rewrite_never_memory_maps_the_archive(self, tmp_path, monkeypatch):
        """A live mmap keeps an OS handle on the file, so os.replace fails on
        Windows. Guards against MmapSource being reintroduced here."""
        import mmap

        from geoparquet_io.core.pmtiles_pyramid import _merge_pyramid_metadata

        archive = tmp_path / "t.pmtiles"
        self._write_minimal_archive(archive)

        def forbidden_mmap(*args, **kwargs):
            raise AssertionError("the metadata rewrite must not mmap the archive")

        monkeypatch.setattr(mmap, "mmap", forbidden_mmap)
        _merge_pyramid_metadata(str(archive), {"scheme": "a5", "bands": []})

        assert [p.name for p in tmp_path.iterdir()] == ["t.pmtiles"]

    def test_failed_rewrite_cleans_up_temp_file(self, tmp_path):
        from geoparquet_io.core.pmtiles_pyramid import _merge_pyramid_metadata

        archive = tmp_path / "t.pmtiles"
        self._write_minimal_archive(archive)
        # Cut in the tile data, so the rewrite has started when it fails.
        original = archive.read_bytes()[:-1]
        archive.write_bytes(original)
        with pytest.raises(EOFError, match="t.pmtiles"):
            _merge_pyramid_metadata(str(archive), {"scheme": "a5", "bands": []})

        # The original is untouched and no temp file is stranded.
        assert [p.name for p in tmp_path.iterdir()] == ["t.pmtiles"]
        assert archive.read_bytes() == original

    def test_unreadable_archive_strands_nothing(self, tmp_path):
        from geoparquet_io.core.pmtiles_pyramid import _merge_pyramid_metadata

        archive = tmp_path / "bad.pmtiles"
        archive.write_bytes(b"this is not a pmtiles archive at all")
        with pytest.raises(Exception):  # noqa: B017 - any parse failure counts
            _merge_pyramid_metadata(str(archive), {"scheme": "a5", "bands": []})
        assert [p.name for p in tmp_path.iterdir()] == ["bad.pmtiles"]
        assert archive.read_bytes() == b"this is not a pmtiles archive at all"


class TestPyramidMetadataPayload:
    def test_bands_and_features_entries(self):
        from geoparquet_io.core.pmtiles_pyramid import _pyramid_metadata
        from geoparquet_io.core.process.overview.detect import AggregateInfo

        info = AggregateInfo(
            scheme="a5",
            cell_column="a5_cell",
            base_level=10,
            rollup_columns=(),
            out_geometry="polygon",
        )
        bands = [Band(6, 0, 4), Band(10, 5, None)]
        payload = _pyramid_metadata(info, bands, 8, "per-level", "out", features_min_zoom=9)
        assert payload["scheme"] == "a5"
        assert payload["bands"] == [
            {"level": 6, "layer": "r6", "minzoom": 0, "maxzoom": 4},
            {"level": 10, "layer": "r10", "minzoom": 5, "maxzoom": 8},
            {"level": "features", "layer": "features", "minzoom": 9, "maxzoom": None},
        ]

    def test_no_features_entry_without_min_zoom(self):
        from geoparquet_io.core.pmtiles_pyramid import _pyramid_metadata
        from geoparquet_io.core.process.overview.detect import AggregateInfo

        info = AggregateInfo(
            scheme="admin",
            cell_column="admin_code",
            base_level="region",
            rollup_columns=(),
            out_geometry="polygon",
        )
        payload = _pyramid_metadata(
            info, [Band("region", 0, None)], None, "grouped", "x", features_min_zoom=None
        )
        assert [band["level"] for band in payload["bands"]] == ["region"]
        assert payload["bands"][0]["maxzoom"] is None


class TestApiAndCliWrappers:
    def test_ops_wrapper_passes_through(self, monkeypatch):
        import geoparquet_io.core.pmtiles_pyramid as pp
        from geoparquet_io.api import ops

        recorded = {}

        def fake(input_path, output_path, **kwargs):
            recorded["input"] = input_path
            recorded["output"] = output_path
            recorded.update(kwargs)

        monkeypatch.setattr(pp, "create_pmtiles_pyramid", fake)
        ops.create_pmtiles_pyramid(
            "cells.parquet", "out.pmtiles", levels=[5], layer_mode="single", max_zoom=9
        )
        assert recorded["input"] == "cells.parquet"
        assert recorded["output"] == "out.pmtiles"
        assert recorded["levels"] == [5]
        assert recorded["layer_mode"] == "single"
        assert recorded["max_zoom"] == 9

    def test_cli_success(self, monkeypatch):
        import geoparquet_io.core.pmtiles_pyramid as pp

        monkeypatch.setattr(pp, "create_pmtiles_pyramid", lambda *a, **k: None)
        runner = CliRunner()
        result = runner.invoke(cli, ["pmtiles", "pyramid", "in.parquet", "out.pmtiles"])
        assert result.exit_code == 0, result.output
        assert "Created out.pmtiles" in result.output

    def test_cli_error_becomes_click_exception(self, monkeypatch):
        import geoparquet_io.core.pmtiles_pyramid as pp

        def boom(*args, **kwargs):
            raise RuntimeError("tile-join failed with exit code 1")

        monkeypatch.setattr(pp, "create_pmtiles_pyramid", boom)
        runner = CliRunner()
        result = runner.invoke(cli, ["pmtiles", "pyramid", "in.parquet", "out.pmtiles"])
        assert result.exit_code != 0
        assert "tile-join failed" in result.output


_POINTS = [
    (2.35, 48.85, 4.0),
    (2.36, 48.86, 2.0),
    (13.40, 52.52, 1.5),
    (13.41, 52.53, 3.5),
    (-3.70, 40.42, 7.25),
    (30.0, -10.0, 5.0),
    (100.5, 13.75, 8.0),
    (-71.0, -35.0, 6.0),
]


def _write_points(path):
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial; SET geometry_always_xy = true")
    values = ", ".join(f"({lon}, {lat}, {v})" for lon, lat, v in _POINTS)
    con.execute(
        f"""
        COPY (
            SELECT ST_Point(lon, lat) AS geometry, v
            FROM (VALUES {values}) AS t(lon, lat, v)
        ) TO '{path}' (FORMAT PARQUET)
        """
    )
    con.close()


def _read_pyramid_metadata(path):
    """Read header + metadata via MemorySource: no mmap, so no lingering
    file lock on Windows (an mmap survives its file object until GC)."""
    from pmtiles.reader import MemorySource, Reader

    reader = Reader(MemorySource(_Path(path).read_bytes()))
    return reader.header(), reader.metadata()


either_backend = pytest.mark.parametrize(
    "backend",
    [
        "tylertoo",
        pytest.param(
            "tippecanoe",
            marks=[
                skip_windows,
                pytest.mark.skipif(
                    not (has_gpio() and has_tippecanoe() and has_tile_join()),
                    reason="requires gpio, tippecanoe, and tile-join on PATH",
                ),
            ],
        ),
    ],
)


@either_backend
@pytest.mark.slow
@pytest.mark.network
def test_pyramid_end_to_end_grouped(tmp_path, backend):
    """Aggregate -> pyramid: bands are pinned, joined, and recorded in metadata."""
    from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid
    from geoparquet_io.core.process.aggregate.by_a5 import aggregate_by_a5

    src = tmp_path / "points.parquet"
    cells = tmp_path / "cells.parquet"
    out = tmp_path / "cells.pmtiles"
    _write_points(src)
    aggregate_by_a5(str(src), str(cells), resolution=7, options=AggregateOptions(metric="sum:v"))

    # Absurd bytes-per-cell => nothing fits inside the probed range, so the
    # coarse level takes z0..max_zoom-1 and the base starts at max_zoom.
    create_pmtiles_pyramid(
        str(cells),
        str(out),
        backend=backend,
        levels=[5],
        bytes_per_cell=1e9,
        max_zoom=3,
    )

    assert out.exists() and out.stat().st_size > 0
    header, metadata = _read_pyramid_metadata(out)
    assert header["min_zoom"] == 0
    assert header["max_zoom"] == 3
    pyramid = metadata["gpio:pyramid"]
    assert pyramid["scheme"] == "a5"
    assert [band["level"] for band in pyramid["bands"]] == [5, 7]
    assert pyramid["bands"][0]["minzoom"] == 0
    assert pyramid["bands"][-1]["maxzoom"] == 3
    # Grouped (default) mode: all aggregate bands share one layer.
    layers = {layer["id"] for layer in metadata["vector_layers"]}
    assert layers == {"aggregate"}
    assert all(band["layer"] == "aggregate" for band in pyramid["bands"])


@either_backend
@pytest.mark.slow
@pytest.mark.network
def test_pyramid_per_level_with_features(tmp_path, backend):
    from geoparquet_io.core.pmtiles_pyramid import create_pmtiles_pyramid
    from geoparquet_io.core.process.aggregate.by_a5 import aggregate_by_a5

    src = tmp_path / "points.parquet"
    cells = tmp_path / "cells.parquet"
    out = tmp_path / "pyramid.pmtiles"
    _write_points(src)
    aggregate_by_a5(str(src), str(cells), resolution=7, options=AggregateOptions(metric="sum:v"))

    create_pmtiles_pyramid(
        str(cells),
        str(out),
        backend=backend,
        levels=[5],
        bytes_per_cell=1e9,
        max_zoom=3,
        layer_mode="per-level",
        include_features=True,
        features_source=str(src),
    )

    header, metadata = _read_pyramid_metadata(out)
    pyramid = metadata["gpio:pyramid"]
    assert [band["layer"] for band in pyramid["bands"]] == ["r5", "r7", "features"]
    # Features band starts right after the base band.
    assert pyramid["bands"][-1]["minzoom"] == 4
    layers = {layer["id"] for layer in metadata["vector_layers"]}
    assert {"r5", "r7", "features"} <= layers
    assert header["min_zoom"] == 0
    assert header["max_zoom"] >= 4


def _duckdb_spelling(limit):
    import duckdb

    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit = '{limit}'")
        return con.execute("SELECT current_setting('memory_limit')").fetchall()[0][0]
    finally:
        con.close()


@pytest.fixture
def seen_memory_limits(monkeypatch):
    """The memory_limit every planning and rollup connection actually carries."""
    from geoparquet_io.core.duckdb_utils import fetch_one
    from geoparquet_io.core.process.overview import detect, rollup

    seen = []
    for module in (detect, rollup):
        real = module.open_bounded_connection

        def spy(*args, _real=real, **kwargs):
            con = _real(*args, **kwargs)
            seen.append(fetch_one(con.execute("SELECT current_setting('memory_limit')"))[0])
            return con

        monkeypatch.setattr(module, "open_bounded_connection", spy)
    return seen


@pytest.mark.usefixtures("fake_country_cache", "fake_tools")
class TestPyramidMemoryLimit:
    def test_cli_write_memory_bounds_planning_and_rollups(self, tmp_path, seen_memory_limits):
        src = tmp_path / "by_region.parquet"
        _write_admin_region_aggregate(src)
        result = CliRunner().invoke(
            cli,
            [
                "pmtiles",
                "pyramid",
                str(src),
                str(tmp_path / "out.pmtiles"),
                "--backend",
                "tippecanoe",
                "--bytes-per-cell",
                "200000",
                "--max-zoom",
                "6",
                "--write-memory",
                "1GB",
            ],
        )
        assert result.exit_code == 0, result.output
        # Band planning plus the on-the-fly country overview rollup.
        assert len(seen_memory_limits) >= 2
        assert set(seen_memory_limits) == {_duckdb_spelling("1GB")}

    def test_api_memory_limit_bounds_planning_and_rollups(self, tmp_path, seen_memory_limits):
        from geoparquet_io.api import ops

        src = tmp_path / "by_region.parquet"
        _write_admin_region_aggregate(src)
        ops.create_pmtiles_pyramid(
            str(src), str(tmp_path / "out.pmtiles"), memory_limit="768MB", **_BAND_FORCING
        )
        assert len(seen_memory_limits) >= 2
        assert set(seen_memory_limits) == {_duckdb_spelling("768MB")}

    def test_bad_write_memory_is_a_usage_error(self, tmp_path):
        src = tmp_path / "by_region.parquet"
        _write_admin_region_aggregate(src)
        result = CliRunner().invoke(
            cli,
            ["pmtiles", "pyramid", str(src), str(tmp_path / "o.pmtiles"), "--write-memory", "lots"],
        )
        assert result.exit_code == 2
        assert "No such option" not in result.output
        assert "--write-memory" in result.output
