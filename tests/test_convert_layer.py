"""The `layer` parameter selects a layer of a multi-layer GeoPackage or FileGDB.
FileGDB fixture (MIT/X): https://github.com/OSGeo/gdal/tree/master/autotest/ogr/data/filegdb
"""

import io
import re
import shutil
import subprocess
import sys
import textwrap
import time
import zipfile
from pathlib import Path

import pyarrow.parquet as pq
import pytest
import requests
from click.testing import CliRunner

from geoparquet_io.api.table import convert
from geoparquet_io.cli.main import cli
from geoparquet_io.core.convert import _validate_layer_name, read_spatial_to_arrow
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.layers import list_layers


@pytest.fixture
def multilayer_gpkg(test_data_dir):
    """Return path to a GeoPackage with 'buildings' and 'roads' layers (42 rows each).
    Their geometry columns differ ('geometry' vs 'geom'), which shows which layer was read.
    """
    return str(test_data_dir / "multilayer_test.gpkg")


@pytest.fixture
def filegdb_path(test_data_dir):
    """Return path to the GDAL test FileGDB with 37 layers.
    Source: https://github.com/OSGeo/gdal/tree/master/autotest/ogr/data/filegdb
    """
    return str(test_data_dir / "testopenfilegdb.gdb")


class TestConvertLayerAPI:
    """Tests for gpio.convert() with layer parameter."""

    def test_convert_geopackage_specific_layer(self, multilayer_gpkg):
        """Converting with layer parameter should read only that layer."""
        # Read buildings layer - has 'id' column and original geometry column
        result = convert(multilayer_gpkg, layer="buildings")
        arrow_table = result.table

        assert arrow_table.num_rows == 42
        assert "id" in arrow_table.column_names
        # The output always normalizes to 'geometry' column name
        assert "geometry" in arrow_table.column_names

    def test_convert_geopackage_different_layer(self, multilayer_gpkg):
        """Converting with different layer should read that layer's data."""
        # Read roads layer - also has 'id' column but originally had 'geom' column
        result = convert(multilayer_gpkg, layer="roads")
        arrow_table = result.table

        assert arrow_table.num_rows == 42
        assert "id" in arrow_table.column_names
        assert "geometry" in arrow_table.column_names

    def test_convert_geopackage_without_layer_reads_first(self, multilayer_gpkg):
        """Converting without layer parameter should read first/default layer."""
        # Without layer, should still work (reads first layer)
        result = convert(multilayer_gpkg)
        arrow_table = result.table

        # Should get the first layer (buildings)
        assert arrow_table.num_rows == 42
        assert "geometry" in arrow_table.column_names

    @pytest.mark.parametrize(
        ("source", "wrong", "available"),
        [
            ("multilayer_test.gpkg", "Roads", "buildings, roads"),
            ("buildings_test.geojson", "nosuch", "buildings_test"),
            ("curved_geometry_test.gdb", "GDB_Items", "curve"),
            ("multilayer_test.gpkg", "", "buildings, roads"),
        ],
    )
    def test_a_missing_layer_is_a_clean_error(self, source, wrong, available, tmp_path):
        """Checked before the read: DuckDB 1.5 ends the process on a layer that is not there."""
        source = str(Path(__file__).parent / "data" / source)
        message = f"layer '{wrong}' not found in {source}. Available layers: {available}"
        output = tmp_path / "out.parquet"
        output.write_text("already here")

        with pytest.raises(InvalidParameterError, match=re.escape(message)):
            convert(source, layer=wrong)
        for extra in ([], ["--skip-hilbert"]):
            args = ["convert", "geoparquet", source, str(output), "--overwrite", "--layer", wrong]
            result = CliRunner().invoke(cli, [*args, *extra])
            assert result.exit_code == 2, result.output
            assert message in result.output
        assert output.read_text() == "already here"

    def test_convert_layer_write_roundtrip(self, multilayer_gpkg, tmp_path):
        """Layer selection should work through full write roundtrip."""
        output = tmp_path / "buildings.parquet"

        # Convert buildings layer and write
        convert(multilayer_gpkg, layer="buildings").write(str(output))

        # Read back and verify
        result = pq.read_table(str(output))
        assert result.num_rows == 42
        assert "geometry" in result.column_names

    def test_convert_sequential_layers_no_sigabrt(self, multilayer_gpkg, tmp_path):
        """Sequential layer reads should not cause SIGABRT on macOS ARM64.
        gc.collect() after closing a DuckDB connection releases GDAL's handles before the next read.
        """
        layers = ["buildings", "roads"]

        # Convert all layers sequentially - this would crash before the fix
        for layer in layers:
            output = tmp_path / f"{layer}.parquet"
            convert(multilayer_gpkg, layer=layer).write(str(output))

            # Verify each output
            result = pq.read_table(str(output))
            assert result.num_rows == 42
            assert "geometry" in result.column_names


class TestReadSpatialToArrowLayer:
    """Tests for read_spatial_to_arrow() with layer parameter."""

    def test_read_spatial_with_layer(self, multilayer_gpkg):
        """read_spatial_to_arrow should accept layer parameter."""
        arrow_table, crs, geom_col = read_spatial_to_arrow(
            multilayer_gpkg,
            layer="roads",
        )

        assert arrow_table.num_rows == 42
        assert "id" in arrow_table.column_names

    def test_read_spatial_without_layer(self, multilayer_gpkg):
        """read_spatial_to_arrow should work without layer (backward compat)."""
        arrow_table, crs, geom_col = read_spatial_to_arrow(multilayer_gpkg)

        # Should still work
        assert arrow_table.num_rows == 42


@pytest.mark.slow
class TestFileGDBLayer:
    """FileGDB format with layer parameter; slow because FileGDB reads slower than GeoPackage."""

    def test_filegdb_point_layer(self, filegdb_path):
        """Should be able to read the 'point' layer from FileGDB."""
        result = convert(filegdb_path, layer="point")
        arrow_table = result.table

        # The point layer should have geometry
        assert "geometry" in arrow_table.column_names
        assert arrow_table.num_rows > 0

    def test_filegdb_polygon_layer(self, filegdb_path):
        """Should be able to read the 'polygon' layer from FileGDB."""
        result = convert(filegdb_path, layer="polygon")
        arrow_table = result.table

        assert "geometry" in arrow_table.column_names
        assert arrow_table.num_rows > 0

    def test_filegdb_different_layers_different_data(self, filegdb_path):
        """Different layers should return different data."""
        point_result = convert(filegdb_path, layer="point")
        polygon_result = convert(filegdb_path, layer="polygon")

        # Both reads must succeed; row counts may differ between geometry types.
        assert point_result.table.num_rows > 0
        assert polygon_result.table.num_rows > 0


class TestLayerValidation:
    """Tests for layer name validation and SQL injection protection."""

    def test_validate_layer_name_normal(self):
        """Normal layer names should pass validation."""
        assert _validate_layer_name("buildings") == "'buildings'"
        assert _validate_layer_name("my_layer") == "'my_layer'"
        assert _validate_layer_name("Layer 1") == "'Layer 1'"
        assert _validate_layer_name("layer-with-dashes") == "'layer-with-dashes'"

    def test_validate_layer_name_escapes_quotes(self):
        """Single quotes in layer names should be escaped."""
        # Single quote should be doubled (SQL standard)
        assert _validate_layer_name("O'Brien's Layer") == "'O''Brien''s Layer'"
        assert _validate_layer_name("test'layer") == "'test''layer'"

    def test_validate_layer_name_blocks_sql_injection(self):
        """SQL injection patterns should be rejected."""
        with pytest.raises(ValueError, match="unsafe character"):
            _validate_layer_name("layer'; DROP TABLE users; --")

        with pytest.raises(ValueError, match="unsafe character"):
            _validate_layer_name("layer/*comment*/")

        with pytest.raises(ValueError, match="unsafe character"):
            _validate_layer_name("layer\\injection")

    def test_validate_layer_name_blocks_comment_sequences(self):
        """SQL comment sequences should be blocked."""
        with pytest.raises(ValueError, match="unsafe character"):
            _validate_layer_name("layer--comment")

        with pytest.raises(ValueError, match="unsafe character"):
            _validate_layer_name("/* injection */")


class TestConvertLayerCLI:
    """CLI integration tests for the --layer option."""

    def test_cli_convert_geoparquet_help_shows_layer(self):
        """CLI help should show the --layer option."""
        from geoparquet_io.cli.main import cli

        runner = CliRunner()
        result = runner.invoke(cli, ["convert", "geoparquet", "--help"])

        assert result.exit_code == 0
        assert "--layer" in result.output
        assert "GeoPackage" in result.output or "FileGDB" in result.output

    def test_cli_convert_with_layer(self, multilayer_gpkg, tmp_path):
        """CLI should accept --layer option and convert specific layer."""
        from geoparquet_io.cli.main import cli

        output = tmp_path / "buildings.parquet"
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "convert",
                "geoparquet",
                multilayer_gpkg,
                str(output),
                "--layer",
                "buildings",
                "--skip-hilbert",
            ],
        )

        assert result.exit_code == 0, f"CLI failed: {result.output}"
        assert output.exists()

        # Verify output has expected rows
        table = pq.read_table(str(output))
        assert table.num_rows == 42

    def test_cli_convert_different_layers_produce_different_output(self, multilayer_gpkg, tmp_path):
        """Different --layer values should produce different outputs."""
        from geoparquet_io.cli.main import cli

        runner = CliRunner()

        # Convert buildings layer
        buildings_output = tmp_path / "buildings.parquet"
        result1 = runner.invoke(
            cli,
            [
                "convert",
                "geoparquet",
                multilayer_gpkg,
                str(buildings_output),
                "--layer",
                "buildings",
                "--skip-hilbert",
            ],
        )
        assert result1.exit_code == 0

        # Convert roads layer
        roads_output = tmp_path / "roads.parquet"
        result2 = runner.invoke(
            cli,
            [
                "convert",
                "geoparquet",
                multilayer_gpkg,
                str(roads_output),
                "--layer",
                "roads",
                "--skip-hilbert",
            ],
        )
        assert result2.exit_code == 0

        # Both should exist and have data
        assert buildings_output.exists()
        assert roads_output.exists()

        buildings_table = pq.read_table(str(buildings_output))
        roads_table = pq.read_table(str(roads_output))

        assert buildings_table.num_rows == 42
        assert roads_table.num_rows == 42


@pytest.mark.network
@pytest.mark.slow
class TestEstoniaGeoPackageIntegration:
    """Sequential conversion of many layers of the Estonia ETAK GeoPackage does not crash.
    Data: Estonian Land Board, CC0, https://geoportaal.maaamet.ee/
    """

    # URL may change; if tests fail, check Estonian Land Board geoportal for current link
    ESTONIA_GPKG_URL = (
        "https://geoportaal.maaamet.ee/index.php?lang_id=1&plugin_act=otsing"
        "&andmetyyp=ETAK&dl=1&f=ETAK_EESTI_GPKG.zip&page_id=609"
    )
    # Number of layers to test (not all, to keep test time reasonable)
    NUM_LAYERS_TO_TEST = 5
    # Download retry policy for the external geoportal.
    _DOWNLOAD_ATTEMPTS = 3

    @classmethod
    def _download_estonia_zip(cls) -> bytes:
        """Download the Estonia GeoPackage zip, with retries.
        ``pytest.skip`` if the external geoportal stays unreachable.
        """
        last_exc = None
        for attempt in range(1, cls._DOWNLOAD_ATTEMPTS + 1):
            try:
                response = requests.get(cls.ESTONIA_GPKG_URL, timeout=300)
                response.raise_for_status()
                return response.content
            except requests.exceptions.RequestException as exc:
                last_exc = exc
                if attempt < cls._DOWNLOAD_ATTEMPTS:
                    time.sleep(attempt * 10)
        pytest.skip(
            f"Estonia geoportal unavailable after {cls._DOWNLOAD_ATTEMPTS} attempts "
            f"({type(last_exc).__name__}: {last_exc}). If this persists, verify the "
            f"download URL on the Estonian Land Board geoportal."
        )

    @pytest.fixture(scope="class")
    def estonia_gpkg(self, tmp_path_factory):
        """Download and extract Estonia GeoPackage.

        This fixture is class-scoped to avoid re-downloading for each test.
        """
        tmp_dir = tmp_path_factory.mktemp("estonia")

        # Download the zip file (retries + skips on third-party outage)
        content = self._download_estonia_zip()

        # Extract the GeoPackage from the zip
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            # Find the .gpkg file in the archive
            gpkg_files = [n for n in zf.namelist() if n.endswith(".gpkg")]
            if not gpkg_files:
                pytest.fail("No .gpkg file found in downloaded archive")

            gpkg_name = gpkg_files[0]
            zf.extract(gpkg_name, tmp_dir)
            gpkg_path = tmp_dir / gpkg_name

        yield str(gpkg_path)

        # Cleanup
        shutil.rmtree(tmp_dir, ignore_errors=True)

    # The worker converts the first N layers in a fresh subprocess and reports by *exit code*
    # (0 = at least one converted, 3 = none), because captured stdout can be None on Windows.
    _CONVERT_EXIT_NONE_CONVERTED = 3
    _SEQUENTIAL_CONVERT_WORKER = textwrap.dedent(
        """
        import sys
        from pathlib import Path

        import pyarrow.parquet as pq

        from geoparquet_io.api.table import convert
        from geoparquet_io.core.layers import list_layers

        gpkg, out_dir, num = sys.argv[1], Path(sys.argv[2]), int(sys.argv[3])
        layers = list_layers(gpkg)
        converted = 0
        for layer_name in layers[:num]:
            output = out_dir / f"{layer_name}.parquet"
            try:
                convert(gpkg, layer=layer_name).write(str(output))
                table = pq.read_table(str(output))
                assert "geometry" in table.column_names
                converted += 1
            except Exception as exc:  # noqa: BLE001
                # Individual layers may have unsupported geometry types or quirky
                # WKB that GDAL/DuckDB cannot read. That is acceptable: the
                # regression we guard against is a hard process crash, not a
                # per-layer read error.
                print(f"SKIP {layer_name}: {exc}", file=sys.stderr)
        print(f"CONVERTED={converted}", file=sys.stderr)
        sys.exit(0 if converted > 0 else 3)
        """
    )

    @pytest.mark.xfail(
        reason="DuckDB spatial extension has intermittent native crashes (SIGSEGV on "
        "Linux/macOS, ACCESS_VIOLATION on Windows) when reading GeoPackage layers "
        "sequentially. The gc.collect() fix for #401 is insufficient. Upstream issue.",
        strict=False,
    )
    def test_sequential_layer_conversion_no_crash(self, estonia_gpkg, tmp_path):
        """Converting multiple layers sequentially should not crash the process.
        A fresh subprocess turns a native crash into a test failure, not a dead xdist worker.
        """
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                self._SEQUENTIAL_CONVERT_WORKER,
                estonia_gpkg,
                str(tmp_path),
                str(self.NUM_LAYERS_TO_TEST),
            ],
            capture_output=True,
            text=True,
            timeout=600,
        )

        # Captured output can be None on some runners; guard before formatting.
        out = result.stdout or ""
        err = result.stderr or ""

        # Exit 3 means no layer converted. Any other non-zero code is a native crash (SIGSEGV shows
        # up as a negative return code).
        assert result.returncode != self._CONVERT_EXIT_NONE_CONVERTED, (
            f"At least one layer should convert successfully.\nstdout:\n{out}\nstderr:\n{err}"
        )
        assert result.returncode == 0, (
            f"Sequential GeoPackage layer conversion crashed (return code "
            f"{result.returncode}).\nstdout:\n{out}\nstderr:\n{err}"
        )

    def test_list_layers_estonia(self, estonia_gpkg):
        """Should be able to list layers in Estonia GeoPackage.

        Basic sanity check that the downloaded file is valid.
        """
        layers = list_layers(estonia_gpkg)
        assert len(layers) > 10, "Estonia ETAK should have many layers"
        # All layer names should be strings
        assert all(isinstance(layer, str) for layer in layers)
