"""``Table.write`` with a geometry column the table does not have gives a clear error."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from geoparquet_io.api.table import Table
from geoparquet_io.core.exceptions import InvalidParameterError

STRATEGIES = ["duckdb-kv", "in-memory", "streaming", "disk-rewrite"]

#: The other formats ``write()`` dispatches to. The GDAL writers re-detect the geometry, so only
#: the guard makes them refuse a stale name as ``.parquet`` does.
OTHER_FORMATS = ["gpkg", "geojson", "fgb", "csv", "shp"]


class TestMissingGeometryColumnIsRefused:
    @pytest.mark.parametrize("strategy", STRATEGIES)
    def test_every_strategy_raises(self, strategy, buildings_test_file, tmp_path):
        table = Table(pq.read_table(buildings_test_file), geometry_column="geom")

        with pytest.raises(InvalidParameterError) as excinfo:
            table.write(tmp_path / f"{strategy}.parquet", write_strategy=strategy)

        message = str(excinfo.value)
        assert "geom" in message
        # The error names what the table does have, so the typo is fixable.
        assert "geometry" in message

    @pytest.mark.parametrize("strategy", STRATEGIES)
    def test_nothing_is_written(self, strategy, buildings_test_file, tmp_path):
        output = tmp_path / f"{strategy}.parquet"
        table = Table(pq.read_table(buildings_test_file), geometry_column="geom")

        with pytest.raises(InvalidParameterError):
            table.write(output, write_strategy=strategy)

        assert not output.exists()

    def test_case_variant_is_not_the_same_column(self, buildings_test_file, tmp_path):
        """Parquet field names are case-sensitive, so ``GEOMETRY`` is not ``geometry``."""
        table = Table(pq.read_table(buildings_test_file), geometry_column="GEOMETRY")

        with pytest.raises(InvalidParameterError):
            table.write(tmp_path / "out.parquet")

    @pytest.mark.parametrize("extension", OTHER_FORMATS)
    def test_every_other_format_raises_too(self, extension, buildings_test_file, tmp_path):
        """The guard sat below the format dispatch, so only ``.parquet`` refused."""
        output = tmp_path / f"out.{extension}"
        table = Table(pq.read_table(buildings_test_file), geometry_column="geom")

        with pytest.raises(InvalidParameterError) as excinfo:
            table.write(output)

        assert "geom" in str(excinfo.value)
        assert not output.exists()


class TestValidNamesStillWrite:
    @pytest.mark.parametrize("strategy", STRATEGIES)
    def test_a_present_column_writes(self, strategy, buildings_test_file, tmp_path):
        output = tmp_path / f"{strategy}.parquet"
        table = Table(pq.read_table(buildings_test_file), geometry_column="geometry")

        table.write(output, write_strategy=strategy)

        assert pq.read_table(str(output)).num_rows > 0

    def test_the_correct_name_still_writes_another_format(self, buildings_test_file, tmp_path):
        output = tmp_path / "out.gpkg"
        table = Table(pq.read_table(buildings_test_file), geometry_column="geometry")

        table.write(output)

        assert output.exists()

    def test_a_table_with_no_geometry_at_all_still_writes(self, tmp_path):
        """No geometry column is not a wrong geometry column: plain Parquet is fine."""
        output = tmp_path / "plain.parquet"
        table = Table(pa.table({"id": [1, 2], "name": ["a", "b"]}))
        assert table.geometry_column is None

        table.write(output)

        assert pq.read_table(str(output)).num_rows == 2
