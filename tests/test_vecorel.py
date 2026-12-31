"""Tests for Vecorel integration (admin column naming and metadata)."""

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core.admin_datasets import (
    CurrentAdminDataset,
    GAULAdminDataset,
    OvertureAdminDataset,
)
from geoparquet_io.core.constants import (
    VECOREL_ADMIN_SCHEMA,
    VECOREL_CORE_SCHEMA,
    VECOREL_METRICS_SCHEMA,
)
from geoparquet_io.core.extract import extract
from geoparquet_io.core.write_funnels import write_parquet_with_metadata
from tests._defrag_fixtures import SIDECAR_KEYS, geo_block, point_wkb, write_with_geo


class TestVecorelColumnNaming:
    """Test Vecorel-compliant column name generation."""

    def test_overture_vecorel_region(self):
        dataset = OvertureAdminDataset()
        name = dataset.get_output_column_name("region", prefix="vecorel")
        assert name == "admin:subdivision_code"

    def test_overture_vecorel_unknown_level(self):
        dataset = OvertureAdminDataset()
        name = dataset.get_output_column_name("locality", prefix="vecorel")
        assert name == "admin:locality"

    def test_gaul_vecorel_falls_back_to_base(self):
        dataset = GAULAdminDataset()
        name = dataset.get_output_column_name("country", prefix="vecorel")
        assert name == "admin:country"

    def test_current_vecorel_falls_back_to_base(self):
        dataset = CurrentAdminDataset()
        name = dataset.get_output_column_name("country", prefix="vecorel")
        assert name == "admin:country"


class TestGetOutputColumnNamePrefixes:
    """Test all prefix modes still work correctly."""

    def test_none_prefix_uses_default(self):
        dataset = OvertureAdminDataset()
        name = dataset.get_output_column_name("country", prefix=None)
        assert name == "overture_country"

    def test_admin_prefix_uses_colon(self):
        dataset = OvertureAdminDataset()
        name = dataset.get_output_column_name("country", prefix="admin")
        assert name == "admin:country"

    def test_custom_prefix_uses_underscore(self):
        dataset = OvertureAdminDataset()
        name = dataset.get_output_column_name("country", prefix="source1")
        assert name == "source1_country"

    def test_vecorel_prefix_uses_mapping(self):
        dataset = OvertureAdminDataset()
        name = dataset.get_output_column_name("country", prefix="vecorel")
        assert name == "admin:country_code"


class TestVecorelMetadataConstants:
    """Test that Vecorel constants are correct URLs."""

    def test_core_schema_url(self):
        assert "vecorel.org/specification" in VECOREL_CORE_SCHEMA
        assert VECOREL_CORE_SCHEMA.endswith(".yaml")

    def test_admin_schema_url(self):
        assert "administrative-division-extension" in VECOREL_ADMIN_SCHEMA
        assert VECOREL_ADMIN_SCHEMA.endswith(".yaml")

    def test_metrics_schema_url(self):
        assert "geometry-metrics-extension" in VECOREL_METRICS_SCHEMA
        assert VECOREL_METRICS_SCHEMA.endswith(".yaml")


class TestVecorelMetadataPreservation:
    """Test that Vecorel metadata survives gpio operations."""

    def test_bbox_add_preserves_vecorel(self, buildings_test_file, temp_output_file):
        """Adding bbox to a file with vecorel metadata should preserve it."""
        import os
        import tempfile

        import pyarrow.parquet as pq
        from click.testing import CliRunner

        from geoparquet_io.cli.main import add
        from geoparquet_io.core.add.geometry_metrics import add_geometry_metrics

        # Step 1: add geometry metrics (writes vecorel metadata)
        fd, intermediate = tempfile.mkstemp(suffix=".parquet")
        os.close(fd)
        os.unlink(intermediate)
        try:
            add_geometry_metrics(buildings_test_file, intermediate, vecorel=True)

            # Step 2: add bbox (should preserve vecorel metadata)
            runner = CliRunner()
            result = runner.invoke(add, ["bbox", intermediate, temp_output_file])
            assert result.exit_code == 0

            with pq.ParquetFile(temp_output_file) as pf:
                meta = pf.schema_arrow.metadata
                assert b"collection" in meta
                vecorel = json.loads(meta[b"collection"])
                assert VECOREL_METRICS_SCHEMA in vecorel["schemas"]["default"]
        finally:
            if os.path.exists(intermediate):
                os.unlink(intermediate)


class TestVecorelSchemaPreservedThroughOperations:
    """Test that vecorel schema compliance survives subsequent gpio operations."""

    def test_add_column_preserves_nullability(self, buildings_test_file, temp_output_file):
        """A vecorel-compliant file should stay compliant after add_computed_column."""
        import os
        import tempfile

        import pyarrow.parquet as pq

        from geoparquet_io.core.add.geometry_metrics import add_geometry_metrics
        from geoparquet_io.core.common import add_computed_column

        # Step 1: create vecorel-compliant file
        fd, intermediate = tempfile.mkstemp(suffix=".parquet")
        os.close(fd)
        os.unlink(intermediate)
        try:
            add_geometry_metrics(buildings_test_file, intermediate, vecorel=True)

            # Verify it's compliant (close the handle so Windows can unlink
            # the temp file in the finally block).
            with pq.ParquetFile(intermediate) as pf:
                assert pf.schema_arrow.field("id").nullable is False
                assert pf.schema_arrow.field("geometry").nullable is False

            # Step 2: add another column (simulating a non-vecorel operation)
            add_computed_column(
                intermediate,
                temp_output_file,
                column_name="test_col",
                sql_expression="'hello'",
            )

            # Step 3: verify compliance is preserved
            with pq.ParquetFile(temp_output_file) as pf2:
                assert pf2.schema_arrow.field("id").nullable is False
                assert pf2.schema_arrow.field("geometry").nullable is False
                assert b"collection" in pf2.schema_arrow.metadata
        finally:
            if os.path.exists(intermediate):
                os.unlink(intermediate)


class TestVecorelAdminNullHandling:
    """Test that vecorel admin columns use 'ZZ' instead of NULL."""

    def test_vecorel_admin_select_coalesces_nulls(self):
        """The admin select clause should wrap values with COALESCE for vecorel."""
        from geoparquet_io.core.add.admin_divisions import _build_admin_select_clause
        from geoparquet_io.core.admin_datasets import OvertureAdminDataset

        dataset = OvertureAdminDataset()
        levels = ["country", "region"]
        partition_columns = dataset.get_partition_columns(levels)

        clause = _build_admin_select_clause(dataset, levels, partition_columns, prefix="vecorel")
        assert "COALESCE" in clause
        assert "'ZZ'" in clause

    def test_vecorel_admin_select_no_coalesce_without_vecorel(self):
        """Non-vecorel mode should NOT coalesce nulls."""
        from geoparquet_io.core.add.admin_divisions import _build_admin_select_clause
        from geoparquet_io.core.admin_datasets import OvertureAdminDataset

        dataset = OvertureAdminDataset()
        levels = ["country", "region"]
        partition_columns = dataset.get_partition_columns(levels)

        clause = _build_admin_select_clause(dataset, levels, partition_columns, prefix=None)
        assert "COALESCE" not in clause


class TestReprojectPreservesVecorel:
    """Test that reproject preserves Vecorel metadata."""

    def test_reproject_preserves_collection_metadata(self, buildings_test_file, temp_output_file):
        """Reprojecting a vecorel file should preserve collection KV metadata."""
        import os
        import tempfile

        import pyarrow.parquet as pq

        from geoparquet_io.core.add.geometry_metrics import add_geometry_metrics
        from geoparquet_io.core.reproject import reproject_impl

        fd, intermediate = tempfile.mkstemp(suffix=".parquet")
        os.close(fd)
        os.unlink(intermediate)
        try:
            add_geometry_metrics(buildings_test_file, intermediate, vecorel=True)

            # Close the handle so Windows can unlink the temp file in finally.
            with pq.ParquetFile(intermediate) as pf:
                assert b"collection" in pf.schema_arrow.metadata

            reproject_impl(intermediate, temp_output_file, target_crs="EPSG:4326")

            with pq.ParquetFile(temp_output_file) as pf2:
                meta = pf2.schema_arrow.metadata
                assert b"collection" in meta
                vecorel = json.loads(meta[b"collection"])
                assert VECOREL_METRICS_SCHEMA in vecorel["schemas"]["default"]
        finally:
            if os.path.exists(intermediate):
                os.unlink(intermediate)


class TestExtraKvMetadata:
    """Test extra_kv_metadata plumbing through write pipeline."""

    def test_build_copy_options_with_extra_kv(self):
        from geoparquet_io.core.compression import resolve_codec
        from geoparquet_io.core.write_strategies.duckdb_kv import _build_copy_options

        options = _build_copy_options(
            geoparquet_version="1.1",
            codec=resolve_codec("ZSTD", None, context="write"),
            row_group_rows=None,
            geo_meta_json='{"version": "1.1"}',
            extra_kv_metadata={"vecorel": '{"schemas": {}}'},
        )
        kv_option = [o for o in options if "KV_METADATA" in o]
        assert len(kv_option) == 1
        assert "'geo':" in kv_option[0]
        assert "'vecorel':" in kv_option[0]
        assert kv_option[0].index("'vecorel':") < kv_option[0].index("'geo':")

    def test_build_copy_options_only_extra_kv(self):
        from geoparquet_io.core.compression import resolve_codec
        from geoparquet_io.core.write_strategies.duckdb_kv import _build_copy_options

        options = _build_copy_options(
            geoparquet_version="1.1",
            codec=resolve_codec("ZSTD", None, context="write"),
            row_group_rows=None,
            geo_meta_json=None,
            extra_kv_metadata={"vecorel": '{"schemas": {}}', "geo": '{"explicit": true}'},
        )
        kv_option = [o for o in options if "KV_METADATA" in o]
        assert len(kv_option) == 1
        assert "'vecorel':" in kv_option[0]
        assert "'geo':" in kv_option[0]

    def test_build_copy_options_no_kv(self):
        from geoparquet_io.core.compression import resolve_codec
        from geoparquet_io.core.write_strategies.duckdb_kv import _build_copy_options

        options = _build_copy_options(
            geoparquet_version="1.1",
            codec=resolve_codec("ZSTD", None, context="write"),
            row_group_rows=None,
        )
        kv_option = [o for o in options if "KV_METADATA" in o]
        assert len(kv_option) == 0


def _nullable_id_after_a_struct(path):
    """A Vecorel file whose ``id`` and ``geometry`` each hold a NULL and follow a struct."""
    corners = {"xmin": 1.0, "ymin": 2.0, "xmax": 1.0, "ymax": 2.0}
    table = pa.table(
        {"bbox": [corners] * 2, "id": [None, "a"], "geometry": [point_wkb(1, 2), None]},
    )
    return str(write_with_geo(path, table, geo_block(), extra_kv=SIDECAR_KEYS))


class TestVecorelSchemaFix:
    """The nullability pass that follows every write of a Vecorel file."""

    def test_an_output_with_no_rows_is_written(self, tmp_path):
        """No row group holds a codec to keep, and the columns are still marked."""
        source = _nullable_id_after_a_struct(tmp_path / "in.parquet")
        none, metrics = str(tmp_path / "none.parquet"), str(tmp_path / "metrics.parquet")
        # SNAPPY takes no level, so 23 must not reach the codec used when none is recorded.
        extract(source, none, where="id = 'absent'", compression="SNAPPY", compression_level=23)
        result = CliRunner().invoke(cli, ["add", "geometry-metrics", none, metrics])
        assert result.exit_code == 0, (result.output, result.exception)
        for output in (none, metrics):
            assert pq.read_metadata(output).num_rows == 0
            assert not pq.read_schema(output).field("id").nullable

    def test_nulls_are_counted_in_the_column_itself(self, tmp_path):
        """A struct column before ``id`` shifts the footer's leaf columns past the schema's."""
        source = _nullable_id_after_a_struct(tmp_path / "in.parquet")
        # A native geometry is a struct too, so its own column has no leaf to ask.
        for version in ("1.1", "1.1-geoarrow"):
            output = str(tmp_path / f"{version}.parquet")
            args = ["extract", source, output, "--geoparquet-version", version]
            result = CliRunner().invoke(cli, args)
            assert result.exit_code == 0, (result.output, result.exception)
            written = pq.read_table(output)
            assert written["id"].to_pylist() == [None, "a"]
            assert written["geometry"].null_count == 1

    @pytest.mark.parametrize("command", ["add-metrics", "add-admin", "partition-admin"])
    def test_an_added_id_keeps_the_callers_write_settings(self, tmp_path, monkeypatch, command):
        """The id column is a second write of the file, so it takes the first one's options."""
        from geoparquet_io.core.add.admin_divisions import add_admin_divisions_multi
        from geoparquet_io.core.add.geometry_metrics import add_geometry_metrics
        from geoparquet_io.core.admin_datasets import AdminDatasetFactory, OvertureAdminDataset
        from geoparquet_io.core.duckdb_utils import get_duckdb_connection
        from geoparquet_io.core.partition.admin_hierarchical import partition_by_admin_hierarchical

        source, admin, out = (str(tmp_path / name) for name in ("in.parquet", "a.parquet", "out"))
        square = "ST_GeomFromText('POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))')"
        with get_duckdb_connection() as con:
            write_parquet_with_metadata(
                con, f"SELECT i, {square} AS geometry FROM range(5000) t(i)", source
            )
            box = "{'xmin': 0.0, 'xmax': 10.0, 'ymin': 0.0, 'ymax': 10.0}"
            write_parquet_with_metadata(
                con,
                f"SELECT s AS subtype, 'US' AS country, 'US-CA' AS region, {square} AS geometry, "
                f"{box} AS bbox FROM (VALUES ('country'), ('region')) t(s)",
                admin,
            )
        dataset = OvertureAdminDataset(source_path=admin)
        monkeypatch.setattr(AdminDatasetFactory, "create", staticmethod(lambda *a, **k: dataset))
        options = {"compression": "GZIP", "row_group_rows": 2048, "vecorel": True}
        if command == "add-metrics":
            add_geometry_metrics(source, out := f"{out}.parquet", **options)
        elif command == "add-admin":
            out = f"{out}.parquet"
            add_admin_divisions_multi(source, out, "overture", ["country", "region"], **options)
        else:
            partition_by_admin_hierarchical(
                source, out, "overture", ["country", "region"], **options
            )
            (out,) = Path(out).rglob("*.parquet")

        footer = pq.read_metadata(out)
        assert "id" in footer.schema.names
        groups = [footer.row_group(i) for i in range(footer.num_row_groups)]
        assert [group.num_rows for group in groups] == [2048, 2048, 904]
        assert {group.column(0).compression for group in groups} == {"GZIP"}
