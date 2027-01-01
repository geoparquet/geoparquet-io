"""Tests for Carto SQL API extractor."""

import http.server
import json
import tempfile
import threading
import time
from datetime import UTC, datetime
from datetime import time as clock
from pathlib import Path
from unittest import mock
from urllib.parse import quote

import pyarrow as pa
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core import carto as carto_module
from geoparquet_io.core.carto import (
    CartoError,
    _build_carto_count_query,
    _build_carto_query,
    _create_empty_geoparquet_table,
    _detect_table_shape,
    _fatal_status_error,
    _fetch_with_retry,
    _geometry_column_from_fields,
    _probe_table_schema,
    _validate_carto_url,
    _validate_table_name,
    carto_to_table,
)
from geoparquet_io.core.duckdb_utils import fetch_one
from geoparquet_io.core.exceptions import GeoParquetError, InvalidParameterError
from tests.http_transport import FakeTransport, json_reply


class TestValidateCartoUrl:
    """Tests for URL validation."""

    def test_valid_full_url(self):
        """Full SQL API URL passes validation."""
        url = _validate_carto_url("https://phl.carto.com/api/v2/sql")
        assert url == "https://phl.carto.com/api/v2/sql"

    def test_valid_v1_url(self):
        """V1 API URL is also valid."""
        url = _validate_carto_url("https://example.carto.com/api/v1/sql")
        assert url == "https://example.carto.com/api/v1/sql"

    def test_base_domain_gets_api_path(self):
        """Base domain gets /api/v2/sql appended."""
        url = _validate_carto_url("https://phl.carto.com")
        assert url == "https://phl.carto.com/api/v2/sql"

    def test_trailing_slash_removed(self):
        """Trailing slashes are stripped."""
        url = _validate_carto_url("https://phl.carto.com/api/v2/sql/")
        assert url == "https://phl.carto.com/api/v2/sql"

    def test_missing_scheme_raises(self):
        """URL without scheme raises error."""
        with pytest.raises(InvalidParameterError, match="http://"):
            _validate_carto_url("phl.carto.com/api/v2/sql")

    def test_non_http_scheme_raises(self):
        """Non-http(s) schemes (e.g. file://) are rejected."""
        with pytest.raises(InvalidParameterError, match="http://"):
            _validate_carto_url("file:///etc/passwd/api/v2/sql")

    def test_invalid_path_raises(self):
        """Invalid path raises error."""
        with pytest.raises(InvalidParameterError, match="Invalid Carto SQL API URL"):
            _validate_carto_url("https://phl.carto.com/some/other/path")


class TestValidateTableName:
    """Tests for table name validation (SQL injection protection)."""

    def test_valid_simple_name(self):
        """Simple table name passes validation."""
        assert _validate_table_name("my_table") == "my_table"

    def test_valid_schema_qualified(self):
        """Schema-qualified name passes validation."""
        assert _validate_table_name("public.my_table") == "public.my_table"

    def test_valid_with_numbers(self):
        """Table name with numbers passes."""
        assert _validate_table_name("table_123") == "table_123"

    def test_invalid_sql_injection_semicolon(self):
        """Table name with semicolon is rejected."""
        with pytest.raises(InvalidParameterError, match="Invalid table name"):
            _validate_table_name("users; DROP TABLE users--")

    def test_invalid_sql_injection_quotes(self):
        """Table name with quotes is rejected."""
        with pytest.raises(InvalidParameterError, match="Invalid table name"):
            _validate_table_name("users' OR '1'='1")

    def test_invalid_spaces(self):
        """Table name with spaces is rejected."""
        with pytest.raises(InvalidParameterError, match="Invalid table name"):
            _validate_table_name("my table")

    def test_invalid_special_chars(self):
        """Table name with special characters is rejected."""
        with pytest.raises(InvalidParameterError, match="Invalid table name"):
            _validate_table_name("my-table")

    def test_invalid_starts_with_number(self):
        """Table name starting with number is rejected."""
        with pytest.raises(InvalidParameterError, match="Invalid table name"):
            _validate_table_name("123_table")


@pytest.mark.fresh_duckdb
class TestDuckDBRequestSettings:
    """Check actual DuckDB settings while replacing only the remote read."""

    @pytest.mark.parametrize("request_kind", ["count", "fetch"])
    def test_timeout_seconds_and_retry_owner(self, monkeypatch, request_kind):
        import duckdb

        with duckdb.connect() as connection:
            default_retries = connection.sql("SELECT current_setting('http_retries')").fetchall()[
                0
            ][0]

            class LocalReadConnection:
                def execute(self, statement):
                    if statement.startswith("SET "):
                        return connection.execute(statement)
                    assert "read_json_auto(" in statement
                    return connection.execute("SELECT 7")

                def sql(self, statement):
                    assert "ST_Read(" in statement
                    return connection.sql("SELECT 1 AS id")

            monkeypatch.setattr(
                carto_module, "get_duckdb_connection", lambda: LocalReadConnection()
            )
            # DuckDB's timeout is whole seconds. Round up fractional requests,
            # including sub-second values, instead of truncating to zero.
            for timeout, seconds in [(0.01, 1), (2.5, 3), (30, 30)]:
                if request_kind == "count":
                    assert (
                        carto_module._get_row_count(
                            "http://gpio.invalid/api/v2/sql", "t", timeout=timeout
                        )
                        == 7
                    )
                else:
                    result = _fetch_with_retry(
                        "http://gpio.invalid/api/v2/sql", "t", "SELECT * FROM t", timeout=timeout
                    )
                    assert result.column("id").to_pylist() == [1]
                settings = dict(
                    connection.sql(
                        "SELECT name, value FROM duckdb_settings() "
                        "WHERE name IN ('http_timeout', 'http_retries')"
                    ).fetchall()
                )
                assert settings["http_timeout"] == str(seconds), timeout
                # Only fetch has an application retry loop. Counting rows keeps
                # DuckDB's default retries; fetching must not multiply its budget.
                assert settings["http_retries"] == (
                    "0" if request_kind == "fetch" else str(default_retries)
                )


class TestBuildCartoQuery:
    """Tests for SQL query building."""

    def test_simple_query(self):
        """Basic query with just table name."""
        sql = _build_carto_query("my_table")
        # Table name should be quoted
        assert 'FROM "my_table"' in sql
        assert "SELECT *" in sql

    def test_with_columns(self):
        """Query with column selection."""
        sql = _build_carto_query("my_table", columns=["id", "name"])
        # Column names should be quoted
        assert '"id"' in sql
        assert '"name"' in sql
        assert '"the_geom"' in sql
        assert 'FROM "my_table"' in sql

    def test_columns_include_geom(self):
        """the_geom is not duplicated if already in columns."""
        sql = _build_carto_query("my_table", columns=["id", "the_geom"])
        # Should only have one the_geom
        assert sql.count('"the_geom"') == 1

    def test_with_where(self):
        """Query with WHERE clause."""
        sql = _build_carto_query("my_table", where="status = 'active'")
        # The closing paren sits on its own line so a trailing '--' cannot eat it.
        assert "WHERE (status = 'active'\n)" in sql

    def test_with_bbox(self):
        """Query with bounding box filter."""
        sql = _build_carto_query("my_table", bbox=(-75.2, 39.9, -75.1, 40.0))
        assert "ST_Intersects" in sql
        assert '"the_geom"' in sql
        assert "ST_MakeEnvelope(-75.2, 39.9, -75.1, 40.0, 4326)" in sql

    def test_with_limit(self):
        """Query with LIMIT clause."""
        sql = _build_carto_query("my_table", limit=100)
        assert "LIMIT 100" in sql

    def test_with_limit_zero(self):
        """Query with LIMIT 0 (edge case - should not be falsy)."""
        sql = _build_carto_query("my_table", limit=0)
        assert "LIMIT 0" in sql

    def test_combined_filters(self):
        """Query with WHERE, bbox, and limit."""
        sql = _build_carto_query(
            "my_table",
            where="status = 'active'",
            bbox=(-75.2, 39.9, -75.1, 40.0),
            limit=100,
        )
        assert "WHERE (status = 'active'\n) AND ST_Intersects" in sql
        assert "LIMIT 100" in sql

    def test_no_geom_does_not_force_the_geom(self):
        """Tabular query (include_geom=False) does not append the_geom."""
        sql = _build_carto_query("my_table", columns=["id", "name"], include_geom=False)
        assert '"id"' in sql
        assert '"name"' in sql
        assert '"the_geom"' not in sql

    def test_no_geom_ignores_bbox(self):
        """Tabular query (include_geom=False) ignores the bbox spatial filter."""
        sql = _build_carto_query(
            "my_table",
            bbox=(-75.2, 39.9, -75.1, 40.0),
            include_geom=False,
        )
        assert "ST_Intersects" not in sql
        assert "ST_MakeEnvelope" not in sql

    def test_no_geom_honors_where_and_limit(self):
        """Tabular query still applies where/limit filters."""
        sql = _build_carto_query(
            "my_table",
            where="pop > 1000",
            limit=50,
            include_geom=False,
        )
        assert "WHERE (pop > 1000\n)" in sql
        assert "LIMIT 50" in sql


class TestGeometryColumnFromFields:
    """Tests for the pure Carto fields-schema geometry parser."""

    def test_detects_the_geom(self):
        """A field with type 'geometry' is detected."""
        fields = {
            "cartodb_id": {"type": "number"},
            "the_geom": {"type": "geometry"},
            "name": {"type": "string"},
        }
        assert _geometry_column_from_fields(fields) == "the_geom"

    def test_no_geometry_returns_none(self):
        """Schema with only scalar columns returns None."""
        fields = {
            "id": {"type": "number"},
            "name": {"type": "string"},
            "value": {"type": "number"},
        }
        assert _geometry_column_from_fields(fields) is None

    def test_webmercator_geometry_detected(self):
        """A webmercator geometry column still counts as geometry."""
        fields = {"the_geom_webmercator": {"type": "geometry"}}
        assert _geometry_column_from_fields(fields) == "the_geom_webmercator"

    def test_empty_returns_none(self):
        """Empty fields dict returns None."""
        assert _geometry_column_from_fields({}) is None

    def test_malformed_returns_none(self):
        """Non-dict input returns None instead of raising."""
        assert _geometry_column_from_fields(None) is None
        assert _geometry_column_from_fields({"x": "not a dict"}) is None


class TestDetectTableShape:
    """The probe, with the network mocked: both answers, one request each step."""

    @staticmethod
    def _payloads(schema_response, has_values=True):
        def _respond(url, sql, *args, **kwargs):
            if "IS NOT NULL" in sql:
                return {"rows": [{"has_geom": 1}] if has_values else []}
            if isinstance(schema_response, Exception):
                raise schema_response
            return schema_response

        return _respond

    def _patch(self, responder):
        return mock.patch.object(carto_module, "_carto_sql_json", side_effect=responder)

    def test_populated_geometry_column(self):
        fields = {"cartodb_id": {"type": "number"}, "the_geom": {"type": "geometry"}}
        with self._patch(self._payloads({"fields": fields, "rows": []})):
            assert _detect_table_shape("https://x.carto.com/api/v2/sql", "tbl") == (
                True,
                fields,
            )

    def test_no_geometry_column_is_tabular_and_still_yields_the_schema(self):
        fields = {"id": {"type": "number"}, "name": {"type": "string"}}
        with self._patch(self._payloads({"fields": fields, "rows": []})):
            assert _detect_table_shape("https://x.carto.com/api/v2/sql", "tbl") == (
                False,
                fields,
            )

    def test_all_null_geometry_is_tabular_and_still_yields_the_schema(self):
        fields = {"id": {"type": "number"}, "the_geom": {"type": "geometry"}}
        with self._patch(self._payloads({"fields": fields, "rows": []}, has_values=False)):
            assert _detect_table_shape("https://x.carto.com/api/v2/sql", "tbl") == (
                False,
                fields,
            )

    @pytest.mark.parametrize(
        "payload",
        [{"rows": []}, {"fields": None, "rows": []}, {"fields": "garbage"}],
        ids=["absent", "null", "not-a-mapping"],
    )
    def test_a_malformed_schema_block_decides_exactly_as_it_did_before(self, payload):
        """A *succeeded* probe that carries no usable schema is tabular.
        Only a *failed request* falls back to assuming geometry.
        """
        with self._patch(self._payloads(payload)):
            assert _detect_table_shape("https://x.carto.com/api/v2/sql", "tbl") == (False, None)

    def test_a_failed_schema_probe_assumes_geometry_and_reports_no_schema(self):
        with self._patch(self._payloads(CartoError("boom"))):
            assert _detect_table_shape("https://x.carto.com/api/v2/sql", "tbl") == (True, None)

    def test_a_failed_values_probe_assumes_geometry_but_keeps_the_schema(self):
        """Step 2 failing does not throw away what step 1 already read."""
        fields = {"id": {"type": "number"}, "the_geom": {"type": "geometry"}}

        def _respond(url, sql, *args, **kwargs):
            if "IS NOT NULL" in sql:
                raise CartoError("boom")
            return {"fields": fields, "rows": []}

        with self._patch(_respond):
            assert _detect_table_shape("https://x.carto.com/api/v2/sql", "tbl") == (
                True,
                fields,
            )

    def test_the_geometry_column_comes_from_one_schema_probe(self):
        fields = {"id": {"type": "number"}, "the_geom": {"type": "geometry"}}
        with self._patch(self._payloads({"fields": fields, "rows": []})) as probe:
            schema = _probe_table_schema("https://x.carto.com/api/v2/sql", "tbl")
            assert _geometry_column_from_fields(schema) == "the_geom"
        assert probe.call_count == 1


class TestEmptyGeoparquetTable:
    """Tests for empty table creation with proper metadata."""

    def test_empty_table_has_geometry_column(self):
        """Empty table has geometry column."""
        table = _create_empty_geoparquet_table()
        assert "geometry" in table.column_names
        assert table.num_rows == 0

    def test_empty_table_has_geo_metadata(self):
        """Empty table has valid GeoParquet metadata."""
        table = _create_empty_geoparquet_table()
        assert b"geo" in table.schema.metadata

        geo_meta = json.loads(table.schema.metadata[b"geo"])
        assert geo_meta["version"] == "1.1.0"
        assert geo_meta["primary_column"] == "geometry"
        assert "geometry" in geo_meta["columns"]

    def test_empty_table_has_crs(self):
        """Empty table has CRS metadata."""
        table = _create_empty_geoparquet_table()
        geo_meta = json.loads(table.schema.metadata[b"geo"])

        crs = geo_meta["columns"]["geometry"]["crs"]
        assert crs is not None
        # Should be OGC:CRS84
        assert crs["id"]["authority"] == "OGC"
        assert crs["id"]["code"] == "CRS84"

    def test_empty_table_respects_version(self):
        """Empty table uses specified GeoParquet version."""
        table = _create_empty_geoparquet_table(geoparquet_version="1.0")
        geo_meta = json.loads(table.schema.metadata[b"geo"])
        assert geo_meta["version"] == "1.0.0"


class TestWhereClauseValidation:
    """--where goes through validate_where_clause, which rejects injection before any request."""

    INJECTION_WHERE = "1=1); COPY (SELECT 1) TO 's3://attacker/x'; --"

    def test_rejects_semicolon_injection_before_network(self, monkeypatch):
        """A ';' statement separator in --where is rejected before any request."""
        import geoparquet_io.core.carto as carto_module
        from geoparquet_io.core.exceptions import ValidationError

        def _fail_urlopen(*_args, **_kwargs):
            raise AssertionError("network request attempted before where-clause validation")

        monkeypatch.setattr(carto_module, "make_request_with_retry", _fail_urlopen)

        with pytest.raises(ValidationError, match="not a single filtering expression"):
            carto_to_table(
                url="https://phl.carto.com/api/v2/sql",
                table_name="opa_properties_public",
                where=self.INJECTION_WHERE,
            )

    # Blocklisted keywords (GRANT, DROP, DELETE) appear inside quoted literals
    # here, so a validator that uppercases the whole clause rejects them.
    @pytest.mark.parametrize(
        "clause",
        [
            "name = 'Grant County'",
            "descr ILIKE '%drop off%'",
            "REPLACE(zip, '-', '') = '19104'",
        ],
    )
    def test_allows_legitimate_where(self, monkeypatch, clause):
        """A legitimate --where does not raise and reaches the fetch stage."""
        import pyarrow as pa

        import geoparquet_io.core.carto as carto_module

        FakeTransport.install(monkeypatch).respond("/sql", json_reply({"fields": {}, "rows": []}))
        dummy_table = pa.table({"x": [1]})
        monkeypatch.setattr(
            carto_module, "_carto_plain_table", lambda *_args, **_kwargs: dummy_table
        )

        result = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            where=clause,
            geometry=False,
        )
        assert result is dummy_table


def _strip_line_comments(sql: str) -> str:
    """Drop everything a ``--`` comment would swallow, line by line."""
    return "\n".join(line.split("--")[0] for line in sql.splitlines())


class TestWhereClauseCannotSwallowLaterClauses:
    """A trailing ``--`` in --where must not comment out the rest of the query."""

    TRAILING_COMMENT_WHERE = "1=1) --"

    def test_build_carto_query_keeps_bbox_and_limit(self):
        sql = _build_carto_query(
            "t",
            where=self.TRAILING_COMMENT_WHERE,
            bbox=(0, 0, 1, 1),
            limit=10,
        )
        live_sql = _strip_line_comments(sql)
        assert "ST_Intersects" in live_sql
        assert "LIMIT 10" in live_sql

    def test_build_carto_count_query_keeps_bbox(self):
        sql = _build_carto_count_query("t", where=self.TRAILING_COMMENT_WHERE, bbox=(0, 0, 1, 1))
        assert "ST_Intersects" in _strip_line_comments(sql)


@pytest.mark.network
class TestCartoToTable:
    """Integration tests for Carto extraction (requires network)."""

    def test_basic_extraction(self):
        """Extract a small sample from Philadelphia Carto."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            limit=10,
        )
        assert table.num_rows == 10
        assert "geometry" in table.column_names
        # Verify the_geom was renamed to geometry
        assert "the_geom" not in table.column_names

    def test_output_has_geoparquet_metadata(self):
        """Extracted table has valid GeoParquet metadata."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            limit=5,
        )
        assert b"geo" in table.schema.metadata

        # The table holds a GeoArrow column, which gpio describes as 2.0.
        geo_meta = json.loads(table.schema.metadata[b"geo"])
        assert geo_meta["version"] == "2.0.0"
        assert geo_meta["primary_column"] == "geometry"

    def test_output_has_correct_crs(self):
        """Extracted table has OGC:CRS84 CRS."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            limit=5,
        )
        geo_meta = json.loads(table.schema.metadata[b"geo"])
        crs = geo_meta["columns"]["geometry"]["crs"]

        assert crs["id"]["authority"] == "OGC"
        assert crs["id"]["code"] == "CRS84"

    def test_output_has_wkb_encoding(self):
        """Extracted table uses WKB encoding."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            limit=5,
        )
        geo_meta = json.loads(table.schema.metadata[b"geo"])
        assert geo_meta["columns"]["geometry"]["encoding"] == "WKB"

    def test_with_where_filter(self):
        """Extract with WHERE filter."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            where="category_code_description = 'SINGLE FAMILY'",
            limit=5,
        )
        assert table.num_rows == 5

    def test_with_bbox_filter(self):
        """Extract with bounding box filter."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            bbox=(-75.18, 39.95, -75.15, 39.97),
            limit=10,
        )
        assert table.num_rows <= 10
        assert "geometry" in table.column_names

    def test_include_cols(self):
        """Extract with column selection."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            include_cols="cartodb_id,parcel_number,market_value",
            limit=5,
        )
        # Should have requested columns plus geometry
        assert "cartodb_id" in table.column_names
        assert "parcel_number" in table.column_names
        assert "market_value" in table.column_names
        assert "geometry" in table.column_names

    def test_exclude_cols(self):
        """Extract with column exclusion."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            exclude_cols="cartodb_id",
            limit=5,
        )
        assert "cartodb_id" not in table.column_names
        assert "geometry" in table.column_names

    def test_base_domain_url(self):
        """URL without /api/v2/sql works."""
        table = carto_to_table(
            url="https://phl.carto.com",
            table_name="opa_properties_public",
            limit=5,
        )
        assert table.num_rows == 5

    def test_invalid_table_raises(self):
        """Non-existent table raises CartoError."""
        with pytest.raises(CartoError):
            carto_to_table(
                url="https://phl.carto.com/api/v2/sql",
                table_name="nonexistent_table_12345",
                limit=1,
            )

    def test_sql_injection_table_name_rejected(self):
        """SQL injection in table name is rejected before request."""
        with pytest.raises(InvalidParameterError, match="Invalid table name"):
            carto_to_table(
                url="https://phl.carto.com/api/v2/sql",
                table_name="users; DROP TABLE opa_properties_public--",
                limit=1,
            )

    def test_exclude_cols_cannot_drop_geometry(self):
        """Excluding geometry column is prevented."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            exclude_cols="geometry,cartodb_id",
            limit=5,
        )
        # Geometry should still be present (cannot be excluded)
        assert "geometry" in table.column_names
        # Other columns should be excluded
        assert "cartodb_id" not in table.column_names

    def test_detect_geometry_column_on_geo_table(self):
        """Detection probe finds the geometry column on a spatial table."""
        geom_col = _geometry_column_from_fields(
            _probe_table_schema("https://phl.carto.com/api/v2/sql", "opa_properties_public")
        )
        assert geom_col == "the_geom"

    def test_table_has_geometry_true_for_spatial(self):
        """A populated spatial table is detected as geometry."""
        has_geometry, columns = _detect_table_shape(
            "https://phl.carto.com/api/v2/sql", "opa_properties_public"
        )
        assert has_geometry is True
        # The same probe carries the schema, which --include-cols is checked
        # against without a second request.
        assert columns is not None
        assert "the_geom" in columns

    def test_table_has_geometry_false_for_tabular(self):
        """A tabular table whose Carto the_geom is all-NULL is detected as plain.
        Carto attaches an empty the_geom to managed tabular tables, so the schema is not enough.
        """
        has_geometry, columns = _detect_table_shape(
            "https://phl.carto.com/api/v2/sql", "hr_pay_range"
        )
        assert has_geometry is False
        assert columns

    def test_autodetect_tabular_returns_plain_table(self):
        """Auto-detect (geometry=None) on a tabular table yields no geo metadata."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="hr_pay_range",
        )
        assert not (table.schema.metadata and b"geo" in table.schema.metadata)
        assert "geometry" not in table.column_names

    def test_forced_no_geometry_returns_plain_table(self):
        """geometry=False extracts as a plain table with no geo metadata."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            geometry=False,
            limit=5,
        )
        # Plain/tabular output carries no GeoParquet metadata.
        assert not (table.schema.metadata and b"geo" in table.schema.metadata)
        # No geom→geometry rename happens on the plain path.
        assert "geometry" not in table.column_names

    def test_forced_no_geometry_honors_include_cols(self):
        """Plain extraction respects include_cols without forcing the_geom."""
        table = carto_to_table(
            url="https://phl.carto.com/api/v2/sql",
            table_name="opa_properties_public",
            geometry=False,
            include_cols="cartodb_id,parcel_number",
            limit=5,
        )
        assert "cartodb_id" in table.column_names
        assert "parcel_number" in table.column_names
        assert "the_geom" not in table.column_names


@pytest.mark.network
class TestCartoCli:
    """CLI integration tests for Carto extraction."""

    def test_cli_basic_extraction(self):
        """Basic CLI extraction works."""
        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmpdir:
            output_file = Path(tmpdir) / "output.parquet"
            result = runner.invoke(
                cli,
                [
                    "extract",
                    "carto",
                    "https://phl.carto.com/api/v2/sql",
                    "opa_properties_public",
                    str(output_file),
                    "--limit",
                    "5",
                    "--skip-hilbert",
                    "--skip-bbox",
                ],
            )
            assert result.exit_code == 0, result.output
            assert output_file.exists()

    def test_cli_with_filters(self):
        """CLI with --where and --bbox filters."""
        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmpdir:
            output_file = Path(tmpdir) / "output.parquet"
            result = runner.invoke(
                cli,
                [
                    "extract",
                    "carto",
                    "https://phl.carto.com/api/v2/sql",
                    "opa_properties_public",
                    str(output_file),
                    "--where",
                    "category_code_description = 'SINGLE FAMILY'",
                    "--bbox",
                    "-75.2,39.9,-75.1,40.0",
                    "--limit",
                    "5",
                    "--skip-hilbert",
                    "--skip-bbox",
                ],
            )
            assert result.exit_code == 0, result.output
            import pyarrow.parquet as pq

            assert 0 < pq.ParquetFile(output_file).metadata.num_rows <= 5

    def test_cli_no_geometry_writes_plain_parquet(self):
        """--no-geometry writes plain Parquet with no 'geo' metadata key."""
        import pyarrow.parquet as pq

        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmpdir:
            output_file = Path(tmpdir) / "plain.parquet"
            result = runner.invoke(
                cli,
                [
                    "extract",
                    "carto",
                    "https://phl.carto.com/api/v2/sql",
                    "opa_properties_public",
                    str(output_file),
                    "--no-geometry",
                    "--limit",
                    "5",
                ],
            )
            assert result.exit_code == 0, result.output
            assert output_file.exists()
            metadata = pq.read_table(str(output_file)).schema.metadata or {}
            assert b"geo" not in metadata

    def test_cli_autodetect_tabular_writes_plain_parquet(self):
        """Auto-detect (no flags) on a real tabular table writes plain Parquet with no 'geo' key."""
        import pyarrow.parquet as pq

        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmpdir:
            output_file = Path(tmpdir) / "tabular.parquet"
            result = runner.invoke(
                cli,
                [
                    "extract",
                    "carto",
                    "https://phl.carto.com/api/v2/sql",
                    "hr_pay_range",
                    str(output_file),
                ],
            )
            assert result.exit_code == 0, result.output
            assert output_file.exists()
            metadata = pq.read_table(str(output_file)).schema.metadata or {}
            assert b"geo" not in metadata

    def test_cli_invalid_bbox_format(self):
        """CLI rejects invalid bbox format."""
        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmpdir:
            output_file = Path(tmpdir) / "output.parquet"
            result = runner.invoke(
                cli,
                [
                    "extract",
                    "carto",
                    "https://phl.carto.com/api/v2/sql",
                    "opa_properties_public",
                    str(output_file),
                    "--bbox",
                    "invalid,bbox",
                ],
            )
            assert result.exit_code != 0
            assert "Invalid value for bbox" in result.output

    def test_cli_timeout_option(self):
        """CLI accepts --timeout option."""
        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmpdir:
            output_file = Path(tmpdir) / "output.parquet"
            result = runner.invoke(
                cli,
                [
                    "extract",
                    "carto",
                    "https://phl.carto.com/api/v2/sql",
                    "opa_properties_public",
                    str(output_file),
                    "--limit",
                    "5",
                    "--timeout",
                    "60",
                    "--skip-hilbert",
                    "--skip-bbox",
                ],
            )
            assert result.exit_code == 0, result.output
            import pyarrow.parquet as pq

            assert 0 < pq.ParquetFile(output_file).metadata.num_rows <= 5

    def test_cli_help(self):
        """CLI help shows all options."""
        runner = CliRunner()
        result = runner.invoke(cli, ["extract", "carto", "--help"])
        assert result.exit_code == 0
        help_text = " ".join(result.output.split())
        assert "GeoJSON GDAL read is not bounded by this timeout" in help_text
        assert f"capped at {carto_module.STATUS_PROBE_TIMEOUT:g} seconds" in help_text
        assert "--where" in result.output
        assert "--bbox" in result.output
        assert "--limit" in result.output
        assert "--timeout" in result.output
        assert "--include-cols" in result.output
        assert "--exclude-cols" in result.output
        assert "--geometry" in result.output
        assert "--no-geometry" in result.output
        # Note: --aws-profile is hidden (global option) so not in help
        assert "CARTO_API_KEY" in result.output

    def test_cli_invalid_table_name(self):
        """CLI rejects invalid table names."""
        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmpdir:
            output_file = Path(tmpdir) / "output.parquet"
            result = runner.invoke(
                cli,
                [
                    "extract",
                    "carto",
                    "https://phl.carto.com/api/v2/sql",
                    "users; DROP TABLE x--",
                    str(output_file),
                ],
            )
            assert result.exit_code != 0
            assert "Invalid table name" in result.output


class TestCartoReadExpressionEscaping:
    """Both branches of `_fetch_with_retry` wrap the URL with ``sql_path``.
    ``_validate_carto_url`` does not reject a double quote, so hand-rolled quoting would break.
    """

    # Loopback, on a port that refuses instantly: a failed fetch probes the URL for its status, and
    # a carto.com host would open a real connection.
    HOSTILE_URL = 'http://127.0.0.1:1/ex"ample/api/v2/sql'

    def _captured_read_sql(self, monkeypatch, fmt):
        """Run _fetch_with_retry against a connection that only records SQL."""
        from geoparquet_io.core import carto as carto_module

        seen: list[str] = []

        class _RecordingConnection:
            def execute(self, sql, *args, **kwargs):
                seen.append(sql)
                if sql.lstrip().upper().startswith("SELECT"):
                    raise RuntimeError("the read failed; only the SQL matters here")
                return self

            sql = execute

        monkeypatch.setattr(
            carto_module, "get_duckdb_connection", lambda *a, **k: _RecordingConnection()
        )
        # max_retries=1 keeps this to one attempt.
        with pytest.raises(CartoError):
            carto_module._fetch_with_retry(
                url=self.HOSTILE_URL,
                table_name="t",
                sql="SELECT * FROM t",
                fmt=fmt,
                max_retries=1,
            )
        return next(s for s in seen if s.lstrip().upper().startswith("SELECT"))

    @pytest.mark.parametrize(
        ("fmt", "reader", "options"),
        [("GeoJSON", "ST_Read", ""), ("csv", "read_csv_auto", ", header = true")],
    )
    def test_url_becomes_one_well_formed_string_literal(self, monkeypatch, fmt, reader, options):
        from urllib.parse import quote

        from geoparquet_io.core.duckdb_utils import sql_path

        sql = self._captured_read_sql(monkeypatch, fmt)

        fmt_param = "GeoJSON" if fmt == "GeoJSON" else "csv"
        full_url = f"{self.HOSTILE_URL}?q={quote('SELECT * FROM t')}&format={fmt_param}"
        assert sql == f"SELECT * FROM {reader}({sql_path(full_url)}{options})"

    def test_geojson_expression_parses(self, monkeypatch):
        """The generated statement must be parseable SQL, not two half-tokens."""
        import duckdb

        sql = self._captured_read_sql(monkeypatch, "GeoJSON")

        con = duckdb.connect()
        try:
            # json_serialize_sql parses without binding or opening anything.
            (payload,) = fetch_one(con.execute("SELECT json_serialize_sql(?)", [sql]))
        finally:
            con.close()
        assert '"error":true' not in payload.replace(" ", ""), payload


class _AttemptCountingConnection:
    """A DuckDB connection stand-in that counts fetches and fails them all.
    ``SET`` statements are not counted as attempts.
    """

    def __init__(self, error: Exception):
        self.error = error
        self.attempts = 0

    def execute(self, sql, *args, **kwargs):
        if sql.lstrip().upper().startswith("SELECT"):
            self.attempts += 1
            raise self.error
        return self

    # The read goes through con.sql(...) since the DuckDB 2.0 migration.
    sql = execute


@pytest.fixture
def status_http_server():
    """Serve loopback HTTP with a caller-chosen status code.
    Yields ``(base_url, state)``; set ``state["code"]`` to pick the next request's status.
    """
    state = {"code": 404, "body": b'{"error": ["boom"]}', "headers": {}, "requests": []}

    class _Handler(http.server.BaseHTTPRequestHandler):
        def _respond(self, body=b""):
            state["requests"].append(self.path)
            self.send_response(state["code"])
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            for name, value in state["headers"].items():
                self.send_header(name, value)
            self.end_headers()
            if body:
                self.wfile.write(body)

        def do_GET(self):  # noqa: N802 - http.server API
            self._respond(state["body"])

        def do_HEAD(self):  # noqa: N802 - http.server API
            self._respond()

        def log_message(self, *args):  # pragma: no cover - silence stderr noise
            pass

    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(
        target=httpd.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
    )
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}/api/v2/sql", state
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


class TestDeclaredTypes:
    """A column that Carto declares as a string keeps its text, whatever it looks like."""

    VALUES = {
        "code": ("string", "000123", "000123"),
        "long_id": ("string", "12345678901234567891", "12345678901234567891"),
        "lot": ("string", "1E5", "1E5"),
        "slash": ("string", "2003/01/25", "2003/01/25"),
        "note": ("string", "2003-01-25T14:35:00-08:00", "2003-01-25T14:35:00-08:00"),
        "at": ("unknown(1083)", "14:35:00", clock(14, 35)),
        "seen": ("date", "2003-01-25T14:35:00-08:00", datetime(2003, 1, 25, 22, 35, tzinfo=UTC)),
    }

    def _download(self, server, monkeypatch, body, **options):
        url, state = server
        state.update(code=200, body=body.encode())
        fields = {name: {"type": kind} for name, (kind, _, _) in self.VALUES.items()}
        monkeypatch.setattr(
            carto_module, "_carto_sql_json", lambda *_a, **_k: {"fields": fields, "rows": []}
        )
        return carto_to_table(url, "t", **options)

    @pytest.mark.parametrize("include_cols", [None, "code"])
    def test_csv(self, status_http_server, monkeypatch, include_cols):
        names = [include_cols] if include_cols else list(self.VALUES)
        row = ",".join(self.VALUES[name][1] for name in names)
        table = self._download(
            status_http_server,
            monkeypatch,
            ",".join(names) + f"\n{row}\n{row}\n",
            geometry=False,
            include_cols=include_cols,
        )

        texts = [name for name in names if self.VALUES[name][0] == "string"]
        expected = {name: self.VALUES[name][2] for name in texts}
        assert table.select(texts).to_pylist() == [expected] * 2

    def test_csv_without_rows(self, status_http_server, monkeypatch, caplog):
        texts = dict.fromkeys(("t", "s"), ("string", "", ""))
        monkeypatch.setattr(self.__class__, "VALUES", texts)
        table = self._download(
            status_http_server, monkeypatch, "t,s\n", geometry=False, where="t = 'none'"
        )

        assert (table.num_rows, table.column_names) == (0, ["t", "s"])
        assert "Query returned no rows" in caplog.text

    def test_csv_names_that_differ_only_in_case(self, status_http_server, monkeypatch):
        monkeypatch.setattr(
            self.__class__, "VALUES", {"Lot": ("string", "01", "01"), "lot": ("string", "02", "02")}
        )
        table = self._download(status_http_server, monkeypatch, "Lot,lot\n01,02\n", geometry=False)

        assert [column.to_pylist() for column in table.columns] == [["01"], ["02"]]

    def test_geojson(self, status_http_server, monkeypatch):
        feature = {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [1, 2]},
            "properties": {name: sent for name, (_, sent, _) in self.VALUES.items()},
        }
        table = self._download(
            status_http_server,
            monkeypatch,
            json.dumps({"type": "FeatureCollection", "features": [feature] * 2}),
            geometry=True,
        )

        expected = {name: value for name, (_, _, value) in self.VALUES.items()}
        assert table.select(list(self.VALUES)).to_pylist() == [expected] * 2


class TestCompleteness:
    """The rows are compared with the count of the same query, as for ArcGIS and WFS."""

    def _extract(self, geometry, counts, rows, **options):
        table = pa.table({"id": range(rows), "geom": [None] * rows})
        with (
            mock.patch.object(carto_module, "_probe_schema", return_value=None),
            mock.patch.object(carto_module, "_resolve_table_crs", return_value=None),
            mock.patch.object(carto_module, "_fetch_with_retry", return_value=table),
            mock.patch.object(carto_module, "_get_row_count", side_effect=counts),
        ):
            return carto_to_table("https://x.carto.com", "t", geometry=geometry, **options)

    @pytest.mark.parametrize("geometry", [True, False])
    def test_missing_rows_fail_after_a_second_count(self, geometry, caplog):
        with pytest.raises(GeoParquetError, match="counted 100 features but sent 10.*--limit 10 "):
            self._extract(geometry, [100, 100], 10)

        assert self._extract(geometry, [100], 10, limit=10).num_rows == 10
        assert self._extract(geometry, [100], 0, limit=0).num_rows == 0
        assert self._extract(geometry, [100], 101, limit=101).num_rows == 101
        assert self._extract(geometry, [100, 10], 10).num_rows == 10
        with pytest.raises(GeoParquetError, match="counted 100 features but sent 10"):
            self._extract(geometry, [100, OSError("the second count fails")], 10)
        assert self._extract(geometry, [OSError("no count")], 10).num_rows == 10
        assert "cannot check that the download is complete" in caplog.text


class TestFatalStatusError:
    """Which classified failures are fatal, and which are the retryable class."""

    _EXC = RuntimeError("IO Error: Could not open GDAL dataset")

    @staticmethod
    def _status(code, **kwargs):
        return carto_module._CartoStatus(code, False, **kwargs)

    @pytest.mark.parametrize(
        ("status", "expected"),
        [
            (404, "not found"),
            (401, "Authentication required"),
            (403, "Access denied"),
            (400, "HTTP error 400"),
            (418, "HTTP error 418"),
        ],
    )
    def test_client_errors_are_fatal(self, status, expected):
        error = _fatal_status_error(self._status(status), "my_table", "GeoJSON", self._EXC)
        assert error is not None
        assert expected in str(error)
        assert "my_table" in str(error)

    @pytest.mark.parametrize("status", [None, 408, 429, 500, 502, 503, 504])
    def test_transient_and_absent_statuses_are_retryable(self, status):
        """No status at all (connection refused, DNS), 408 and 429 are the retryable class."""
        assert _fatal_status_error(self._status(status), "my_table", "GeoJSON", self._EXC) is None

    def test_a_2xx_probe_means_the_response_not_the_server_is_the_problem(self):
        """A 2xx probe means the parse failed: a retry would fetch the same bytes."""
        error = _fatal_status_error(self._status(200), "my_table", "GeoJSON", self._EXC)
        assert error is not None
        assert "HTTP 200" in str(error)
        assert "could not be read as GeoJSON" in str(error)
        assert "GDAL dataset" in str(error), "the local error is the actionable part"

    def test_a_4xx_quotes_cartos_own_explanation(self):
        detail = 'column "foo" does not exist'
        error = _fatal_status_error(
            self._status(400, detail=detail), "my_table", "GeoJSON", self._EXC
        )
        assert error is not None
        assert "HTTP error 400" in str(error)
        assert detail in str(error)

    def test_a_local_failure_is_fatal_and_says_it_is_local(self):
        status = carto_module._CartoStatus(None, False, local=True)
        error = _fatal_status_error(status, "my_table", "csv", MemoryError("boom"))
        assert error is not None
        assert "local failure" in str(error)

    def test_the_url_in_the_underlying_error_is_sanitized(self):
        """DuckDB's text names the request URL, api_key and all."""
        exc = RuntimeError(
            "IO Error: Could not open GDAL dataset at: "
            "https://x.carto.com/api/v2/sql?q=SELECT%201&api_key=SUPERSECRET"
        )
        error = _fatal_status_error(self._status(200), "t", "GeoJSON", exc)
        assert "SUPERSECRET" not in str(error)


class TestFailureClassificationIgnoresTheUsersSql:
    """Digits in the user's own SQL must not decide the verdict.
    Every row is one refused connection; only the SQL inside the exception message differs.
    """

    DEAD_URL = "http://127.0.0.1:1/api/v2/sql"

    @pytest.mark.parametrize(
        ("sql", "note"),
        [
            ("SELECT * FROM census_blocks LIMIT 10", "plain SQL, no magic digits"),
            ("SELECT * FROM census_blocks LIMIT 404", "user typed --limit 404"),
            ("SELECT * FROM parcels WHERE zone = '404'", "'404' inside a WHERE value"),
            ("SELECT * FROM room_401_sensors LIMIT 10", "'401' inside the table name"),
            ("SELECT * FROM logs WHERE msg = 'not found'", "the words, inside a WHERE value"),
            ("SELECT * FROM unauthorized_events LIMIT 10", "'unauthorized' in the table name"),
        ],
    )
    def test_the_sql_in_the_message_never_decides_the_verdict(self, monkeypatch, sql, note):
        """A dead port is retryable for every SQL, though the message holds the URL's digits."""
        gdal_message = (
            f"IO Error: Could not open GDAL dataset at: "
            f"{self.DEAD_URL}?q={quote(sql)}&format=GeoJSON"
        )
        conn = _AttemptCountingConnection(RuntimeError(gdal_message))
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)

        with pytest.raises(CartoError) as excinfo:
            _fetch_with_retry(
                url=self.DEAD_URL,
                table_name="t",
                sql=sql,
                max_retries=3,
                retry_delay=0.01,
                timeout=2,
            )
        message = str(excinfo.value)

        assert conn.attempts == 3, f"{note}: retries were lost"
        assert "Failed to fetch data from Carto after 3 attempts" in message, note
        assert "not found" not in message, note
        assert "Authentication required" not in message, note
        assert "Access denied" not in message, note

    def test_a_real_dead_port_fetch_retries_end_to_end(self, monkeypatch):
        """A connection refused under ``--limit 404`` is not reported as a missing table.
        DuckDB and GDAL are really in the loop.
        """
        real_run_with_retry = carto_module.run_with_retry

        def immediate_retry(*args, **kwargs):
            kwargs["retry_delay"] = 0
            return real_run_with_retry(*args, **kwargs)

        monkeypatch.setattr(carto_module, "run_with_retry", immediate_retry)
        real_get_conn = carto_module.get_duckdb_connection

        seen = {"attempts": 0}

        class _Counting:
            def __init__(self, inner):
                self._inner = inner

            def execute(self, sql_text, *args, **kwargs):
                if sql_text.lstrip().upper().startswith("SELECT"):
                    seen["attempts"] += 1
                return self._inner.execute(sql_text, *args, **kwargs)

            def sql(self, sql_text, *args, **kwargs):
                if sql_text.lstrip().upper().startswith("SELECT"):
                    seen["attempts"] += 1
                return self._inner.sql(sql_text, *args, **kwargs)

        monkeypatch.setattr(
            carto_module, "get_duckdb_connection", lambda *a, **k: _Counting(real_get_conn())
        )

        # Windows takes about two seconds per refused connection. Keep the per-attempt budget above
        # that, so this exercises a transport failure, not a timeout.
        with pytest.raises(CartoError) as excinfo:
            _fetch_with_retry(
                url=self.DEAD_URL,
                table_name="t",
                sql="SELECT * FROM census_blocks LIMIT 404",
                max_retries=3,
                retry_delay=0.01,
                timeout=30,
            )

        assert seen["attempts"] == 3
        assert "Failed to fetch data from Carto after 3 attempts" in str(excinfo.value)
        assert "not found" not in str(excinfo.value)


class TestFailureClassificationUsesTheHttpStatus:
    """A real server's status decides the verdict, against a mocked server."""

    @pytest.mark.parametrize(
        ("status", "expected"),
        [(404, "not found"), (401, "Authentication required"), (403, "Access denied")],
    )
    def test_a_real_client_error_fails_fast_with_the_right_message(
        self, monkeypatch, status_http_server, status, expected
    ):
        base_url, state = status_http_server
        state["code"] = status
        conn = _AttemptCountingConnection(RuntimeError("IO Error: Could not open GDAL dataset"))
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)

        with pytest.raises(CartoError) as excinfo:
            _fetch_with_retry(
                url=base_url,
                table_name="my_table",
                sql="SELECT * FROM my_table LIMIT 10",
                max_retries=3,
                retry_delay=0.01,
                timeout=5,
            )

        assert conn.attempts == 1, "a fatal status must not burn the retry budget"
        assert expected in str(excinfo.value)

    def test_a_real_503_retries_even_when_the_table_name_says_404(
        self, monkeypatch, status_http_server
    ):
        """The inverse of the bug: a name full of digits must not fail fast."""
        base_url, state = status_http_server
        state["code"] = 503
        conn = _AttemptCountingConnection(RuntimeError("IO Error: Could not open GDAL dataset"))
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)

        with pytest.raises(CartoError) as excinfo:
            _fetch_with_retry(
                url=base_url,
                table_name="room_404_sensors",
                sql="SELECT * FROM room_404_sensors LIMIT 404",
                max_retries=3,
                retry_delay=0.01,
                timeout=5,
            )

        assert conn.attempts == 3
        assert "Failed to fetch data from Carto after 3 attempts" in str(excinfo.value)

    def test_a_duckdb_http_status_is_used_without_a_probe(self, monkeypatch):
        """When DuckDB itself reports the status, no extra request is issued."""
        error = RuntimeError("HTTP Error: HTTP GET error")
        error.status_code = 404
        conn = _AttemptCountingConnection(error)
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)

        def _no_probe(*args, **kwargs):  # pragma: no cover - must not be reached
            raise AssertionError("the status was already known; no probe should be issued")

        monkeypatch.setattr(carto_module, "_probe_request_status", _no_probe)

        with pytest.raises(CartoError, match="not found"):
            _fetch_with_retry(
                url="http://127.0.0.1:1/api/v2/sql",
                table_name="my_table",
                sql="SELECT * FROM my_table",
                max_retries=3,
                retry_delay=0.01,
                timeout=5,
            )

        assert conn.attempts == 1

    def test_a_probe_that_times_out_is_no_status_not_a_timeout_verdict(self, monkeypatch):
        """A probe that cannot answer in time says nothing about the data request.
        Windows runners drop a SYN to a closed loopback port instead of refusing it.
        """
        import httpx

        conn = _AttemptCountingConnection(RuntimeError("IO Error: Could not open GDAL dataset"))
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)

        def _slow(*args, **kwargs):
            raise httpx.ConnectTimeout("took too long")

        monkeypatch.setattr(
            carto_module.http_retry, "get_shared_http_client", lambda: mock.Mock(stream=_slow)
        )
        warnings: list[str] = []
        monkeypatch.setattr(carto_module, "warn", warnings.append)

        with pytest.raises(CartoError, match="Failed to fetch data from Carto after 3 attempts"):
            _fetch_with_retry(
                url="http://127.0.0.1:1/api/v2/sql",
                table_name="my_table",
                sql="SELECT * FROM my_table",
                max_retries=3,
                retry_delay=0.01,
                timeout=5,
            )

        assert conn.attempts == 3
        assert all(w.startswith("Could not reach Carto") for w in warnings), warnings

    def test_the_probe_is_one_request_per_failed_attempt(self, monkeypatch, status_http_server):
        """Cost claim, pinned: a retryable failure costs one probe per attempt, no more."""
        base_url, state = status_http_server
        state["code"] = 503
        conn = _AttemptCountingConnection(RuntimeError("IO Error: Could not open GDAL dataset"))
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)

        with pytest.raises(CartoError):
            _fetch_with_retry(
                url=base_url,
                table_name="t",
                sql="SELECT 1",
                max_retries=3,
                retry_delay=0.01,
                timeout=5,
            )

        assert conn.attempts == 3
        assert len(state["requests"]) == 3, state["requests"]

    def test_a_400_quotes_cartos_explanation_and_fails_fast(self, monkeypatch, status_http_server):
        """The most common *user* error: bad SQL. Carto says why; so must gpio."""
        base_url, state = status_http_server
        state["code"] = 400
        state["body"] = b'{"error": ["column \\"foo\\" does not exist"]}'
        conn = _AttemptCountingConnection(RuntimeError("IO Error: Could not open GDAL dataset"))
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)

        with pytest.raises(CartoError) as excinfo:
            _fetch_with_retry(
                url=base_url,
                table_name="t",
                sql="SELECT foo FROM t",
                max_retries=3,
                retry_delay=0.01,
                timeout=5,
            )

        assert conn.attempts == 1
        assert "HTTP error 400" in str(excinfo.value)
        assert 'column "foo" does not exist' in str(excinfo.value)

    def test_a_200_from_the_probe_is_fatal_not_retried(self, monkeypatch, status_http_server):
        """The server is fine; the parse failed. Retrying fetches the same bytes."""
        base_url, state = status_http_server
        state["code"] = 200
        state["body"] = b"this is not GeoJSON"
        conn = _AttemptCountingConnection(RuntimeError("IO Error: Could not open GDAL dataset"))
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)
        warnings: list[str] = []
        monkeypatch.setattr(carto_module, "warn", warnings.append)

        with pytest.raises(CartoError) as excinfo:
            _fetch_with_retry(
                url=base_url,
                table_name="t",
                sql="SELECT 1",
                max_retries=3,
                retry_delay=0.01,
                timeout=5,
            )

        assert conn.attempts == 1
        assert "HTTP 200" in str(excinfo.value) and "could not be read" in str(excinfo.value)
        assert warnings == [], "no 'Carto returned HTTP 200 ... retrying'"

    def test_a_429_honours_retry_after(self, monkeypatch, status_http_server):
        base_url, state = status_http_server
        state["code"] = 429
        state["headers"] = {"Retry-After": "3"}
        conn = _AttemptCountingConnection(RuntimeError("IO Error: Could not open GDAL dataset"))
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)
        slept: list[float] = []
        monkeypatch.setattr(carto_module.time, "sleep", slept.append)

        with pytest.raises(CartoError):
            _fetch_with_retry(
                url=base_url,
                table_name="t",
                sql="SELECT 1",
                max_retries=3,
                retry_delay=0.01,
                timeout=5,
            )

        assert conn.attempts == 3
        assert slept == [3.0, 3.0], "the server's Retry-After beats the shorter backoff"

    def test_a_data_request_that_ran_out_the_clock_is_a_timeout_and_is_not_probed(
        self, monkeypatch
    ):
        """An attempt that ran for the whole ``--timeout`` is a timeout and keeps the --limit hint.
        It is not probed, because the probe would re-run the query that was too heavy.
        """

        class _SlowConnection(_AttemptCountingConnection):
            def execute(self, sql, *args, **kwargs):
                if sql.lstrip().upper().startswith("SELECT"):
                    time.sleep(0.05)
                return super().execute(sql, *args, **kwargs)

            sql = execute

        conn = _SlowConnection(RuntimeError("IO Error: Connection timeout: HTTP GET took too long"))
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)

        def _no_probe(*args, **kwargs):  # pragma: no cover - must not be reached
            raise AssertionError("a timed-out attempt must not re-run the query as a probe")

        monkeypatch.setattr(carto_module, "_probe_request_status", _no_probe)

        with pytest.raises(CartoError, match="timed out after 3 attempts.*--limit"):
            _fetch_with_retry(
                url="http://127.0.0.1:1/api/v2/sql",
                table_name="t",
                sql="SELECT * FROM t",
                max_retries=3,
                retry_delay=0.01,
                timeout=0.01,
            )

        assert conn.attempts == 3

    def test_a_local_failure_is_fatal_at_once_and_not_probed(self, monkeypatch):
        """Out of memory on this machine is not a Carto problem and not retryable."""
        import duckdb

        conn = _AttemptCountingConnection(duckdb.OutOfMemoryException("Out of Memory Error"))
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)

        def _no_probe(*args, **kwargs):  # pragma: no cover - must not be reached
            raise AssertionError("a local failure has no status to ask for")

        monkeypatch.setattr(carto_module, "_probe_request_status", _no_probe)

        with pytest.raises(CartoError, match="local failure"):
            _fetch_with_retry(
                url="http://127.0.0.1:1/api/v2/sql",
                table_name="t",
                sql="SELECT * FROM t",
                max_retries=3,
                retry_delay=0.01,
                timeout=5,
            )

        assert conn.attempts == 1

    def test_the_exhausted_retries_message_does_not_leak_the_api_key(self, monkeypatch):
        conn = _AttemptCountingConnection(
            RuntimeError(
                "IO Error: Could not open GDAL dataset at: "
                "http://127.0.0.1:1/api/v2/sql?q=SELECT%201&format=GeoJSON&api_key=SUPERSECRET"
            )
        )
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)

        with pytest.raises(CartoError) as excinfo:
            _fetch_with_retry(
                url="http://127.0.0.1:1/api/v2/sql",
                table_name="t",
                sql="SELECT 1",
                api_key="SUPERSECRET",
                max_retries=2,
                retry_delay=0.01,
                timeout=5,
            )

        assert "SUPERSECRET" not in str(excinfo.value)

    def test_a_probe_that_cannot_answer_is_retryable(self, monkeypatch):
        """An unusable URL breaks the probe itself; that means 'no status'."""
        import httpx

        def _boom(*args, **kwargs):
            raise httpx.InvalidURL("not a URL httpx will accept")

        monkeypatch.setattr(
            carto_module.http_retry, "get_shared_http_client", lambda: mock.Mock(stream=_boom)
        )
        assert carto_module._probe_request_status("http://x/", 1.0) == carto_module._CartoStatus(
            None, False
        )

    def test_a_probe_that_times_out_reports_no_status(self, monkeypatch):
        """httpx's timeout type means the *probe* could not answer -- no status."""
        import httpx

        def _slow(*args, **kwargs):
            raise httpx.ConnectTimeout("took too long")

        monkeypatch.setattr(
            carto_module.http_retry, "get_shared_http_client", lambda: mock.Mock(stream=_slow)
        )
        assert carto_module._probe_request_status("http://x/", 1.0) == carto_module._CartoStatus(
            None, False
        )

    def test_the_probe_is_bounded_below_a_long_data_timeout(self, monkeypatch):
        """A 120s --timeout must not be paid twice just to learn a status."""
        import httpx

        seen = {}

        def _record(*args, **kwargs):
            seen["timeout"] = kwargs["timeout"]
            raise httpx.ConnectError("refused")

        monkeypatch.setattr(
            carto_module.http_retry, "get_shared_http_client", lambda: mock.Mock(stream=_record)
        )
        carto_module._probe_request_status("http://x/", 120.0)
        assert seen["timeout"] == carto_module.STATUS_PROBE_TIMEOUT

        carto_module._probe_request_status("http://x/", 2.0)
        assert seen["timeout"] == 2.0


def _geo_crs(table) -> dict:
    return json.loads(table.schema.metadata[b"geo"])["columns"]["geometry"]["crs"]


class TestTableCrs:
    """The output is tagged with the SRID ``the_geom`` really has.
    Carto's GeoJSON is ``ST_AsGeoJSON(the_geom)`` with no transform, so it may be projected.
    """

    URL = "https://x.carto.com/api/v2/sql"

    @staticmethod
    def _srid_rows(rows):
        return mock.patch.object(carto_module, "_carto_sql_json", return_value={"rows": rows})

    @pytest.mark.parametrize(
        ("rows", "expected"),
        [
            ([{"srid": 4326}], [4326]),
            ([{"srid": "2272"}], [2272]),
            ([{"srid": 3857.0}], [3857]),
            ([{"srid": 4326}, {"srid": 2272}], [4326, 2272]),
            ([{"srid": 4326}, {"srid": "4326"}], [4326]),
            ([], []),
            (None, []),
            (["garbage"], []),
            ([{"srid": True}], []),
            ([{"srid": 3.5}], []),
            ([{"srid": "abc"}], []),
            ([{"srid": None}], []),
            ([{"srid": {"code": 4326}}], []),
        ],
        ids=[
            "int",
            "quoted",
            "integral-float",
            "mixed",
            "duplicate",
            "no-rows",
            "rows-null",
            "row-not-a-mapping",
            "bool",
            "fractional",
            "not-a-number",
            "srid-null",
            "srid-not-a-scalar",
        ],
    )
    def test_probe_reads_the_srids(self, rows, expected):
        with self._srid_rows(rows) as probe:
            assert carto_module._probe_geometry_srids(self.URL, "tbl") == expected
        sql = probe.call_args.args[1]
        assert 'ST_SRID("the_geom")' in sql
        assert "LIMIT 1" in sql
        assert "DISTINCT" not in sql

    def test_probe_over_the_data_query_looks_for_a_second_srid(self):
        data_sql = 'SELECT * FROM "tbl" WHERE (x = 1\n) LIMIT 10'
        with self._srid_rows([{"srid": 4326}]) as probe:
            carto_module._probe_geometry_srids(self.URL, "tbl", source_sql=data_sql)
        sql = probe.call_args.args[1]
        assert "SELECT DISTINCT ST_SRID" in sql
        assert f"FROM ({data_sql}) AS q" in sql
        assert "LIMIT 2" in sql

    def test_mixed_srids_are_refused(self):
        with self._srid_rows([{"srid": 4326}, {"srid": 2272}]):
            with pytest.raises(CartoError, match="more than one SRID") as exc:
                carto_module._resolve_table_crs(self.URL, "tbl", source_sql="SELECT 1")
        assert "4326" in str(exc.value)
        assert "2272" in str(exc.value)

    @pytest.mark.parametrize(
        ("srid", "authority", "code"),
        [
            (4326, "OGC", "CRS84"),
            (3857, "EPSG", 3857),
            (900913, "EPSG", 3857),
            (2272, "EPSG", 2272),
        ],
        ids=["wgs84-is-crs84", "web-mercator", "legacy-google-mercator", "state-plane"],
    )
    def test_a_known_srid_resolves(self, srid, authority, code):
        crs = carto_module._crs_for_srid(srid)
        assert crs["id"]["authority"] == authority
        assert crs["id"]["code"] == code

    @pytest.mark.parametrize("srid", [0, -1, 999999])
    def test_an_unknown_srid_does_not_resolve(self, srid):
        assert carto_module._crs_for_srid(srid) is None

    def test_no_geometry_value_tags_crs84(self):
        with self._srid_rows([]):
            crs = carto_module._resolve_table_crs(self.URL, "tbl")
        assert crs["id"] == {"authority": "OGC", "code": "CRS84"}

    def test_a_projected_srid_is_tagged(self):
        with self._srid_rows([{"srid": 2272}]):
            crs = carto_module._resolve_table_crs(self.URL, "tbl")
        assert crs["id"] == {"authority": "EPSG", "code": 2272}

    @pytest.mark.parametrize("srid", [0, 999999])
    def test_an_unresolvable_srid_is_refused(self, srid):
        with self._srid_rows([{"srid": srid}]):
            with pytest.raises(CartoError, match=f"SRID {srid}") as exc:
                carto_module._resolve_table_crs(self.URL, "tbl")
        assert "OGC:CRS84" in str(exc.value)

    def test_a_failed_probe_is_refused_without_the_api_key(self):
        secret = "s3cr3t-key"
        with mock.patch.object(
            carto_module,
            "_carto_sql_json",
            side_effect=CartoError(f"Carto SQL request failed: https://x/?api_key={secret}"),
        ):
            with pytest.raises(CartoError, match="could not read the SRID") as exc:
                carto_module._resolve_table_crs(self.URL, "tbl", api_key=secret)
        assert secret not in str(exc.value)

    def test_empty_table_takes_the_crs_it_is_given(self):
        table = _create_empty_geoparquet_table(crs=carto_module._crs_for_srid(2272))
        assert _geo_crs(table)["id"]["code"] == 2272

    def _extract(self, srid_rows, fetched, total_count):
        """Run carto_to_table with every request mocked: SRID probe, count, fetch."""
        import pyarrow as pa

        with (
            self._srid_rows(srid_rows),
            mock.patch.object(carto_module, "_get_row_count", return_value=total_count),
            mock.patch.object(
                carto_module, "_fetch_with_retry", return_value=pa.table(fetched)
            ) as fetch,
            mock.patch.object(
                carto_module,
                "repair_arrow_table_geometry",
                side_effect=lambda t, col, repair: (t, 0),
            ),
        ):
            table = carto_to_table(self.URL, "tbl", geometry=True)
        return table, fetch

    def test_a_projected_table_is_written_with_its_own_crs(self):
        table, _ = self._extract([{"srid": 2272}], {"id": [1], "geom": [b"\x00"]}, 1)
        assert _geo_crs(table)["id"] == {"authority": "EPSG", "code": 2272}

    def test_a_wgs84_table_is_still_crs84(self):
        table, _ = self._extract([{"srid": 4326}], {"id": [1], "geom": [b"\x00"]}, 1)
        assert _geo_crs(table)["id"] == {"authority": "OGC", "code": "CRS84"}

    def test_an_unresolvable_table_writes_nothing(self):
        with pytest.raises(CartoError, match="SRID 999999"):
            self._extract([{"srid": 999999}], {"id": [1], "geom": [b"\x00"]}, 1)

    def test_no_matching_rows_still_carries_the_tables_crs(self):
        table, fetch = self._extract([{"srid": 2272}], {"id": [1], "geom": [b"\x00"]}, 0)
        assert table.num_rows == 0
        assert fetch.call_count == 0
        assert _geo_crs(table)["id"]["code"] == 2272

    def test_a_fetch_with_no_rows_still_carries_the_tables_crs(self):
        import pyarrow as pa

        empty = {"id": pa.array([], pa.int64()), "geom": pa.array([], pa.binary())}
        table, _ = self._extract([{"srid": 2272}], empty, None)
        assert table.num_rows == 0
        assert _geo_crs(table)["id"]["code"] == 2272


class TestCartoRetriesThroughTheSharedOwner:
    """`carto_to_table` rides out a 503 via ``http_retry.run_with_retry``."""

    def test_a_503_then_a_good_read(self, monkeypatch):
        import pyarrow as pa

        from geoparquet_io.core import http_retry

        class _Flaky:
            reads = 0

            def execute(self, sql, *args, **kwargs):
                return self

            def sql(self, query, *args, **kwargs):
                if "SELECT * FROM" not in query:
                    raise AssertionError(query)
                type(self).reads += 1
                if self.reads == 1:
                    err = RuntimeError("HTTP GET error: 503")
                    err.status_code = 503
                    raise err
                return self

            def arrow(self):
                return self

            def read_all(self):
                return pa.table({"cartodb_id": [1, 2]})

        slept: list[float] = []
        monkeypatch.setattr(http_retry.time, "sleep", slept.append)
        monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: _Flaky())
        seen = []
        real = http_retry.run_with_retry

        def recording(*args, **kwargs):
            seen.append(kwargs["classify"])
            return real(*args, **kwargs)

        monkeypatch.setattr(carto_module, "run_with_retry", recording)

        with (
            mock.patch.object(carto_module, "_probe_schema", return_value=None),
            mock.patch.object(carto_module, "_get_row_count", return_value=2),
        ):
            table = carto_to_table("https://example.carto.com/api/v2/sql", "tbl", geometry=False)

        assert table.num_rows == 2
        assert seen, "the fetch did not go through http_retry.run_with_retry"
        assert slept == [1.0]  # http_retry.DEFAULT_RETRY_DELAY, one step


def test_carto_request_and_probe_never_log_credentials(monkeypatch, caplog):
    import logging

    import httpx

    from geoparquet_io.core.logging_config import CLIFormatter

    http = FakeTransport.install(monkeypatch)
    secret = "SORTSECRET"
    from geoparquet_io.core.exceptions import InvalidParameterError
    from geoparquet_io.core.remote import show_remote_read_message, validate_profile_for_urls

    with caplog.at_level(logging.DEBUG, logger="geoparquet_io"):
        for url in [f"https://user:{secret}@/file.parquet", "https://host:bad/file.parquet"]:
            show_remote_read_message(url, verbose=True)
            with pytest.raises(InvalidParameterError):
                validate_profile_for_urls("profile", url)
    assert all(
        secret not in CLIFormatter(use_colors=False).format(record) for record in caplog.records
    )
    http.respond(
        "/sql",
        json_reply({"error": [f"bad request api_key={secret}"]}, status=400),
        httpx.ConnectError(f"failed https://h/x?api_key={secret}"),
    )
    logged = []
    monkeypatch.setattr(carto_module, "debug", logged.append)
    conn = _AttemptCountingConnection(RuntimeError("IO Error: Could not open GDAL dataset"))
    monkeypatch.setattr(carto_module, "get_duckdb_connection", lambda *a, **k: conn)
    with caplog.at_level(logging.DEBUG, logger="geoparquet_io"):
        with pytest.raises(CartoError) as caught:
            _fetch_with_retry(f"https://user:{secret}@x/sql", "tbl", "SELECT 1", api_key=secret)
        status = carto_module._probe_request_status(f"https://x/sql?api_key={secret}", 2)
    request_urls = [message for message in logged if message.startswith("Request URL:")]
    assert request_urls
    assert all("api_key=" not in message for message in request_urls)
    assert status.code is None
    assert len(http.requests) == 2
    assert http.requests[0].params["api_key"] == secret
    assert secret not in str(caught.value)
    assert all(
        secret not in CLIFormatter(use_colors=False).format(record) for record in caplog.records
    )
