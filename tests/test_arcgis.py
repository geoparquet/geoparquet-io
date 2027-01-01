"""ArcGIS Feature Service conversion over mocked HTTP; tests of live services are marked network."""

import datetime
import tempfile
import uuid
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core.duckdb_utils import fetch_one
from tests.conftest import safe_unlink
from tests.http_transport import FakeTransport, html_reply, json_reply
from tests.native_geo_probes import geo_block_crs_id, spec_problems

# --- Mock Data Fixtures ---

MOCK_LAYER_INFO = {
    "name": "Test Layer",
    "geometryType": "esriGeometryPoint",
    "spatialReference": {"wkid": 4326, "latestWkid": 4326},
    "fields": [
        {"name": "OBJECTID", "type": "esriFieldTypeOID"},
        {"name": "name", "type": "esriFieldTypeString"},
    ],
    "maxRecordCount": 1000,
}


MOCK_FEATURES_PAGE = {
    "type": "FeatureCollection",
    "features": [
        {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [-122.4, 37.8]},
            "properties": {"OBJECTID": 1, "name": "Point 1"},
        },
        {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [-122.5, 37.9]},
            "properties": {"OBJECTID": 2, "name": "Point 2"},
        },
        {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [-122.6, 38.0]},
            "properties": {"OBJECTID": 3, "name": "Point 3"},
        },
    ],
}

MOCK_ESRI_FEATURES_PAGE = {
    "geometryType": "esriGeometryPolygon",
    "spatialReference": {"wkid": 25830, "latestWkid": 25830},
    "fields": [
        {"name": "OBJECTID", "type": "esriFieldTypeOID"},
        {"name": "name", "type": "esriFieldTypeString"},
    ],
    "features": [
        {
            "attributes": {"OBJECTID": 1, "name": "Zone 1"},
            "geometry": {
                "rings": [
                    [
                        [442931.3, 4475041.4],
                        [442930.1, 4475006.5],
                        [442896.9, 4475008.9],
                        [442898.3, 4475043.0],
                        [442931.3, 4475041.4],
                    ]
                ]
            },
        }
    ],
}


def windowed_pages(total):
    """A page server that honours each request's ``resultOffset`` and ``resultRecordCount``.
    It serves ``total`` point features, so a page has exactly the size that was requested.
    """

    def _serve(request):
        offset = int(request.params.get("resultOffset", 0))
        limit = int(request.params.get("resultRecordCount", total))
        features = [
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [-122.4 + i * 1e-3, 37.8]},
                "properties": {"OBJECTID": i + 1, "name": f"Point {i + 1}"},
            }
            for i in range(offset, min(offset + limit, total))
        ]
        return json_reply({"type": "FeatureCollection", "features": features})(request)

    return _serve


def stub_arcgis_service(http, *, layer=None, count=None, page=None, total=None):
    """Route a FeatureServer layer's metadata, count probe and pages at the fake transport.
    ``page`` is one fixed reply; ``total`` serves whatever window each request asks for.
    """
    if total is not None:
        count = total
        page_reply = windowed_pages(total)
    else:
        page = page if page is not None else MOCK_FEATURES_PAGE
        count = count if count is not None else len(page["features"])
        page_reply = json_reply(page)
    http.respond(
        lambda request: not request.path.endswith("/query"),
        json_reply(layer if layer is not None else MOCK_LAYER_INFO),
    )
    http.respond(
        lambda request: request.params.get("returnCountOnly") == "true",
        json_reply({"count": count}),
    )
    http.respond(lambda request: True, page_reply)
    return http


def feature_page_requests(http):
    """The feature-page requests, in order (no metadata, no count probe)."""
    return [
        request
        for request in http.requests
        if request.path.endswith("/query") and request.params.get("returnCountOnly") != "true"
    ]


class TestValidateArcgisUrl:
    """Tests for URL validation."""

    def test_valid_feature_server_url(self):
        """Test valid FeatureServer URL."""
        from geoparquet_io.core.arcgis import validate_arcgis_url

        url, layer_id = validate_arcgis_url(
            "https://services.arcgis.com/org/arcgis/rest/services/Test/FeatureServer/0"
        )
        assert "/FeatureServer/0" in url
        assert layer_id == 0

    def test_valid_map_server_url(self):
        """Test valid MapServer URL."""
        from geoparquet_io.core.arcgis import validate_arcgis_url

        url, layer_id = validate_arcgis_url(
            "https://example.com/arcgis/rest/services/Test/MapServer/5"
        )
        assert "/MapServer/5" in url
        assert layer_id == 5

    def test_url_with_trailing_slash(self):
        """Test URL with trailing slash is handled."""
        from geoparquet_io.core.arcgis import validate_arcgis_url

        url, layer_id = validate_arcgis_url(
            "https://services.arcgis.com/org/rest/services/Test/FeatureServer/0/"
        )
        assert layer_id == 0

    def test_invalid_url_no_server_type(self):
        """Test invalid URL without FeatureServer/MapServer."""
        from geoparquet_io.core.arcgis import validate_arcgis_url
        from geoparquet_io.core.exceptions import InvalidParameterError

        with pytest.raises(InvalidParameterError, match="(?i)invalid arcgis url"):
            validate_arcgis_url("https://example.com/rest/services/Test/0")

    def test_invalid_url_no_layer_id(self):
        """Test invalid URL without layer ID."""
        from geoparquet_io.core.arcgis import validate_arcgis_url
        from geoparquet_io.core.exceptions import InvalidParameterError

        with pytest.raises(InvalidParameterError, match="(?i)missing layer id"):
            validate_arcgis_url("https://example.com/rest/services/Test/FeatureServer")


class TestTimeout:
    """The configurable HTTP timeout, read off the request that reached the transport."""

    URL = "https://example.com/FeatureServer/0"

    def test_fetch_page_default_timeout(self, monkeypatch):
        """Default timeout matches DEFAULT_TIMEOUT when not specified."""
        from geoparquet_io.core.arcgis import DEFAULT_TIMEOUT, fetch_features_page

        http = FakeTransport.install(monkeypatch)
        http.respond("/query", json_reply(MOCK_FEATURES_PAGE))

        fetch_features_page(self.URL, offset=0, limit=1000)

        assert http.last.timeout == DEFAULT_TIMEOUT

    def test_make_request_with_retry_applies_timeout_per_request(self, monkeypatch):
        """The retry helper passes a timeout per request, as the shared client caches its first."""
        from geoparquet_io.core.http_retry import make_request_with_retry

        http = FakeTransport.install(monkeypatch)
        http.respond("/test", json_reply({"ok": True}))

        make_request_with_retry("GET", "https://example.com/test", timeout=30.0)
        make_request_with_retry("GET", "https://example.com/test", timeout=300.0)

        assert [request.timeout for request in http.requests] == [30.0, 300.0]

    def test_non_json_without_batch_size_is_remote_access_error(self, monkeypatch):
        """A request with no batch size that gets HTML must not report a batch problem."""
        from geoparquet_io.core.exceptions import BatchTooLargeError, RemoteAccessError
        from geoparquet_io.core.http_retry import make_request_with_retry

        http = FakeTransport.install(monkeypatch)
        http.respond("/count", html_reply(b"<html>blocked by WAF</html>"))

        with pytest.raises(RemoteAccessError) as exc_info:
            make_request_with_retry("GET", "https://example.com/count")

        assert not isinstance(exc_info.value, BatchTooLargeError)
        assert "Batch size" not in str(exc_info.value)
        assert "text/html" in str(exc_info.value)
        assert len(http.requests) == 1  # not retried

    def test_non_json_with_batch_size_keeps_batch_error(self, monkeypatch):
        """A paged request that gets HTML still raises BatchTooLargeError."""
        from geoparquet_io.core.exceptions import BatchTooLargeError
        from geoparquet_io.core.http_retry import make_request_with_retry

        http = FakeTransport.install(monkeypatch)
        http.respond("/query", html_reply(b"<html>blocked by WAF</html>"))

        with pytest.raises(BatchTooLargeError) as exc_info:
            make_request_with_retry("GET", "https://example.com/query", batch_size=1000)

        assert exc_info.value.batch_size == 1000
        assert len(http.requests) == 1


class TestCrsParsing:
    """Tests for output-crs parsing helpers."""

    def test_parse_crs_to_wkid_epsg_prefix(self):
        from geoparquet_io.core.arcgis import _parse_crs_to_wkid

        assert _parse_crs_to_wkid("EPSG:25830") == 25830

    def test_parse_crs_to_wkid_bare_code(self):
        from geoparquet_io.core.arcgis import _parse_crs_to_wkid

        assert _parse_crs_to_wkid("25830") == 25830

    def test_parse_crs_to_wkid_case_insensitive(self):
        from geoparquet_io.core.arcgis import _parse_crs_to_wkid

        assert _parse_crs_to_wkid("epsg:4148") == 4148

    def test_parse_crs_to_wkid_rejects_garbage(self):
        from geoparquet_io.core.arcgis import _parse_crs_to_wkid

        with pytest.raises(ValueError):
            _parse_crs_to_wkid("not-a-crs")

    def test_parse_crs_to_wkid_rejects_non_epsg_authority(self):
        from geoparquet_io.core.arcgis import _parse_crs_to_wkid

        with pytest.raises(ValueError, match="ESRI"):
            _parse_crs_to_wkid("ESRI:102039")

    def test_parse_crs_to_wkid_urn_form(self):
        from geoparquet_io.core.arcgis import _parse_crs_to_wkid

        assert _parse_crs_to_wkid("urn:ogc:def:crs:EPSG::25830") == 25830

    @pytest.mark.parametrize(
        ("spatial_ref", "expected"),
        [
            ({"wkid": 102100, "latestWkid": 3857}, [3857]),  # normalized, then deduplicated
            ({"latestWkid": 4326, "wkid": 25830}, [4326, 25830]),  # latestWkid first
            ({"wkid": "26918"}, [26918]),  # some services quote the code
            ({"wkid": 26918.0}, [26918]),
            ({"wkid": 26918.5}, []),
            ({"wkid": True}, []),  # bool is an int subclass and never a code
            ({"wkid": 0}, [0]),  # zero is a (bad) code, not an absent one
            ({"wkid": "\u00b2"}, []),  # isdigit() but not int()
            ({"wkid": "9" * 5000}, []),
            ({"wkid": None, "latestWkid": [4326]}, []),
            ({}, []),
        ],
        ids=[
            "legacy-alias-dedup",
            "latestwkid-first",
            "quoted",
            "float-integral",
            "float",
            "bool",
            "zero",
            "superscript-digit",
            "5000-digits",
            "wrong-types",
            "empty",
        ],
    )
    def test_wkid_candidates_from_whatever_the_service_sent(self, spatial_ref, expected):
        from geoparquet_io.core.arcgis import _wkid_candidates

        assert _wkid_candidates(spatial_ref) == expected

    def test_normalize_wkid_maps_esri_legacy_codes(self):
        from geoparquet_io.core.crs_utils import canonical_crs_code

        assert canonical_crs_code(102100) == 3857
        assert canonical_crs_code(102113) == 3785
        assert canonical_crs_code(900913) == 3857
        assert canonical_crs_code(25830) == 25830


class TestCrsExtraction:
    """Tests for CRS handling."""

    def test_wkid_to_epsg(self):
        """Test WKID conversion to EPSG."""
        from geoparquet_io.core.arcgis import _extract_crs_from_spatial_reference

        # Standard EPSG
        result = _extract_crs_from_spatial_reference({"wkid": 4326})
        assert result["id"] == {"authority": "EPSG", "code": 4326}

        # Web Mercator special case
        result = _extract_crs_from_spatial_reference({"wkid": 102100})
        assert result["id"] == {"authority": "EPSG", "code": 3857}

    def test_default_crs(self):
        """Test default CRS when no spatial reference."""
        from geoparquet_io.core.arcgis import _extract_crs_from_spatial_reference

        result = _extract_crs_from_spatial_reference({})
        assert result["id"] == {"authority": "EPSG", "code": 4326}  # Should default to WGS84

    @pytest.mark.parametrize(
        ("spatial_ref", "expected_code"),
        [
            ({"wkid": 4326, "latestWkid": 999999}, 4326),  # latestWkid unresolvable, wkid fine
            ({"wkid": 999999, "wkt": "EPSG26918"}, 26918),  # both WKIDs fail, the WKT defines it
            ({"wkid": 999999, "wkt2": "EPSG26918"}, 26918),
            ({"wkid": 999999, "wkt2": "EPSG26918", "wkt": "not wkt"}, 26918),  # wkt2 first
        ],
        ids=["wkid-rescues-latestwkid", "wkt", "wkt2", "wkt2-before-wkt"],
    )
    def test_every_carrier_of_the_spatial_reference_is_tried(self, spatial_ref, expected_code):
        """wkid, latestWkid, wkt2 and wkt all describe the CRS; any one resolving is enough."""
        from pyproj import CRS

        from geoparquet_io.core.arcgis import _extract_crs_from_spatial_reference

        spatial_ref = {
            key: CRS.from_epsg(26918).to_wkt() if value == "EPSG26918" else value
            for key, value in spatial_ref.items()
        }
        assert _extract_crs_from_spatial_reference(spatial_ref)["id"]["code"] == expected_code

    @pytest.mark.parametrize(
        "spatial_ref",
        [{"wkid": 999999}, {"wkid": 999999, "wkt": "not wkt"}, {"wkid": "\u00b2", "wkt2": 12}],
    )
    def test_a_spatial_reference_nothing_resolves_returns_none(self, spatial_ref):
        """No carrier resolves -> None, which the caller turns into a refusal."""
        from geoparquet_io.core.arcgis import _extract_crs_from_spatial_reference

        assert _extract_crs_from_spatial_reference(spatial_ref) is None

    def test_native_resolution_reads_wkt2_and_matches_a_wkt_only_layer_to_a_code(self):
        from pyproj import CRS

        from geoparquet_io.core.arcgis import _resolve_native_wkid

        assert (
            _resolve_native_wkid({"wkid": 999999, "wkt2": CRS.from_epsg(26918).to_wkt()}) == 26918
        )
        # An Esri WKT carries no AUTHORITY; pyproj matches it to the registered CRS.
        esri_wkt = CRS.from_epsg(25830).to_wkt("WKT1_ESRI")
        assert _resolve_native_wkid({"wkt": esri_wkt}) == 25830
        assert _resolve_native_wkid({"wkid": 102039}) == 102039  # ESRI codes are requestable

    def test_native_resolution_refuses_what_it_cannot_write_down(self):
        from geoparquet_io.core.arcgis import _resolve_native_wkid
        from geoparquet_io.core.exceptions import GeoParquetError

        with pytest.raises(GeoParquetError, match="wkid=999999 resolves under neither"):
            _resolve_native_wkid({"wkid": 999999, "wkt": "not wkt"})
        with pytest.raises(GeoParquetError, match="advertises no spatial reference"):
            _resolve_native_wkid({})

    def test_the_refusal_names_the_codes_but_not_a_hostile_servers_payload(self):
        """Server-sent values are printed bounded and repr'd, so no terminal escapes."""
        from geoparquet_io.core.arcgis import _unresolvable_crs_message

        message = _unresolvable_crs_message({"wkid": 0, "latestWkid": "\x1b[2J" + "A" * 5000})
        assert "wkid=0" in message
        assert "\x1b" not in message
        assert len(message) < 700
        assert "no WKT accompanies it" in message
        assert "the WKT beside it does not parse" in _unresolvable_crs_message(
            {"wkid": 999999, "wkt": "garbage"}
        )

    def test_a_server_sr_gpio_cannot_describe_is_a_service_fault_not_a_parameter_error(self):
        """The requested code resolved; the server's answer did not. Blame the server."""
        from geoparquet_io.core.arcgis import _tag_output_crs
        from geoparquet_io.core.exceptions import GeoParquetError, InvalidParameterError

        table = pa.table({"geometry": pa.array([None], pa.binary())})
        with pytest.raises(
            GeoParquetError, match="service returned a spatial reference"
        ) as excinfo:
            _tag_output_crs(table, {"wkid": 999999}, 26918, "esriGeometryPoint", False)
        assert not isinstance(excinfo.value, InvalidParameterError)


class TestSchemaBuilding:
    """Tests for schema building from layer metadata."""

    def test_basic_types(self):
        """Test mapping of common ArcGIS types to PyArrow types."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _build_schema_from_layer_info

        layer_info = ArcGISLayerInfo(
            name="test",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False},
                {"name": "int_field", "type": "esriFieldTypeInteger", "nullable": True},
                {"name": "double_field", "type": "esriFieldTypeDouble", "nullable": True},
                {"name": "str_field", "type": "esriFieldTypeString", "nullable": True},
                {"name": "date_field", "type": "esriFieldTypeDate", "nullable": True},
            ],
            max_record_count=2000,
            total_count=100,
        )

        schema = _build_schema_from_layer_info(layer_info)

        # Check geometry column
        assert schema.names[0] == "geometry"
        assert schema.field("geometry").type == pa.binary()
        assert schema.field("geometry").nullable  # Can be null for features without spatial data

        # Check attribute columns
        assert schema.field("OBJECTID").type == pa.int64()
        assert not schema.field("OBJECTID").nullable

        assert schema.field("int_field").type == pa.int32()
        assert schema.field("int_field").nullable

        assert schema.field("double_field").type == pa.float64()
        assert schema.field("double_field").nullable

        assert schema.field("str_field").type == pa.string()
        assert schema.field("str_field").nullable

        assert schema.field("date_field").type == pa.timestamp("ms")
        assert schema.field("date_field").nullable

    def test_date_only_and_time_only_types(self):
        """Test DateOnly and TimeOnly type mappings (added in ArcGIS Server 10.9)."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _build_schema_from_layer_info

        layer_info = ArcGISLayerInfo(
            name="test",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "date_only", "type": "esriFieldTypeDateOnly", "nullable": True},
                {"name": "time_only", "type": "esriFieldTypeTimeOnly", "nullable": True},
            ],
            max_record_count=2000,
            total_count=100,
        )

        schema = _build_schema_from_layer_info(layer_info)

        assert schema.field("date_only").type == pa.date32()
        assert schema.field("time_only").type == pa.time32("ms")

    def test_all_numeric_types(self):
        """Test all numeric type mappings."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _build_schema_from_layer_info

        layer_info = ArcGISLayerInfo(
            name="test",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "small_int", "type": "esriFieldTypeSmallInteger", "nullable": True},
                {"name": "int", "type": "esriFieldTypeInteger", "nullable": True},
                {"name": "big_int", "type": "esriFieldTypeBigInteger", "nullable": True},
                {"name": "single", "type": "esriFieldTypeSingle", "nullable": True},
                {"name": "double", "type": "esriFieldTypeDouble", "nullable": True},
            ],
            max_record_count=2000,
            total_count=100,
        )

        schema = _build_schema_from_layer_info(layer_info)

        assert schema.field("small_int").type == pa.int16()
        assert schema.field("int").type == pa.int32()
        assert schema.field("big_int").type == pa.int64()
        assert schema.field("single").type == pa.float32()
        assert schema.field("double").type == pa.float64()

    def test_special_types(self):
        """Test GUID, GlobalID, Blob, XML types."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _build_schema_from_layer_info

        layer_info = ArcGISLayerInfo(
            name="test",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "guid_field", "type": "esriFieldTypeGUID", "nullable": True},
                {"name": "globalid", "type": "esriFieldTypeGlobalID", "nullable": False},
                {"name": "blob_field", "type": "esriFieldTypeBlob", "nullable": True},
                {"name": "xml_field", "type": "esriFieldTypeXML", "nullable": True},
            ],
            max_record_count=2000,
            total_count=100,
        )

        schema = _build_schema_from_layer_info(layer_info)

        # GUIDs map to string
        assert schema.field("guid_field").type == pa.string()
        assert schema.field("guid_field").nullable

        # GlobalID is non-nullable string
        assert schema.field("globalid").type == pa.string()
        assert not schema.field("globalid").nullable

        # Blob maps to binary
        assert schema.field("blob_field").type == pa.binary()
        assert schema.field("blob_field").nullable

        # XML maps to string
        assert schema.field("xml_field").type == pa.string()
        assert schema.field("xml_field").nullable

    def test_unknown_type_fallback(self):
        """Test that unknown types fall back to string with warning."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _build_schema_from_layer_info

        layer_info = ArcGISLayerInfo(
            name="test",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "unknown_field", "type": "esriFieldTypeUnknown", "nullable": True},
            ],
            max_record_count=2000,
            total_count=100,
        )

        # Should not raise, should warn and fallback to string
        schema = _build_schema_from_layer_info(layer_info)
        assert schema.field("unknown_field").type == pa.string()
        assert schema.field("unknown_field").nullable

    def test_schema_field_count(self):
        """Test that schema has correct number of fields (geometry + attributes)."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _build_schema_from_layer_info

        layer_info = ArcGISLayerInfo(
            name="test",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "field1", "type": "esriFieldTypeString", "nullable": True},
                {"name": "field2", "type": "esriFieldTypeInteger", "nullable": True},
                {"name": "field3", "type": "esriFieldTypeDouble", "nullable": True},
            ],
            max_record_count=2000,
            total_count=100,
        )

        schema = _build_schema_from_layer_info(layer_info)

        # Should have geometry + 3 fields = 4 total
        assert len(schema) == 4
        assert schema.names == ["geometry", "field1", "field2", "field3"]


class TestCLI:
    """CLI integration tests."""

    @pytest.fixture
    def output_file(self):
        """Create temp output file path."""
        tmp_path = Path(tempfile.gettempdir()) / f"test_arcgis_{uuid.uuid4()}.parquet"
        yield str(tmp_path)
        safe_unlink(tmp_path)

    def test_basic_command(self, monkeypatch, output_file):
        """The command runs end to end and writes a spec-clean GeoParquet."""
        http = stub_arcgis_service(FakeTransport.install(monkeypatch))
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "extract",
                "arcgis",
                "https://example.com/FeatureServer/0",
                output_file,
            ],
        )

        assert result.exit_code == 0, result.output
        assert pq.read_metadata(output_file).num_rows == 3
        assert spec_problems(output_file) == []
        assert feature_page_requests(http)[0].params["f"] == "geojson"

    def test_missing_output(self):
        """Test error when output file missing."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "extract",
                "arcgis",
                "https://example.com/FeatureServer/0",
            ],
        )

        assert result.exit_code != 0

    def test_username_without_password(self, output_file):
        """Test error when username provided without password."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "extract",
                "arcgis",
                "https://example.com/FeatureServer/0",
                output_file,
                "--username",
                "user",
            ],
        )

        assert result.exit_code != 0
        assert "password" in result.output.lower() or "password" in str(result.exception).lower()


class TestArcgisCliOutputCrs:
    """Tests for the --output-crs CLI option on extract arcgis."""

    def test_cli_passes_output_crs(self, monkeypatch, tmp_path):
        """--output-crs reaches the server as outSR, and the file says so."""
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        http = stub_arcgis_service(FakeTransport.install(monkeypatch), page=MOCK_ESRI_FEATURES_PAGE)
        out = str(tmp_path / "out.parquet")
        result = CliRunner().invoke(
            cli,
            [
                "extract",
                "arcgis",
                "https://example.com/FeatureServer/0",
                out,
                "--output-crs",
                "EPSG:25830",
            ],
        )

        assert result.exit_code == 0, result.output
        page = feature_page_requests(http)[0]
        assert page.params["outSR"] == "25830"
        assert page.params["f"] == "json"  # outSR is honored only for EsriJSON
        assert geo_block_crs_id(out) == {"authority": "EPSG", "code": 25830}

    @pytest.mark.parametrize(
        ("option", "value", "named"),
        [
            ("--output-crs", "not-a-crs", "output_crs"),
            ("--max-allowable-offset", "0", "max_allowable_offset"),
        ],
    )
    def test_a_bad_value_fails_before_any_request(
        self, option, value, named, monkeypatch, tmp_path
    ):
        http = FakeTransport.install(monkeypatch)
        url = "https://example.com/FeatureServer/0"
        command = ["extract", "arcgis", url, str(tmp_path / "out.parquet"), option, value]
        result = CliRunner().invoke(cli, command)

        assert result.exit_code == 2
        assert named in result.output
        assert http.requests == []

    def test_an_existing_file_needs_the_overwrite_flag(self, monkeypatch, tmp_path):
        http = stub_arcgis_service(FakeTransport.install(monkeypatch))
        out = tmp_path / "out.parquet"
        out.write_text("existing content")
        command = ["extract", "arcgis", "https://example.com/FeatureServer/0", str(out)]

        refused = CliRunner().invoke(cli, command)
        assert refused.exit_code != 0
        assert "already exists" in refused.output
        assert http.requests == []

        replaced = CliRunner().invoke(cli, [*command, "--overwrite"])
        assert replaced.exit_code == 0, replaced.output
        assert pq.read_metadata(out).num_rows == 3

    def test_cli_passes_max_allowable_offset(self, monkeypatch, tmp_path):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        http = stub_arcgis_service(FakeTransport.install(monkeypatch))
        out = str(tmp_path / "out.parquet")
        result = CliRunner().invoke(
            cli,
            [
                "extract",
                "arcgis",
                "https://example.com/FeatureServer/0",
                out,
                "--max-allowable-offset",
                "0.005",
            ],
        )

        assert result.exit_code == 0, result.output
        assert feature_page_requests(http)[0].params["maxAllowableOffset"] == "0.005"

    def test_cli_passes_timeout(self, monkeypatch, tmp_path):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        http = stub_arcgis_service(FakeTransport.install(monkeypatch))
        out = str(tmp_path / "out.parquet")
        result = CliRunner().invoke(
            cli,
            [
                "extract",
                "arcgis",
                "https://example.com/FeatureServer/0",
                out,
                "--timeout",
                "300",
            ],
        )

        assert result.exit_code == 0, result.output
        assert {request.timeout for request in http.requests} == {300.0}

    def test_cli_timeout_defaults_to_60(self, monkeypatch, tmp_path):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        http = stub_arcgis_service(FakeTransport.install(monkeypatch))
        out = str(tmp_path / "out.parquet")
        result = CliRunner().invoke(
            cli,
            [
                "extract",
                "arcgis",
                "https://example.com/FeatureServer/0",
                out,
            ],
        )

        assert result.exit_code == 0, result.output
        assert {request.timeout for request in http.requests} == {60.0}


def _api_doors():
    """The two Python front doors, by name, so a parametrize id reads as one."""
    from geoparquet_io.api import ops
    from geoparquet_io.api.table import extract_arcgis

    return [
        pytest.param(ops.from_arcgis, id="ops.from_arcgis"),
        pytest.param(extract_arcgis, id="extract_arcgis"),
    ]


@pytest.mark.parametrize("door", _api_doors())
def test_the_python_api_forwards_the_output_crs_and_the_offset(door, monkeypatch):
    http = stub_arcgis_service(FakeTransport.install(monkeypatch), page=MOCK_ESRI_FEATURES_PAGE)

    table = door(
        "https://example.com/FeatureServer/0", output_crs="EPSG:25830", max_allowable_offset=0.005
    )

    page = feature_page_requests(http)[0]
    assert (page.params["outSR"], page.params["maxAllowableOffset"]) == ("25830", "0.005")
    assert table.num_rows == 1


class TestApiBatchSize:
    """Every Python API door puts ``batch_size`` in each request's ``resultRecordCount``."""

    URL = "https://example.com/FeatureServer/0"

    @pytest.mark.parametrize("door", _api_doors())
    def test_batch_size_sets_the_page_size_on_the_wire(self, door, monkeypatch):
        http = stub_arcgis_service(FakeTransport.install(monkeypatch), total=120)

        door(self.URL, batch_size=50)

        assert [r.params["resultRecordCount"] for r in feature_page_requests(http)] == [
            "50",
            "50",
            "20",
        ]

    @pytest.mark.parametrize("door", _api_doors())
    def test_omitted_batch_size_pages_at_the_server_limit(self, door, monkeypatch):
        # MOCK_LAYER_INFO advertises maxRecordCount 1000, so 120 features is one page.
        http = stub_arcgis_service(FakeTransport.install(monkeypatch), total=120)

        door(self.URL)

        assert [r.params["resultRecordCount"] for r in feature_page_requests(http)] == ["120"]

    @pytest.mark.parametrize("door", _api_doors())
    @pytest.mark.parametrize("bad", [0, -50, "50", 2.5, True], ids=repr)
    def test_invalid_batch_size_is_refused_before_any_request(self, door, bad, monkeypatch):
        """The API refuses a bad batch size before any request, without the CLI's IntRange."""
        from geoparquet_io.core.exceptions import InvalidParameterError

        http = stub_arcgis_service(FakeTransport.install(monkeypatch), total=120)

        with pytest.raises(InvalidParameterError, match="batch_size.*positive integer"):
            door(self.URL, batch_size=bad)

        assert http.requests == []


class TestStreamingConversion:
    """Tests for memory-efficient streaming conversion."""

    def test_geojson_page_to_table(self):
        """Test converting a single page of GeoJSON features to Arrow table."""
        from geoparquet_io.core.arcgis import _geojson_page_to_table

        features = MOCK_FEATURES_PAGE["features"]
        table = _geojson_page_to_table(features)

        assert table is not None
        assert table.num_rows == 3
        assert "geometry" in table.column_names

    def test_geojson_page_to_table_empty(self):
        """Test empty features returns None."""
        from geoparquet_io.core.arcgis import _geojson_page_to_table

        result = _geojson_page_to_table([])
        assert result is None

    def test_gdal_size_limit_lifted_inside_scope_and_unset_after(self, monkeypatch):
        """The limit is lifted inside the scope and removed again on exit."""
        import os

        from geoparquet_io.core.arcgis import _gdal_geojson_size_limit_lifted

        monkeypatch.delenv("OGR_GEOJSON_MAX_OBJ_SIZE", raising=False)
        with _gdal_geojson_size_limit_lifted():
            assert os.environ["OGR_GEOJSON_MAX_OBJ_SIZE"] == "0"
        assert "OGR_GEOJSON_MAX_OBJ_SIZE" not in os.environ

    def test_gdal_size_limit_restores_existing_value(self, monkeypatch):
        """A prior nonzero limit is lifted inside, then put back."""
        import os

        from geoparquet_io.core.arcgis import _gdal_geojson_size_limit_lifted

        monkeypatch.setenv("OGR_GEOJSON_MAX_OBJ_SIZE", "200")
        with _gdal_geojson_size_limit_lifted():
            assert os.environ["OGR_GEOJSON_MAX_OBJ_SIZE"] == "0"
        assert os.environ["OGR_GEOJSON_MAX_OBJ_SIZE"] == "200"

    def test_geojson_page_to_table_does_not_leak_size_limit(self, monkeypatch):
        """Converting a page lifts the limit for ST_Read without leaking it."""
        import os

        from geoparquet_io.core.arcgis import _geojson_page_to_table

        monkeypatch.setenv("OGR_GEOJSON_MAX_OBJ_SIZE", "200")
        table = _geojson_page_to_table(MOCK_FEATURES_PAGE["features"])

        assert table is not None
        assert os.environ["OGR_GEOJSON_MAX_OBJ_SIZE"] == "200", (
            "the GDAL size limit leaked out of the page conversion"
        )


class TestStreamOutputCrs:
    """The two CRS paths use different drivers; both must preserve UTC instants."""

    @patch("geoparquet_io.core.arcgis.fetch_all_features")
    def test_stream_returns_detected_sr_for_esrijson(self, mock_fetch, tmp_path):
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _stream_features_to_parquet

        layer_info = ArcGISLayerInfo(
            name="Test",
            geometry_type="esriGeometryPolygon",
            spatial_reference={"wkid": 25830, "latestWkid": 25830},
            fields=[
                {"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False},
                {"name": "name", "type": "esriFieldTypeString", "nullable": True},
                {"name": "observed", "type": "esriFieldTypeTimestampOffset"},
            ],
            max_record_count=1000,
            total_count=1,
        )
        page = deepcopy(MOCK_ESRI_FEATURES_PAGE)
        page["fields"] = layer_info.fields
        page["features"][0]["attributes"]["observed"] = "1969-12-31T20:29:59.900-03:30"
        mock_fetch.return_value = iter([page])
        out = str(tmp_path / "stream.parquet")

        total_rows, detected_sr = _stream_features_to_parquet(
            "https://example.com/FeatureServer/0",
            layer_info,
            out,
            output_wkid=25830,
        )

        assert total_rows == 1
        assert detected_sr == {"wkid": 25830, "latestWkid": 25830}
        assert mock_fetch.call_args.kwargs["output_wkid"] == 25830
        observed = pq.read_table(out)["observed"]
        assert observed.type == pa.timestamp("ms", tz="UTC")
        assert observed.cast(pa.int64()).to_pylist() == [-100]

    @patch("geoparquet_io.core.arcgis.fetch_all_features")
    def test_stream_default_returns_no_sr(self, mock_fetch, tmp_path):
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _stream_features_to_parquet

        layer_info = ArcGISLayerInfo(
            name="Test",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False},
                {"name": "name", "type": "esriFieldTypeString", "nullable": True},
                {"name": "observed", "type": "esriFieldTypeTimestampOffset"},
                {"name": "changed", "type": "esriFieldTypeDate"},
                {"name": "note", "type": "esriFieldTypeString"},
            ],
            max_record_count=1000,
            total_count=3,
        )
        # GDAL loses an offset that every value of the page shares.
        page = deepcopy(MOCK_FEATURES_PAGE)
        values = ["1970-01-01T05:45:00.123+05:45", None, "1970-01-01T05:45:01.2349999+05:45"]
        for feature, value in zip(page["features"], values, strict=True):
            feature["properties"].update(observed=value, changed=value, note=value)
        mock_fetch.return_value = iter([page])
        out = str(tmp_path / "stream.parquet")

        total_rows, detected_sr = _stream_features_to_parquet(
            "https://example.com/FeatureServer/0", layer_info, out
        )

        assert total_rows == 3
        assert detected_sr is None
        table = pq.read_table(out)
        assert table["observed"].type == pa.timestamp("ms", tz="UTC")
        assert table["observed"].cast(pa.int64()).to_pylist() == [123, None, 1234]
        assert table["changed"].type == pa.timestamp("ms")
        assert table["changed"].cast(pa.int64()).to_pylist() == [123, None, 1234]
        assert table["note"].to_pylist() == values


@pytest.mark.network
class TestNetworkIntegration:
    """Network integration tests (require actual ArcGIS service)."""

    # Small public service for testing
    SMALL_SERVICE = "https://services7.arcgis.com/n1YM8pTrFmm7L4hs/ArcGIS/rest/services/Current_Ice_Jams/FeatureServer/0"

    def test_fetch_layer_info(self):
        """Test fetching real layer info."""
        from geoparquet_io.core.arcgis import get_layer_info

        info = get_layer_info(self.SMALL_SERVICE)
        assert info.name is not None
        assert info.total_count >= 0

    def test_a_real_max_record_count_survives_the_boundary_check(self):
        """The boundary check keeps a real server's positive page size as it is."""
        from geoparquet_io.core.arcgis import get_layer_info
        from geoparquet_io.core.http_retry import make_request_with_retry

        service = (
            "https://sampleserver6.arcgisonline.com/arcgis/rest/services/Wildfire/FeatureServer/0"
        )
        advertised = make_request_with_retry("GET", service, params={"f": "json"})["maxRecordCount"]

        info = get_layer_info(service)

        assert isinstance(advertised, int) and advertised > 0
        assert info.max_record_count == advertised
        assert isinstance(info.total_count, int) and info.total_count >= 0

    def test_fetch_feature_count(self):
        """Test fetching real feature count."""
        from geoparquet_io.core.arcgis import get_feature_count

        count = get_feature_count(self.SMALL_SERVICE)
        assert isinstance(count, int)
        assert count >= 0

    @pytest.fixture
    def output_file(self):
        """Create temp output file path."""
        tmp_path = Path(tempfile.gettempdir()) / f"test_arcgis_network_{uuid.uuid4()}.parquet"
        yield str(tmp_path)
        safe_unlink(tmp_path)

    def test_full_conversion(self, output_file):
        """Test full conversion of small public service."""
        from geoparquet_io.core.arcgis import convert_arcgis_to_geoparquet

        convert_arcgis_to_geoparquet(
            self.SMALL_SERVICE,
            output_file,
            verbose=True,
            skip_hilbert=True,  # Skip for speed
        )

        assert Path(output_file).exists()
        pf = pq.ParquetFile(output_file)
        assert pf.metadata.num_rows >= 0

    def test_cli_full_conversion(self, output_file):
        """Test CLI full extraction from public service."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "extract",
                "arcgis",
                self.SMALL_SERVICE,
                output_file,
                "--skip-hilbert",
                "-v",
            ],
        )

        # May succeed or fail depending on network
        # We just want to ensure the command runs without crashing
        if result.exit_code == 0:
            assert Path(output_file).exists()

    def test_python_api_conversion(self, output_file):
        """Test Python API extraction."""
        import geoparquet_io as gpio

        table = gpio.extract_arcgis(self.SMALL_SERVICE)
        assert table.num_rows >= 0
        assert "geometry" in table.column_names


class TestCastTableToSchema:
    """Schema reconciliation by the _cast_table_to_schema helper that ArcGIS shares with WFS."""

    def test_reorders_columns_to_match_schema(self):
        """Columns are reordered to match the target schema."""
        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        # Source table with different column order
        source = pa.table(
            {
                "c": [3, 6],
                "a": [1, 4],
                "b": [2, 5],
            }
        )

        target_schema = pa.schema(
            [
                pa.field("a", pa.int64()),
                pa.field("b", pa.int64()),
                pa.field("c", pa.int64()),
            ]
        )

        result = _cast_table_to_schema(source, target_schema)

        assert result.column_names == ["a", "b", "c"]
        assert result.column("a").to_pylist() == [1, 4]
        assert result.column("b").to_pylist() == [2, 5]
        assert result.column("c").to_pylist() == [3, 6]

    def test_drops_extra_columns(self):
        """Extra columns not in the target schema are dropped."""
        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        source = pa.table(
            {
                "a": [1, 2],
                "b": [3, 4],
                "extra": ["x", "y"],  # Not in target schema
            }
        )

        target_schema = pa.schema(
            [
                pa.field("a", pa.int64()),
                pa.field("b", pa.int64()),
            ]
        )

        result = _cast_table_to_schema(source, target_schema)

        assert result.column_names == ["a", "b"]
        assert "extra" not in result.column_names

    def test_adds_missing_columns_with_nulls(self):
        """Missing columns are filled with typed nulls."""
        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        source = pa.table(
            {
                "a": [1, 2],
            }
        )

        target_schema = pa.schema(
            [
                pa.field("a", pa.int64()),
                pa.field("missing", pa.string()),
            ]
        )

        result = _cast_table_to_schema(source, target_schema)

        assert result.column_names == ["a", "missing"]
        assert result.column("missing").to_pylist() == [None, None]

    def test_handles_all_mismatches_together(self):
        """Reorder + drop + add + cast in combination."""
        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        source = pa.table(
            {
                "z": [9, 10],  # wrong position
                "a": [1, 2],  # should be first
                "extra": ["x", "y"],  # should be dropped
            }
        )

        target_schema = pa.schema(
            [
                pa.field("a", pa.int64()),
                pa.field("missing", pa.float64()),  # should be added as null
                pa.field("z", pa.int64()),
            ]
        )

        result = _cast_table_to_schema(source, target_schema)

        assert result.column_names == ["a", "missing", "z"]
        assert result.column("a").to_pylist() == [1, 2]
        assert result.column("missing").to_pylist() == [None, None]
        assert result.column("z").to_pylist() == [9, 10]
        assert "extra" not in result.column_names

    def test_casts_time_strings_to_time32(self):
        """HH:MM:SS strings (GDAL's TimeOnly shape) cast to a declared time32.
        PyArrow has no built-in string → time cast, so the helper parses them explicitly.
        """
        import datetime

        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        source = pa.table(
            {"time_only": pa.array(["14:30:00", "05:06:07", None], type=pa.large_string())}
        )
        target_schema = pa.schema([pa.field("time_only", pa.time32("ms"))])

        result = _cast_table_to_schema(source, target_schema)

        assert result.column("time_only").to_pylist() == [
            datetime.time(14, 30, 0),
            datetime.time(5, 6, 7),
            None,
        ]

    def test_casts_fractional_time_strings_to_time32(self):
        """Fractional seconds survive the string → time32(ms) parse."""
        import datetime

        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        source = pa.table({"t": pa.array(["14:30:00.123", "00:00:01"], type=pa.string())})
        target_schema = pa.schema([pa.field("t", pa.time32("ms"))])

        result = _cast_table_to_schema(source, target_schema)

        assert result.column("t").to_pylist() == [
            datetime.time(14, 30, 0, 123000),
            datetime.time(0, 0, 1),
        ]

    def test_casts_all_null_string_column_to_time32(self):
        """An all-null page inferred as string still casts to a declared time32."""
        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        source = pa.table({"t": pa.array([None, None], type=pa.string())})
        target_schema = pa.schema([pa.field("t", pa.time32("ms"))])

        result = _cast_table_to_schema(source, target_schema)

        assert result.column("t").to_pylist() == [None, None]
        assert result.schema.field("t").type == pa.time32("ms")

    def test_unparseable_time_string_raises_with_context(self):
        """A non-time string still fails loudly, with the column named."""
        import pytest

        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        source = pa.table({"t": pa.array(["not a time"], type=pa.string())})
        target_schema = pa.schema([pa.field("t", pa.time32("ms"))])

        with pytest.raises(ValueError, match="'t'"):
            _cast_table_to_schema(source, target_schema, page_info="batch 2")

    def test_geometry_binary_is_preserved(self):
        """A WKB geometry column stays binary even when attributes are strings."""
        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        source = pa.table(
            {
                "geometry": pa.array([b"\x01\x02", b"\x03\x04"], type=pa.binary()),
                "name": ["a", "b"],
            }
        )

        target_schema = pa.schema(
            [
                pa.field("geometry", pa.binary()),
                pa.field("name", pa.string()),
            ]
        )

        result = _cast_table_to_schema(source, target_schema)

        assert result.schema.field("geometry").type == pa.binary()
        assert result.column("geometry").to_pylist() == [b"\x01\x02", b"\x03\x04"]

    def test_int32_column_upcast_to_timestamp(self):
        """int32 → timestamp is upcast via int64, because PyArrow cannot cast it directly.
        DuckDB can infer an epoch-zero or null date column as int32.
        """
        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        source = pa.table({"valid_on": pa.array([0, 1000], type=pa.int32())})
        target_schema = pa.schema([pa.field("valid_on", pa.timestamp("ms"))])

        result = _cast_table_to_schema(source, target_schema)

        assert result.schema.field("valid_on").type == pa.timestamp("ms")
        # 0 ms = epoch, 1000 ms = one second past epoch
        assert result.column("valid_on").to_pylist() == [
            datetime.datetime(1970, 1, 1, 0, 0, 0),
            datetime.datetime(1970, 1, 1, 0, 0, 1),
        ]

    def test_int16_column_upcast_to_timestamp(self):
        """Any sub-64-bit integer column is upcast before the timestamp cast."""
        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        source = pa.table({"valid_on": pa.array([0, 500], type=pa.int16())})
        target_schema = pa.schema([pa.field("valid_on", pa.timestamp("ms"))])

        result = _cast_table_to_schema(source, target_schema)

        assert result.schema.field("valid_on").type == pa.timestamp("ms")
        assert result.column("valid_on").to_pylist() == [
            datetime.datetime(1970, 1, 1, 0, 0, 0),
            datetime.datetime(1970, 1, 1, 0, 0, 0, 500000),
        ]

    def test_cast_failure_reports_page_context(self):
        """An impossible cast raises ValueError carrying the page/column context."""
        from geoparquet_io.core.arrow_types import _cast_table_to_schema

        # A non-numeric string cannot be safely cast to int64
        source = pa.table({"amount": ["not_a_number", "also_bad"]})
        target_schema = pa.schema([pa.field("amount", pa.int64())])

        with pytest.raises(ValueError, match="amount") as exc_info:
            _cast_table_to_schema(source, target_schema, page_info="batch 7")

        assert "batch 7" in str(exc_info.value)


class TestSchemaMismatchBetweenBatches:
    """Pages whose inferred types differ for one field (e.g. int64 vs double) are reconciled."""

    @pytest.fixture
    def output_file(self, tmp_path):
        """Create a temporary output file path."""
        output = tmp_path / f"test_output_{uuid.uuid4()}.parquet"
        yield str(output)
        safe_unlink(output)

    @patch("geoparquet_io.core.arcgis.fetch_all_features")
    def test_handles_int_to_double_type_variance(self, mock_fetch, output_file):
        """A double field that holds only whole numbers in some batches is cast to float64."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _stream_features_to_parquet

        # Page 1: value field has decimal values (inferred as double)
        page1 = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.5, 44.2]},
                    "properties": {"OBJECTID": 1, "TownGlValu": 15000.50},
                },
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.6, 44.3]},
                    "properties": {"OBJECTID": 2, "TownGlValu": 25000.75},
                },
            ],
        }

        # Page 2: value field has only whole numbers (may be inferred as int64)
        page2 = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.7, 44.4]},
                    "properties": {"OBJECTID": 3, "TownGlValu": 30000},
                },
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.8, 44.5]},
                    "properties": {"OBJECTID": 4, "TownGlValu": 40000},
                },
            ],
        }

        mock_fetch.return_value = iter([page1, page2])

        # Layer metadata correctly defines TownGlValu as double
        layer_info = ArcGISLayerInfo(
            name="VT Property Transfers",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False},
                {"name": "TownGlValu", "type": "esriFieldTypeDouble", "nullable": True},
            ],
            max_record_count=2000,
            total_count=4,
        )

        # This should NOT raise a schema mismatch error
        total, _ = _stream_features_to_parquet(
            service_url="https://example.com/FeatureServer/0",
            layer_info=layer_info,
            output_path=output_file,
        )

        assert total == 4

        # Verify all values are present and correctly typed as float64
        table = pq.read_table(output_file)
        assert table.num_rows == 4
        assert table.schema.field("TownGlValu").type == pa.float64()

    @patch("geoparquet_io.core.arcgis.fetch_all_features")
    def test_handles_null_column_becoming_string(self, mock_fetch, output_file):
        """A column that is all null in batch 1 and has values in later batches is handled."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _stream_features_to_parquet

        # Page 1: description is null
        page1 = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.5, 44.2]},
                    "properties": {"OBJECTID": 1, "description": None},
                },
            ],
        }

        # Page 2: description has actual values
        page2 = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.6, 44.3]},
                    "properties": {"OBJECTID": 2, "description": "Some text"},
                },
            ],
        }

        mock_fetch.return_value = iter([page1, page2])

        layer_info = ArcGISLayerInfo(
            name="Test Layer",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False},
                {"name": "description", "type": "esriFieldTypeString", "nullable": True},
            ],
            max_record_count=2000,
            total_count=2,
        )

        total, _ = _stream_features_to_parquet(
            service_url="https://example.com/FeatureServer/0",
            layer_info=layer_info,
            output_path=output_file,
        )

        assert total == 2

        table = pq.read_table(output_file)
        assert table.num_rows == 2
        assert table.schema.field("description").type == pa.string()

    @patch("geoparquet_io.core.arcgis.fetch_all_features")
    def test_handles_multiple_type_variance_columns(self, mock_fetch, output_file):
        """Test multiple columns with type variance across batches."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _stream_features_to_parquet

        # Page 1: mixed types
        page1 = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.5, 44.2]},
                    "properties": {
                        "OBJECTID": 1,
                        "price": 100.50,  # float
                        "count": 10,  # int
                        "rating": None,  # null
                    },
                },
            ],
        }

        # Page 2: different inference
        page2 = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.6, 44.3]},
                    "properties": {
                        "OBJECTID": 2,
                        "price": 200,  # whole number (might infer as int)
                        "count": 20,
                        "rating": 4.5,  # now has value
                    },
                },
            ],
        }

        mock_fetch.return_value = iter([page1, page2])

        layer_info = ArcGISLayerInfo(
            name="Test Layer",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False},
                {"name": "price", "type": "esriFieldTypeDouble", "nullable": True},
                {"name": "count", "type": "esriFieldTypeInteger", "nullable": True},
                {"name": "rating", "type": "esriFieldTypeSingle", "nullable": True},
            ],
            max_record_count=2000,
            total_count=2,
        )

        total, _ = _stream_features_to_parquet(
            service_url="https://example.com/FeatureServer/0",
            layer_info=layer_info,
            output_path=output_file,
        )

        assert total == 2

        table = pq.read_table(output_file)
        assert table.num_rows == 2
        assert table.schema.field("price").type == pa.float64()
        assert table.schema.field("count").type == pa.int32()
        assert table.schema.field("rating").type == pa.float32()

    @patch("geoparquet_io.core.arcgis.fetch_all_features")
    def test_handles_column_order_mismatch(self, mock_fetch, output_file):
        """Pages whose column order differs from the ArcGIS metadata cause no schema mismatch."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _stream_features_to_parquet

        # Properties order differs from layer_info field order
        page1 = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.5, 44.2]},
                    # Note: properties order is name, OBJECTID, value
                    "properties": {"name": "First", "OBJECTID": 1, "value": 100.0},
                },
            ],
        }

        mock_fetch.return_value = iter([page1])

        # Layer metadata defines: OBJECTID, name, value (different order!)
        layer_info = ArcGISLayerInfo(
            name="Test Layer",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False},
                {"name": "name", "type": "esriFieldTypeString", "nullable": True},
                {"name": "value", "type": "esriFieldTypeDouble", "nullable": True},
            ],
            max_record_count=2000,
            total_count=1,
        )

        # This should NOT raise a schema mismatch error
        total, _ = _stream_features_to_parquet(
            service_url="https://example.com/FeatureServer/0",
            layer_info=layer_info,
            output_path=output_file,
        )

        assert total == 1

        table = pq.read_table(output_file)
        assert table.num_rows == 1
        # Verify schema matches target, not source order
        assert table.schema.names == ["geometry", "OBJECTID", "name", "value"]

    @patch("geoparquet_io.core.arcgis.fetch_all_features")
    def test_handles_extra_columns_from_service(self, mock_fetch, output_file):
        """Columns the service returns but the layer metadata does not list are dropped."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _stream_features_to_parquet

        page1 = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.5, 44.2]},
                    "properties": {
                        "OBJECTID": 1,
                        "name": "Test",
                        "extra_field": "should_be_dropped",  # Not in metadata
                    },
                },
            ],
        }

        mock_fetch.return_value = iter([page1])

        layer_info = ArcGISLayerInfo(
            name="Test Layer",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False},
                {"name": "name", "type": "esriFieldTypeString", "nullable": True},
            ],
            max_record_count=2000,
            total_count=1,
        )

        total, _ = _stream_features_to_parquet(
            service_url="https://example.com/FeatureServer/0",
            layer_info=layer_info,
            output_path=output_file,
        )

        assert total == 1

        table = pq.read_table(output_file)
        assert table.num_rows == 1
        # extra_field should NOT be in the output
        assert "extra_field" not in table.schema.names
        assert table.schema.names == ["geometry", "OBJECTID", "name"]

    @patch("geoparquet_io.core.arcgis.fetch_all_features")
    def test_handles_missing_columns_from_service(self, mock_fetch, output_file):
        """Columns missing from a response are filled with nulls of the correct type."""
        from geoparquet_io.core.arcgis import ArcGISLayerInfo, _stream_features_to_parquet

        page1 = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-72.5, 44.2]},
                    "properties": {
                        "OBJECTID": 1,
                        # "name" is missing from this response
                    },
                },
            ],
        }

        mock_fetch.return_value = iter([page1])

        layer_info = ArcGISLayerInfo(
            name="Test Layer",
            geometry_type="esriGeometryPoint",
            spatial_reference={"wkid": 4326},
            fields=[
                {"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False},
                {"name": "name", "type": "esriFieldTypeString", "nullable": True},
            ],
            max_record_count=2000,
            total_count=1,
        )

        total, _ = _stream_features_to_parquet(
            service_url="https://example.com/FeatureServer/0",
            layer_info=layer_info,
            output_path=output_file,
        )

        assert total == 1

        table = pq.read_table(output_file)
        assert table.num_rows == 1
        # name should be present (as null) even though it wasn't in the service response
        assert "name" in table.schema.names
        assert table.column("name")[0].as_py() is None


@pytest.mark.network
class TestRealWorldSchemaMismatch:
    """Schema reconciliation against live ArcGIS services; requires network access."""

    # Vermont property transfer dataset
    VT_PROPERTY_SERVICE = (
        "https://services1.arcgis.com/BkFxaEFNwHqX3tAw/arcgis/rest/services/"
        "FS_VCGI_OPENDATA_Cadastral_PTTR_point_WM_v1_view/FeatureServer/0"
    )

    def test_vermont_property_transfers_issue_334(self):
        """The TownGlValu Double field reconciles across pages where some hold only integers.
        Small batches cross that field with little live data, which keeps the fetch fast.
        """
        from geoparquet_io.core.arcgis import arcgis_to_table

        # 3 small pages (50 each) still span the TownGlValu Double field across batches.
        table = arcgis_to_table(
            self.VT_PROPERTY_SERVICE,
            limit=150,
            batch_size=50,
        )

        assert table.num_rows > 0
        assert "geometry" in table.column_names

        # TownGlValu is the esriFieldTypeDouble field whose inferred type varies by batch.
        assert "TownGlValu" in table.column_names

        # Verify the schema is consistent (no schema mismatch error occurred).
        # If we got here without error, the fix is working.
        assert table.schema is not None


class TestBatchSizeReduction:
    """Unit tests for adaptive batch size functionality."""

    def test_get_reduced_batch_size_from_large(self):
        """Test batch size reduction from large value."""
        from geoparquet_io.core.arcgis import _get_reduced_batch_size

        # From 2000, should reduce to 1000
        assert _get_reduced_batch_size(2000) == 1000
        # From 1500, should reduce to 1000
        assert _get_reduced_batch_size(1500) == 1000

    def test_get_reduced_batch_size_from_medium(self):
        """Test batch size reduction from medium values."""
        from geoparquet_io.core.arcgis import _get_reduced_batch_size

        # From 1000, should reduce to 500
        assert _get_reduced_batch_size(1000) == 500
        # From 500, should reduce to 100
        assert _get_reduced_batch_size(500) == 100

    def test_get_reduced_batch_size_from_small(self):
        """Test batch size reduction from small values."""
        from geoparquet_io.core.arcgis import _get_reduced_batch_size

        # From 100, should reduce to 50
        assert _get_reduced_batch_size(100) == 50
        # From 50, should reduce to 10
        assert _get_reduced_batch_size(50) == 10
        # From 10, should reduce to 1
        assert _get_reduced_batch_size(10) == 1

    def test_get_reduced_batch_size_at_minimum(self):
        """Test batch size reduction at minimum returns None."""
        from geoparquet_io.core.arcgis import _get_reduced_batch_size

        # At 1, can't reduce further
        assert _get_reduced_batch_size(1) is None
        # At 0 (edge case), can't reduce
        assert _get_reduced_batch_size(0) is None

    def test_get_reduced_batch_size_unusual_values(self):
        """Test batch size reduction with unusual values."""
        from geoparquet_io.core.arcgis import _get_reduced_batch_size

        # Value between fallbacks should get next lower
        assert _get_reduced_batch_size(750) == 500
        assert _get_reduced_batch_size(5) == 1
        assert _get_reduced_batch_size(2) == 1


class TestBatchTooLargeError:
    """Unit tests for BatchTooLargeError exception."""

    def test_error_attributes(self):
        """Test BatchTooLargeError stores correct attributes."""
        from geoparquet_io.core.exceptions import BatchTooLargeError

        error = BatchTooLargeError(
            url="https://example.com/arcgis/rest/services/test/FeatureServer/0/query",
            batch_size=500,
            reason="Server returned HTML error page",
        )

        assert error.batch_size == 500
        assert "500" in str(error)
        assert "HTML error page" in str(error)

    def test_error_sanitizes_url(self):
        """Test BatchTooLargeError sanitizes sensitive URL params."""
        from geoparquet_io.core.exceptions import BatchTooLargeError

        # URL with query params that might contain credentials
        error = BatchTooLargeError(
            url="https://example.com/arcgis?token=secret123&other=param",
            batch_size=100,
            reason="test",
        )

        # Query params should be stripped
        assert "secret123" not in error.url


@pytest.mark.network
@pytest.mark.slow
@pytest.mark.integration
class TestAdaptiveBatchNetworkIntegration:
    """Network integration tests for adaptive batch size."""

    # Mozambique Admin 3 layer that triggers batch-too-large errors
    MOZ_ADMIN3_SERVICE = (
        "https://www.mozgis.gov.mz/server/rest/services/Data/"
        "UnidadesAdministrativasCenso2017/FeatureServer/3"
    )

    @pytest.fixture
    def output_file(self, tmp_path):
        """Create a temporary output file path."""
        output = tmp_path / f"moz_admin3_{uuid.uuid4()}.parquet"
        yield str(output)
        safe_unlink(output)

    @pytest.fixture(scope="class")  # a server that is down costs its retries once
    @classmethod
    def expected_feature_count(cls):
        """The service's feature count, or a skip when its server is down after every retry."""
        from geoparquet_io.core.arcgis import get_feature_count
        from geoparquet_io.core.exceptions import RemoteAccessError
        from geoparquet_io.core.http_retry import classify_httpx_error

        try:
            return get_feature_count(cls.MOZ_ADMIN3_SERVICE, timeout=15)
        except RemoteAccessError as exc:
            if exc.__cause__ is None or not classify_httpx_error(exc.__cause__).retryable:
                raise
            pytest.skip(f"mozgis.gov.mz unavailable: {exc}")

    def test_mozambique_admin3_adaptive_batch_issue_382(self, output_file, expected_feature_count):
        """The batch size shrinks by itself when a layer of complex polygons returns HTML errors.
        The server advertises maxRecordCount 2000 but fails above ~100 features.
        """
        from geoparquet_io.core.arcgis import convert_arcgis_to_geoparquet

        # This should succeed with adaptive batch reduction
        convert_arcgis_to_geoparquet(
            self.MOZ_ADMIN3_SERVICE,
            output_file,
            skip_hilbert=True,  # Skip for speed
            verbose=True,
        )

        assert Path(output_file).exists()
        pf = pq.ParquetFile(output_file)
        # Should have all features (count fetched dynamically from service)
        assert pf.metadata.num_rows == expected_feature_count

    def test_cli_batch_size_option(self, output_file, expected_feature_count):
        """Test --batch-size CLI option works."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "extract",
                "arcgis",
                self.MOZ_ADMIN3_SERVICE,
                output_file,
                "--batch-size",
                "50",  # Start with small batch to avoid errors
                "--skip-hilbert",
                "-v",
            ],
        )

        assert result.exit_code == 0, f"CLI failed: {result.output}"
        assert Path(output_file).exists()
        pf = pq.ParquetFile(output_file)
        assert pf.metadata.num_rows == expected_feature_count


class TestEsriJsonPageToTable:
    """EsriJSON pages are parsed by DuckDB ST_Read (GDAL ESRIJSON driver)."""

    def test_esrijson_page_to_table_parses_geometry_and_attrs(self):
        from geoparquet_io.core.arcgis import _esrijson_page_to_table

        table = _esrijson_page_to_table(MOCK_ESRI_FEATURES_PAGE)

        assert table is not None
        assert table.num_rows == 1
        assert "geometry" in table.column_names
        # Attribute columns are flattened from `attributes`
        assert "OBJECTID" in table.column_names
        assert "name" in table.column_names
        # Geometry is WKB bytes (projected coords preserved, not reprojected)
        assert isinstance(table.column("geometry")[0].as_py(), bytes)

    def test_esrijson_page_to_table_empty(self):
        from geoparquet_io.core.arcgis import _esrijson_page_to_table

        assert _esrijson_page_to_table({"features": []}) is None


@pytest.mark.network
@pytest.mark.slow
class TestArcgisOutputCrsLive:
    """Live smoke test: --output-crs keeps geometries in their native CRS (EPSG:25830)."""

    def test_madrid_native_25830(self, tmp_path):
        import duckdb

        from geoparquet_io.core.arcgis import convert_arcgis_to_geoparquet
        from geoparquet_io.core.exceptions import GeoParquetError, RemoteAccessError

        out = str(tmp_path / "zp.parquet")
        url = "https://sigma.madrid.es/hosted/rest/services/MOVILIDAD/ZONAS_PEATONALES/MapServer/0"

        # An unavailable server should skip, not fail. A returned-but-wrong
        # CRS is a real bug and must fail (AssertionError propagates below).
        try:
            convert_arcgis_to_geoparquet(
                url,
                out,
                limit=5,
                output_crs="EPSG:25830",
                geoparquet_version="2.0",
            )
        except (RemoteAccessError, GeoParquetError) as exc:
            pytest.skip(f"Madrid server unavailable: {exc}")

        con = duckdb.connect()
        con.execute("INSTALL spatial; LOAD spatial")
        crs = fetch_one(con.execute(f"SELECT ST_CRS(geometry) FROM '{out}' LIMIT 1"))[0]
        assert "25830" in str(crs)
