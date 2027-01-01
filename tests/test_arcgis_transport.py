"""ArcGIS extraction over a stubbed transport, offline through ``tests/http_transport.py``.

The oracle is the request the extractor issued and the file it wrote.
"""

from __future__ import annotations

import json
import tempfile
import threading

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyproj import CRS

from geoparquet_io.core.arcgis import (
    DEFAULT_PAGE_SIZE,
    ArcGISAuth,
    ArcGISLayerInfo,
    _get_reduced_batch_size,
    arcgis_to_table,
    convert_arcgis_to_geoparquet,
    fetch_all_features,
    fetch_features_page,
    generate_token,
    get_feature_count,
    get_layer_info,
    resolve_token,
    validate_arcgis_url,
)
from geoparquet_io.core.exceptions import (
    GeoParquetError,
    InvalidParameterError,
    RemoteAccessError,
)
from geoparquet_io.core.http_retry import MAX_RETRY_AFTER
from tests.http_transport import (
    FakeTransport,
    error_reply,
    html_reply,
    json_reply,
    protocol_error,
    timeout_error,
)
from tests.native_geo_probes import geo_block, geo_block_crs_id, logical_crs_id, spec_problems

SERVICE = "https://services.example.com/arcgis/rest/services/Cities/FeatureServer/0"

FIELDS = [
    {"name": "OBJECTID", "type": "esriFieldTypeOID", "alias": "OBJECTID"},
    {"name": "name", "type": "esriFieldTypeString", "length": 40},
    {"name": "pop", "type": "esriFieldTypeInteger"},
]


def _layer_json(*, max_record_count=1000, wkid=4326, geometry_type="esriGeometryPoint"):
    return {
        "id": 0,
        "name": "Cities",
        "type": "Feature Layer",
        "geometryType": geometry_type,
        "spatialReference": {"wkid": wkid, "latestWkid": wkid},
        "extent": {
            "xmin": -123.0,
            "ymin": 37.0,
            "xmax": -121.0,
            "ymax": 38.0,
            "spatialReference": {"wkid": wkid},
        },
        "maxRecordCount": max_record_count,
        "fields": FIELDS,
    }


def _feature(index: int) -> dict:
    return {
        "type": "Feature",
        "id": index,
        "geometry": {"type": "Point", "coordinates": [-122.0 + index * 0.01, 37.5]},
        "properties": {"OBJECTID": index, "name": f"city-{index}", "pop": 1000 + index},
    }


def _page(start: int, count: int) -> dict:
    return {
        "type": "FeatureCollection",
        "features": [_feature(i) for i in range(start, start + count)],
    }


def _is_count(request) -> bool:
    return request.params.get("returnCountOnly") == "true"


def _is_query(request) -> bool:
    return request.path.endswith("/query") and not _is_count(request)


def _offset_aware(total: int):
    """Serve whatever window the request asks for, out of ``total`` features."""

    def _serve(request):
        offset = int(request.params.get("resultOffset", 0))
        limit = int(request.params.get("resultRecordCount", total))
        return json_reply(_page(offset, min(limit, max(0, total - offset))))(request)

    return _serve


def _refuses_pages_larger_than(limit: int, total: int):
    """A server that blocks any page wider than ``limit`` and serves the rest.

    Keyed on the request, not its position: the parallel path's request order is not deterministic.
    """
    serve = _offset_aware(total)

    def _serve(request):
        if int(request.params["resultRecordCount"]) > limit:
            return html_reply(b"<html>request too large</html>")(request)
        return serve(request)

    return _serve


def stub_service(http, *, total, page_replies=None, layer=None):
    """Route a whole FeatureServer layer: metadata, count, then feature pages.

    ``page_replies`` overrides the page answers; otherwise pages come from the total.
    """
    http.respond(
        lambda r: r.path.endswith("/0") and not r.path.endswith("query"),
        json_reply(layer or _layer_json()),
    )
    http.respond(_is_count, json_reply({"count": total}))

    if page_replies is None:
        page_replies = (_offset_aware(total),)

    http.respond(_is_query, *page_replies)
    return http


@pytest.mark.parametrize(
    ("url", "needle"),
    [
        ("https://h/rest/services/X/ImageServer", "ImageServer"),
        ("https://h/rest/services/X/GPServer/0", "FeatureServer or MapServer"),
        ("https://h/rest/services/X/FeatureServer", "Missing layer ID"),
    ],
)
def test_validate_arcgis_url_rejects(url, needle):
    with pytest.raises(InvalidParameterError) as excinfo:
        validate_arcgis_url(url)
    assert needle in str(excinfo.value)


def test_validate_arcgis_url_returns_layer_id():
    assert validate_arcgis_url(SERVICE + "/") == (SERVICE, 0)


@pytest.mark.parametrize(("current", "expected"), [(2000, 1000), (1000, 500), (2, 1), (1, None)])
def test_batch_ladder_only_ever_descends(current, expected):
    assert _get_reduced_batch_size(current) == expected


def test_generate_token_posts_credentials_as_a_form(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond("generateToken", json_reply({"token": "tok-1", "expires": 123}))

    assert generate_token("u", "p", verbose=True) == "tok-1"

    sent = http.last
    assert sent.method == "POST"
    assert sent.url == "https://www.arcgis.com/sharing/rest/generateToken"
    assert sent.form == {
        "username": "u",
        "password": "p",
        "referer": "geoparquet-io",
        "f": "json",
        "expiration": "60",
    }


def test_generate_token_reports_a_tokenless_success_body(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond("generateToken", json_reply({"expires": 1}))

    with pytest.raises(GeoParquetError, match="no token in response"):
        generate_token("u", "p")
    assert len(http.requests) == 1


def test_generate_token_surfaces_an_esri_error_envelope(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(
        "generateToken",
        json_reply(
            {
                "error": {
                    "code": 400,
                    "message": "Unable to generate token",
                    "details": ["Invalid username"],
                }
            }
        ),
    )

    with pytest.raises(
        GeoParquetError, match="Error 400 - Unable to generate token. Invalid username"
    ):
        generate_token("u", "bad")


def test_expired_token_code_gets_the_reauthenticate_message(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, json_reply({"error": {"code": 498, "message": "Invalid token"}}))

    with pytest.raises(GeoParquetError, match="Invalid or expired token"):
        get_layer_info(SERVICE, token="stale")


def test_resolve_token_prefers_a_direct_token_over_the_network(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    auth = ArcGISAuth(token="direct", token_file="absent.txt", username="u", password="p")
    assert resolve_token(auth, SERVICE, verbose=True) == "direct"
    assert http.requests == []


def test_resolve_token_reads_a_token_file(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    token_file = tmp_path / "token.txt"
    token_file.write_text("  from-file\n", encoding="utf-8")

    assert (
        resolve_token(ArcGISAuth(token_file=str(token_file)), SERVICE, verbose=True) == "from-file"
    )
    assert http.requests == []


def test_resolve_token_reports_an_unreadable_token_file(monkeypatch, tmp_path):
    FakeTransport.install(monkeypatch)
    with pytest.raises(GeoParquetError, match="Failed to read token file"):
        resolve_token(ArcGISAuth(token_file=str(tmp_path / "absent.txt")), SERVICE)


def test_resolve_token_derives_the_enterprise_token_endpoint(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond("tokens/generateToken", json_reply({"token": "ent"}))

    auth = ArcGISAuth(username="u", password="p")
    assert resolve_token(auth, SERVICE, verbose=True) == "ent"
    assert http.last.url == "https://services.example.com/arcgis/tokens/generateToken"


def test_resolve_token_without_credentials_is_none(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    assert resolve_token(ArcGISAuth(), SERVICE) is None
    assert http.requests == []


def test_a_resolved_token_rides_on_every_query(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1)

    get_layer_info(SERVICE, token="tok-9", verbose=True)

    assert [request.params.get("token") for request in http.requests] == ["tok-9", "tok-9"]


def test_layer_info_reads_the_metadata_the_server_returned(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    layer = _layer_json(max_record_count=250, wkid=3857, geometry_type="esriGeometryPolygon")
    stub_service(http, total=17, layer=layer)

    info = get_layer_info(SERVICE, where="pop > 10", bbox=(-123, 37, -121, 38), verbose=True)

    assert info == ArcGISLayerInfo(
        name="Cities",
        geometry_type="esriGeometryPolygon",
        spatial_reference={"wkid": 3857, "latestWkid": 3857},
        fields=FIELDS,
        max_record_count=250,
        total_count=17,
    )
    metadata_request, count_request = http.requests
    assert metadata_request.params == {"f": "json"}
    assert count_request.params == {
        "where": "pop > 10",
        "returnCountOnly": "true",
        "f": "json",
        "geometry": "-123,37,-121,38",
        "geometryType": "esriGeometryEnvelope",
        "spatialRel": "esriSpatialRelIntersects",
        "inSR": "4326",
    }


@pytest.mark.parametrize(
    ("carriers", "expected"),
    [
        ({"extent": {"spatialReference": {"wkid": 25830}}}, {"wkid": 25830}),
        ({"sourceSpatialReference": {"wkid": 4269}}, {"wkid": 4269}),
        # Never a 4326 default: --output-crs native would then label the file wrongly.
        ({}, {}),
    ],
)
def test_layer_info_falls_back_through_the_spatial_reference_carriers(
    monkeypatch, carriers, expected
):
    http = FakeTransport.install(monkeypatch)
    layer = _layer_json()
    del layer["spatialReference"], layer["extent"]
    stub_service(http, total=1, layer=layer | carriers)

    assert get_layer_info(SERVICE).spatial_reference == expected


def test_a_layer_without_max_record_count_defaults_to_1000(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    layer = _layer_json()
    del layer["maxRecordCount"]
    stub_service(http, total=1, layer=layer)

    assert get_layer_info(SERVICE).max_record_count == 1000


@pytest.mark.parametrize("advertised", [0, -1, None, "lots", 12.5, True, [1000]])
def test_an_unusable_max_record_count_falls_back_to_the_default_page(
    monkeypatch, caplog, advertised
):
    """A 0, -1, null or non-integer maxRecordCount must not reach the paging math."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1, layer=_layer_json(max_record_count=advertised))

    with caplog.at_level("WARNING"):
        info = get_layer_info(SERVICE)

    assert info.max_record_count == DEFAULT_PAGE_SIZE
    assert "maxRecordCount" in caplog.text
    assert repr(advertised) in caplog.text


@pytest.mark.parametrize(("advertised", "expected"), [("500", 500), (750.0, 750)])
def test_an_integral_max_record_count_is_coerced(monkeypatch, advertised, expected):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1, layer=_layer_json(max_record_count=advertised))

    assert get_layer_info(SERVICE).max_record_count == expected


def test_a_zero_max_record_count_still_pages_the_whole_layer(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=DEFAULT_PAGE_SIZE + 3, layer=_layer_json(max_record_count=0))

    info = get_layer_info(SERVICE)
    pages = list(fetch_all_features(SERVICE, info))

    assert sum(len(page["features"]) for page in pages) == DEFAULT_PAGE_SIZE + 3
    page_sizes = [r.params["resultRecordCount"] for r in http.matching(_is_query)]
    assert page_sizes == [str(DEFAULT_PAGE_SIZE), "3"]


@pytest.mark.parametrize("reported", [-1, None, "many", 2.5, True])
def test_an_unusable_feature_count_is_refused_by_name(monkeypatch, reported):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, json_reply({"count": reported}))

    with pytest.raises(RemoteAccessError) as excinfo:
        get_feature_count(SERVICE)

    assert "count" in excinfo.value.reason
    assert repr(reported) in excinfo.value.reason


def test_a_string_feature_count_is_coerced(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, json_reply({"count": "42"}))

    assert get_feature_count(SERVICE) == 42


def test_a_count_reply_without_a_count_is_zero(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, json_reply({}))

    assert get_feature_count(SERVICE) == 0


def test_feature_count_without_a_bbox_sends_no_spatial_params(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, json_reply({"count": 5}))

    assert get_feature_count(SERVICE, verbose=True) == 5
    assert "geometry" not in http.last.params
    assert http.last.path.endswith("/FeatureServer/0/query")


def test_a_geojson_page_request_carries_offset_and_record_count(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_query, json_reply(_page(40, 20)))

    page = fetch_features_page(SERVICE, offset=40, limit=20, out_fields="name,pop", verbose=True)

    assert len(page["features"]) == 20
    assert http.last.params == {
        "where": "1=1",
        "outFields": "name,pop",
        "returnGeometry": "true",
        "f": "geojson",
        "resultOffset": "40",
        "resultRecordCount": "20",
    }


def test_a_native_crs_page_switches_to_esrijson_and_sends_outsr(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_query, json_reply({"features": []}))

    fetch_features_page(SERVICE, offset=0, limit=10, output_wkid=25830)

    assert http.last.params["f"] == "json"
    assert http.last.params["outSR"] == "25830"


def test_generalization_defaults_outsr_to_wgs84(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_query, json_reply({"features": []}))

    fetch_features_page(SERVICE, offset=0, limit=10, max_allowable_offset=0.001)

    assert http.last.params["maxAllowableOffset"] == "0.001"
    assert http.last.params["outSR"] == "4326"


def test_a_page_bbox_becomes_an_envelope_query(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_query, json_reply({"features": []}))

    fetch_features_page(SERVICE, offset=0, limit=10, bbox=(-1.5, 2.0, 3.5, 4.0))

    assert http.last.params["geometry"] == "-1.5,2.0,3.5,4.0"
    assert http.last.params["geometryType"] == "esriGeometryEnvelope"
    assert http.last.params["spatialRel"] == "esriSpatialRelIntersects"


def test_a_page_surfaces_an_esri_error_envelope(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_query, json_reply({"error": {"code": 400, "message": "Invalid field"}}))

    with pytest.raises(GeoParquetError, match="Feature query: Error 400 - Invalid field"):
        fetch_features_page(SERVICE, offset=0, limit=10)


def test_a_503_is_retried_with_exponential_backoff(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, error_reply(503), error_reply(503), json_reply({"count": 3}))

    assert get_feature_count(SERVICE) == 3
    assert len(http.requests) == 3
    assert http.sleeps == [1.0, 2.0]


def test_a_429_honours_an_integer_retry_after(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, error_reply(429, retry_after=7), json_reply({"count": 1}))

    assert get_feature_count(SERVICE) == 1
    assert http.sleeps == [7.0]


def test_a_429_honours_a_decimal_retry_after(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, error_reply(429, retry_after="1.5"), json_reply({"count": 1}))

    assert get_feature_count(SERVICE) == 1
    assert http.sleeps == [1.5]


def test_a_429_with_a_huge_retry_after_is_capped(monkeypatch, caplog):
    """A day-long Retry-After must not park ``gpio extract`` for a day."""
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, error_reply(429, retry_after=86400), json_reply({"count": 1}))

    with caplog.at_level("WARNING"):
        assert get_feature_count(SERVICE) == 1

    assert http.sleeps == [MAX_RETRY_AFTER]
    assert "86400" in caplog.text


def test_an_http_date_retry_after_is_honoured_and_capped(monkeypatch):
    """RFC 9110 allows an HTTP-date. A date far ahead waits the cap, not the date."""
    http = FakeTransport.install(monkeypatch)
    http.respond(
        _is_count,
        error_reply(429, retry_after="Fri, 01 Jan 2100 00:00:00 GMT"),
        json_reply({"count": 1}),
    )

    assert get_feature_count(SERVICE) == 1
    assert http.sleeps == [MAX_RETRY_AFTER]


def test_an_unreadable_retry_after_degrades_to_the_plain_backoff(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, error_reply(429, retry_after="soon"), json_reply({"count": 1}))

    assert get_feature_count(SERVICE) == 1
    assert http.sleeps == [1.0]  # retry_delay * 2**attempt


def test_retries_are_exhausted_and_then_reported(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, error_reply(500))

    with pytest.raises(RemoteAccessError, match="HTTP error 500"):
        get_feature_count(SERVICE)
    assert len(http.requests) == 3
    assert http.sleeps == [1.0, 2.0]


@pytest.mark.parametrize(
    ("status", "needle"),
    [
        (401, "Authentication required"),
        (403, "Access denied"),
        (404, "service not found"),
        (418, "HTTP error 418"),
    ],
)
def test_fatal_statuses_are_not_retried(monkeypatch, status, needle):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, error_reply(status))

    with pytest.raises(RemoteAccessError, match=needle):
        get_feature_count(SERVICE)
    assert len(http.requests) == 1
    assert http.sleeps == []


def test_a_timeout_is_retried_and_the_requested_timeout_is_sent(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, timeout_error(), json_reply({"count": 2}))

    assert get_feature_count(SERVICE, timeout=12.5) == 2
    assert [request.timeout for request in http.requests] == [12.5, 12.5]
    assert http.sleeps == [1.0]


def test_a_network_error_is_retried(monkeypatch):
    import httpx

    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, httpx.ConnectError("refused"), json_reply({"count": 2}))

    assert get_feature_count(SERVICE) == 2
    assert http.sleeps == [1.0]


def test_a_dropped_connection_resets_the_pool_before_retrying(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, protocol_error(), json_reply({"count": 2}))

    assert get_feature_count(SERVICE) == 2
    assert http.resets == 1
    assert http.sleeps == [1.0]


def test_an_html_block_page_on_a_countless_request_is_not_a_batch_problem(monkeypatch):
    """No batch was requested, so `BatchTooLargeError` would be misleading."""
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, html_reply(b"<html>403 by WAF</html>"))

    with pytest.raises(RemoteAccessError) as excinfo:
        get_feature_count(SERVICE)
    assert "Content-Type: text/html" in str(excinfo.value)
    assert len(http.requests) == 1


def _layer_info(total, max_record_count=1000):
    return ArcGISLayerInfo(
        name="Cities",
        geometry_type="esriGeometryPoint",
        spatial_reference={"wkid": 4326},
        fields=FIELDS,
        max_record_count=max_record_count,
        total_count=total,
    )


def test_sequential_paging_walks_the_offsets_the_server_expects(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=250)

    pages = list(fetch_all_features(SERVICE, _layer_info(250), batch_size=100, verbose=True))

    assert [len(page["features"]) for page in pages] == [100, 100, 50]
    assert http.param_series("resultOffset") == ["0", "100", "200"]
    assert http.param_series("resultRecordCount") == ["100", "100", "50"]


def test_the_page_size_is_clamped_by_the_server_max_record_count(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=60)

    list(fetch_all_features(SERVICE, _layer_info(60, max_record_count=25), batch_size=2000))

    assert http.param_series("resultRecordCount") == ["25", "25", "10"]


def test_max_features_clamps_the_total_before_the_first_request(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1000)

    pages = list(fetch_all_features(SERVICE, _layer_info(1000), batch_size=1000, max_features=50))

    assert sum(len(page["features"]) for page in pages) == 50
    assert http.param_series("resultRecordCount") == ["50"]


def test_max_features_clamps_the_parallel_path_identically(monkeypatch):
    """The two paths derive the page size from the same clamped ``total``."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1000)

    pages = list(
        fetch_all_features(
            SERVICE, _layer_info(1000), batch_size=1000, max_features=50, max_workers=3
        )
    )

    assert sum(len(page["features"]) for page in pages) == 50
    assert http.param_series("resultRecordCount") == ["50"]


def test_parallel_paging_covers_every_offset_exactly_once(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=250)

    pages = list(fetch_all_features(SERVICE, _layer_info(250), batch_size=100, max_workers=2))

    assert sum(len(page["features"]) for page in pages) == 250
    assert sorted(int(offset) for offset in http.param_series("resultOffset")) == [0, 100, 200]


def test_parallel_pages_are_yielded_in_offset_order(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=30)

    pages = list(fetch_all_features(SERVICE, _layer_info(30), batch_size=10, max_workers=3))

    first_ids = [page["features"][0]["properties"]["OBJECTID"] for page in pages]
    assert first_ids == [0, 10, 20]


@pytest.mark.parametrize(
    ("recounted", "error"),
    [
        (300, r"counted 300 features but sent 100"),
        (290, r"counted 290 features but sent 100"),
        (100, None),
    ],
)
def test_missing_rows_fail_the_download_unless_the_layer_shrank(
    monkeypatch, caplog, recounted, error
):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, json_reply({"count": recounted}))
    http.respond(_is_query, _offset_aware(100))

    def _download():
        pages = fetch_all_features(SERVICE, _layer_info(300), batch_size=100, max_workers=3)
        return [len(page["features"]) for page in pages]

    if error:
        with pytest.raises(GeoParquetError, match=error):
            _download()
    else:
        assert _download() == [100]
        assert "first counted 300 features and now 100" in caplog.text
    assert len(http.matching(_is_count)) == 1


@pytest.mark.parametrize("output_crs", [None, "EPSG:3857"])
def test_a_server_that_ignores_the_offset_fails_the_download(monkeypatch, output_crs):
    """Every page holds the first rows, so the row count alone looks complete."""
    http = FakeTransport.install(monkeypatch)
    reply = json_reply(_page(0, 50))
    if output_crs:
        rows = [{"attributes": {"OBJECTID": i}, "geometry": {"x": i, "y": 0}} for i in range(50)]
        fields = [{"name": "OBJECTID", "type": "esriFieldTypeOID"}]
        reply = json_reply(
            {
                "geometryType": "esriGeometryPoint",
                "spatialReference": {"wkid": 3857},
                "fields": fields,
                "features": rows,
            }
        )
    stub_service(http, total=100, layer=_layer_json(max_record_count=50), page_replies=(reply,))

    with pytest.raises(GeoParquetError, match="offset 50 repeats the page before it.*--limit 50 "):
        arcgis_to_table(SERVICE, output_crs=output_crs)


def test_a_wrong_count_names_the_limit_that_accepts_the_rows(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=100, page_replies=(_offset_aware(95),))

    with pytest.raises(GeoParquetError, match="counted 100 features but sent 95.*--limit 95 "):
        arcgis_to_table(SERVICE)

    assert arcgis_to_table(SERVICE, limit=95).num_rows == 95


@pytest.mark.parametrize(
    ("esri_type", "values", "expected"),
    [
        ("Date", ["2003/01/25", "2003/01/25 14:35:00"], ["2003-01-25 00:00", "2003-01-25 14:35"]),
        ("Date", ["2003-01-25T14:35:00Z", "2003-01-25T14:35:00"], ["2003-01-25 14:35"] * 2),
        ("DateOnly", ["2003/01/25", "2003-01-25T00:00:00"], ["2003-01-25"] * 2),
        ("TimestampOffset", ["2003-01-25T14:35:00", ""], ["2003-01-25 14:35Z", None]),
        (
            "TimestampOffset",
            ["2003-01-25 14:35:00.0000000 -08:00", "2003/01/25 14:35:00"],
            ["2003-01-25 22:35Z", "2003-01-25 14:35Z"],
        ),
    ],
)
def test_every_date_text_is_read(monkeypatch, esri_type, values, expected):
    """A date without an offset is UTC."""
    fields = [*FIELDS, {"name": "seen", "type": f"esriFieldType{esri_type}"}]
    page = _page(0, len(values))
    for feature, value in zip(page["features"], values, strict=True):
        feature["properties"]["seen"] = value
    http = FakeTransport.install(monkeypatch)
    layer = {**_layer_json(), "fields": fields}
    stub_service(http, total=len(values), layer=layer, page_replies=(json_reply(page),))

    seen = arcgis_to_table(SERVICE)["seen"].to_pylist()

    assert seen == [value and type(seen[0]).fromisoformat(value) for value in expected]


def test_an_unreadable_date_names_the_way_round(monkeypatch):
    fields = [*FIELDS, {"name": "seen", "type": "esriFieldTypeDate"}]
    page = _page(0, 2)
    page["features"][0]["properties"]["seen"] = "2003/01/25"
    page["features"][1]["properties"]["seen"] = "last spring"
    http = FakeTransport.install(monkeypatch)
    layer = {**_layer_json(), "fields": fields}
    stub_service(http, total=2, layer=layer, page_replies=(json_reply(page),))

    with pytest.raises(GeoParquetError, match="'seen' holds 'last spring'.*--include-cols"):
        arcgis_to_table(SERVICE)


def test_a_layer_that_sends_nothing_is_not_told_to_use_limit_0(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=100, page_replies=(_offset_aware(0),))

    with pytest.raises(GeoParquetError, match="counted 100 features but sent 0. Run it again.$"):
        arcgis_to_table(SERVICE)


def test_equal_rows_in_one_page_only_warn(monkeypatch, caplog):
    page = _page(0, 3)
    page["features"][2] = page["features"][1]
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3, page_replies=(json_reply(page),))

    (received,) = fetch_all_features(SERVICE, _layer_info(3))

    assert len(received["features"]) == 3
    assert "equal another row" in caplog.text


def test_rows_of_a_joined_layer_can_look_the_same(monkeypatch, caplog):
    """--include-cols can leave out the attributes that tell a repeated object id apart."""
    first, second = _page(0, 2), _page(2, 2)
    second["features"][0] = first["features"][1]
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=4, page_replies=(json_reply(first), json_reply(second)))

    pages = fetch_all_features(SERVICE, _layer_info(4), batch_size=2, out_fields="name")

    assert [len(page["features"]) for page in pages] == [2, 2]
    assert "equal another row" in caplog.text


@pytest.mark.parametrize(("cap", "workers"), [(40, 1), (10, 3)])
def test_a_server_that_sends_short_pages_loses_no_rows(monkeypatch, cap, workers):
    """The server advertises 60 rows a page and sends ``cap``."""
    http = FakeTransport.install(monkeypatch)
    serve = _offset_aware(100)

    def _capped(request):
        page = json.loads(serve(request).content)
        return json_reply({**page, "features": page["features"][:cap]})(request)

    stub_service(http, total=100, layer=_layer_json(max_record_count=60), page_replies=(_capped,))

    table = arcgis_to_table(SERVICE, max_workers=workers)

    assert table["OBJECTID"].to_pylist() == list(range(100))


def test_an_oversized_page_counts_up_to_the_limit(monkeypatch):
    """The server ignores resultRecordCount, so the first page already holds the limit."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=100, page_replies=(json_reply(_page(0, 100)),))

    pages = list(fetch_all_features(SERVICE, _layer_info(100), batch_size=10, max_features=70))

    assert [len(page["features"]) for page in pages] == [70]


@pytest.mark.parametrize("workers", [1, 2])
def test_a_page_that_is_not_an_object_names_its_offset(monkeypatch, workers):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=10, page_replies=(json_reply(None),))

    with pytest.raises(RemoteAccessError, match="Failed to fetch features at offset 0"):
        list(fetch_all_features(SERVICE, _layer_info(10), max_workers=workers))


def test_too_many_workers_warns_but_still_runs(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=5)

    with caplog.at_level("WARNING"):
        pages = list(fetch_all_features(SERVICE, _layer_info(5), max_workers=25))

    assert sum(len(page["features"]) for page in pages) == 5
    assert "max_workers=25 may trigger rate limits" in caplog.text


def test_zero_workers_is_rejected(monkeypatch):
    FakeTransport.install(monkeypatch)
    with pytest.raises(ValueError, match="max_workers must be at least 1"):
        list(fetch_all_features(SERVICE, _layer_info(5), max_workers=0))


def test_an_oversized_batch_is_retried_at_the_same_offset_smaller(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(
        http,
        total=100,
        page_replies=(html_reply(b"<html>request too large</html>"), _offset_aware(100)),
    )

    pages = list(fetch_all_features(SERVICE, _layer_info(100), batch_size=1000))

    assert sum(len(page["features"]) for page in pages) == 100
    offsets_and_sizes = [
        (request.params["resultOffset"], request.params["resultRecordCount"])
        for request in http.matching(_is_query)
    ]
    # The rejected offset is re-requested at the reduced size, and the reduced
    # size sticks for the rest of the download.
    assert offsets_and_sizes == [("0", "100"), ("0", "50"), ("50", "50")]


def test_the_ladder_gives_up_at_batch_size_one(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1, page_replies=(html_reply(b"<html>nope</html>"),))

    with pytest.raises(GeoParquetError, match="refused even a page of batch_size=1"):
        list(fetch_all_features(SERVICE, _layer_info(1), batch_size=1))


def test_the_parallel_path_retries_the_whole_window_smaller(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=200, page_replies=(_refuses_pages_larger_than(10, 200),))

    pages = list(fetch_all_features(SERVICE, _layer_info(200), batch_size=100, max_workers=2))

    _assert_ladder_walked_the_layer(http, pages)


def _assert_ladder_walked_the_layer(http, pages) -> None:
    """The ladder descends 100 -> 50 -> 10 and fetches every window at each rung exactly once.

    Request order is the scheduler's, so it is not asserted.
    """
    windows = [
        (int(request.params["resultOffset"]), int(request.params["resultRecordCount"]))
        for request in http.matching(_is_query)
    ]
    # The offset-0 window is always issued, but whether it reaches the transport before its sibling
    # is the scheduler's choice.
    assert (0, 100) in windows
    # Each refused rung is restarted from offset 0; how many of its siblings
    # were issued before the cancel is the scheduler's.
    assert {offset for offset, size in windows if size == 100} <= {0, 100}
    fifties = {offset for offset, size in windows if size == 50}
    assert 0 in fifties and fifties <= {0, 50, 100, 150}
    # The rung that works walks the whole layer, each window exactly once.
    assert sorted(window for window in windows if window[1] == 10) == [
        (offset, 10) for offset in range(0, 200, 10)
    ]
    assert sum(len(page["features"]) for page in pages) == 200


def test_the_parallel_ladder_is_indifferent_to_which_sibling_won_the_race(monkeypatch):
    """The ladder gives the same result when the sibling window goes out first."""
    http = FakeTransport.install(monkeypatch)
    server = _refuses_pages_larger_than(10, 200)
    probe_arrived = threading.Event()
    sibling_arrived = threading.Event()

    def _serve(request):
        offset = int(request.params["resultOffset"])
        if int(request.params["resultRecordCount"]) == 100:
            if offset == 0:
                probe_arrived.set()
                # Hold the refusal until the sibling has been issued, so the
                # collect loop's cancel() cannot get there first.
                assert sibling_arrived.wait(timeout=30), "the sibling window was never issued"
            else:
                assert probe_arrived.wait(timeout=30), "the probe window was never issued"
                sibling_arrived.set()
        return server(request)

    stub_service(http, total=200, page_replies=(_serve,))

    pages = list(fetch_all_features(SERVICE, _layer_info(200), batch_size=100, max_workers=2))

    assert (100, 100) in [
        (int(request.params["resultOffset"]), int(request.params["resultRecordCount"]))
        for request in http.matching(_is_query)
    ], "the sibling never reached the server"
    _assert_ladder_walked_the_layer(http, pages)


def test_the_parallel_ladder_gives_up_at_batch_size_one(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=2, page_replies=(html_reply(b"<html>nope</html>"),))

    with pytest.raises(GeoParquetError, match="refused even a page of batch_size=1"):
        list(fetch_all_features(SERVICE, _layer_info(2), batch_size=1, max_workers=2))


# ArcGIS Server reports the same failed page as HTTP 200 + a JSON error envelope (code 500) for
# f=json, and as HTTP 500 + an HTML page for f=geojson.

_QUERY_FAILED = {
    "error": {"code": 500, "message": "Error performing query operation.", "details": []}
}


def _serves_pages_up_to(limit: int, total: int, refusal):
    """A server that answers any page wider than ``limit`` with ``refusal``."""
    serve = _offset_aware(total)

    def _serve(request):
        if int(request.params["resultRecordCount"]) > limit:
            return refusal(request)
        return serve(request)

    return _serve


def test_a_json_error_500_page_is_retried_at_the_same_offset_smaller(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=100, page_replies=(json_reply(_QUERY_FAILED), _offset_aware(100)))

    pages = list(fetch_all_features(SERVICE, _layer_info(100), batch_size=1000))

    assert sum(len(page["features"]) for page in pages) == 100
    offsets_and_sizes = [
        (request.params["resultOffset"], request.params["resultRecordCount"])
        for request in http.matching(_is_query)
    ]
    assert offsets_and_sizes == [("0", "100"), ("0", "50"), ("50", "50")]
    assert http.sleeps == []  # an HTTP 200 body is the server's answer, not a blip


def test_a_json_error_500_page_walks_the_parallel_ladder(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    stub_service(
        http,
        total=200,
        page_replies=(_serves_pages_up_to(10, 200, json_reply(_QUERY_FAILED)),),
    )

    with caplog.at_level("WARNING"):
        pages = list(fetch_all_features(SERVICE, _layer_info(200), batch_size=100, max_workers=2))

    _assert_ladder_walked_the_layer(http, pages)
    # The window is re-walked from its start, whichever sibling was refused.
    assert "Error performing query operation" in caplog.text
    assert "Reducing to 50 and retrying from offset 0" in caplog.text
    assert "Reducing to 10 and retrying from offset 0" in caplog.text


def test_a_json_error_500_message_without_the_trailing_period_still_counts(monkeypatch):
    """The live Wallonia envelope has no period; the issue's example does."""
    http = FakeTransport.install(monkeypatch)
    no_period = {
        "error": {"code": 500, "message": "Error performing query operation", "details": []}
    }
    stub_service(http, total=100, page_replies=(json_reply(no_period), _offset_aware(100)))

    pages = list(fetch_all_features(SERVICE, _layer_info(100), batch_size=1000))

    assert sum(len(page["features"]) for page in pages) == 100
    assert http.param_series("resultRecordCount") == ["100", "50", "50"]


@pytest.mark.parametrize("workers", [1, 2])
def test_a_json_error_500_at_batch_size_one_names_the_server_error(monkeypatch, workers):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=2, page_replies=(json_reply(_QUERY_FAILED),))

    with pytest.raises(GeoParquetError) as excinfo:
        list(fetch_all_features(SERVICE, _layer_info(2), batch_size=1, max_workers=workers))

    message = str(excinfo.value)
    assert "refused even a page of batch_size=1" in message
    assert "Error performing query operation" in message  # what the server said
    assert "--max-allowable-offset" in message  # the lever that is left


def test_the_descent_warning_says_what_the_server_said_and_that_the_size_sticks(
    monkeypatch, caplog
):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=100, page_replies=(json_reply(_QUERY_FAILED), _offset_aware(100)))

    with caplog.at_level("WARNING"):
        list(fetch_all_features(SERVICE, _layer_info(100), batch_size=100))

    assert "batch_size=100" in caplog.text
    assert "offset 0" in caplog.text
    assert "Error performing query operation" in caplog.text
    assert "Reducing to 50" in caplog.text
    assert "keep this size" in caplog.text


@pytest.mark.parametrize("status", [500, 502, 504])
def test_a_persistent_http_500_on_a_page_descends_the_ladder_after_the_retries(monkeypatch, status):
    """A persistent 5xx on a page descends the ladder once same-size retries run out."""
    http = FakeTransport.install(monkeypatch)
    arcgis_error_page = error_reply(
        status, body=b"<html><title>Error: Error performing query operation</title></html>"
    )
    stub_service(http, total=100, page_replies=(_serves_pages_up_to(50, 100, arcgis_error_page),))

    pages = list(fetch_all_features(SERVICE, _layer_info(100), batch_size=1000))

    assert sum(len(page["features"]) for page in pages) == 100
    offsets_and_sizes = [
        (request.params["resultOffset"], request.params["resultRecordCount"])
        for request in http.matching(_is_query)
    ]
    # Three same-size attempts at 100 (the transport's retry policy, unchanged),
    # then the ladder takes over at the same offset.
    assert offsets_and_sizes == [("0", "100")] * 3 + [("0", "50"), ("50", "50")]
    assert http.sleeps == [1.0, 2.0]


def test_a_persistent_http_502_on_a_parallel_window_descends_the_ladder(monkeypatch):
    """Wallonia answered HTTP 502 from nginx for a heavy 1000-row page."""
    http = FakeTransport.install(monkeypatch)
    stub_service(
        http,
        total=200,
        page_replies=(_serves_pages_up_to(10, 200, error_reply(502)),),
    )

    pages = list(fetch_all_features(SERVICE, _layer_info(200), batch_size=100, max_workers=2))

    _assert_ladder_walked_the_layer(http, pages)


@pytest.mark.parametrize(
    "refusal",
    [html_reply(b"<html>request too large</html>"), error_reply(502)],
    ids=["html_refusal", "http_502"],
)
def test_the_parallel_ladder_does_not_care_which_window_reached_the_server_first(
    monkeypatch, refusal
):
    """The ladder gives the same result when the sibling's request lands before the offset-0 one.

    The offset-0 page is held until the sibling is recorded, which forces that order.
    """
    import geoparquet_io.core.arcgis as arcgis_module

    http = FakeTransport.install(monkeypatch)
    server = _serves_pages_up_to(10, 200, refusal)
    sibling_recorded = threading.Event()

    def _serve(request):
        if (request.params["resultOffset"], request.params["resultRecordCount"]) == ("100", "100"):
            sibling_recorded.set()
        return server(request)

    stub_service(http, total=200, page_replies=(_serve,))
    real_fetch_page = arcgis_module.fetch_features_page

    def _offset_zero_waits_for_the_sibling(service_url, offset, batch_size, *args, **kwargs):
        if (offset, batch_size) == (0, 100):
            assert sibling_recorded.wait(timeout=30), "the sibling window was never issued"
        return real_fetch_page(service_url, offset, batch_size, *args, **kwargs)

    monkeypatch.setattr(arcgis_module, "fetch_features_page", _offset_zero_waits_for_the_sibling)

    pages = list(fetch_all_features(SERVICE, _layer_info(200), batch_size=100, max_workers=2))

    first = http.matching(_is_query)[0]
    assert (first.params["resultOffset"], first.params["resultRecordCount"]) == ("100", "100")
    _assert_ladder_walked_the_layer(http, pages)


def test_a_persistent_http_500_at_batch_size_one_is_reported_as_such(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1, page_replies=(error_reply(500),))

    with pytest.raises(GeoParquetError) as excinfo:
        list(fetch_all_features(SERVICE, _layer_info(1), batch_size=1))

    assert "refused even a page of batch_size=1" in str(excinfo.value)
    assert "HTTP 500" in str(excinfo.value)
    assert len(http.matching(_is_query)) == 3  # one rung, its retries, then stop


def test_a_transient_http_500_on_a_page_is_still_retried_at_the_same_size(monkeypatch):
    """The transport's transient tolerance is unchanged: one blip costs one retry, not a rung."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=100, page_replies=(error_reply(500), _offset_aware(100)))

    pages = list(fetch_all_features(SERVICE, _layer_info(100), batch_size=100))

    assert sum(len(page["features"]) for page in pages) == 100
    assert http.param_series("resultRecordCount") == ["100", "100"]
    assert http.sleeps == [1.0]


def test_an_http_500_carrying_a_page_pressure_envelope_descends_at_once(monkeypatch):
    """Newer servers mirror the JSON code into the HTTP status; the body still decides."""
    http = FakeTransport.install(monkeypatch)
    stub_service(
        http,
        total=100,
        page_replies=(json_reply(_QUERY_FAILED, status=500), _offset_aware(100)),
    )

    pages = list(fetch_all_features(SERVICE, _layer_info(100), batch_size=1000))

    assert sum(len(page["features"]) for page in pages) == 100
    assert http.param_series("resultRecordCount") == ["100", "50", "50"]
    assert http.sleeps == []  # the envelope is the answer; no same-size retries


def test_an_http_500_carrying_a_specific_envelope_is_fatal_with_the_servers_words(monkeypatch):
    """The narrow classifier is not bypassed by the HTTP status (review of this PR)."""
    http = FakeTransport.install(monkeypatch)
    envelope = {
        "error": {"code": 500, "message": "Database connection lost", "details": ["ORA-03113"]}
    }
    stub_service(http, total=10, page_replies=(json_reply(envelope, status=500),))

    with pytest.raises(GeoParquetError) as excinfo:
        list(fetch_all_features(SERVICE, _layer_info(10), batch_size=100))

    assert "Error 500 - Database connection lost. ORA-03113" in str(excinfo.value)
    assert "--batch-size" in str(excinfo.value)
    assert len(http.matching(_is_query)) == 1
    assert http.sleeps == []


def test_a_502_with_a_proxys_json_body_keeps_its_retries_and_then_descends(monkeypatch):
    """Only ArcGIS's own 500 mirrors its envelope; a gateway's JSON body is not an answer."""
    http = FakeTransport.install(monkeypatch)
    gateway_body = {"error": {"code": "BAD_GATEWAY", "message": "upstream timed out"}}
    stub_service(
        http,
        total=100,
        page_replies=(_serves_pages_up_to(50, 100, json_reply(gateway_body, status=502)),),
    )

    pages = list(fetch_all_features(SERVICE, _layer_info(100), batch_size=1000))

    assert sum(len(page["features"]) for page in pages) == 100
    assert http.param_series("resultRecordCount") == ["100"] * 3 + ["50", "50"]
    assert http.sleeps == [1.0, 2.0]


def test_a_parallel_refusal_restarts_from_the_refused_offset(monkeypatch, caplog):
    """The page before the refused one is kept, not fetched again."""
    http = FakeTransport.install(monkeypatch)
    serve = _offset_aware(200)

    def _serve(request):
        window = (int(request.params["resultOffset"]), int(request.params["resultRecordCount"]))
        if window == (100, 100):
            return json_reply(_QUERY_FAILED)(request)
        return serve(request)

    stub_service(http, total=200, page_replies=(_serve,))

    with caplog.at_level("WARNING"):
        pages = list(fetch_all_features(SERVICE, _layer_info(200), batch_size=100, max_workers=2))

    assert sum(len(page["features"]) for page in pages) == 200
    assert "batch_size=100 at offset 100" in caplog.text
    assert "Reducing to 50 and retrying from offset 100" in caplog.text
    fifties = sorted(
        int(r.params["resultOffset"])
        for r in http.matching(_is_query)
        if r.params["resultRecordCount"] == "50"
    )
    assert fifties == [100, 150]


def test_an_error_key_that_is_not_an_envelope_is_still_reported(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=10, page_replies=(json_reply({"error": "boom"}),))

    with pytest.raises(GeoParquetError, match="Feature query: Error Unknown - boom"):
        list(fetch_all_features(SERVICE, _layer_info(10), batch_size=100))


@pytest.mark.parametrize(
    ("status", "retry_after", "expected_sleeps"),
    [
        (503, None, [1.0, 2.0]),
        (503, 30, [30.0, 30.0]),
        (501, None, [1.0, 2.0]),
    ],
)
def test_a_persistent_503_or_501_on_a_page_is_an_outage_not_a_page_problem(
    monkeypatch, status, retry_after, expected_sleeps
):
    """Service Unavailable / Not Implemented say something specific: no ladder walk."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=100, page_replies=(error_reply(status, retry_after=retry_after),))

    with pytest.raises(RemoteAccessError, match=f"HTTP error {status}"):
        list(fetch_all_features(SERVICE, _layer_info(100), batch_size=1000))

    assert http.param_series("resultRecordCount") == ["100"] * 3
    assert http.sleeps == expected_sleeps


def test_an_exhausted_http_error_never_echoes_the_request_url(monkeypatch):
    """`str(HTTPStatusError)` embeds the full URL, token included; it must not reach the user."""
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, error_reply(500))

    with pytest.raises(RemoteAccessError) as excinfo:
        get_feature_count(SERVICE, token="SECRET-TOKEN")

    assert "SECRET-TOKEN" not in str(excinfo.value)
    assert "HTTP error 500" in str(excinfo.value)


def test_the_ladder_keeps_the_esrijson_request_shape_across_a_rung(monkeypatch):
    """--output-crs sends f=json, and the smaller-page retry must too."""
    http = FakeTransport.install(monkeypatch)
    stub_service(
        http,
        total=100,
        page_replies=(json_reply(_QUERY_FAILED), _offset_aware(100)),
    )

    list(fetch_all_features(SERVICE, _layer_info(100), batch_size=1000, output_wkid=25830))

    for request in http.matching(_is_query):
        assert request.params["f"] == "json"
        assert request.params["outSR"] == "25830"
    assert http.param_series("resultRecordCount") == ["100", "50", "50"]


def test_a_persistent_http_500_on_a_countless_request_is_still_fatal(monkeypatch):
    """No page was requested, so the ladder has nothing to shrink."""
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_count, error_reply(500))

    with pytest.raises(RemoteAccessError, match="HTTP error 500"):
        get_feature_count(SERVICE)


@pytest.mark.parametrize(
    ("envelope", "needle"),
    [
        ({"code": 498, "message": "Invalid Token"}, "Invalid or expired token"),
        ({"code": 499, "message": "Token Required"}, "Invalid or expired token"),
        (
            {"code": 400, "message": "Unable to complete operation.", "details": ["Invalid field"]},
            "Error 400 - Unable to complete operation. Invalid field",
        ),
        (
            {"code": 503, "message": "Service Unavailable", "details": []},
            "Error 503 - Service Unavailable",
        ),
    ],
)
def test_json_errors_that_are_not_page_pressure_stay_fatal(monkeypatch, envelope, needle):
    """Auth, bad parameters and an unavailable service are not a page-size problem."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=10, page_replies=(json_reply({"error": envelope}),))

    with pytest.raises(GeoParquetError, match=needle):
        list(fetch_all_features(SERVICE, _layer_info(10), batch_size=100))
    assert http.param_series("resultRecordCount") == ["10"]  # one request, no ladder


def test_a_json_error_500_with_an_unrecognised_message_is_fatal_with_a_hint(monkeypatch):
    """A 500 the classifier does not know stays fatal, but tells the user the lever."""
    http = FakeTransport.install(monkeypatch)
    envelope = {"code": 500, "message": "Database connection lost", "details": ["ORA-03113"]}
    stub_service(http, total=10, page_replies=(json_reply({"error": envelope}),))

    with pytest.raises(GeoParquetError) as excinfo:
        list(fetch_all_features(SERVICE, _layer_info(10), batch_size=100))

    message = str(excinfo.value)
    assert "Error 500 - Database connection lost. ORA-03113" in message
    assert "--batch-size" in message
    assert http.param_series("resultRecordCount") == ["10"]


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("Error performing query operation.", True),
        ("Error performing query operation", True),
        ("  error PERFORMING query operation  ", True),
        ("Unable to complete operation.", True),
        ("Unable to perform query operation.", True),
        ("Database connection lost", False),
        ("", False),
        (None, False),
    ],
)
def test_the_page_pressure_classifier_normalises_the_message(message, expected):
    from geoparquet_io.core.arcgis import _is_page_pressure_error

    envelope = {"code": 500, "details": []}
    if message is not None:
        envelope["message"] = message
    assert _is_page_pressure_error(envelope) is expected


@pytest.mark.parametrize(
    ("details", "expected"),
    [
        ([], True),
        (None, True),
        (["Unable to perform query operation."], True),  # the generic phrase, nested
        (["Attempted to divide by zero."], False),  # the server said what went wrong
        ("Unable to perform query operation.", True),  # a bare string, not a list
        ("ORA-03113: end-of-file on communication channel", False),
    ],
)
def test_the_page_pressure_classifier_reads_the_details_too(details, expected):
    from geoparquet_io.core.arcgis import _is_page_pressure_error

    envelope = {"code": 500, "message": "Unable to complete operation."}
    if details is not None:
        envelope["details"] = details
    assert _is_page_pressure_error(envelope) is expected


def test_a_string_details_field_is_reported_whole(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    envelope = {"error": {"code": 400, "message": "Bad.", "details": "Invalid field"}}
    stub_service(http, total=10, page_replies=(json_reply(envelope),))

    with pytest.raises(GeoParquetError, match=r"Error 400 - Bad\. Invalid field$"):
        list(fetch_all_features(SERVICE, _layer_info(10), batch_size=100))


@pytest.mark.parametrize("code", [400, 498, 499, 501, 503, 504, "500", None])
def test_the_page_pressure_classifier_wants_exactly_code_500(code):
    from geoparquet_io.core.arcgis import _is_page_pressure_error

    envelope: dict = {"message": "Error performing query operation."}
    if code is not None:
        envelope["code"] = code
    assert _is_page_pressure_error(envelope) is False


def test_an_empty_filtered_layer_returns_the_layers_schema(monkeypatch, caplog):
    """Zero features keep the columns and geo block a non-empty fetch has."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=0)

    with caplog.at_level("WARNING"):
        table = arcgis_to_table(SERVICE, where="pop > 1e9", bbox=(-1, -1, 1, 1))

    assert table.num_rows == 0
    assert table.column_names == ["geometry", "OBJECTID", "name", "pop"]
    geo = json.loads(table.schema.metadata[b"geo"])
    assert geo["primary_column"] == "geometry"
    assert geo["columns"]["geometry"]["geometry_types"] == []
    assert "No features match filter" in caplog.text
    assert "where='pop > 1e9'" in caplog.text
    # An empty result is reported once, not also blamed on the geometry.
    assert "holds no geometries" not in caplog.text


def test_an_empty_layer_honours_include_and_exclude_cols(monkeypatch):
    """A filter matching nothing must not undo the column selection."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=0)

    included = arcgis_to_table(SERVICE, where="1=0", include_cols="name")
    assert included.column_names == ["geometry", "name"]

    excluded = arcgis_to_table(SERVICE, where="1=0", exclude_cols="geometry")
    assert excluded.column_names == ["OBJECTID", "name", "pop"]
    assert b"geo" not in (excluded.schema.metadata or {})


def test_an_empty_layer_with_geometry_excluded_writes_plain_parquet(monkeypatch, tmp_path):
    """The written file for a zero-feature result carries no geometry and no geo key."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=0)
    out = tmp_path / "empty.parquet"

    convert_arcgis_to_geoparquet(SERVICE, str(out), where="1=0", exclude_cols="geometry")

    schema = pq.read_schema(str(out))
    assert schema.names == ["OBJECTID", "name", "pop"]
    assert b"geo" not in (schema.metadata or {})


def test_an_empty_layer_is_tagged_with_the_requested_output_crs(monkeypatch):
    """A zero-feature result on the outSR path still names the CRS it asked for."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=0)

    table = arcgis_to_table(SERVICE, where="1=0", output_crs="EPSG:3857")

    crs = json.loads(table.schema.metadata[b"geo"])["columns"]["geometry"]["crs"]
    assert crs["id"] == {"authority": "EPSG", "code": 3857}


def test_an_empty_unfiltered_layer_says_so_differently(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=0)

    with caplog.at_level("WARNING"):
        arcgis_to_table(SERVICE)

    assert "Layer has no features" in caplog.text


def test_include_cols_is_pushed_to_the_server_as_outfields(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3)

    table = arcgis_to_table(SERVICE, include_cols="name,pop")

    assert http.matching(_is_query)[0].params["outFields"] == "name,pop"
    assert table.num_rows == 3


def test_exclude_cols_is_applied_after_the_download(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3)

    table = arcgis_to_table(SERVICE, exclude_cols="pop")

    assert http.matching(_is_query)[0].params["outFields"] == "*"
    assert "pop" not in table.column_names
    assert "name" in table.column_names


def test_an_unknown_column_fails_before_the_first_page(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3)

    with pytest.raises(Exception, match="nope"):
        arcgis_to_table(SERVICE, include_cols="nope")
    assert http.matching(_is_query) == []


def test_a_blank_entry_in_a_column_list_never_reaches_the_server(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3)

    with pytest.raises(InvalidParameterError):
        arcgis_to_table(SERVICE, include_cols="name,,pop")
    assert http.requests == []


def test_a_bad_output_crs_fails_before_any_request(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    with pytest.raises(InvalidParameterError, match="output_crs"):
        arcgis_to_table(SERVICE, output_crs="not-a-crs")
    assert http.requests == []


def test_a_non_positive_generalization_tolerance_fails_before_any_request(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    for tolerance in (0, -1.0):
        with pytest.raises(InvalidParameterError, match="max_allowable_offset"):
            arcgis_to_table(SERVICE, max_allowable_offset=tolerance)
    assert http.requests == []


def test_the_default_path_tags_the_table_crs84(monkeypatch, tmp_path):
    """f=geojson is WGS84 whatever the layer stores. The download leaves no temp file behind."""
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=4, layer=_layer_json(wkid=3857))

    table = arcgis_to_table(SERVICE)
    assert list(tmp_path.rglob("arcgis_*")) == []
    geo = json.loads(table.schema.metadata[b"geo"])

    assert geo["version"] == "1.1.0"
    assert geo["primary_column"] == "geometry"
    assert geo["columns"]["geometry"]["encoding"] == "WKB"
    assert geo["columns"]["geometry"]["geometry_types"] == ["Point"]
    assert geo["columns"]["geometry"]["crs"]["id"] == {"authority": "OGC", "code": "CRS84"}
    assert http.matching(_is_query)[0].params["f"] == "geojson"


def test_a_native_crs_request_warns_when_the_server_returns_another(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    http.respond(
        lambda r: r.path.endswith("/0") and not r.path.endswith("query"), json_reply(_layer_json())
    )
    http.respond(_is_count, json_reply({"count": 2}))
    http.respond(
        _is_query,
        json_reply(
            {
                "geometryType": "esriGeometryPoint",
                "spatialReference": {"wkid": 4326},
                "fields": FIELDS,
                "features": [
                    {
                        "geometry": {"x": -122.0, "y": 37.5},
                        "attributes": {"OBJECTID": 1, "name": "a", "pop": 1},
                    },
                    {
                        "geometry": {"x": -122.1, "y": 37.6},
                        "attributes": {"OBJECTID": 2, "name": "b", "pop": 2},
                    },
                ],
            }
        ),
    )

    with caplog.at_level("WARNING"):
        table = arcgis_to_table(SERVICE, output_crs="EPSG:3857")

    assert "server returned WKID 4326" in caplog.text.replace("\n", " ")
    geo = json.loads(table.schema.metadata[b"geo"])
    assert geo["columns"]["geometry"]["crs"]["id"]["code"] in (4326, "4326")
    assert http.matching(_is_query)[0].params["outSR"] == "3857"


def test_an_attribute_table_is_not_tagged_or_warned_about_a_crs(monkeypatch, caplog):
    """With geometry excluded there is no CRS to tag, so no CRS mismatch to report."""
    http = FakeTransport.install(monkeypatch)
    http.respond(
        lambda r: r.path.endswith("/0") and not r.path.endswith("query"), json_reply(_layer_json())
    )
    http.respond(_is_count, json_reply({"count": 1}))
    http.respond(
        _is_query,
        json_reply(
            {
                "geometryType": "esriGeometryPoint",
                "spatialReference": {"wkid": 4326},
                "fields": FIELDS,
                "features": [
                    {
                        "geometry": {"x": -122.0, "y": 37.5},
                        "attributes": {"OBJECTID": 1, "name": "a", "pop": 1},
                    }
                ],
            }
        ),
    )

    with caplog.at_level("WARNING"):
        table = arcgis_to_table(SERVICE, output_crs="EPSG:3857", exclude_cols="geometry")

    assert table.column_names == ["OBJECTID", "name", "pop"]
    assert b"geo" not in (table.schema.metadata or {})
    assert "server returned WKID" not in caplog.text
    assert "geometry column was excluded" in caplog.text


def test_the_written_file_is_spec_clean_and_carries_crs84(monkeypatch, tmp_path):
    """The default path never consults the layer's SR, because f=geojson is WGS84 (RFC 7946).

    The layer advertises a WKID nothing resolves, so the absent `crs` key is a true statement.
    """
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=12, layer=_layer_json(wkid=999999))
    out = tmp_path / "cities.parquet"

    convert_arcgis_to_geoparquet(SERVICE, str(out), verbose=True)

    assert spec_problems(out) == []
    assert pq.read_metadata(out).num_rows == 12
    assert geo_block(out)["primary_column"] == "geometry"
    # Read both CRS carriers separately; source_crs_string would merge them. GeoParquet 1.1 spells
    # the CRS84 default as an absent `crs` key.
    assert geo_block_crs_id(out) == "<no crs key -- resolves as OGC:CRS84>"
    assert logical_crs_id(out) == "<no native geo type>"
    assert "bbox" in pq.read_schema(out).names


def test_skip_flags_leave_the_bbox_column_off(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=6)
    out = tmp_path / "plain.parquet"

    convert_arcgis_to_geoparquet(SERVICE, str(out), skip_hilbert=True, skip_bbox=True)

    assert spec_problems(out) == []
    assert "bbox" not in pq.read_schema(out).names


def test_an_existing_output_is_refused_without_overwrite(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    out = tmp_path / "exists.parquet"
    out.write_bytes(b"not parquet")

    with pytest.raises(GeoParquetError, match="already exists"):
        convert_arcgis_to_geoparquet(SERVICE, str(out))
    assert http.requests == []


def test_overwrite_replaces_the_file(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3)
    out = tmp_path / "exists.parquet"
    out.write_bytes(b"not parquet")

    convert_arcgis_to_geoparquet(SERVICE, str(out), overwrite=True)

    assert pq.read_metadata(out).num_rows == 3
    assert spec_problems(out) == []


def test_a_where_clause_and_bbox_reach_the_page_requests(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=5)
    out = tmp_path / "filtered.parquet"

    convert_arcgis_to_geoparquet(
        SERVICE, str(out), where="pop > 1000", bbox=(-123.0, 37.0, -121.0, 38.0)
    )

    page = http.matching(_is_query)[0]
    assert page.params["where"] == "pop > 1000"
    assert page.params["geometry"] == "-123.0,37.0,-121.0,38.0"
    assert spec_problems(out) == []


def test_a_failing_service_leaves_no_output_behind(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    http.respond(lambda r: True, error_reply(500))
    out = tmp_path / "never.parquet"

    with pytest.raises(RemoteAccessError):
        convert_arcgis_to_geoparquet(SERVICE, str(out))
    assert not out.exists()
    assert len(http.requests) == 3


def test_an_unknown_esri_field_type_falls_back_to_string(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    layer = _layer_json()
    layer["fields"] = [
        {"name": "OBJECTID", "type": "esriFieldTypeOID"},
        {"name": "name", "type": "esriFieldTypeString"},
        {"name": "pop", "type": "esriFieldTypeQuantum"},
    ]
    stub_service(http, total=2, layer=layer)

    with caplog.at_level("WARNING"):
        table = arcgis_to_table(SERVICE)

    assert "Unknown ArcGIS field type 'esriFieldTypeQuantum'" in caplog.text
    assert table.schema.field("pop").type == pa.string()


def test_excluding_the_geometry_column_drops_the_geo_block(monkeypatch, caplog):
    """``--exclude-cols geometry`` returns an attribute table with no ``geo`` metadata."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3)

    with caplog.at_level("WARNING"):
        table = arcgis_to_table(SERVICE, exclude_cols="geometry")

    assert "geometry column was excluded" in caplog.text
    assert "geometry" not in table.column_names
    assert b"geo" not in (table.schema.metadata or {})


def test_excluding_the_geometry_column_writes_plain_parquet(monkeypatch, tmp_path):
    """Excluding the geometry column writes a file with no ``geo`` key."""
    from geoparquet_io.core.validate import validate_geoparquet

    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3)
    out = tmp_path / "plain.parquet"

    convert_arcgis_to_geoparquet(SERVICE, str(out), exclude_cols="geometry")

    metadata = pq.read_schema(str(out)).metadata or {}
    assert b"geo" not in metadata
    written = pq.read_table(str(out))
    assert written.column_names == ["OBJECTID", "name", "pop"]
    assert written.num_rows == 3

    # The one remaining failure is validate's file-type verdict: a plain Parquet file is not
    # GeoParquet.
    failures = [c for c in validate_geoparquet(str(out)).checks if c.status.value == "failed"]
    assert [c.name for c in failures] == ["file_type"]
    assert "No GeoParquet metadata" in failures[0].message


@pytest.mark.parametrize("write_strategy", ["duckdb-kv", "in-memory", "streaming", "disk-rewrite"])
def test_the_api_extract_with_geometry_excluded_writes_plain_parquet(
    monkeypatch, tmp_path, write_strategy
):
    """``gpio.extract_arcgis(..., exclude_cols="geometry").write()`` matches the CLI."""
    from geoparquet_io.api.table import extract_arcgis

    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3)

    table = extract_arcgis(SERVICE, exclude_cols="geometry")
    assert table.geometry_column is None

    out = tmp_path / "api.parquet"
    table.write(str(out), write_strategy=write_strategy)

    schema = pq.read_schema(str(out))
    assert schema.names == ["OBJECTID", "name", "pop"]
    assert b"geo" not in (schema.metadata or {})


def test_an_all_null_geometry_column_declares_types_unknown(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    page = _page(0, 2)
    for feature in page["features"]:
        feature["geometry"] = None
    stub_service(http, total=2, page_replies=(json_reply(page),))

    with caplog.at_level("WARNING"):
        table = arcgis_to_table(SERVICE)

    assert "holds no geometries" in caplog.text
    assert json.loads(table.schema.metadata[b"geo"])["columns"]["geometry"]["geometry_types"] == []


def test_native_output_crs_requires_an_advertised_spatial_reference(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    layer = _layer_json()
    layer["spatialReference"] = {}
    layer["extent"]["spatialReference"] = {}
    stub_service(http, total=2, layer=layer)

    with pytest.raises(GeoParquetError, match="advertises no spatial reference"):
        arcgis_to_table(SERVICE, output_crs="native")


@pytest.mark.parametrize(
    ("layer_sr", "code", "crs_id"),
    [
        ({"wkid": 25830, "latestWkid": 25830}, 25830, {"authority": "EPSG", "code": 25830}),
        ({"wkt": CRS.from_epsg(25830).to_wkt()}, 25830, {"authority": "EPSG", "code": 25830}),
        # No EPSG equivalent, so it must not be labelled as an EPSG code.
        ({"wkid": 102039}, 102039, {"authority": "ESRI", "code": 102039}),
        # Esri's legacy code for EPSG:3857 is the same CRS, so nothing to warn about.
        ({"wkid": 102100, "latestWkid": 3857}, 3857, {"authority": "EPSG", "code": 3857}),
    ],
    ids=["epsg", "wkt-only", "esri-only", "legacy-alias"],
)
def test_native_asks_for_and_writes_the_crs_of_the_layer(
    monkeypatch, caplog, layer_sr, code, crs_id
):
    http = FakeTransport.install(monkeypatch)
    layer = _layer_json() | {"spatialReference": layer_sr}
    page = json_reply(_esri_page(layer_sr if "wkid" in layer_sr else {"wkid": code}, count=3))
    stub_service(http, total=3, layer=layer, page_replies=(page,))

    with caplog.at_level("WARNING"):
        table = arcgis_to_table(SERVICE, output_crs="native")

    assert http.last.params["outSR"] == str(code)
    written = json.loads(table.schema.metadata[b"geo"])["columns"]["geometry"]["crs"]["id"]
    assert written | {"code": int(written["code"])} == crs_id
    assert "server returned" not in caplog.text


def test_a_layer_wkt_that_matches_no_crs_is_refused_under_native(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    wkt = (
        'LOCAL_CS["Custom",LOCAL_DATUM["Custom",0],UNIT["metre",1.0],'
        'AXIS["X",EAST],AXIS["Y",NORTH]]'
    )
    stub_service(http, total=2, layer=_layer_json() | {"spatialReference": {"wkt": wkt}})

    with pytest.raises(GeoParquetError, match="could not match the layer's WKT"):
        arcgis_to_table(SERVICE, output_crs="native")
    assert http.matching(_is_query) == []


#: A projection no authority registers: UTM 18N with its meridian moved half a degree.
CUSTOM_WKT = (
    'PROJCS["Custom_Transverse_Mercator",'
    'GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",'
    'SPHEROID["WGS_1984",6378137.0,298.257223563]],'
    'PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]],'
    'PROJECTION["Transverse_Mercator"],PARAMETER["False_Easting",500000.0],'
    'PARAMETER["False_Northing",0.0],PARAMETER["Central_Meridian",-75.5],'
    'PARAMETER["Scale_Factor",0.9996],PARAMETER["Latitude_Of_Origin",0.0],'
    'UNIT["Meter",1.0]]'
)


def _esri_page(spatial_reference: dict | None, count: int = 1, start: int = 0) -> dict:
    """An EsriJSON page of projected points (metres, so a CRS84 label is detectable)."""
    page = {
        "geometryType": "esriGeometryPoint",
        "fields": FIELDS,
        "features": [
            {
                "geometry": {"x": 441000.0 + 10.0 * i, "y": 4474000.0},
                "attributes": {"OBJECTID": i, "name": f"p{i}", "pop": i},
            }
            for i in range(start, start + count)
        ],
    }
    if spatial_reference is not None:
        page["spatialReference"] = spatial_reference
    return page


def test_an_unresolvable_explicit_output_crs_is_refused_before_any_request(monkeypatch, tmp_path):
    """Parseable is not resolvable: EPSG:99999 is no code, and no request is spent on it."""
    http = FakeTransport.install(monkeypatch)
    out = tmp_path / "refused.parquet"

    with pytest.raises(InvalidParameterError, match="wkid=99999 resolves under neither") as excinfo:
        convert_arcgis_to_geoparquet(SERVICE, str(out), output_crs="EPSG:99999")

    assert "OGC:CRS84" in str(excinfo.value) and "--output-crs" in str(excinfo.value)
    assert http.requests == []
    assert not out.exists()


def test_an_unresolvable_layer_wkid_is_refused_under_native_before_any_page(monkeypatch, tmp_path):
    """The layer's own SR resolves to nothing: refuse after the metadata, before the features."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3, layer=_layer_json(wkid=999999))
    out = tmp_path / "refused.parquet"

    with pytest.raises(
        GeoParquetError, match="--output-crs native: latestWkid=999999 / wkid=999999"
    ):
        convert_arcgis_to_geoparquet(SERVICE, str(out), output_crs="native")

    assert http.matching(_is_query) == []
    assert not out.exists()


def test_a_server_returning_an_unresolvable_sr_is_refused_after_the_first_page(
    monkeypatch, tmp_path
):
    """The requested code resolves, but the SR the server returned does not.

    The download stops after the first page and blames the service, not the flag.
    """
    http = FakeTransport.install(monkeypatch)
    stub_service(
        http,
        total=200,
        layer=_layer_json(wkid=26918),
        page_replies=(
            json_reply(_esri_page({"wkid": 999999}, count=100)),
            json_reply(_esri_page({"wkid": 999999}, count=100, start=100)),
        ),
    )
    out = tmp_path / "refused.parquet"

    with pytest.raises(GeoParquetError, match="service returned a spatial reference") as excinfo:
        convert_arcgis_to_geoparquet(SERVICE, str(out), output_crs="EPSG:26918")

    assert not isinstance(excinfo.value, InvalidParameterError)
    assert len(http.matching(_is_query)) == 1, "the download went on past the first page"
    assert not out.exists()


def test_a_quoted_wkid_still_resolves_and_is_not_a_mismatch(monkeypatch, tmp_path, caplog):
    """Some services quote the code; that is neither unresolvable nor "another CRS"."""
    http = FakeTransport.install(monkeypatch)
    stub_service(
        http,
        total=1,
        layer=_layer_json(wkid=26918),
        page_replies=(json_reply(_esri_page({"wkid": "26918"})),),
    )
    out = tmp_path / "quoted.parquet"

    with caplog.at_level("WARNING"):
        convert_arcgis_to_geoparquet(SERVICE, str(out), output_crs="EPSG:26918")

    assert "server returned" not in caplog.text
    assert geo_block_crs_id(out)["code"] == 26918
    assert spec_problems(out) == []


def test_a_resolvable_wkid_beside_an_unresolvable_latestwkid_is_not_a_mismatch(
    monkeypatch, tmp_path, caplog
):
    http = FakeTransport.install(monkeypatch)
    stub_service(
        http,
        total=1,
        layer=_layer_json(wkid=26918),
        page_replies=(json_reply(_esri_page({"wkid": 26918, "latestWkid": 999999})),),
    )
    out = tmp_path / "vendor_latest.parquet"

    with caplog.at_level("WARNING"):
        convert_arcgis_to_geoparquet(SERVICE, str(out), output_crs="EPSG:26918")

    assert "server returned" not in caplog.text
    assert geo_block_crs_id(out)["code"] == 26918


def test_a_wkt_beside_an_unresolvable_wkid_is_used_under_native(monkeypatch, tmp_path):
    """The server advertises a vendor WKID nothing knows, and the WKT that defines it."""
    from pyproj import CRS

    http = FakeTransport.install(monkeypatch)
    spatial_reference = {"wkid": 999999, "wkt": CRS.from_epsg(26918).to_wkt()}
    layer = _layer_json(wkid=999999)
    layer["spatialReference"] = spatial_reference
    stub_service(
        http, total=1, layer=layer, page_replies=(json_reply(_esri_page(spatial_reference)),)
    )
    out = tmp_path / "from_wkt.parquet"

    convert_arcgis_to_geoparquet(SERVICE, str(out), output_crs="native")

    assert http.matching(_is_query)[0].params["outSR"] == "26918"
    assert geo_block_crs_id(out)["code"] == 26918
    assert spec_problems(out) == []


def test_a_custom_projection_wkt_is_written_as_full_projjson(monkeypatch, tmp_path, caplog):
    """A CRS no authority registers is written out in full, name and all, with no `id`."""
    http = FakeTransport.install(monkeypatch)
    stub_service(
        http,
        total=1,
        layer=_layer_json(wkid=32618),
        page_replies=(json_reply(_esri_page({"wkid": 999999, "wkt": CUSTOM_WKT})),),
    )
    out = tmp_path / "custom.parquet"

    with caplog.at_level("WARNING"):
        convert_arcgis_to_geoparquet(SERVICE, str(out), output_crs="EPSG:32618")

    assert "server returned WKID 999999" in caplog.text.replace("\n", " ")
    crs = geo_block(out)["columns"]["geometry"]["crs"]
    assert crs["name"] == "Custom_Transverse_Mercator"
    assert "id" not in crs
    assert spec_problems(out) == []


class TestExcludeColsThatLeavesNothing:
    """``--exclude-cols`` that names every column is an error, not a no-op or an empty table."""

    def test_excluding_every_column_is_refused(self, monkeypatch):
        http = FakeTransport.install(monkeypatch)
        stub_service(http, total=3)

        with pytest.raises(InvalidParameterError) as excinfo:
            arcgis_to_table(SERVICE, exclude_cols="geometry,OBJECTID,name,pop")

        message = str(excinfo.value)
        assert "exclude" in message.lower()

    def test_refused_before_any_feature_is_downloaded(self, monkeypatch):
        http = FakeTransport.install(monkeypatch)
        stub_service(http, total=3)

        with pytest.raises(InvalidParameterError):
            arcgis_to_table(SERVICE, exclude_cols="geometry,OBJECTID,name,pop")

        assert not http.matching(_is_query), "features were downloaded before the refusal"

    def test_excluding_every_column_of_a_narrowed_selection_is_refused(self, monkeypatch):
        """``--include-cols name`` leaves ``geometry,name``; excluding both leaves nothing."""
        http = FakeTransport.install(monkeypatch)
        stub_service(http, total=3)

        with pytest.raises(InvalidParameterError):
            arcgis_to_table(SERVICE, include_cols="name", exclude_cols="geometry,name")

    def test_an_empty_layer_is_refused_too(self, monkeypatch):
        http = FakeTransport.install(monkeypatch)
        stub_service(http, total=0)

        with pytest.raises(InvalidParameterError):
            arcgis_to_table(SERVICE, where="1=0", exclude_cols="geometry,OBJECTID,name,pop")

    def test_a_partial_exclusion_still_works(self, monkeypatch):
        http = FakeTransport.install(monkeypatch)
        stub_service(http, total=3)

        table = arcgis_to_table(SERVICE, exclude_cols="OBJECTID,name,pop")

        assert table.column_names == ["geometry"]


def test_extract_arcgis_retries_a_503_through_the_shared_owner(monkeypatch, tmp_path):
    """`gpio extract arcgis` rides out a 503 via ``http_retry.make_request_with_retry``."""
    from click.testing import CliRunner

    from geoparquet_io.cli.main import cli
    from geoparquet_io.core import arcgis as arcgis_module
    from geoparquet_io.core import http_retry

    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=5, page_replies=(error_reply(503), _offset_aware(5)))
    seen = []
    real = http_retry.make_request_with_retry

    def recording(*args, **kwargs):
        seen.append(args[:2])
        return real(*args, **kwargs)

    monkeypatch.setattr(arcgis_module, "make_request_with_retry", recording)
    out = tmp_path / "retried.parquet"

    result = CliRunner().invoke(
        cli, ["extract", "arcgis", SERVICE, str(out), "--skip-hilbert", "--skip-bbox"]
    )

    assert result.exit_code == 0, result.output
    assert pq.read_metadata(out).num_rows == 5
    assert seen, "requests were made without going through http_retry"
    assert http.sleeps == [1.0]
