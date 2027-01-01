"""WFS extraction over a stubbed transport, offline through ``tests/http_transport.py``.

The oracle is the request issued and the file written; OWSLib parses a canned GetCapabilities.
"""

from __future__ import annotations

import itertools
import json
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from geoparquet_io.api import Table, ops
from geoparquet_io.core.duckdb_utils import get_duckdb_connection
from geoparquet_io.core.exceptions import GeoParquetError, RemoteAccessError
from geoparquet_io.core.geo_metadata import bounds_of
from geoparquet_io.core.http_retry import MAX_RETRY_AFTER, make_request_with_retry
from geoparquet_io.core.wfs import (
    EmptyLayerError,
    LayerNotFoundError,
    WFSError,
    _fetch_wfs_page,
    _fetch_with_spatial_tiles,
    _get_feature_count,
    _parse_gml_response,
    _probe_startindex_limit,
    convert_wfs_to_geoparquet,
    fetch_all_features_duckdb,
    get_layer_info,
    get_wfs_capabilities,
    list_available_layers,
    negotiate_wfs_version,
    wfs_to_table,
)
from tests.http_transport import (
    FakeTransport,
    bytes_reply,
    connect_error,
    error_reply,
    geojson_reply,
    protocol_error,
    reply,
    timeout_error,
    wfs_capabilities,
    xml_reply,
)
from tests.native_geo_probes import geo_block, geo_block_crs_id, logical_crs_id, spec_problems
from tests.wfs_documents import MOCK_CAPABILITIES_XML, MOCK_GML_RESPONSE

SERVICE = "https://geo.example.org/geoserver/wfs"
TYPENAME = "test:cities"

CAPABILITIES = MOCK_CAPABILITIES_XML.encode("utf-8")

SCHEMA = {
    "geometry": "Point",
    "geometry_column": "the_geom",
    "properties": {"the_geom": "Point", "name": "string", "pop": "int"},
}


def _geojson(count: int, start: int = 0, crs: str | None = None) -> dict:
    document = {
        "type": "FeatureCollection",
        "numberMatched": count,
        "features": [
            {
                "type": "Feature",
                "id": f"cities.{index}",
                "geometry": {"type": "Point", "coordinates": [-122.0 + index * 0.01, 37.5]},
                "properties": {"name": f"city-{index}", "pop": 1000 + index},
            }
            for index in range(start, start + count)
        ],
    }
    if crs:
        document["crs"] = {"type": "name", "properties": {"name": crs}}
    return document


def _is_hits(request) -> bool:
    return request.params.get("resultType") == "hits"


def _is_startindex_probe(request) -> bool:
    return request.params.get("startIndex") == "50001"


def _is_getfeature(request) -> bool:
    return not _is_hits(request) and not _is_startindex_probe(request)


def _pages(total: int, page_size: int, startindex_limit: int | None = None):
    """Serve the window the ``startIndex``/``count`` pair asks for."""

    def _serve(request):
        start = int(request.params.get("startIndex", 0))
        if startindex_limit is not None and start > startindex_limit:
            return error_reply(400)(request)
        asked = int(request.params.get("count", request.params.get("maxFeatures", total)))
        return geojson_reply(_geojson(min(asked, page_size, total - start), start=start))(request)

    return _serve


def stub_service(http, *, total, page_size=100_000, startindex_limit=None, counted=None):
    """Route a whole WFS layer: the hits probe, the startIndex probe, the pages."""
    count = total if counted is None else counted
    http.respond(_is_hits, xml_reply(f'<wfs:FeatureCollection numberMatched="{count}"/>'.encode()))
    if startindex_limit is None:
        http.respond(_is_startindex_probe, geojson_reply(_geojson(0)))
    else:
        http.respond(
            _is_startindex_probe,
            bytes_reply(
                f"startIndex is limited to {startindex_limit:,} on this server".encode(),
                status=400,
                content_type="text/plain",
            ),
        )
    http.respond(_is_getfeature, _pages(total, page_size, startindex_limit))
    return http


def _make_request(url, params=None, accept=None, timeout=60.0, retry_delay=1.0):
    """How wfs issues a GET: the shared owner, raw bytes, optional Accept."""
    return make_request_with_retry(
        "GET",
        url,
        params=params,
        headers={"Accept": accept} if accept else None,
        timeout=timeout,
        retry_delay=retry_delay,
        parse_json=False,
    )


def test_a_request_carries_gzip_and_the_accept_header(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, xml_reply(b"<ok/>"))

    body = _make_request(SERVICE, params={"request": "GetFeature"}, accept="application/json")

    assert body == b"<ok/>"
    assert http.last.headers["accept-encoding"] == "gzip, deflate"
    assert http.last.headers["accept"] == "application/json"
    assert http.last.params == {"request": "GetFeature"}


def test_a_request_without_an_accept_header_sends_none(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, xml_reply(b"<ok/>"))

    _make_request(SERVICE)

    assert http.last.headers["accept"] == "*/*"  # httpx's own default, not ours


def test_many_params_are_summarised_for_the_log_not_the_wire(monkeypatch):
    """The >5-param logging branch must not change what is sent."""
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, xml_reply(b"<ok/>"))
    params = {f"p{index}": str(index) for index in range(8)}

    _make_request(SERVICE, params=params)

    assert http.last.params == params


def test_a_dropped_connection_resets_the_pool_then_succeeds(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, protocol_error(), xml_reply(b"<ok/>"))

    assert _make_request(SERVICE) == b"<ok/>"
    assert http.resets == 1
    assert http.sleeps == [1.0]


def test_a_timeout_backs_off_then_gives_up(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, timeout_error())

    with pytest.raises(RemoteAccessError, match="Request failed after 3 attempts"):
        _make_request(SERVICE, timeout=9.0)

    assert len(http.requests) == 3
    assert http.sleeps == [1.0, 2.0]
    assert http.client_timeouts == [9.0, 9.0, 9.0]


def test_a_network_error_is_retried(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, connect_error(), xml_reply(b"<ok/>"))

    assert _make_request(SERVICE) == b"<ok/>"
    assert http.sleeps == [1.0]
    assert http.resets == 1  # one policy: a broken connection resets the pool


def test_a_custom_retry_delay_scales_the_backoff(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, timeout_error(), timeout_error(), xml_reply(b"<ok/>"))

    _make_request(SERVICE, retry_delay=0.25)

    assert http.sleeps == [0.25, 0.5]


def test_a_429_honours_an_integer_retry_after(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(429, retry_after=11), xml_reply(b"<ok/>"))

    assert _make_request(SERVICE) == b"<ok/>"
    assert http.sleeps == [11.0]


def test_a_huge_retry_after_is_capped(monkeypatch, caplog):
    """A day-long Retry-After must not park ``gpio extract wfs`` for a day."""
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(503, retry_after=86400), xml_reply(b"<ok/>"))

    with caplog.at_level("WARNING"):
        assert _make_request(SERVICE) == b"<ok/>"

    assert http.sleeps == [MAX_RETRY_AFTER]
    assert "86400" in caplog.text


def test_a_decimal_retry_after_is_honoured(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(429, retry_after="2.5"), xml_reply(b"<ok/>"))

    assert _make_request(SERVICE) == b"<ok/>"
    assert http.sleeps == [2.5]


def test_an_http_date_retry_after_is_honoured_and_capped(monkeypatch):
    """RFC 9110 allows an HTTP-date. A date far ahead waits the cap, not the date."""
    http = FakeTransport.install(monkeypatch)
    http.respond(
        SERVICE,
        error_reply(503, retry_after="Fri, 01 Jan 2100 00:00:00 GMT"),
        xml_reply(b"<ok/>"),
    )

    assert _make_request(SERVICE) == b"<ok/>"
    assert http.sleeps == [MAX_RETRY_AFTER]


def test_an_unreadable_retry_after_degrades_to_the_plain_backoff(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(503, retry_after="later"), xml_reply(b"<ok/>"))

    assert _make_request(SERVICE) == b"<ok/>"
    assert http.sleeps == [1.0]


def test_a_5xx_that_never_clears_reports_the_status(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(502))

    with pytest.raises(RemoteAccessError, match="HTTP error 502"):
        _make_request(SERVICE)
    assert len(http.requests) == 3
    assert http.sleeps == [1.0, 2.0]


@pytest.mark.parametrize("status", [401, 403])
def test_an_auth_status_raises_the_shared_message_without_retrying(monkeypatch, status):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(status))

    with pytest.raises(RemoteAccessError, match="Authentication required|Access denied"):
        _make_request(SERVICE)

    assert len(http.requests) == 1
    assert http.sleeps == []


def test_a_404_names_the_url(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(404))

    with pytest.raises(RemoteAccessError, match=r"not found \(404\)"):
        _make_request(SERVICE)
    assert len(http.requests) == 1


def test_an_unclassified_status_is_not_retried(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(418))

    with pytest.raises(RemoteAccessError, match="HTTP error 418"):
        _make_request(SERVICE)
    assert len(http.requests) == 1


def test_capabilities_are_parsed_into_layer_contents(monkeypatch):
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)

    service = get_wfs_capabilities(SERVICE, "1.1.0")

    assert sorted(service.contents) == ["test:cities", "test:roads"]


@pytest.mark.parametrize(
    ("make_error", "needle"),
    [
        (lambda: __import__("requests").exceptions.ConnectionError("x"), "Could not connect"),
        (lambda: __import__("requests").exceptions.ReadTimeout("x"), "Could not connect"),
        (
            lambda: __import__("xml.etree.ElementTree").etree.ElementTree.ParseError("x"),
            "Invalid WFS",
        ),
        (lambda: RuntimeError("something else entirely"), "Failed to get WFS capabilities"),
        # The message never decides: these words on an unclassified type stay generic.
        (lambda: RuntimeError("connection timeout xml parse"), "Failed to get WFS capabilities"),
    ],
)
def test_capability_failures_are_classified(monkeypatch, make_error, needle):
    def _boom(*_args, **_kwargs):
        raise make_error()

    monkeypatch.setattr("owslib.wfs.WebFeatureService", _boom)

    with pytest.raises(WFSError, match=needle):
        get_wfs_capabilities(SERVICE)


def test_auto_negotiation_walks_down_from_the_newest_version(monkeypatch):
    asked = wfs_capabilities(monkeypatch, {"1.1.0": CAPABILITIES}, SCHEMA)

    version, service = negotiate_wfs_version(SERVICE, "auto")

    assert version == "1.1.0"
    assert asked == ["2.0.0", "1.1.0"]
    assert "test:cities" in service.contents


def test_an_explicit_version_is_not_negotiated(monkeypatch):
    asked = wfs_capabilities(monkeypatch, {"1.1.0": CAPABILITIES}, SCHEMA)

    version, _ = negotiate_wfs_version(SERVICE, "1.1.0")

    assert version == "1.1.0"
    assert asked == ["1.1.0"]  # 2.0.0 was never tried


def test_a_server_speaking_no_supported_version_reports_all_attempts(monkeypatch):
    wfs_capabilities(monkeypatch, {}, SCHEMA)

    with pytest.raises(WFSError) as excinfo:
        negotiate_wfs_version(SERVICE, "auto")

    message = str(excinfo.value)
    assert "Tried: 2.0.0, 1.1.0, 1.0.0" in message
    assert message.count("no capabilities canned") == 3


def test_layer_info_reads_crs_bbox_and_formats_from_capabilities(monkeypatch):
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)

    info = get_layer_info(SERVICE, TYPENAME, "1.1.0")

    assert info.typename == "test:cities"
    assert info.title == "Cities"
    assert info.crs_list[0].endswith("4326")
    assert info.bbox == (-180.0, -90.0, 180.0, 90.0)
    assert "application/json" in info.available_formats
    assert info.sortable_attribute == "name"


def test_a_namespace_less_typename_still_matches(monkeypatch):
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)

    assert get_layer_info(SERVICE, "cities", "1.1.0").typename == "test:cities"


def test_an_unknown_layer_lists_what_is_available(monkeypatch):
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)

    with pytest.raises(LayerNotFoundError) as excinfo:
        get_layer_info(SERVICE, "test:absent", "1.1.0")

    assert "test:cities" in str(excinfo.value)


def test_an_unavailable_describe_feature_type_degrades_to_defaults(monkeypatch):
    wfs_capabilities(monkeypatch, CAPABILITIES, schema=None)

    info = get_layer_info(SERVICE, TYPENAME, "1.1.0")

    assert info.sortable_attribute is None


def test_list_available_layers_reports_every_feature_type(monkeypatch):
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)

    layers = list_available_layers(SERVICE, "1.1.0")

    assert [layer["typename"] for layer in layers] == ["test:cities", "test:roads"]
    assert layers[1]["bbox"] == (-125.0, 24.0, -66.0, 50.0)
    assert layers[0]["title"] == "Cities"


def test_wfs_10_has_no_hits_probe_to_issue(monkeypatch):
    http = FakeTransport.install(monkeypatch)

    assert _get_feature_count(SERVICE, TYPENAME, "1.0.0") is None
    assert http.requests == []


@pytest.mark.parametrize("attribute", ["numberOfFeatures", "numberMatched"])
def test_either_count_attribute_is_read(monkeypatch, attribute):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_hits, xml_reply(f'<wfs:FeatureCollection {attribute}="1234"/>'.encode()))

    assert _get_feature_count(SERVICE, TYPENAME, "1.1.0") == 1234


def test_the_hits_probe_uses_the_20_parameter_names(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_hits, xml_reply(b'<c numberMatched="1"/>'))

    _get_feature_count(SERVICE, TYPENAME, "2.0.0")

    assert http.last.params["typeNames"] == TYPENAME
    assert "typeName" not in http.last.params
    assert http.last.params["version"] == "2.0.0"


def test_a_bbox_reaches_the_hits_probe(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_hits, xml_reply(b'<c numberMatched="1"/>'))

    _get_feature_count(SERVICE, TYPENAME, "1.1.0", bbox=(-1, -2, 3, 4), crs="EPSG:4326")

    assert http.last.params["bbox"].startswith("-1")
    assert http.last.params["bbox"].endswith(",urn:ogc:def:crs:OGC:1.3:CRS84")


def test_a_countless_answer_is_not_a_failure(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_hits, xml_reply(b"<wfs:FeatureCollection/>"))

    with caplog.at_level("WARNING"):
        assert _get_feature_count(SERVICE, TYPENAME, "1.1.0") is None
    assert caplog.text == ""


@pytest.mark.parametrize(
    ("answer", "requests"),
    [
        pytest.param(error_reply(500), 3, id="server error"),
        # httpx raises TooManyRedirects, and the retry helper passes it on as it is.
        pytest.param(reply(302, headers={"Location": SERVICE + "?resultType=hits"}), 21, id="loop"),
    ],
)
def test_a_failed_probe_says_what_it_costs(monkeypatch, caplog, answer, requests):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_hits, answer)

    with caplog.at_level("WARNING"):
        assert _get_feature_count(SERVICE, TYPENAME, "1.1.0") is None

    assert "auto-tiling and pagination cannot engage" in caplog.text
    assert len(http.requests) == requests


def test_a_speculative_probe_failure_stays_quiet(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_hits, error_reply(400))

    with caplog.at_level("WARNING"):
        assert _get_feature_count(SERVICE, TYPENAME, "2.0.0", warn_on_failure=False) is None
    assert caplog.text == ""


def test_the_startindex_probe_reads_the_cap_out_of_the_rejection(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(
        _is_startindex_probe,
        bytes_reply(
            b"Error: startIndex is limited to 50,000 features",
            status=400,
            content_type="text/plain",
        ),
    )

    assert _probe_startindex_limit(SERVICE, TYPENAME, "1.1.0") == 50000
    assert http.last.params["startIndex"] == "50001"
    assert http.last.params["maxFeatures"] == "1"


def test_an_unparseable_cap_falls_back_to_50000(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(
        _is_startindex_probe,
        bytes_reply(b"startIndex too large", status=400, content_type="text/plain"),
    )

    assert _probe_startindex_limit(SERVICE, TYPENAME, "1.1.0") == 50000


def test_a_server_with_no_cap_returns_none_quietly(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_startindex_probe, geojson_reply(_geojson(0)))

    with caplog.at_level("WARNING"):
        assert _probe_startindex_limit(SERVICE, TYPENAME, "1.1.0") is None
    assert caplog.text == ""


def test_a_failed_startindex_probe_warns_about_unbounded_pagination(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_startindex_probe, connect_error())

    with caplog.at_level("WARNING"):
        assert _probe_startindex_limit(SERVICE, TYPENAME, "1.1.0") is None

    assert "pagination past a server's limit" in caplog.text


def test_the_probe_does_not_pin_the_timeout_of_later_requests(monkeypatch):
    """Probe first (30s builds the client), then a page and a plain request."""
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_startindex_probe, geojson_reply(_geojson(0)))
    http.respond(_is_hits, xml_reply(b'<wfs:FeatureCollection numberMatched="3"/>'))
    http.respond(_is_getfeature, geojson_reply(_geojson(3)))

    _probe_startindex_limit(SERVICE, TYPENAME, "1.1.0")
    _fetch_wfs_page(SERVICE, output_format="application/json")
    _make_request(SERVICE, params={"resultType": "hits"}, timeout=9.0)

    assert [request.timeout for request in http.requests] == [30.0, 600.0, 9.0]


def test_probe_handles_400_error_without_startindex_keyword(monkeypatch):
    """A 400 response without 'startindex' keyword returns None."""
    http = FakeTransport.install(monkeypatch)
    http.respond(
        _is_startindex_probe,
        bytes_reply(b"Bad Request: Invalid parameter", status=400, content_type="text/plain"),
    )

    result = _probe_startindex_limit(SERVICE, TYPENAME, "1.1.0")
    assert result is None


def test_a_geojson_page_becomes_an_arrow_table(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, geojson_reply(_geojson(5)))

    table = _fetch_wfs_page(SERVICE, output_format="application/json")

    assert table.num_rows == 5
    assert "geometry" in table.column_names
    assert http.last.headers["accept"] == "application/json"
    assert http.client_timeouts == [600]


def test_extract_fid_reads_pages_with_missing_null_numeric_and_mixed_ids(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    ids = ["absent", "", "7", 7, 2**63, 2**63 + 1, None, "7b"]
    document = _geojson(8)
    for feature, fid in zip(document["features"], ids, strict=True):
        feature["id"] = fid
        if fid == "absent":
            del feature["id"]
    pages = [{**document, "features": document["features"][i : i + 2]} for i in range(0, 8, 2)]
    http.respond(_is_getfeature, *map(geojson_reply, pages))

    table = fetch_all_features_duckdb(
        SERVICE, TYPENAME, "2.0.0", total_count=8, page_size=2, extract_fid=True
    )

    expected = [None, None, '"7"', "7", str(2**63), str(2**63 + 1), None, '"7b"']
    assert table["_wfs_fid"].to_pylist() == expected
    assert len(set(table["geometry"].to_pylist())) == 8


def test_a_declared_server_crs_rides_along_on_the_table(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, geojson_reply(_geojson(2, crs="urn:ogc:def:crs:EPSG::3857")))

    table = _fetch_wfs_page(SERVICE)

    # The URN form the server sent is normalised to the EPSG form gpio carries.
    assert table.schema.metadata[b"_wfs_server_crs"] == b"EPSG:3857"


def test_a_startindex_rejection_is_reported_as_such(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(
        SERVICE,
        bytes_reply(
            b"Error: startIndex exceeds the server maximum", status=400, content_type="text/plain"
        ),
    )

    with pytest.raises(WFSError, match="Server rejected paginated request"):
        _fetch_wfs_page(SERVICE)
    assert len(http.requests) == 1


def test_another_400_reports_the_body(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, bytes_reply(b"unknown typeName", status=400, content_type="text/plain"))

    with pytest.raises(WFSError, match="HTTP error 400.*unknown typeName"):
        _fetch_wfs_page(SERVICE)


def test_a_5xx_page_is_retried_by_the_page_fetcher_then_reported(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(503))

    with pytest.raises(WFSError, match="HTTP error 503"):
        _fetch_wfs_page(SERVICE)
    assert len(http.requests) == 3
    assert http.sleeps == [1.0, 2.0]


def test_a_4xx_page_is_not_retried_by_the_page_fetcher(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(404))

    with pytest.raises(WFSError, match=r"not found \(404\)"):
        _fetch_wfs_page(SERVICE)
    assert len(http.requests) == 1


def test_a_transient_page_failure_resets_the_pool_and_retries(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, connect_error(), geojson_reply(_geojson(3)))

    assert _fetch_wfs_page(SERVICE).num_rows == 3
    assert http.resets == 1
    assert http.sleeps == [1.0]  # the shared default retry_delay


def test_a_page_that_never_arrives_names_the_attempt_count(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, timeout_error())

    with pytest.raises(WFSError, match="after 3 attempts"):
        _fetch_wfs_page(SERVICE)
    assert len(http.requests) == 3
    assert http.sleeps == [1.0, 2.0]


@pytest.mark.parametrize("content_type", ["text/html", "text/plain", "application/xhtml+xml"])
def test_an_error_page_returned_with_200_is_refused(monkeypatch, content_type):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, bytes_reply(b"<html>login required</html>", content_type=content_type))

    with pytest.raises(WFSError) as excinfo:
        _fetch_wfs_page(SERVICE)
    assert content_type in str(excinfo.value)


def test_the_accept_header_follows_the_negotiated_output_format(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, geojson_reply(_geojson(1)))

    _fetch_wfs_page(SERVICE, output_format="text/xml; subtype=gml/3.1.1")

    assert "gml" in http.last.headers["accept"]


def test_a_small_layer_is_fetched_in_one_request(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=40)

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", page_size=1000)

    assert table.num_rows == 40
    assert len(http.matching(_is_getfeature)) == 1
    assert "startIndex" not in http.matching(_is_getfeature)[0].params


def test_sequential_pagination_walks_the_start_indexes(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=250, page_size=100)

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", page_size=100)

    assert table.num_rows == 250
    pages = http.matching(_is_getfeature)
    assert [page.params.get("startIndex") for page in pages] == [None, "100", "200"]
    assert [page.params["maxFeatures"] for page in pages] == ["100", "100", "50"]


def test_parallel_pagination_covers_every_window(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=250, page_size=100)

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", page_size=100, max_workers=3)

    assert table.num_rows == 250
    starts = sorted(int(page.params.get("startIndex", 0)) for page in http.matching(_is_getfeature))
    assert starts == [0, 100, 200]


def test_a_limit_clamps_the_pages_requested(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1000, page_size=100)

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", max_features=150, page_size=100)

    assert table.num_rows == 150
    assert [page.params["maxFeatures"] for page in http.matching(_is_getfeature)] == ["100", "50"]


def test_a_server_cap_shrinks_the_page_size_and_keeps_going(monkeypatch):
    """A first page shorter than asked for switches the fetch to adaptive paging."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=300, page_size=75)

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", page_size=1000)

    assert table.num_rows == 300
    sizes = [page.params.get("maxFeatures") for page in http.matching(_is_getfeature)]
    # The first request is the unpaginated single fetch (no maxFeatures at all);
    # the short answer switches the fetch to pages of exactly what the server gives.
    assert sizes[0] is None
    assert sizes[1:] == ["75", "75", "75", "75"]


def test_parallel_workers_lose_no_rows_when_the_server_caps_the_page(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=300, page_size=30)

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, "2.0.0", page_size=100, max_workers=4)

    assert table["pop"].to_pylist() == list(range(1000, 1300))


def test_a_startindex_cap_beyond_reach_is_an_actionable_error(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=500_000, page_size=100, startindex_limit=50000)

    with pytest.raises(WFSError) as excinfo:
        fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", page_size=100)

    message = str(excinfo.value)
    assert "limits startIndex to 50,000" in message
    assert "--auto-tile" in message


def _stub_short_layer(monkeypatch, *, counted, held, page=_geojson):
    """A server that counts ``counted`` features and holds ``held``."""
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)
    http = FakeTransport.install(monkeypatch)
    count = f' numberMatched="{counted}"' if counted else ""
    http.respond(_is_hits, xml_reply(f"<wfs:FeatureCollection{count}/>".encode()))
    http.respond(_is_startindex_probe, geojson_reply(_geojson(0)))

    def _serve(request):
        start = int(request.params.get("startIndex", 0))
        asked = int(request.params.get("count", request.params.get("maxFeatures", held)))
        return geojson_reply(page(min(asked, held - start), start=start))(request)

    http.respond(_is_getfeature, _serve)
    return http


@pytest.mark.parametrize("page_size", [100, 1000])
def test_missing_features_fail_the_download_unless_tiling_is_off(monkeypatch, caplog, page_size):
    http = _stub_short_layer(monkeypatch, counted=300, held=250)
    message = "server counted 300 features but sent 250"

    with pytest.raises(GeoParquetError, match=f"{message}.*--no-auto-tile"):
        wfs_to_table(SERVICE, TYPENAME, page_size=page_size)
    # The count, one recount, and the count of the version that sent the features.
    assert len(http.matching(_is_hits)) == 3

    table = wfs_to_table(SERVICE, TYPENAME, page_size=page_size, auto_tile=False)
    assert table.num_rows == 250
    assert message in caplog.text


@pytest.mark.parametrize(
    ("version", "limit", "warns"),
    [("1.0.0", None, True), ("2.0.0", None, True), ("2.0.0", 5, False)],
)
def test_a_download_that_cannot_be_checked_says_so(monkeypatch, caplog, version, limit, warns):
    _stub_short_layer(monkeypatch, counted=None, held=10)

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, version, max_features=limit)

    assert table.num_rows == (limit or 10)
    assert ("cannot check that the download is complete" in caplog.text) is warns


def test_a_capped_server_that_ignores_the_offset_is_tiled(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)

    def _serve(request):
        box = request.params.get("bbox", "-180,-90,180,90").split(",")[:4]
        xmin, ymin, xmax, ymax = map(float, box)
        inside = [i for i in range(300) if xmin <= i - 150 <= xmax and ymin <= 37.5 <= ymax]
        if _is_hits(request):
            reply = f'<wfs:FeatureCollection numberMatched="{len(inside)}"/>'
            return xml_reply(reply.encode())(request)
        document = _geojson(300)
        for index, feature in enumerate(document["features"]):
            feature["geometry"]["coordinates"] = [index - 150, 37.5]
        features = [document["features"][i] for i in inside[:100]]
        return geojson_reply({**document, "features": features})(request)

    http.respond(lambda _request: True, _serve)

    table = wfs_to_table(SERVICE, TYPENAME)

    assert sorted(table["pop"].to_pylist()) == list(range(1000, 1300))


@pytest.mark.parametrize("auto_tile", [True, False])
def test_counts_that_differ_by_version_only_warn(monkeypatch, caplog, auto_tile):
    """WFS 2.0.0 counts 300. The 250 of 1.1.0 can be right, or capped like the pages."""
    http = _stub_short_layer(monkeypatch, counted=250, held=250)
    http.respond(
        lambda request: _is_hits(request) and request.params["version"] == "2.0.0",
        xml_reply(b'<wfs:FeatureCollection numberMatched="300"/>'),
    )
    http.routes.insert(0, http.routes.pop())

    table = wfs_to_table(SERVICE, TYPENAME, version="1.1.0", auto_tile=auto_tile)

    assert table.num_rows == 250
    assert "300" in caplog.text and "250" in caplog.text


@pytest.mark.parametrize("auto_tile", [True, False])
def test_ids_numbered_per_response_do_not_make_a_page_a_repeat(monkeypatch, auto_tile):
    http = _stub_short_layer(
        monkeypatch, counted=200, held=200, page=lambda n, start=0: _numbered(_geojson(n, start))
    )

    table = wfs_to_table(SERVICE, TYPENAME, page_size=50, auto_tile=auto_tile)

    assert sorted(table["pop"].to_pylist()) == list(range(1000, 1200))
    assert len(http.matching(_is_getfeature)) == 4


def _numbered(document):
    for index, feature in enumerate(document["features"]):
        feature["id"] = f"cities.{index}"
    return document


def _page_with_a_row_of_the_page_before(count, start=0):
    document = _geojson(count, start=start)
    if start:
        document["features"][0] = _geojson(1, start=start - 1)["features"][0]
    return document


def test_a_row_sent_twice_only_warns_without_auto_tile(monkeypatch, caplog):
    page = _page_with_a_row_of_the_page_before
    _stub_short_layer(monkeypatch, counted=200, held=200, page=page)

    with pytest.raises(WFSError, match="1 features more than once.*--sort-by.*--no-auto-tile"):
        wfs_to_table(SERVICE, TYPENAME, page_size=100)

    assert wfs_to_table(SERVICE, TYPENAME, page_size=100, auto_tile=False).num_rows == 200
    assert "1 features more than once" in caplog.text


def test_a_paged_layer_that_sends_nothing_says_so(monkeypatch):
    _stub_short_layer(monkeypatch, counted=100, held=0)

    with pytest.raises(GeoParquetError, match="counted 100 features but sent 0. Run it again.$"):
        wfs_to_table(SERVICE, TYPENAME, page_size=50)
    with pytest.raises(EmptyLayerError):
        wfs_to_table(SERVICE, TYPENAME, page_size=50, auto_tile=False)


def test_a_row_sent_twice_under_another_id_warns(monkeypatch, caplog):
    """Ids numbered per response cannot tell a repeat from a second, equal feature."""
    _stub_short_layer(
        monkeypatch,
        counted=200,
        held=200,
        page=lambda n, start=0: _numbered(_page_with_a_row_of_the_page_before(n, start)),
    )

    assert wfs_to_table(SERVICE, TYPENAME, page_size=100).num_rows == 200
    assert "1 downloaded rows equal another row" in caplog.text


def test_tiles_stop_splitting_when_the_count_of_an_ignored_bbox_moves(monkeypatch):
    page = _page_ignoring_the_offset(lambda _start, index: index)
    http = _stub_short_layer(monkeypatch, counted=200, held=200, page=page)
    counts = itertools.cycle([200, 203, 197, 201, 199])
    http.respond(
        _is_hits,
        lambda request: xml_reply(
            f'<wfs:FeatureCollection numberMatched="{next(counts)}"/>'.encode()
        )(request),
    )
    http.routes.insert(0, http.routes.pop())

    with pytest.raises(WFSError, match="repeats the page before it"):
        wfs_to_table(SERVICE, TYPENAME, page_size=100)


def _page_ignoring_the_offset(ids):
    """The first rows whatever the offset, with ids of the given kind."""

    def _page(count, start=0):
        document = _geojson(count)
        for index, feature in enumerate(document["features"]):
            feature["id"] = ids(start, index)
        return document

    return _page


@pytest.mark.parametrize(
    "ids",
    [
        lambda _start, index: f"cities.{index}",
        lambda start, index: f"fid-{start:x}_{index:x}_-7fff",
        lambda _start, _index: None,
    ],
    ids=["ids", "ids-made-up-per-request", "no-ids"],
)
def test_a_server_that_repeats_a_page_fails_the_download(monkeypatch, caplog, ids):
    _stub_short_layer(monkeypatch, counted=200, held=200, page=_page_ignoring_the_offset(ids))

    with pytest.raises(WFSError, match="offset 100 repeats the page before it.*--no-auto-tile"):
        wfs_to_table(SERVICE, TYPENAME, page_size=100)  # the stub ignores a tile's bbox too
    with pytest.raises(WFSError, match="Without --limit"):
        wfs_to_table(SERVICE, TYPENAME, page_size=100, limit=150)

    assert wfs_to_table(SERVICE, TYPENAME, page_size=100, auto_tile=False).num_rows == 100
    assert "counted 200 features but sent 100" in caplog.text


@pytest.mark.parametrize("auto_tile", [True, False])
def test_a_repeated_page_after_the_last_row_is_harmless(monkeypatch, caplog, auto_tile):
    """A --limit above the layer size asks for one page more than there is."""
    _stub_short_layer(
        monkeypatch,
        counted=100,
        held=200,
        page=_page_ignoring_the_offset(lambda _start, index: index),
    )

    table = wfs_to_table(SERVICE, TYPENAME, page_size=100, limit=200, auto_tile=auto_tile)

    assert table.num_rows == 100
    assert "Incomplete" not in caplog.text


@pytest.mark.parametrize("reader", [ops.from_wfs, Table.from_wfs])
def test_the_python_api_can_name_the_sort_attribute(monkeypatch, reader):
    http = _stub_short_layer(monkeypatch, counted=200, held=200)

    reader(SERVICE, TYPENAME, page_size=100, sort_by="pop")

    assert {request.params.get("sortBy") for request in http.matching(_is_getfeature)} == {"pop"}


def test_equal_rows_without_ids_only_warn(monkeypatch, caplog):
    """Two equal rows can be two features, or one that moved to the next page."""

    def _page(count, start=0):
        document = _geojson(count, start=start)
        for feature in document["features"]:
            del feature["id"]
            if feature["properties"]["pop"] == 1150:
                feature.update(_geojson(1, start=50)["features"][0], id=None)
        return document

    _stub_short_layer(monkeypatch, counted=200, held=200, page=_page)

    table = wfs_to_table(SERVICE, TYPENAME, page_size=100)

    assert table.num_rows == 200
    assert "1 downloaded rows equal another row, and no usable feature ids" in caplog.text


def test_a_limit_reaches_past_a_count_that_is_too_low(monkeypatch):
    _stub_short_layer(monkeypatch, counted=150, held=250)

    table = wfs_to_table(SERVICE, TYPENAME, page_size=100, limit=200)

    assert table.num_rows == 200


@pytest.mark.parametrize("output_format", ["json", "gml"])
def test_the_declared_schema_decides_what_stays_text(monkeypatch, output_format):
    """Page by page: "01" and a long id look like numbers, and the rest like other types."""
    row = {
        "code": "01",
        "long_id": "1234567890123456789012",
        "note": "2020-01-02T03:04:05+02:00",
        "guid": "123E4567-E89B-12D3-A456-426614174000",
        "size": "1.10",
        "undeclared": "2020-01-02",
        "levels": ["1", "02"],
        "codes": ["1", "02"],
        "visits": ["2020-01-02T03:04:05+02:00", "2020-01-03T03:04:05+02:00"],
    }
    declared = dict.fromkeys(["code", "long_id", "note", "guid", "codes"], "string")
    declared |= {"size": "decimal", "levels": "int", "visits": "dateTime"}
    wfs_capabilities(monkeypatch, CAPABILITIES, {"geometry_column": "g", "properties": declared})
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_hits, xml_reply(b'<wfs:FeatureCollection numberOfFeatures="4"/>'))
    http.respond(_is_startindex_probe, geojson_reply(_geojson(0)))

    def _serve(request):
        start = int(request.params.get("startIndex", 0))
        if output_format == "json":
            page = _geojson(2, start=start)
            for feature in page["features"]:
                feature["properties"] = row
            return geojson_reply(page)(request)
        members = "".join(
            f'<gml:featureMember><t:a gml:id="a.{start + i}">'
            + "".join(
                f"<t:{name}>{value}</t:{name}>"
                for name, values in row.items()
                for value in ([values] if isinstance(values, str) else values)
            )
            + f"<t:g><gml:Point><gml:pos>{i} 1</gml:pos></gml:Point></t:g></t:a></gml:featureMember>"
            for i in range(2)
        )
        return xml_reply(
            '<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs" '
            f'xmlns:gml="http://www.opengis.net/gml" xmlns:t="urn:t">{members}'
            "</wfs:FeatureCollection>".encode()
        )(request)

    http.respond(_is_getfeature, _serve)

    table = wfs_to_table(SERVICE, TYPENAME, page_size=2, max_workers=2)

    expected = row | {"size": 1.1, "undeclared": date(2020, 1, 2), "levels": [1, 2]}
    assert table.select(list(row)).to_pylist() == [expected] * 4


def test_a_gml_page_with_a_schema_keeps_its_text_and_its_empty_columns(tmp_path):
    """GDAL takes the types from the schema that a response names, and drops the offset of a time."""
    (tmp_path / "response.xsd").write_text(
        '<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema" targetNamespace="urn:t" '
        'xmlns:gml="http://www.opengis.net/gml" xmlns:t="urn:t" elementFormDefault="qualified">'
        '<xs:element name="a" type="t:aType" substitutionGroup="gml:_Feature"/>'
        '<xs:complexType name="aType"><xs:complexContent>'
        '<xs:extension base="gml:AbstractFeatureType"><xs:sequence>'
        '<xs:element name="seen" type="xs:dateTime"/><xs:element name="code" type="xs:int"/>'
        '<xs:element name="never" type="xs:double"/>'
        '<xs:element name="g" type="gml:PointPropertyType"/>'
        "</xs:sequence></xs:extension></xs:complexContent></xs:complexType></xs:schema>"
    )
    body = tmp_path / "response.gml"
    body.write_text(
        '<wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs" xmlns:t="urn:t" '
        'xmlns:gml="http://www.opengis.net/gml"><gml:featureMember><t:a>'
        "<t:seen>2020-01-02T03:04:05+02:00</t:seen><t:code>01</t:code>"
        "<t:g><gml:Point><gml:pos>1 1</gml:pos></gml:Point></t:g>"
        "</t:a></gml:featureMember><gml:featureMember><t:a><t:code>02</t:code></t:a>"
        "</gml:featureMember></wfs:FeatureCollection>"
    )

    con = get_duckdb_connection(load_spatial=True)
    table = _parse_gml_response(con, str(body), False, "text/xml")

    # The second feature has no geometry, which crashed the process when GDAL used the schema.
    assert table.select(["seen", "code", "never"]).to_pylist() == [
        {"seen": "2020-01-02T03:04:05+02:00", "code": "01", "never": None},
        {"seen": None, "code": "02", "never": None},
    ]
    assert table["geometry"].null_count == 1


def test_a_page_without_values_does_not_turn_numbers_into_text(monkeypatch):
    def _page(count, start=0):
        document = _geojson(count, start=start)
        for feature in document["features"]:
            values = {"level": None, "tags": None} if start == 0 else {"level": 1e-7, "tags": ["a"]}
            feature["properties"] = {**values, "empty": None}
        return document

    _stub_short_layer(monkeypatch, counted=4, held=4, page=_page)

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, page_size=2)

    assert table["level"].to_pylist() == [None, None, 1e-7, 1e-7]
    assert table["tags"].to_pylist() == [None, None, ["a"], ["a"]]
    assert table["empty"].null_count == 4


@pytest.mark.parametrize(
    ("properties", "names"),
    [
        ({"geometry": "stone"}, ["geometry_1", "geometry"]),
        ({"Geometry": "stone", "geometry_1": 1}, ["geometry_2", "Geometry", "geometry_1"]),
        (
            {"geometry": "a", "Geometry": "b", "geometry_1": "c"},
            ["geometry_3", "geometry", "Geometry_2", "geometry_1"],
        ),
        ({"name": "low", "Name": "Up", "size": 1.5}, ["geometry", "name", "Name_1", "size"]),
    ],
)
@pytest.mark.parametrize("route", ["pages", "tiles", "reprojected", "local bbox"])
def test_attributes_keep_colliding_names(monkeypatch, tmp_path, route, properties, names):
    """An attribute is absent from the first page, so one page cannot decide the names."""

    def _page(count, start=0):
        document = _geojson(count, start=start)
        for feature in document["features"]:
            feature["properties"] = {} if start == 0 else dict(properties)
        return document

    http = _stub_short_layer(monkeypatch, counted=4, held=4, page=_page)
    options = {
        "reprojected": {"output_crs": "EPSG:3857"},
        "local bbox": {"bbox": (-130, 30, -110, 40), "bbox_mode": "local"},
    }.get(route, {})
    if route == "tiles":
        refusal = bytes_reply(b"startIndex is limited to 2", status=400, content_type="text/plain")
        http.respond(_is_startindex_probe, refusal)
        http.routes.insert(0, http.routes.pop())
    out = tmp_path / "out.parquet"

    convert_wfs_to_geoparquet(
        SERVICE,
        TYPENAME,
        str(out),
        page_size=1 if route == "tiles" else 2,
        skip_bbox=True,
        **options,
    )

    table = pq.read_table(out)
    assert sorted(table.column_names) == sorted(names)
    assert json.loads(table.schema.metadata[b"geo"])["primary_column"] == names[0]
    held = [row for row in table.to_pylist() if row[names[1]] is not None]
    assert [[row[name] for name in names[1:]] for row in held] == [[*properties.values()]] * len(
        held
    )
    assert held and Table(table).geometry_column == names[0]


def test_text_beside_numbers_in_one_property_is_not_quoted(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=3)
    page = _geojson(3)
    for feature, value in zip(page["features"], ["park", 5, {"a": 1}], strict=True):
        feature["properties"]["mixed"] = value
    page["features"][0]["geometry"] = None
    http.routes[-1].replies = [geojson_reply(page)]

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, "2.0.0")

    assert [value is None for value in table["geometry"].to_pylist()] == [True, False, False]
    assert table["mixed"].to_pylist() == ["park", "5", '{"a":1}']


@pytest.mark.parametrize(
    ("held", "counted", "limit", "rows"),
    [
        pytest.param(550, 550, 5000, 550, id="limit-above-the-layer-size"),
        pytest.param(1000, 550, 590, 590, id="server-counts-too-few"),
        pytest.param(550, "unknown", 5000, 550, id="no-count"),
        pytest.param(1000, 550, 5000, 600, id="limit-past-the-cap"),
        pytest.param(0, 0, 5000, 0, id="nothing-matches"),
    ],
)
def test_a_limit_with_a_startindex_cap(monkeypatch, caplog, held, counted, limit, rows):
    """The stub refuses a page that starts past the cap of 500."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=held, page_size=100, startindex_limit=500, counted=counted)

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, "2.0.0", page_size=100, max_features=limit)

    assert table.num_rows == rows
    assert ("cannot check that the download is complete" in caplog.text) is (
        rows == 600 or counted == "unknown"
    )


def test_short_pages_that_end_past_the_startindex_cap_say_why(monkeypatch):
    """Full pages of 300 reach all 600 rows, but the server sends 90 at a time."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=600, page_size=90, startindex_limit=500)

    with pytest.raises(WFSError, match="only 540 of 600 features are reachable"):
        fetch_all_features_duckdb(SERVICE, TYPENAME, "2.0.0", page_size=300)


def test_the_startindex_cap_is_checked_against_the_last_page_start(monkeypatch):
    """Pages of 200 start at 400 and then at 600, which is past the cap of 500."""
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=650, startindex_limit=500)

    with pytest.raises(WFSError, match="only 600 of 650 features are reachable"):
        fetch_all_features_duckdb(SERVICE, TYPENAME, "2.0.0", page_size=200)


def test_a_sortby_attribute_reaches_every_page(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=150, page_size=100)

    fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", page_size=100, sort_by="name")

    assert all(page.params["sortBy"] == "name" for page in http.matching(_is_getfeature))


def test_a_page_failure_names_the_offset(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_hits, xml_reply(b'<c numberMatched="300"/>'))
    http.respond(_is_startindex_probe, geojson_reply(_geojson(0)))
    http.respond(_is_getfeature, geojson_reply(_geojson(100)), error_reply(500))

    with pytest.raises(WFSError, match="Failed to fetch 100 features at offset 100"):
        fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", page_size=100)


def test_a_parallel_page_failure_names_the_offset(monkeypatch):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_hits, xml_reply(b'<c numberMatched="300"/>'))
    http.respond(_is_startindex_probe, geojson_reply(_geojson(0)))
    http.respond(_is_getfeature, error_reply(500))

    with pytest.raises(WFSError, match=r"Failed to fetch 100 features at offset \d+"):
        fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", page_size=100, max_workers=3)


def test_an_unknowable_count_falls_back_to_a_single_request(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    http.respond(_is_hits, xml_reply(b"<c/>"))
    http.respond(_is_getfeature, geojson_reply(_geojson(7)))

    with caplog.at_level("WARNING"):
        table = fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", page_size=10)

    assert table.num_rows == 7
    assert len(http.matching(_is_getfeature)) == 1


def test_every_request_runs_with_the_timeout_its_caller_asked_for(monkeypatch, tmp_path):
    """The hits probe (60s) builds the shared client first; pages still get 600s.

    The client keeps the timeout it was built with, so a timeout travels with each request.
    """
    http = stub_service(FakeTransport.install(monkeypatch), total=30)
    wfs_capabilities(monkeypatch, CAPABILITIES, schema=SCHEMA)

    convert_wfs_to_geoparquet(
        SERVICE, TYPENAME, str(tmp_path / "out.parquet"), version="1.1.0", page_size=10
    )

    hits = [r.timeout for r in http.requests if _is_hits(r)]
    probes = [r.timeout for r in http.requests if _is_startindex_probe(r)]
    pages = [r.timeout for r in http.requests if _is_getfeature(r)]
    assert hits == [60.0]
    assert probes and set(probes) == {30.0}
    assert len(pages) >= 3 and set(pages) == {600.0}


def test_the_written_file_is_spec_clean(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)
    stub_service(http, total=30)
    out = tmp_path / "cities.parquet"

    convert_wfs_to_geoparquet(SERVICE, TYPENAME, str(out), version="1.1.0", verbose=True)

    assert spec_problems(out) == []
    assert pq.read_metadata(out).num_rows == 30
    assert geo_block(out)["primary_column"] == "geometry"
    # Both CRS carriers read separately, never merged through source_crs_string.
    assert geo_block_crs_id(out) == "<no crs key -- resolves as OGC:CRS84>"
    assert logical_crs_id(out) == "<no native geo type>"
    assert "bbox" in pq.read_schema(out).names
    assert geo_block(out)["columns"]["geometry"]["encoding"] == "WKB"


def test_the_negotiated_output_format_reaches_the_getfeature_request(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)
    stub_service(http, total=5)

    convert_wfs_to_geoparquet(
        SERVICE, TYPENAME, str(tmp_path / "o.parquet"), version="1.1.0", skip_hilbert=True
    )

    page = http.matching(_is_getfeature)[0]
    assert page.params["outputFormat"] == "application/json"
    assert page.params["typeName"] == TYPENAME
    assert page.params["service"] == "WFS"


def test_a_limit_and_skip_flags_are_honoured_end_to_end(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)
    stub_service(http, total=100)
    out = tmp_path / "limited.parquet"

    convert_wfs_to_geoparquet(
        SERVICE,
        TYPENAME,
        str(out),
        version="1.1.0",
        limit=12,
        skip_hilbert=True,
        skip_bbox=True,
    )

    assert pq.read_metadata(out).num_rows == 12
    assert "bbox" not in pq.read_schema(out).names
    assert spec_problems(out) == []


def test_an_existing_output_is_refused_without_overwrite(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    out = tmp_path / "exists.parquet"
    out.write_bytes(b"not parquet")

    # The owner's refusal, not a WFS-local re-raise
    with pytest.raises(GeoParquetError, match="Output file already exists"):
        convert_wfs_to_geoparquet(SERVICE, TYPENAME, str(out), version="1.1.0")
    assert http.requests == []


def test_overwrite_replaces_the_file(monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)
    stub_service(http, total=6)
    out = tmp_path / "exists.parquet"
    out.write_bytes(b"not parquet")

    convert_wfs_to_geoparquet(SERVICE, TYPENAME, str(out), version="1.1.0", overwrite=True)

    assert pq.read_metadata(out).num_rows == 6
    assert spec_problems(out) == []


def test_a_service_url_query_parameter_survives_every_request(monkeypatch, tmp_path):
    """httpx `params=` replaces a URL's query; gpio merges instead."""
    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)
    stub_service(http, total=8)
    keyed = SERVICE + "?apikey=secret"

    convert_wfs_to_geoparquet(
        keyed, TYPENAME, str(tmp_path / "keyed.parquet"), version="1.1.0", skip_hilbert=True
    )

    assert http.requests
    assert all(request.params.get("apikey") == "secret" for request in http.requests)


def _projected_capabilities(srs: str) -> bytes:
    """The mock document with one layer CRS, so negotiation cannot pick 4326."""
    xml = MOCK_CAPABILITIES_XML.replace(
        "<wfs:OtherSRS>urn:ogc:def:crs:EPSG::3857</wfs:OtherSRS>", ""
    ).replace("urn:ogc:def:crs:EPSG::4326", srs)
    return xml.encode("utf-8")


def _projected_pages(declared: str):
    """A GeoJSON page in ETRS89 / UTM 30N that declares ``declared`` as its CRS."""

    def _serve(request):
        document = _geojson(3, crs=declared)
        for index, feature in enumerate(document["features"]):
            feature["geometry"]["coordinates"] = [441000.0 + index * 10, 4471000.0]
        return geojson_reply(document)(request)

    return _serve


def _stub_projected_layer(monkeypatch, srs: str):
    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, _projected_capabilities(srs), SCHEMA)
    http.respond(_is_hits, xml_reply(b'<wfs:FeatureCollection numberMatched="3"/>'))
    http.respond(_is_startindex_probe, geojson_reply(_geojson(0)))
    http.respond(_is_getfeature, _projected_pages(srs))
    return http


def test_a_bbox_on_a_projected_layer_is_labelled_with_the_layer_crs(monkeypatch, tmp_path):
    """The bbox names the layer CRS, so the server applies the filter."""
    http = _stub_projected_layer(monkeypatch, "urn:ogc:def:crs:EPSG::25830")
    out = tmp_path / "madrid.parquet"

    convert_wfs_to_geoparquet(
        SERVICE,
        TYPENAME,
        str(out),
        version="1.1.0",
        bbox=(440000.0, 4470000.0, 450000.0, 4480000.0),
        bbox_mode="server",
    )

    pages = [r for r in http.requests if _is_getfeature(r)]
    assert pages
    assert {r.params["bbox"] for r in pages} == {"440000.0,4470000.0,450000.0,4480000.0,EPSG:25830"}
    assert {r.params["srsName"] for r in pages} == {"urn:ogc:def:crs:EPSG::25830"}
    assert spec_problems(out) == []
    assert geo_block_crs_id(out) == {"authority": "EPSG", "code": 25830}


@pytest.mark.parametrize(
    ("listed", "gml_position"),
    [
        ("EPSG:4326", None),
        ("EPSG:4326", "-122.4194 37.7749"),
        ("urn:ogc:def:crs:EPSG::4326", "37.7749 -122.4194"),
    ],
    ids=["geojson-short", "gml-short-is-lon-lat", "gml-urn-is-lat-lon"],
)
def test_srsname_is_sent_as_listed_and_gml_axis_order_follows_it(monkeypatch, listed, gml_position):
    """QGIS Server answers 400 to the URN of a CRS it lists as EPSG:4326."""
    urn = "urn:ogc:def:crs:EPSG::4326"
    wfs_capabilities(monkeypatch, CAPABILITIES.replace(urn.encode(), listed.encode()), SCHEMA)
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1)
    page = geojson_reply(_geojson(1))
    if gml_position:
        gml = MOCK_GML_RESPONSE.replace(urn, listed).replace("37.7749 -122.4194", gml_position)
        page = xml_reply(gml.encode())

    def _only_the_listed_spelling(request):
        if request.params.get("srsName") != listed:
            return error_reply(400, body=b"srsName error: not valid.")(request)
        return page(request)

    http.routes[-1].replies = [_only_the_listed_spelling]

    table = wfs_to_table(SERVICE, TYPENAME, version="1.1.0")

    x, y = (-122.4194, 37.7749) if gml_position else (-122.0, 37.5)
    assert bounds_of(table, "geometry")[:2] == pytest.approx((x, y))


@pytest.mark.parametrize("declared", [None, "urn:ogc:def:crs:EPSG::4326"])
def test_an_output_crs_the_layer_does_not_offer_is_reprojected_to(monkeypatch, tmp_path, declared):
    wfs_capabilities(monkeypatch, CAPABILITIES.replace(b"EPSG::3857", b"EPSG::4258"), SCHEMA)
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1)
    http.routes[-1].replies = [geojson_reply(_geojson(1, crs=declared))]
    out = tmp_path / "cities.parquet"

    convert_wfs_to_geoparquet(SERVICE, TYPENAME, str(out), output_crs="EPSG:3857", strict_crs=True)

    assert geo_block_crs_id(out) == {"authority": "EPSG", "code": 3857}
    x, y = bounds_of(pq.read_table(out), "geometry")[:2]
    assert (x, y) == pytest.approx((-13580977.88, 4509031.39), abs=0.01)


@pytest.mark.parametrize("position", [(180.0000001, 40), (500_000, 400_000)])
@pytest.mark.parametrize("listed", [b"EPSG::4326", b"EPSG::4258"])
def test_only_coordinates_in_an_unknown_crs_are_not_reprojected(monkeypatch, position, listed):
    wfs_capabilities(
        monkeypatch,
        CAPABILITIES.replace(b"EPSG::3857", listed).replace(b"EPSG::4326", listed),
        SCHEMA,
    )
    http = FakeTransport.install(monkeypatch)
    stub_service(http, total=1)
    page = _geojson(1)
    page["features"][0]["geometry"]["coordinates"] = position
    http.routes[-1].replies = [geojson_reply(page)]

    if position[0] < 200:
        assert wfs_to_table(SERVICE, TYPENAME, output_crs="EPSG:3857").num_rows == 1
        return
    with pytest.raises(WFSError, match="does not say which CRS they are in"):
        wfs_to_table(SERVICE, TYPENAME, output_crs="EPSG:3857")


def test_an_unresolvable_output_crs_fails_before_any_request(monkeypatch):
    asked = wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)

    for label in ("EPSG:999999", ""):
        with pytest.raises(WFSError, match=f"could not resolve the CRS '{label}'"):
            wfs_to_table(SERVICE, TYPENAME, output_crs=label)
    assert asked == []


def test_a_legacy_urn_layer_crs_is_written_as_its_epsg_code(monkeypatch, tmp_path):
    """The legacy geographicCRS URN is EPSG:25830, not a CRS84 default."""
    _stub_projected_layer(monkeypatch, "urn:EPSG:geographicCRS:25830")
    out = tmp_path / "legacy.parquet"

    convert_wfs_to_geoparquet(SERVICE, TYPENAME, str(out), version="1.1.0")

    assert spec_problems(out) == []
    assert geo_block_crs_id(out) == {"authority": "EPSG", "code": 25830}


def test_an_unresolvable_layer_crs_is_refused_and_nothing_is_written(monkeypatch, tmp_path):
    """A file that labels projected coordinates as lon/lat is worse than none."""
    _stub_projected_layer(monkeypatch, "urn:EPSG:def:crs:::999999")
    out = tmp_path / "refused.parquet"

    with pytest.raises(WFSError, match="could not resolve"):
        convert_wfs_to_geoparquet(SERVICE, TYPENAME, str(out), version="1.1.0")

    assert not out.exists()


def _hits_matching_the_bbox(request):
    """396 features in the layer, 3 inside any bbox: what a real server counts."""
    matched = 3 if "bbox" in request.params else 396
    body = f'<wfs:FeatureCollection numberMatched="{matched}"/>'.encode()
    return xml_reply(body)(request)


def test_a_server_bbox_is_counted_with_the_bbox_so_a_small_result_is_not_a_cap(
    monkeypatch, tmp_path
):
    """The count gpio compares a page with is the filtered count.

    Against the whole layer's count, a bbox matching 3 features would look like a server cap of 3.
    """
    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, _projected_capabilities("urn:ogc:def:crs:EPSG::25830"), SCHEMA)
    http.respond(_is_hits, _hits_matching_the_bbox)
    http.respond(_is_startindex_probe, geojson_reply(_geojson(0)))
    http.respond(_is_getfeature, _projected_pages("urn:ogc:def:crs:EPSG::25830"))
    out = tmp_path / "filtered.parquet"

    convert_wfs_to_geoparquet(
        SERVICE,
        TYPENAME,
        str(out),
        version="1.1.0",
        bbox=(440000.0, 4470000.0, 450000.0, 4480000.0),
        limit=200,
        skip_hilbert=True,
    )

    hits = [r for r in http.requests if _is_hits(r)]
    pages = [r for r in http.requests if _is_getfeature(r)]
    assert hits
    assert all(r.params.get("bbox") for r in hits)
    assert len(pages) == 1
    assert "sortBy" not in pages[0].params
    assert pq.read_metadata(out).num_rows == 3


def _geographic_layer(monkeypatch, srs: str):
    """A layer that offers only ``srs``, serving lon/lat points near Oslo."""
    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, _projected_capabilities(srs), SCHEMA)
    http.respond(_is_hits, xml_reply(b'<wfs:FeatureCollection numberMatched="3"/>'))
    http.respond(_is_startindex_probe, geojson_reply(_geojson(0)))

    def _serve(request):
        document = _geojson(3)
        for index, feature in enumerate(document["features"]):
            feature["geometry"]["coordinates"] = [10.7 + index * 0.01, 59.9]
        return geojson_reply(document)(request)

    http.respond(_is_getfeature, _serve)
    return http


@pytest.mark.parametrize(
    "srs,code",
    [
        ("urn:ogc:def:crs:EPSG::4258", 4258),
        ("EPSG:4269", 4269),
    ],
)
def test_a_lat_lon_geographic_layer_gets_its_bbox_lat_lon_with_the_urn(
    monkeypatch, tmp_path, srs, code
):
    """The short EPSG:4258 label is read lat,lon by MapServer and lon,lat by
    GeoServer and deegree. The URN in authority order reads the same on all."""
    http = _geographic_layer(monkeypatch, srs)
    out = tmp_path / "oslo.parquet"

    convert_wfs_to_geoparquet(
        SERVICE,
        TYPENAME,
        str(out),
        version="1.1.0",
        bbox=(10.6, 59.85, 10.9, 60.0),
        bbox_mode="server",
        skip_hilbert=True,
    )

    expected = f"59.85,10.6,60.0,10.9,urn:ogc:def:crs:EPSG::{code}"
    hits = [r for r in http.requests if _is_hits(r)]
    pages = [r for r in http.requests if _is_getfeature(r)]
    assert hits
    assert pages
    assert {r.params["bbox"] for r in hits + pages} == {expected}
    assert geo_block_crs_id(out) == {"authority": "EPSG", "code": code}


def test_every_tile_of_a_lat_lon_geographic_layer_is_sent_lat_lon(monkeypatch):
    """Auto-tiling builds its tile probes and tile pages from the same rule."""
    http = _geographic_layer(monkeypatch, "urn:ogc:def:crs:EPSG::4258")

    _fetch_with_spatial_tiles(
        service_url=SERVICE,
        typename=TYPENAME,
        version="1.1.0",
        total_count=100_000,
        startindex_limit=50_000,
        layer_bbox=(5.0, 55.0, 15.0, 65.0),
        crs="urn:ogc:def:crs:EPSG::4258",
    )

    sent = [r.params["bbox"] for r in http.requests if "bbox" in r.params]
    assert len(sent) >= 4
    for bbox in sent:
        *numbers, label = bbox.split(",")
        lat_min, lon_min, lat_max, lon_max = map(float, numbers)
        assert label == "urn:ogc:def:crs:EPSG::4258"
        assert 55.0 <= lat_min < lat_max <= 65.0
        assert 5.0 <= lon_min < lon_max <= 15.0


def _points_on_a_line(count, start=0):
    document = _geojson(count, start=start)
    for index, feature in enumerate(document["features"], start):
        feature["geometry"]["coordinates"] = [index, 0.5]
    return document


def _tiled_download(monkeypatch, *, held, counted, limit=None):
    """Tile a layer of ``held`` points on a west-east line, each tile capped at 40 features."""
    http = FakeTransport.install(monkeypatch)

    def _serve(request):
        xmin, _, xmax, _ = map(float, request.params["bbox"].split(",")[:4])
        inside = [i for i in range(held) if xmin <= i <= xmax]
        if _is_hits(request):
            reply = f'<wfs:FeatureCollection numberMatched="{len(inside)}"/>'
            return xml_reply(reply.encode())(request)
        start = int(request.params.get("startIndex", 0))
        document = _geojson(held)
        features = [document["features"][i] for i in inside[start:]]
        for feature, index in zip(features, inside[start:], strict=True):
            feature["geometry"]["coordinates"] = [index, 0.5]
        asked = int(request.params.get("count", held))
        return geojson_reply({**document, "features": features[:asked]})(request)

    http.respond(lambda _request: True, _serve)
    table = _fetch_with_spatial_tiles(
        service_url=SERVICE,
        typename=TYPENAME,
        version="2.0.0",
        total_count=counted,
        startindex_limit=40,
        layer_bbox=(0.0, 0.0, 200.0, 1.0),
        crs="EPSG:3857",
        max_features=limit,
    )
    return table, http


def test_a_tiled_download_that_misses_features_warns_with_both_counts(monkeypatch, caplog):
    """Features without a geometry are counted by the server and lie in no tile."""
    table, _ = _tiled_download(monkeypatch, held=200, counted=200)
    assert sorted(table["pop"].to_pylist()) == list(range(1000, 1200))
    assert "the tiles hold" not in caplog.text

    _tiled_download(monkeypatch, held=200, counted=207)
    assert "has 207 features, and the tiles hold 200. Features without a geom" in caplog.text

    _tiled_download(monkeypatch, held=200, counted=190)
    assert "has 190 features, and the tiles hold 200. The layer may have changed" in caplog.text

    with pytest.raises(EmptyLayerError):
        _tiled_download(monkeypatch, held=0, counted=207)
    assert "has 207 features, and the tiles hold 0" in caplog.text


@pytest.mark.parametrize(
    "options",
    [{}, {"output_crs": "EPSG:4258"}, {"bbox": (0.0, 0.0, 99.0, 99.0), "bbox_mode": "local"}],
    ids=["plain", "reprojected", "local-bbox"],
)
def test_timestamps_are_in_utc_whatever_the_zone_of_this_machine(monkeypatch, options):
    document = _points_on_a_line(1)
    document["features"][0]["properties"]["seen"] = "2020-01-02T03:04:05+02:00"
    _stub_short_layer(monkeypatch, counted=1, held=1, page=lambda *_, **__: document)
    con = get_duckdb_connection()
    con.execute("SET GLOBAL TimeZone = 'America/New_York'")
    try:
        table = wfs_to_table(SERVICE, TYPENAME, **options)
    finally:
        con.execute("RESET GLOBAL TimeZone")

    assert table.schema.field("seen").type == pa.timestamp("us", tz="UTC")


def test_a_limit_counts_only_the_features_a_local_bbox_keeps(monkeypatch):
    _stub_short_layer(monkeypatch, counted=5, held=5, page=_points_on_a_line)

    table = wfs_to_table(
        SERVICE, TYPENAME, bbox=(2.5, 0.0, 9.0, 1.0), bbox_mode="local", limit=1, page_size=2
    )

    assert table["pop"].to_pylist() == [1003]


def test_a_limit_covers_all_tiles_together(monkeypatch):
    table, http = _tiled_download(monkeypatch, held=200, counted=50, limit=50)

    assert table.num_rows == len(set(table["pop"].to_pylist())) == 50
    west_edges = [float(r.params["bbox"].split(",")[0]) for r in http.matching(_is_getfeature)]
    assert max(west_edges) < 150, "tiles past the limit were downloaded"


def test_an_unresolvable_layer_crs_fails_before_any_feature_is_requested(monkeypatch, tmp_path):
    """The request CRS is known after negotiation, so a large layer is not
    downloaded only to be refused at the end."""
    http = _stub_projected_layer(monkeypatch, "urn:EPSG:def:crs:::999999")

    with pytest.raises(WFSError, match="could not resolve"):
        convert_wfs_to_geoparquet(
            SERVICE, TYPENAME, str(tmp_path / "early.parquet"), version="1.1.0"
        )

    assert not [r for r in http.requests if _is_getfeature(r) or _is_hits(r)]


def test_extract_wfs_retries_a_503_through_the_shared_owner(monkeypatch, tmp_path):
    """`gpio extract wfs` rides out a 503 on a page via ``http_retry.run_with_retry``."""
    from click.testing import CliRunner

    from geoparquet_io.cli.main import cli
    from geoparquet_io.core import wfs as wfs_module

    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)
    http.respond(_is_getfeature, error_reply(503), _pages(6, 100_000))
    stub_service(http, total=6)
    seen = []
    real = wfs_module.run_with_retry

    def recording(*args, **kwargs):
        seen.append(kwargs)
        return real(*args, **kwargs)

    monkeypatch.setattr(wfs_module, "run_with_retry", recording)
    out = tmp_path / "retried.parquet"

    result = CliRunner().invoke(
        cli,
        ["extract", "wfs", SERVICE, TYPENAME, str(out), "--wfs-version", "1.1.0", "--skip-hilbert"],
    )

    assert result.exit_code == 0, result.output
    assert pq.read_metadata(out).num_rows == 6
    assert seen, "the page was fetched without going through http_retry.run_with_retry"
    assert http.sleeps == [1.0]  # the shared default retry_delay


def test_json_object_limit_is_sized_per_response_not_one_gibibyte(monkeypatch):
    """A small response does not ask DuckDB for a 1 GiB object limit.

    The JSON reader allocates a multiple of ``maximum_object_size`` per active reader.
    """
    from geoparquet_io.core import wfs as wfs_module

    seen = []
    real_probe = wfs_module._probe_properties
    real_query = wfs_module._build_wfs_feature_query

    def probe(con, path, size):
        seen.append(size)
        return real_probe(con, path, size)

    def query(path, fid, properties, size):
        seen.append(size)
        return real_query(path, fid, properties, size)

    monkeypatch.setattr(wfs_module, "_probe_properties", probe)
    monkeypatch.setattr(wfs_module, "_build_wfs_feature_query", query)
    http = FakeTransport.install(monkeypatch)
    wfs_capabilities(monkeypatch, CAPABILITIES, SCHEMA)
    stub_service(http, total=5)

    table = fetch_all_features_duckdb(SERVICE, TYPENAME, "1.1.0", page_size=100)

    assert table.num_rows == 5
    assert seen, "the JSON reader was never sized"
    assert all(16 * 1024 * 1024 <= size < 1024**3 for size in seen), seen
    assert max(seen) <= 16 * 1024 * 1024  # a few KB of GeoJSON gets the floor


def test_a_wfs_page_status_uses_the_shared_wording_and_no_arcgis_flags(monkeypatch):
    """One status sentence for every service; WFS never suggests ArcGIS's --token flags."""
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(403))

    with pytest.raises(WFSError) as excinfo:
        _fetch_wfs_page(SERVICE)

    assert "Access denied to the service" in str(excinfo.value)
    assert "Check the credentials in the URL" in str(excinfo.value)
    assert "--token" not in str(excinfo.value)


def test_the_hits_probe_warning_does_not_suggest_arcgis_flags(monkeypatch, caplog):
    http = FakeTransport.install(monkeypatch)
    http.respond(SERVICE, error_reply(401))

    with caplog.at_level("WARNING"):
        assert _get_feature_count(SERVICE, TYPENAME, "1.1.0") is None

    assert "Authentication required" in caplog.text
    assert "--token" not in caplog.text


def test_properties_probe_only_swallows_the_missing_key_error():
    import duckdb

    from geoparquet_io.core.wfs import _probe_properties

    class _Con:
        def __init__(self, message):
            self.message = message

        def execute(self, *_a, **_k):
            raise duckdb.BinderException(self.message)

        sql = execute

    missing = 'Binder Error: Could not find key "properties" in struct'
    assert _probe_properties(_Con(missing), "/x.json", 1024) is None
    other = "Binder Error: Referenced column x not found\nLINE 3: typeof(feature.properties)"
    with pytest.raises(duckdb.BinderException):
        _probe_properties(_Con(other), "/x.json", 1024)
