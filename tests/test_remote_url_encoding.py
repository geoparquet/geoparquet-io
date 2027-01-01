"""An http(s) URL is taken as already percent-encoded and passed through verbatim.
A raw space or bracket is not encoded for the user either.
"""

import functools
import http.server
import shutil
import threading
from pathlib import Path

import pytest

from geoparquet_io.core.duckdb_utils import sql_path
from geoparquet_io.core.file_utils import resolve_file_url


class TestHttpUrlIsTakenAsEncoded:
    """A user-supplied http(s) URL reaches the reader byte-for-byte."""

    def test_percent_encoded_space_is_not_re_encoded(self):
        """``%20`` must not become ``%2520``."""
        url = "https://example.com/my%20file.parquet"
        assert resolve_file_url(url) == url

    def test_literal_percent_20_in_a_filename_survives(self):
        """A file genuinely named ``my%20file.parquet`` is requested as written.
        Its URL spells the ``%`` as ``%25``.
        """
        url = "https://example.com/my%2520file.parquet"
        assert resolve_file_url(url) == url

    def test_plain_url_unchanged(self):
        url = "https://example.com/path/to/file.parquet"
        assert resolve_file_url(url) == url

    def test_glob_and_query_string_unchanged(self):
        """Globs, hive ``=`` and a query string (presigned URLs) survive."""
        url = "https://example.com/data/state=CA/*.parquet?X-Amz-Signature=abc%2Fdef"
        assert resolve_file_url(url) == url

    def test_http_scheme_too(self):
        url = "http://example.com/my%20file.parquet"
        assert resolve_file_url(url) == url

    def test_raw_space_is_now_passed_through_unencoded_breaking_change(self):
        """gpio does not encode a raw space: the string reaches the reader as given."""
        url = "https://example.com/my file.parquet"
        assert resolve_file_url(url) == url

    def test_raw_bracket_is_now_passed_through_unencoded_breaking_change(self):
        """gpio does not encode a raw bracket either."""
        url = "https://example.com/my<file>.parquet"
        assert resolve_file_url(url) == url

    def test_verbose_logs_and_returns_the_url_unchanged(self):
        """The verbose debug line reports the URL as given, not a re-encoding."""
        url = "https://example.com/my%20file.parquet"
        assert resolve_file_url(url, verbose=True) == url

    def test_non_http_remote_schemes_unchanged(self):
        """S3/GCS URLs are not encoded.
        Azure is absent on purpose: ``az://`` reads are refused (write destinations only).
        """
        for url in (
            "s3://bucket/my%20file.parquet",
            "gs://bucket/my%20file.parquet",
        ):
            assert resolve_file_url(url) == url


class TestSqlPathTransformsOnce:
    """``sql_path`` of a resolved URL adds SQL quoting and nothing else."""

    def test_percent_encoded_url_is_neither_re_encoded_nor_escaped(self):
        url = "https://example.com/my%20file.parquet"
        assert sql_path(resolve_file_url(url)) == f"'{url}'"

    def test_literal_percent_20_in_a_filename_survives(self):
        url = "https://example.com/my%2520file.parquet"
        assert sql_path(resolve_file_url(url)) == f"'{url}'"

    def test_raw_space_is_now_passed_through_unencoded_breaking_change(self):
        """The SQL boundary does not encode either."""
        url = "https://example.com/my file.parquet"
        assert sql_path(resolve_file_url(url)) == f"'{url}'"

    def test_only_the_sql_quote_is_transformed(self):
        """The one transform at the SQL boundary is the quote escape."""
        url = "https://example.com/o'brien%20data.parquet"
        assert sql_path(resolve_file_url(url)) == "'https://example.com/o''brien%20data.parquet'"


class _RecordingHandler(http.server.SimpleHTTPRequestHandler):
    """Static file handler that records every raw request path it is given."""

    seen: list[str] = []

    def do_GET(self):  # noqa: N802 - http.server API
        type(self).seen.append(self.path)
        super().do_GET()

    def do_HEAD(self):  # noqa: N802 - http.server API
        type(self).seen.append(self.path)
        super().do_HEAD()

    def log_message(self, *args):  # pragma: no cover - silence stderr noise
        pass


@pytest.fixture
def recording_http_server(tmp_path):
    """Serve a directory over loopback HTTP, recording the raw paths requested.
    Yields ``(base_url, served_dir, seen_paths)``.
    """

    served = tmp_path / "served"
    served.mkdir()

    handler_cls = type("_Handler", (_RecordingHandler,), {"seen": []})
    httpd = http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), functools.partial(handler_cls, directory=str(served))
    )
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}", served, handler_cls.seen
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


@pytest.mark.integration
class TestRemoteReadRequestsTheUrlVerbatim:
    """Prove the fix on a real read, not just on the helper's return value."""

    def test_inspect_meta_requests_the_encoded_path_as_given(
        self, recording_http_server, buildings_test_file
    ):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        base_url, served, seen = recording_http_server
        shutil.copyfile(buildings_test_file, served / "my file.parquet")

        result = CliRunner().invoke(cli, ["inspect", "meta", f"{base_url}/my%20file.parquet"])

        assert seen, "the server was never contacted"
        # Before the fix the server saw /my%2520file.parquet and answered 404.
        assert all(path.startswith("/my%20file.parquet") for path in seen), seen
        assert result.exit_code == 0, result.output


def test_no_module_percent_encodes_a_read_path():
    """``file_utils`` percent-encodes nothing."""
    source = (Path(__file__).parents[1] / "geoparquet_io" / "core" / "file_utils.py").read_text(
        encoding="utf-8"
    )
    assert "quote(" not in source, "file_utils must not percent-encode a path; see #825"


def test_partition_default_geography_uses_real_remote_schema(recording_http_server, tmp_path):
    import geoarrow.pyarrow as ga
    import pyarrow as pa
    import pyarrow.parquet as pq
    from click.testing import CliRunner

    from geoparquet_io.cli.main import cli
    from geoparquet_io.core import parquet_footer as footer
    from geoparquet_io.core.duckdb_metadata import get_schema_info
    from tests.native_geo_probes import geo_block

    base, served, _ = recording_http_server
    source = served / "default.parquet"
    pq.write_table(
        pa.table(
            {
                "grp": ["a"],
                "geometry": ga.wkb()
                .with_edge_type(ga.EdgeType.SPHERICAL)
                .wrap_array(ga.as_wkb(["LINESTRING(170 10,-170 10)"]).storage),
            }
        ),
        source,
        store_schema=False,
    )
    raw = source.read_bytes()
    length = int.from_bytes(raw[-8:-4], "little")
    start = len(raw) - length - 8
    block = raw[start:-8]
    fields, _ = footer._struct_fields(block)
    schema = footer._by_id(fields)[2]
    logical = dict(footer._top_level_leaves(block, schema))["geometry"][10]
    geography = footer._struct_fields(block, logical.value_start)[0][0]
    members = footer._struct_fields(block, geography.value_start)[0]
    replacement = footer._without_field(block, members, footer._GEOGRAPHY_ALGORITHM)
    block = block[: geography.value_start] + replacement + block[geography.end :]
    source.write_bytes(raw[:start] + block + len(block).to_bytes(4, "little") + b"PAR1")
    remote = f"{base}/default.parquet"
    schema_rows = get_schema_info(remote)
    assert any("GeographyType" in str(row) for row in schema_rows), schema_rows
    columns = []
    for label, path in (("local", str(source)), ("remote", remote)):
        out = tmp_path / label
        result = CliRunner().invoke(
            cli,
            [
                "partition",
                "string",
                path,
                str(out),
                "--column",
                "grp",
                "--skip-analysis",
                "--geoparquet-version",
                "1.1",
            ],
        )
        assert result.exit_code == 0, (result.output, result.exception)
        columns.append(geo_block(next(out.rglob("*.parquet")))["columns"]["geometry"])
    assert columns[0]["edges"] == "spherical"
    assert columns[1] == columns[0]


def test_partition_http_requests_do_not_grow_with_output_count(recording_http_server, tmp_path):
    import geoarrow.pyarrow as ga
    import pyarrow.parquet as pq
    from click.testing import CliRunner

    from geoparquet_io.cli.main import cli
    from tests.native_geo_probes import write_native_geo_only

    base, served, requests = recording_http_server
    counts = []
    wkb = bytes(ga.as_wkb(["POINT(1 2)"]).storage[0].as_py())
    for parts in (2, 8):
        write_native_geo_only(
            served / "data.parquet",
            [(i, f"g{i % parts}", wkb) for i in range(40)],
            {"geometry": (2, ga.wkb())},
        )
        requests.clear()
        output = tmp_path / f"parts-{parts}"
        result = CliRunner().invoke(
            cli,
            [
                "partition",
                "string",
                f"{base}/data.parquet",
                str(output),
                "--column",
                "grp",
                "--skip-analysis",
                "--geoparquet-version",
                "1.1",
            ],
        )
        assert result.exit_code == 0, (result.output, result.exception)
        outputs = list(output.rglob("*.parquet"))
        assert len(outputs) == parts
        assert sum(pq.read_metadata(path).num_rows for path in outputs) == 40
        assert requests and all(path == "/data.parquet" for path in requests)
        counts.append(len(requests))
    assert counts[0] == counts[1], f"remote reads grew with partition count: {counts}"
