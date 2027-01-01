"""``--timeout`` is one declaration, in float seconds, across the service extracts.
Each service keeps its own default.
"""

from __future__ import annotations

import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core import carto
from tests.http_transport import FakeTransport, error_reply

COMMANDS = {
    "arcgis": ["extract", "arcgis", "https://gpio.invalid/arcgis/rest/services/x/FeatureServer/0"],
    "carto": ["extract", "carto", "https://gpio-test.carto.com", "table"],
}


@pytest.mark.parametrize("command", sorted(COMMANDS))
@pytest.mark.parametrize("value", ["0", "-1", "soon"])
def test_a_non_positive_timeout_is_a_usage_error(command, value, tmp_path):
    args = [*COMMANDS[command], str(tmp_path / "o.parquet"), "--timeout", value]
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 2, result.output
    assert "Invalid value for '--timeout'" in result.output


@pytest.mark.parametrize("command", sorted(COMMANDS))
@pytest.mark.parametrize("value", ["2.5", "7200"])
def test_a_positive_number_of_seconds_reaches_the_request(command, value, monkeypatch, tmp_path):
    http = FakeTransport.install(monkeypatch).respond(lambda request: True, error_reply(404))

    def refuse(*args, **kwargs):
        raise carto.CartoError("not in this test")

    for read_by_duckdb in ("_get_row_count", "_fetch_with_retry"):  # outside the transport
        monkeypatch.setattr(carto, read_by_duckdb, refuse)
    args = [*COMMANDS[command], str(tmp_path / "o.parquet"), "--timeout", value]
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 1, result.output
    assert {request.timeout for request in http.requests} == {float(value)}
