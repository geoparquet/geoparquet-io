"""The streaming path keeps a native geometry column's type instead of demoting it to binary.

Registration tests need a subprocess: this module's imports register the types process-wide.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq
import pytest

from tests.native_geo_probes import EPSG_5070

#: A cap for a wedged process, not a performance budget: each one pays a cold CLI import.
_SUBPROCESS_TIMEOUT = 300


def _run_cli_in_a_fresh_process(*args) -> bytes:
    """Run one gpio command in a subprocess and return its raw stdout.

    Raw bytes, not text: what this module measures is an Arrow IPC stream.
    """
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            "from geoparquet_io.cli.main import main; main()",
            *(str(a) for a in args),
        ],
        capture_output=True,
        timeout=_SUBPROCESS_TIMEOUT,
    )
    assert completed.returncode == 0, completed.stderr.decode("utf-8", "replace")
    return completed.stdout


def _geometry_field_of_stream(payload: bytes) -> pa.Field:
    """The ``geometry`` field of an Arrow IPC stream, as its producer described it."""
    return ipc.RecordBatchStreamReader(pa.BufferReader(payload)).read_all().schema.field("geometry")


def _is_geoarrow(field: pa.Field) -> bool:
    """Whether the producer described this field as a geometry, by either carrier.

    A registered process sees an extension type; others see binary with ``ARROW:extension:name``.
    """
    if getattr(field.type, "extension_name", None):
        return True
    metadata = field.metadata or {}
    return b"ARROW:extension:name" in metadata


@pytest.fixture(scope="module")
def stream_of(projected_conus, tmp_path_factory) -> Path:
    """The EPSG:5070 fixture as an Arrow IPC stream file, geometry typed.

    Built without gpio, so a consumer failure cannot be the producer's.
    """
    table = pq.read_table(str(projected_conus))
    assert table.schema.field("geometry").type.extension_name == "geoarrow.wkb", (
        "fixture stream is not geometry-typed; the consumer test would be vacuous"
    )

    path = tmp_path_factory.mktemp("stream") / "conus.arrows"
    with path.open("wb") as handle:
        writer = ipc.RecordBatchStreamWriter(handle, table.schema)
        writer.write_table(table)
        writer.close()
    return path


def test_convert_to_stdout_keeps_the_geometry_field_typed(projected_conus):
    """``gpio convert geoparquet in -`` must not put plain binary on the pipe."""
    payload = _run_cli_in_a_fresh_process("convert", "geoparquet", projected_conus, "-")

    field = _geometry_field_of_stream(payload)
    assert _is_geoarrow(field), f"geometry streamed as {field.type}, not a geometry type"


def test_convert_to_stdout_keeps_the_geo_key(projected_conus):
    """The control: the KV carrier is what makes this latent rather than lossy."""
    payload = _run_cli_in_a_fresh_process("convert", "geoparquet", projected_conus, "-")

    table = ipc.RecordBatchStreamReader(pa.BufferReader(payload)).read_all()
    geo = json.loads((table.schema.metadata or {})[b"geo"].decode("utf-8"))
    assert geo["columns"]["geometry"]["crs"]["id"] == EPSG_5070


def test_convert_to_stdout_closes_the_scratch_file_before_deleting_it(projected_conus, monkeypatch):
    """The scratch file is read through a ``ParquetFile`` that is closed before the file is deleted.

    ``pq.read_table`` leaves its reader open until collected, and Windows then refuses the unlink.
    """
    import pyarrow.parquet as pq
    from click.testing import CliRunner

    from geoparquet_io.cli.main import cli
    from geoparquet_io.core import file_utils, streaming

    events: list[tuple[str, str]] = []
    real_parquet_file = pq.ParquetFile
    real_read_table = pq.read_table

    def recording_read_table(source, *args, **kwargs):
        events.append(("read_table", str(source)))
        return real_read_table(source, *args, **kwargs)

    monkeypatch.setattr(pq, "read_table", recording_read_table)
    real_unlink = file_utils.unlink_released_file

    def recording_unlink(source):
        events.append(("unlinked", str(source)))
        return real_unlink(source)

    monkeypatch.setattr(file_utils, "unlink_released_file", recording_unlink)

    class RecordingParquetFile(real_parquet_file):
        """Records which file each closed reader was on: the conversion itself
        opens and closes readers on the *input*, which are not the point."""

        def __init__(self, source, *args, **kwargs):
            self._recorded_source = str(source)
            super().__init__(source, *args, **kwargs)

        def read(self, *args, **kwargs):
            if "gpio_convert_" in self._recorded_source:
                raise AssertionError("stdout must not materialize the scratch file")
            return super().read(*args, **kwargs)

        def close(self, *args, **kwargs):
            events.append(("closed", self._recorded_source))
            return super().close(*args, **kwargs)

    monkeypatch.setattr(pq, "ParquetFile", RecordingParquetFile)

    def consume(reader):
        assert isinstance(reader, pa.RecordBatchReader)
        assert sum(batch.num_rows for batch in reader) > 0
        events.append(("streamed", ""))

    monkeypatch.setattr(streaming, "write_arrow_stream", consume)

    result = CliRunner().invoke(cli, ["convert", "geoparquet", str(projected_conus), "-"])

    assert result.exit_code == 0, result.output
    scratch_read_table = [s for kind, s in events if kind == "read_table" and "gpio_convert_" in s]
    assert not scratch_read_table, (
        "the scratch file was read through pq.read_table, whose reader is closed "
        f"at the collector's leisure -- after the unlink, on Windows: {scratch_read_table}"
    )
    streamed_at = events.index(("streamed", ""))
    scratch_closed_at = [
        i
        for i, (kind, source) in enumerate(events)
        if kind == "closed" and "gpio_convert_" in source
    ]
    assert scratch_closed_at, f"the scratch file was never read through a closable reader: {events}"
    scratch_unlinked_at = [
        i
        for i, (kind, source) in enumerate(events)
        if kind == "unlinked" and "gpio_convert_" in source
    ]
    assert scratch_unlinked_at, events
    assert streamed_at < scratch_closed_at[-1] < scratch_unlinked_at[-1], events


def test_read_stdin_to_temp_file_keeps_the_native_logical_type(stream_of):
    """The scratch Parquet file a piped-into command reads stays native.

    ``write_parquet_with_metadata`` reads the version and the CRS from that file.
    """
    driver = (
        "import json;"
        "import pyarrow.parquet as pq;"
        "from geoparquet_io.core.write_funnels import read_stdin_to_temp_file;"
        "schema = pq.ParquetFile(read_stdin_to_temp_file()).schema;"
        "print(json.dumps({schema.column(i).name: "
        "json.loads(schema.column(i).logical_type.to_json()) for i in range(len(schema))}))"
    )
    with stream_of.open("rb") as handle:
        completed = subprocess.run(
            [sys.executable, "-c", driver],
            stdin=handle,
            capture_output=True,
            text=True,
            timeout=_SUBPROCESS_TIMEOUT,
        )
    assert completed.returncode == 0, completed.stderr

    described = json.loads(completed.stdout)["geometry"]
    assert described.get("Type") == "Geometry", (
        f"geometry written to the scratch file as {described}, not a Parquet GEOMETRY"
    )
    assert json.loads(described["crs"])["id"] == EPSG_5070
