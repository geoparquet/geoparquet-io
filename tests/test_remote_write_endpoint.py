"""A remote write goes to the configured S3 endpoint, unless the caller names one itself.
The endpoint here is a loopback server; nothing reaches the network.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner
from shapely import to_wkb
from shapely.geometry import Point

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from geoparquet_io.core.duckdb_utils import get_active_s3_config, s3_config_scope
from geoparquet_io.core.upload import upload
from tests._fake_s3 import fake_s3
from tests.conftest import skip_if_grid_unavailable

BUILDINGS = Path(__file__).parent / "data" / "buildings_test.parquet"


@pytest.fixture
def loopback(monkeypatch):
    for name, value in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(name, value)
    for name in ("AWS_PROFILE", "AWS_ENDPOINT_URL", "AWS_DEFAULT_REGION"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:9")  # every caller names its own
    objects: dict[str, bytes] = {}
    with fake_s3(objects) as (endpoint, requests):
        yield endpoint, requests, objects


COMMANDS = {
    "convert_geoparquet": ["convert", "geoparquet", str(BUILDINGS)],
    "add_bbox": ["add", "bbox", str(BUILDINGS)],
    "extract": ["extract", str(BUILDINGS)],
}


@pytest.mark.parametrize("name", sorted(COMMANDS))
def test_a_remote_output_is_uploaded_to_the_configured_endpoint(name, loopback):
    endpoint, requests, objects = loopback
    args = [
        "--s3-endpoint",
        endpoint,
        "--s3-region",
        "us-east-1",
        "--s3-no-ssl",
        *COMMANDS[name],
        "s3://bkt/out.parquet",
    ]

    result = CliRunner().invoke(cli, args)

    assert result.exit_code == 0, f"{result.output[-800:]}\n{result.exception!r}"
    assert ("PUT", "/bkt/out.parquet") in requests, requests
    written = pa.BufferReader(objects["bkt/out.parquet"])
    assert pq.read_metadata(written).num_rows == pq.read_metadata(BUILDINGS).num_rows


@pytest.mark.parametrize(
    "remote",
    [
        lambda endpoint: gpio.RemoteOptions(s3_endpoint=f"http://{endpoint}"),
        lambda _endpoint: gpio.RemoteOptions(s3_use_ssl=False),
    ],
    ids=["http endpoint", "ssl off under a scope"],
)
def test_an_upload_obeys_each_option_of_its_own(remote, loopback):
    endpoint, requests, _objects = loopback
    with s3_config_scope({"s3_endpoint": endpoint, "s3_use_ssl": True}):
        upload(BUILDINGS, "s3://bkt/out.parquet", remote=remote(endpoint))
    assert requests == [("PUT", "/bkt/out.parquet")]


@pytest.mark.parametrize(
    "command",
    [
        "check spec s3://bkt/in.parquet",
        "process simplify s3://bkt/in.parquet {out} --tolerance 0.001",
        "process simplify s3://bkt/dir/ {out} --tolerance 0.001 --coverage",
        # Its CRS is a reference to another footer key, which PyArrow reads.
        "add geometry-metrics s3://bkt/crs.parquet {out}",
    ],
)
def test_a_remote_input_is_read_from_the_named_endpoint(command, loopback, tmp_path):
    endpoint, _requests, objects = loopback
    for key in ("in.parquet", "dir/a.parquet", "dir/b.parquet"):
        objects[f"bkt/{key}"] = BUILDINGS.read_bytes()
    objects["bkt/crs.parquet"] = (BUILDINGS.parent / "crs-projjson.parquet").read_bytes()
    args = command.format(out=tmp_path / "out.parquet").split()
    result = CliRunner().invoke(cli, ["--s3-endpoint", endpoint, "--s3-no-ssl", *args])
    assert result.exit_code == 0, result.output
    assert "could not inspect" not in result.output
    if "dir/" in command:
        assert pq.read_metadata(tmp_path / "out.parquet").num_rows == 84


def test_an_overview_file_reads_its_base_level_from_the_named_endpoint(loopback, tmp_path):
    endpoint, _requests, objects = loopback
    cells = gpio.read(BUILDINGS).aggregate_h3(9)
    cells.write(tmp_path / "in_geo.parquet")
    pq.write_table(cells.table.drop_columns("geometry"), tmp_path / "in_plain.parquet")
    for name in ("geo", "plain"):
        objects[f"bkt/{name}.parquet"] = (tmp_path / f"in_{name}.parquet").read_bytes()
        out = tmp_path / f"{name}.parquet"
        args = ["--s3-endpoint", endpoint, "--s3-no-ssl", "process", "overview"]
        args += [f"s3://bkt/{name}.parquet", "--levels", "8", "--gsd", "4000,1500"]
        args += ["--output-dir", str(tmp_path)]
        result = CliRunner().invoke(cli, [*args, "--overview-out", str(out)])
        assert result.exit_code == 0, result.output
        assert pq.read_metadata(out).num_rows > cells.table.num_rows


def test_the_wfs_and_bigquery_extracts_pass_the_root_endpoint_to_their_output(monkeypatch):
    seen = []

    def record(**_kwargs):
        seen.append(get_active_s3_config()["s3_endpoint"])

    monkeypatch.setattr("geoparquet_io.core.wfs.convert_wfs_to_geoparquet", record)
    monkeypatch.setattr("geoparquet_io.core.extract_bigquery.extract_bigquery", record)
    for source in (["wfs", "https://example.com/wfs", "layer"], ["bigquery", "p.d.t"]):
        args = ["--s3-endpoint", "minio:9000", "extract", *source, "s3://bkt/out.parquet"]
        result = CliRunner().invoke(cli, args)
        assert result.exit_code == 0, result.output
    assert seen == ["minio:9000"] * 2


#: What each method needs besides its input and output.
PARTITIONS = {
    "string": ["--column", "id", "--chars", "1"],
    "h3": ["--resolution", "1"],
    "quadkey": ["--resolution", "3", "--partition-resolution", "1"],
    "a5": ["--resolution", "1"],
    "s2": ["--level", "1"],
    "kdtree": ["--partitions", "2"],
}


@pytest.mark.parametrize("name", sorted(PARTITIONS))
def test_a_partition_to_a_remote_folder_uploads_every_row_and_succeeds(name, loopback):
    skip_if_grid_unavailable(name)
    endpoint, _requests, objects = loopback
    args = ["--s3-endpoint", endpoint, "--s3-region", "us-east-1", "--s3-no-ssl", "partition"]
    args += [name, str(BUILDINGS), "s3://bkt/out/", *PARTITIONS[name], "--skip-analysis"]

    result = CliRunner().invoke(cli, args)

    assert result.exit_code == 0, f"{result.output[-800:]}\n{result.exception!r}"
    written = {key: data for key, data in objects.items() if key.startswith("bkt/out/")}
    rows = sum(pq.read_metadata(pa.BufferReader(data)).num_rows for data in written.values())
    assert rows == pq.read_metadata(BUILDINGS).num_rows

    options = {"string": {"column": "k"}, "quadkey": {"resolution": 3, "partition_resolution": 1}}
    options |= {"kdtree": {"iterations": 1}}
    options |= {"h3": {"resolution": 1}, "a5": {"resolution": 1}, "s2": {"level": 1}}
    table = gpio.Table(
        pa.table({"k": ["a"] * 999, "n": range(999), "geometry": [to_wkb(Point(1, 1))] * 999}),
        geometry_column="geometry",
    )
    objects.clear()
    with s3_config_scope({"s3_endpoint": endpoint, "s3_region": "us-east-1", "s3_use_ssl": False}):
        report = getattr(table, f"partition_by_{name}")("s3://bkt/api/", **options[name])
    assert report == {"output_dir": "s3://bkt/api/", "file_count": len(objects), "hive": False}
    assert objects
